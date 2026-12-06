"""Send a success heartbeat for a completed scheduled pipeline run."""

from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
import errno
from http.client import HTTPConnection, HTTPSConnection
import json
import socket
import ssl
import time
from urllib.parse import quote, urlsplit

from labwatch.collectors.base import HTTPRequest, HTTPResponse, HTTPTransport, IOFailure
from labwatch.config import Config, ConfigError, is_private_http_host
from labwatch.models import ErrorCode, require_utc
from labwatch.store import DataDirectoryLockedError, RawStore


_TRANSIENT_ERRORS = {
    ErrorCode.TIMEOUT, ErrorCode.CONNECTION, ErrorCode.CONNECTION_REFUSED, ErrorCode.DNS,
}
_UNREACHABLE = {errno.ENETDOWN, errno.ENETUNREACH, errno.EHOSTDOWN, errno.EHOSTUNREACH}


@dataclass(frozen=True)
class RunResult:
    """Required stage outcomes for one scheduled run, with an optional report."""

    run_id: str
    completed_at: datetime
    collect_succeeded: bool
    check_succeeded: bool
    forecast_succeeded: bool
    alert_succeeded: bool
    report_succeeded: bool = True  # Also true when no report was scheduled.

    def __post_init__(self) -> None:
        require_utc(self.completed_at)

    @property
    def succeeded(self) -> bool:
        return all((self.collect_succeeded, self.check_succeeded, self.forecast_succeeded,
                    self.alert_succeeded, self.report_succeeded))


class DeliveryStatus(StrEnum):
    DISABLED = "disabled"
    SKIPPED_PARTIAL = "skipped_partial"
    SENT = "sent"
    FAILED = "failed"


@dataclass(frozen=True)
class DeliveryResult:
    status: DeliveryStatus
    error_code: str | None = None


def _transport_error(error: Exception) -> ErrorCode:
    if isinstance(error, IOFailure):
        return error.code
    if isinstance(error, ssl.SSLError):
        return ErrorCode.TLS
    if isinstance(error, socket.gaierror):
        return ErrorCode.DNS
    if isinstance(error, TimeoutError):
        return ErrorCode.TIMEOUT
    if isinstance(error, ConnectionError) or (isinstance(error, OSError) and error.errno in _UNREACHABLE):
        return ErrorCode.CONNECTION
    return ErrorCode.INVALID_RESPONSE


class _HeartbeatTransport:
    """Direct HTTPS or explicitly enabled private HTTP, with status-only responses."""

    def __init__(self, *, allow_private_http: bool = False) -> None:
        self._allow_private_http = allow_private_http

    def request(self, request: HTTPRequest) -> HTTPResponse:
        started = time.monotonic()
        try:
            url = urlsplit(request.url)
            target = quote(url.path or "/", safe="/%:@!$&'()*+,;=-._~")
            if url.query:
                target += f"?{url.query}"
            host = url.hostname
            if url.scheme == "https":
                connection = HTTPSConnection(url.netloc, timeout=request.timeout_seconds)
            elif (url.scheme == "http" and self._allow_private_http and request.ca_file is None
                  and host is not None and is_private_http_host(host)):
                connection = HTTPConnection(host, port=url.port or 80, timeout=request.timeout_seconds)
            else:
                raise IOFailure(ErrorCode.INVALID_RESPONSE)
            with closing(connection):
                connection.request(request.method, target, body=request.body, headers=dict(request.headers))
                with connection.getresponse() as response:
                    return HTTPResponse(response.status, b"", (time.monotonic() - started) * 1000)
        except Exception as error:
            code = _transport_error(error)
        raise IOFailure(code)


def _post(http: HTTPTransport, request: HTTPRequest) -> tuple[str | None, bool]:
    try:
        status = http.request(request).status_code
    except Exception as error:
        code = _transport_error(error)
        return code.value, code in _TRANSIENT_ERRORS
    if 200 <= status < 300:
        return None, False
    return f"http_{status}", status == 429 or 500 <= status < 600


def deliver(
    config: Config, run_result: RunResult, *, http: HTTPTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> DeliveryResult:
    """Attempt delivery once per eligible run, with retries under the writer lock.

    Call once after the scheduled stages and after releasing their write locks.
    Completion time comes from the run, including on retries.
    """
    heartbeat = config.heartbeat
    if not heartbeat.enabled:
        return DeliveryResult(DeliveryStatus.DISABLED)
    if not run_result.succeeded:
        return DeliveryResult(DeliveryStatus.SKIPPED_PARTIAL)
    if heartbeat.url is None:
        return DeliveryResult(DeliveryStatus.FAILED, "missing_url")

    transport = http if http is not None else _HeartbeatTransport(allow_private_http=heartbeat.allow_private_http)
    try:
        with RawStore(config.runtime.data_dir).write_lock():
            headers = (("Content-Type", "application/json"),)
            if heartbeat.token_file is not None:
                try:
                    headers += (("Authorization", f"Bearer {heartbeat.token_file.read()}"),)
                except ConfigError:
                    return DeliveryResult(DeliveryStatus.FAILED, "token_unavailable")

            body = json.dumps({
                "run_id": run_result.run_id, "completed_at": run_result.completed_at.isoformat(),
            }).encode("utf-8")
            request = HTTPRequest("POST", heartbeat.url, headers, body,
                                  timeout_seconds=config.runtime.http_timeout_seconds)
            delay = 1.0
            for attempt in range(1, config.runtime.max_attempts + 1):
                error, retry = _post(transport, request)
                if error is None:
                    return DeliveryResult(DeliveryStatus.SENT)
                if not retry or attempt == config.runtime.max_attempts:
                    return DeliveryResult(DeliveryStatus.FAILED, error)
                sleep(delay)
                delay = min(delay * 2, 30)
    except DataDirectoryLockedError:
        return DeliveryResult(DeliveryStatus.FAILED, "data_directory_locked")
    except OSError:
        return DeliveryResult(DeliveryStatus.FAILED, "data_directory_error")
    return DeliveryResult(DeliveryStatus.FAILED, "invalid_attempt_limit")
