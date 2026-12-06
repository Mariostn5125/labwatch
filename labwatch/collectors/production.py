"""Bounded operating-system I/O for live collectors."""

from contextlib import closing, suppress
from datetime import UTC, datetime
from http.client import HTTPConnection, HTTPException, HTTPSConnection
import os
import selectors
import signal
import socket
import ssl
import subprocess
from time import monotonic
from urllib.parse import quote, urlsplit

from labwatch.collectors.base import Command, CommandResult, HTTPRequest, HTTPResponse, IOFailure
from labwatch.models import ErrorCode, sensitive_name


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class DirectHTTPTransport:
    """Verify HTTPS using the request's trust file or the system trust store."""

    def request(self, request: HTTPRequest) -> HTTPResponse:
        started = monotonic()
        try:
            url = urlsplit(request.url)
            if not url.hostname or url.username is not None or url.fragment:
                raise IOFailure(ErrorCode.INVALID_RESPONSE)
            if url.scheme == "https":
                try:
                    context = (ssl.create_default_context(cafile=request.ca_file) if request.ca_file is not None
                               else ssl.create_default_context())
                except OSError:
                    raise IOFailure(ErrorCode.TLS) from None
                connection = HTTPSConnection(url.netloc, timeout=request.timeout_seconds,
                                             context=context)
            elif (url.scheme == "http" and request.ca_file is None
                  and not any(sensitive_name(name) for name, _ in request.headers)):
                connection = HTTPConnection(url.netloc, timeout=request.timeout_seconds)
            else:
                raise IOFailure(ErrorCode.INVALID_RESPONSE)
            target = quote(url.path or "/", safe="/%:@!$&'()*+,;=-._~")
            if url.query:
                target += f"?{url.query}"
            with closing(connection):
                connection.request(request.method, target, body=request.body, headers=dict(request.headers))
                with connection.getresponse() as response:
                    body = response.read(request.max_response_bytes + 1)
                    if len(body) > request.max_response_bytes:
                        raise IOFailure(ErrorCode.RESPONSE_TOO_LARGE)
                    if response.length:
                        raise IOFailure(ErrorCode.INVALID_RESPONSE)
                    return HTTPResponse(response.status, body, (monotonic() - started) * 1000)
        except IOFailure as error:
            code = error.code
        except ssl.SSLError:
            code = ErrorCode.TLS
        except socket.gaierror:
            code = ErrorCode.DNS
        except TimeoutError:
            code = ErrorCode.TIMEOUT
        except ConnectionRefusedError:
            code = ErrorCode.CONNECTION_REFUSED
        except OSError:
            code = ErrorCode.CONNECTION
        except (HTTPException, ValueError, OverflowError):
            code = ErrorCode.INVALID_RESPONSE
        raise IOFailure(code)


class LocalSubprocessRunner:
    """Capture stdout and stderr together within a shared byte and time budget."""

    def __init__(self, max_output_bytes: int = 1_048_576) -> None:
        if type(max_output_bytes) is not int or max_output_bytes <= 0:
            raise ValueError("command output limit must be a positive integer")
        self.max_output_bytes = max_output_bytes

    def run(self, command: Command) -> CommandResult:
        started = monotonic()
        deadline = started + command.timeout_seconds
        try:
            with subprocess.Popen(
                list(command.argv), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                env={"LC_ALL": "C", "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"},
                start_new_session=True,
            ) as process:
                try:
                    stdout, stderr = self._capture(process, deadline)
                    returncode = process.wait(timeout=max(0.0, deadline - monotonic()))
                except BaseException:
                    with suppress(ProcessLookupError):
                        os.killpg(process.pid, signal.SIGKILL)
                    raise
            return CommandResult(returncode, stdout, stderr, (monotonic() - started) * 1000)
        except FileNotFoundError:
            code = ErrorCode.COMMAND_NOT_FOUND
        except (TimeoutError, subprocess.TimeoutExpired):
            code = ErrorCode.TIMEOUT
        except (OSError, ValueError):
            code = ErrorCode.COMMAND_FAILED
        raise IOFailure(code)

    def _capture(self, process: subprocess.Popen[bytes], deadline: float) -> tuple[bytes, bytes]:
        stdout, stderr = bytearray(), bytearray()
        remaining = self.max_output_bytes
        assert process.stdout is not None and process.stderr is not None
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ, stdout)
            selector.register(process.stderr, selectors.EVENT_READ, stderr)
            while selector.get_map():
                timeout = deadline - monotonic()
                if timeout <= 0:
                    raise TimeoutError
                for key, _ in selector.select(timeout):
                    chunk = os.read(key.fd, min(65536, remaining + 1))
                    if not chunk:
                        selector.unregister(key.fileobj)
                    elif len(chunk) > remaining:
                        raise IOFailure(ErrorCode.RESPONSE_TOO_LARGE)
                    else:
                        key.data.extend(chunk)
                        remaining -= len(chunk)
        return bytes(stdout), bytes(stderr)
