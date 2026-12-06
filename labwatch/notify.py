"""Durable ntfy delivery and incident cooldowns."""

from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection
import json
from pathlib import Path
import socket
import ssl
import time
from urllib.parse import quote, urlsplit, urlunsplit
from uuid import UUID, uuid4

import duckdb

from labwatch.alerts import AlertReason, Incident, ProblemFamily, _evaluate_snapshot, _run_locked
from labwatch.collectors.base import Clock, HTTPRequest, HTTPResponse, HTTPTransport, IOFailure
from labwatch.config import Config, ConfigError, is_private_http_host
from labwatch.models import ErrorCode, require_utc
from labwatch.store import RawStore


_FAMILY_DETAILS = {
    ProblemFamily.STORAGE_CAPACITY: ("Storage capacity", 3),
    ProblemFamily.BACKUP_EXECUTION: ("Backup execution", 4),
    ProblemFamily.BACKUP_VOLUME: ("Backup volume", 2),
    ProblemFamily.RESTORE_TEST: ("Restore test", 4),
    ProblemFamily.GUEST_AVAILABILITY: ("Guest availability", 4),
    ProblemFamily.SERVICE_AVAILABILITY: ("Service availability", 4),
    ProblemFamily.MONITORING: ("Monitoring", 4),
}
_MAX_MESSAGE_BYTES = 4096
_MAX_TITLE_BYTES = 256

_TRANSIENT_ERRORS = {
    ErrorCode.TIMEOUT, ErrorCode.CONNECTION, ErrorCode.CONNECTION_REFUSED, ErrorCode.DNS,
}


@dataclass(frozen=True)
class DeliveryFailure:
    delivery_id: str
    code: str


@dataclass(frozen=True)
class DeliveryResult:
    sent: int
    suppressed: int
    failures: tuple[DeliveryFailure, ...]
    evaluation_failed: bool = False


@dataclass(frozen=True)
class _Pending:
    delivery_id: str
    incident_key: str
    title: str
    priority: int
    body: str


class _NtfyTransport:
    """Direct HTTPS or explicitly enabled private HTTP, without redirects."""

    def __init__(self, *, allow_private_http: bool = False) -> None:
        self._allow_private_http = allow_private_http

    def request(self, request: HTTPRequest) -> HTTPResponse:
        started = time.monotonic()
        try:
            url = urlsplit(request.url)
            host = url.hostname
            if url.scheme == "https":
                connection = HTTPSConnection(url.netloc, timeout=request.timeout_seconds)
            elif (url.scheme == "http" and self._allow_private_http and request.ca_file is None
                  and host is not None and is_private_http_host(host)):
                connection = HTTPConnection(host, port=url.port or 80, timeout=request.timeout_seconds)
            else:
                raise IOFailure(ErrorCode.INVALID_RESPONSE)
            with closing(connection):
                connection.request(request.method, url.path, body=request.body, headers=dict(request.headers))
                with connection.getresponse() as response:
                    # Only the status matters. Avoid reading or logging any response content.
                    return HTTPResponse(response.status, b"", (time.monotonic() - started) * 1000)
        except ssl.SSLError:
            code = ErrorCode.TLS
        except socket.gaierror:
            code = ErrorCode.DNS
        except TimeoutError:
            code = ErrorCode.TIMEOUT
        except OSError:
            code = ErrorCode.CONNECTION
        except (HTTPException, ValueError, OverflowError):
            code = ErrorCode.INVALID_RESPONSE
        raise IOFailure(code)


def _create_tables(db: duckdb.DuckDBPyConnection) -> None:
    db.execute("""
        CREATE TABLE IF NOT EXISTS alert_state (
            incident_key VARCHAR PRIMARY KEY, active BOOLEAN NOT NULL,
            last_seen_at TIMESTAMPTZ NOT NULL, last_sent_at TIMESTAMPTZ
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS alert_outbox (
            delivery_id VARCHAR PRIMARY KEY, incident_key VARCHAR NOT NULL,
            payload_hash VARCHAR NOT NULL, title VARCHAR NOT NULL,
            priority INTEGER NOT NULL, body VARCHAR NOT NULL,
            queued_at TIMESTAMPTZ NOT NULL, sent_at TIMESTAMPTZ, last_error VARCHAR
        )
    """)

    db.execute("""
        CREATE TABLE IF NOT EXISTS alert_evaluation_clock (
            singleton BOOLEAN PRIMARY KEY CHECK (singleton), evaluated_at TIMESTAMPTZ NOT NULL
        )
    """)


def _enqueue(db: duckdb.DuckDBPyConnection, incident: Incident, as_of: datetime, delivery_id: str) -> None:
    family, priority = _FAMILY_DETAILS[incident.family]
    title = f"Labwatch: {family} - {incident.entity}"
    if len(title.encode("utf-8")) > _MAX_TITLE_BYTES:
        title = title.encode("utf-8")[:_MAX_TITLE_BYTES - 3].decode("utf-8", errors="ignore") + "..."
    footer = f"\n\nDelivery ID: {delivery_id}\n"
    reason_blocks = []
    for reason in incident.reasons:
        values = ", ".join(f"{name}={value if value is not None else 'unknown'}" for name, value in reason.observed)
        evidence = ", ".join(at.isoformat() for at in reason.evidence_times)
        reason_blocks.append(
            f"- {reason.rule_id} ({reason.kind}) on {reason.entity}\n"
            f"  Observed: {values or 'none'}\n"
            f"  Evidence times (UTC): {evidence or 'none'}"
        )
    body = "\n".join(reason_blocks)
    if len((body + footer).encode("utf-8")) > _MAX_MESSAGE_BYTES:
        notice = "\nAdditional reasons omitted. See the Labwatch report."
        budget = _MAX_MESSAGE_BYTES - len((notice + footer).encode("utf-8"))
        included = []
        for block in reason_blocks:
            budget -= len(block.encode("utf-8")) + 1
            if budget < 0:
                break
            included.append(block)
        body = ("\n".join(included) + notice).lstrip("\n")
    payload_hash = sha256(json.dumps([title, priority, body]).encode("utf-8")).hexdigest()
    db.execute("""
        INSERT INTO alert_outbox (delivery_id, incident_key, payload_hash, title, priority, body, queued_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, [delivery_id, incident.key, payload_hash, title, priority, body + footer, as_of])


def _queue(
    db: duckdb.DuckDBPyConnection, incidents: tuple[Incident, ...], as_of: datetime, *, evaluation_failed: bool,
    delivery_id_factory: Callable[[], UUID],
) -> set[str]:
    (watermark,) = db.execute("""
        SELECT greatest((SELECT max(evaluated_at) FROM alert_evaluation_clock),
                        max(last_seen_at), max(last_sent_at)) FROM alert_state
    """).fetchone()
    if watermark is not None and as_of < watermark:
        # An older clock reading must not resolve or reopen newer incidents.
        return {incident.key for incident in incidents}
    suppressed: set[str] = set()
    db.begin()
    if not evaluation_failed:
        db.execute("""
            INSERT INTO alert_evaluation_clock VALUES (true, ?)
            ON CONFLICT (singleton) DO UPDATE SET evaluated_at = excluded.evaluated_at
        """, [as_of])
        db.execute("""
            UPDATE alert_state SET active = false
            WHERE active AND NOT list_contains(?::VARCHAR[], incident_key)
        """, [[incident.key for incident in incidents]])
    outstanding = {key for (key,) in db.execute(
        "SELECT incident_key FROM alert_outbox WHERE sent_at IS NULL"
    ).fetchall()}
    for incident in incidents:
        db.execute("""
            INSERT INTO alert_state (incident_key, active, last_seen_at) VALUES (?, true, ?)
            ON CONFLICT (incident_key) DO UPDATE SET active = true, last_seen_at = excluded.last_seen_at
        """, [incident.key, as_of])
        (last_sent_at,) = db.execute(
            "SELECT last_sent_at FROM alert_state WHERE incident_key = ?", [incident.key]
        ).fetchone()
        if last_sent_at is not None and (as_of - last_sent_at).total_seconds() < incident.cooldown_seconds:
            suppressed.add(incident.key)
        elif incident.key not in outstanding:
            _enqueue(db, incident, as_of, str(delivery_id_factory()))
    # Commit the queue before any request can reach ntfy.
    db.commit()
    return suppressed


def _post(transport: HTTPTransport, request: HTTPRequest) -> tuple[str | None, bool]:
    try:
        status = transport.request(request).status_code
    except IOFailure as error:
        return error.code.value, error.code in _TRANSIENT_ERRORS
    except TimeoutError:
        return ErrorCode.TIMEOUT.value, True
    except ConnectionError:
        return ErrorCode.CONNECTION.value, True
    except Exception:
        # An injected adapter can raise an exception containing request headers.
        return "transport_error", False
    if 200 <= status < 300:
        return None, False
    return f"http_{status}", status == 429 or 500 <= status < 600


def _send(
    transport: HTTPTransport, request: HTTPRequest, max_attempts: int, sleep: Callable[[float], None],
) -> str | None:
    delay = 1.0
    for _ in range(1, max_attempts):
        error, retry = _post(transport, request)
        if not retry:
            return error
        sleep(delay)
        delay = min(delay * 2, 30)
    error, _ = _post(transport, request)
    return error


def _record_sent(db: duckdb.DuckDBPyConnection, delivery: _Pending, sent_at: datetime) -> None:
    require_utc(sent_at)
    db.begin()
    db.execute("UPDATE alert_outbox SET sent_at = ?, last_error = NULL WHERE delivery_id = ?",
               [sent_at, delivery.delivery_id])
    db.execute("UPDATE alert_state SET last_sent_at = ? WHERE incident_key = ?", [sent_at, delivery.incident_key])
    db.commit()


def _deliver(
    db: duckdb.DuckDBPyConnection, config: Config, transport: HTTPTransport, suppressed: set[str],
    now: Callable[[], datetime], sleep: Callable[[float], None], as_of: datetime,
) -> DeliveryResult:
    pending = [_Pending(*row) for row in db.execute("""
        SELECT delivery_id, incident_key, title, priority, body FROM alert_outbox
        WHERE sent_at IS NULL AND queued_at <= ? AND NOT list_contains(?::VARCHAR[], incident_key)
        ORDER BY queued_at, incident_key
    """, [as_of, sorted(suppressed)]).fetchall()]
    if not pending:
        return DeliveryResult(0, len(suppressed), ())

    base = urlsplit(config.ntfy.base_url)
    path = quote(f"{base.path.rstrip('/')}/{config.ntfy.topic}", safe="/%:@!$&'()*+,;=-._~")
    url = urlunsplit((base.scheme, base.netloc, path, "", ""))
    headers = (("Content-Type", "text/plain; charset=utf-8"),)
    if config.ntfy.token_file is not None:
        try:
            token = config.ntfy.token_file.read()
        except ConfigError:
            raise ConfigError("could not load ntfy token file") from None
        headers += (("Authorization", f"Bearer {token}"),)

    failures = []
    for delivery in pending:
        request = HTTPRequest(
            "POST", url, headers + (("Title", delivery.title), ("Priority", str(delivery.priority))),
            delivery.body.encode("utf-8"), timeout_seconds=config.runtime.http_timeout_seconds,
        )
        error = _send(transport, request, config.runtime.max_attempts, sleep)
        if error is None:
            _record_sent(db, delivery, max(as_of, now()))
        else:
            db.execute("UPDATE alert_outbox SET last_error = ? WHERE delivery_id = ?", [error, delivery.delivery_id])
            failures.append(DeliveryFailure(delivery.delivery_id, error))
    return DeliveryResult(len(pending) - len(failures), len(suppressed), tuple(failures))


def run(
    config: Config, *, http: HTTPTransport | None = None, clock: Clock | None = None,
    sleep: Callable[[float], None] = time.sleep, delivery_id_factory: Callable[[], UUID] | None = None,
    _snapshot: Path | None = None,
) -> DeliveryResult:
    """Queue due incidents and deliver under one lock, refreshing evidence unless replay supplied it."""
    store = RawStore(config.runtime.data_dir)
    transport = http if http is not None else _NtfyTransport(allow_private_http=config.ntfy.allow_private_http)

    def now() -> datetime:
        return clock.now() if clock is not None else datetime.now(UTC)

    with store.write_lock():
        as_of = now()
        evaluation_failed = False
        try:
            evaluation = (_evaluate_snapshot(_snapshot, config, as_of) if _snapshot is not None
                          else _run_locked(config, store, as_of))
            incidents = evaluation.incidents
        except (duckdb.Error, OSError, ValueError, KeyError, TypeError, OverflowError):
            evaluation_failed = True
            incidents = (Incident(
                "monitoring/dataset", "dataset", ProblemFamily.MONITORING,
                (AlertReason("telemetry-unavailable", "telemetry_unavailable", "dataset", (), (as_of,)),),
                config.runtime.collection_interval_seconds,
            ),)
        with duckdb.connect(str(store.data_dir / "state.duckdb"), config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC",
        }) as db:
            _create_tables(db)
            suppressed = _queue(db, incidents, as_of, evaluation_failed=evaluation_failed,
                                delivery_id_factory=delivery_id_factory or uuid4)
            delivery = _deliver(db, config, transport, suppressed, now, sleep, as_of)
    return DeliveryResult(delivery.sent, delivery.suppressed, delivery.failures, evaluation_failed)
