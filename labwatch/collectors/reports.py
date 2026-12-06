"""HTTP collection and strict decoding of external backup reports."""

from dataclasses import dataclass
from datetime import datetime
import json
import math
import re
from typing import Literal, cast

from labwatch.collectors.base import CollectionContext, IOFailure
from labwatch.collectors.http import ProbeRequest
from labwatch.models import CollectionError, CollectionOutcome, CollectionResult, ErrorCode, ParseStatus


SOURCE_ID = "source/reports"
COLLECTOR = "reports"
MAX_RESPONSE_BYTES = 64 * 1024
_SCHEMA = "homelab.backup.report/1"
_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?Z")
_LINE_BREAKS = "\n\r\v\f\x1c\x1d\x1e\x85\u2028\u2029"


@dataclass(frozen=True)
class BackupReportResult:
    guest: str
    archive_id: str | None
    archive_age_hours: float | None
    restore_seconds: float | None
    result: Literal["ok", "failed", "stale"]
    error: str | None


@dataclass(frozen=True)
class BackupReport:
    job: Literal["restore-test", "offsite"]
    host: str
    started_at: datetime
    finished_at: datetime
    ok: bool
    results: tuple[BackupReportResult, ...]


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate report field")
    return fields


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("invalid report text")
    value.encode("utf-8")
    return value


def _timestamp(value: object) -> datetime:
    if not isinstance(value, str) or not _TIMESTAMP.fullmatch(value):
        raise ValueError("invalid report timestamp")
    return datetime.fromisoformat(value)


def _number(value: object) -> float | None:
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError("invalid report number")
    return float(value)


def _result(value: object) -> BackupReportResult:
    if not isinstance(value, dict) or set(value) != {
        "guest", "archive_id", "archive_age_hours", "restore_seconds", "result", "error",
    }:
        raise ValueError("invalid report result fields")
    result = value["result"]
    if result not in ("ok", "failed", "stale"):
        raise ValueError("invalid report result status")
    error = None if value["error"] is None else _text(value["error"])
    if error is not None and (len(error) > 200 or any(char in _LINE_BREAKS for char in error)):
        raise ValueError("invalid report error text")
    return BackupReportResult(
        _text(value["guest"]), None if value["archive_id"] is None else _text(value["archive_id"]),
        _number(value["archive_age_hours"]), _number(value["restore_seconds"]),
        cast(Literal["ok", "failed", "stale"], result), error,
    )


def parse_report(payload: str) -> BackupReport:
    """Decode a complete report or raise ValueError without returning partial results."""
    try:
        value = json.loads(payload, object_pairs_hook=_object)
        if not isinstance(value, dict) or set(value) != {
            "schema", "job", "host", "started_at", "finished_at", "ok", "results",
        } or value["schema"] != _SCHEMA:
            raise ValueError("invalid report schema")
        job, ok, results = value["job"], value["ok"], value["results"]
        if job not in ("restore-test", "offsite") or type(ok) is not bool or not isinstance(results, list):
            raise ValueError("invalid report fields")
        started, finished = _timestamp(value["started_at"]), _timestamp(value["finished_at"])
        if finished < started:
            raise ValueError("report finished before it started")
        return BackupReport(cast(Literal["restore-test", "offsite"], job), _text(value["host"]),
                            started, finished, ok, tuple(map(_result, results)))
    except (ValueError, OverflowError, RecursionError):
        raise ValueError("invalid backup report") from None


def display_text(text: str) -> str:
    """Strip control characters from producer text before displaying it."""
    return "".join(char for char in text if char.isprintable())


class ReportsCollector:
    def collect(self, context: CollectionContext) -> CollectionResult:
        started_at = context.clock.now()
        envelopes = []
        received = []
        errors: list[CollectionError] = []
        for sequence, report in enumerate(context.config.backup_reports):
            request = ProbeRequest(
                "GET", report.url, timeout_seconds=context.config.runtime.http_timeout_seconds,
                max_response_bytes=MAX_RESPONSE_BYTES, ca_file=report.ca_file,
            )
            payload = None
            code = None
            status = ParseStatus.ERROR
            try:
                response = context.http.request(request)
                if len(response.body) > request.max_response_bytes:
                    raise IOFailure(ErrorCode.RESPONSE_TOO_LARGE)
                payload = response.body.decode("utf-8", errors="replace")
                if response.status_code != 200:
                    code = ErrorCode.HTTP_STATUS
                else:
                    parse_report(response.body.decode("utf-8"))
                    status = ParseStatus.PARSED
            except IOFailure as failure:
                code = failure.code
            except ValueError:
                status, code = ParseStatus.INVALID, ErrorCode.INVALID_RESPONSE
            envelope = context.envelope(
                source_id=SOURCE_ID, collector=COLLECTOR, entity_id=report.id, sequence=sequence,
                payload=payload, parse_status=status, error_code=code, request=request,
            )
            envelopes.append(envelope)
            if code is None:
                received.append(report.id)
            else:
                errors.append(CollectionError(
                    source_id=SOURCE_ID, collector=COLLECTOR, entity_id=report.id,
                    occurred_at=envelope.collected_at, code=code, raw_record_id=envelope.record_id,
                ))
        outcome = CollectionOutcome.FAILED
        if received:
            outcome = CollectionOutcome.PARTIAL if errors else CollectionOutcome.SUCCESS
        return CollectionResult(
            run_id=context.run_id, source_id=SOURCE_ID, collector=COLLECTOR, started_at=started_at,
            completed_at=context.clock.now(), expected_entities=tuple(report.id for report in context.config.backup_reports),
            received_entities=tuple(received), outcome=outcome, envelopes=tuple(envelopes), errors=tuple(errors),
            error_code=errors[0].code if errors else None,
        )
