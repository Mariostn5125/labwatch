"""Read-only Proxmox VE inventory collection through injected HTTP I/O.

One GET per node, in order, at the Proxmox API endpoints:
  /api2/json/nodes/{node}/status
  /api2/json/nodes/{node}/qemu
  /api2/json/nodes/{node}/lxc
  /api2/json/nodes/{node}/storage
The configured base URL may be a server/prefix or end in /api2/json. Provision
the token with read-only privileges externally; this collector performs no writes
or privilege-management requests. No retries or per-guest requests.

Pass TaskHistory to ProxmoxCollector(history=...) to additionally read cluster
backup inventory and bounded pages of /nodes/{node}/tasks. Inventory-only calls
remain compatible. The caller supplies/persists per-node cursors; this collector
never reads or writes state files. Query start is max(history.start, cursor minus
overlap), with a fixed upper bound captured before I/O. Pagination is capped.
An independent archive query at/before query start establishes a retained boundary;
without that evidence, coverage is unknown (quiet history and retention loss are
indistinguishable). An empty page alone never establishes missing-backup evidence.
Coverage applies ONLY to the queried interval, not earlier cursor history.

Backup attribution prefers an explicit jobid/job-id/job_id in source metadata or
a supplied TaskJobBinding from trusted task metadata. Scheduler tasks (root@pam,
empty id) may instead map to exactly one enabled job whose supported calendar
matches within the configured tolerance in the node time zone. Manual tasks,
unsupported calendars, conflicting and ambiguous identities stay unmapped. Optional BackupEnrichment
reads task logs and backup content metadata (see proxmox_backups). Cursor proposals are withheld for
incomplete scans and pending/unknown tasks, so an unfinished task is revisited.

401/403 and unavailable/invalid token files yield AUTHENTICATION; other non-200
statuses yield HTTP_STATUS. Malformed JSON, missing required fields, invalid types
and impossible values yield INVALID_RESPONSE. Injected IOFailure codes propagate
as structured errors. A malformed inventory item invalidates that endpoint; valid
endpoints/nodes are retained. Missing configured guests/pools in an otherwise valid
inventory yield INCOMPLETE, never an invented stopped/empty observation.

Coverage includes node/status and node/{qemu,lxc,storage} inventory markers plus
configured guest/pool IDs, and optional task/job coverage. Observations
use node_status, guest_status and pool_status kinds with bytes and CPU percentages.
Stopped guests may omit runtime metrics (stored as None); active storage must have
positive capacity. Pool health describes availability, not underlying ZFS health.
Endpoints do not supply a sample timestamp, so observed_at remains None.
"""

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import re
from typing import TYPE_CHECKING, Literal
from urllib.parse import quote, urlencode
from zoneinfo import ZoneInfo

from labwatch.config import ConfigError
from labwatch.collectors.base import CollectionContext, FixtureMismatch, HTTPRequest, IOFailure
from labwatch.collectors.proxmox_calendar import parse_calendar
from labwatch.models import (
    CollectionError, CollectionOutcome, CollectionResult, ErrorCode, Observation,
    ParseStatus, RawEnvelope, Scalar, require_utc,
)


SOURCE_ID = "source/proxmox"
COLLECTOR = "proxmox"
ENDPOINTS = ("status", "qemu", "lxc", "storage")

if TYPE_CHECKING:
    from labwatch.collectors.proxmox_backups import BackupEnrichment


class ParseError(ValueError):
    """Safe validation failure: messages describe schema, never response values."""


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ParseError("expected a JSON object")
    return value


def _reject_constant(value: str) -> None:
    raise ParseError("non-finite JSON number")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ParseError("duplicate JSON field")
        result[key] = value
    return result


def _data(payload: bytes | str) -> object:
    try:
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8")
        document = _object(json.loads(payload, parse_float=Decimal, parse_constant=_reject_constant,
                                      object_pairs_hook=_unique_object))
    except ParseError:
        raise
    except (ValueError, TypeError, RecursionError, InvalidOperation):
        raise ParseError("malformed JSON response") from None
    return _required(document, "data")


def _required(row: dict[str, object], key: str) -> object:
    if key not in row:
        raise ParseError(f"missing required field: {key}")
    return row[key]


def _integer(value: object, *, positive: bool = False) -> int:
    if type(value) is not int or not (1 if positive else 0) <= value < 2**64:
        raise ParseError("expected an unsigned 64-bit integer within range")
    return value


def _positive_id(text: str) -> int:
    digits = text.lstrip("0") or "0"
    if len(digits) > 20:
        raise ParseError("guest ID is out of range")
    return _integer(int(digits), positive=True)


def _ratio(value: object) -> float:
    if type(value) not in (int, Decimal) or not 0 <= value <= 1:
        raise ParseError("CPU or storage fraction must be finite and between zero and one")
    fraction = float(value)
    if fraction == 0 and value != 0:
        raise ParseError("CPU or storage fraction underflows")
    return fraction * 100


def _text(value: object) -> str:
    if not isinstance(value, str) or not value.strip() or not value.isprintable():
        raise ParseError("expected a nonempty string without controls")
    return value


def _flag(value: object) -> bool:
    if type(value) not in (int, bool) or value not in (0, 1):
        raise ParseError("expected a boolean or zero/one flag")
    return bool(value)


def _usage(used: int, total: int) -> None:
    if used > total:
        raise ParseError("usage exceeds capacity")


def _observation(envelope: RawEnvelope, entity_id: str, kind: str, values: tuple[tuple[str, Scalar], ...]) -> Observation:
    return Observation(
        raw_record_id=envelope.record_id, run_id=envelope.run_id, source_id=envelope.source_id,
        collector=envelope.collector, entity_id=entity_id, collected_at=envelope.collected_at,
        observed_at=envelope.observed_at, kind=kind, values=values,
    )


def parse_node_status(payload: bytes | str, *, node: str, envelope: RawEnvelope) -> tuple[Observation, ...]:
    """Pure parser for the node status response; CPU is a 0–1 source fraction."""
    row = _object(_data(payload))
    memory = _object(_required(row, "memory"))
    used = _integer(_required(memory, "used"))
    total = _integer(_required(memory, "total"), positive=True)
    _usage(used, total)
    return (_observation(envelope, node, "node_status", (
        ("node_id", node), ("cpu_percent", _ratio(_required(row, "cpu"))),
        ("memory_used_bytes", used), ("memory_total_bytes", total),
        ("uptime_seconds", _integer(_required(row, "uptime"))),
    )),)


def _inventory(payload: bytes | str) -> list[object]:
    rows = _data(payload)
    if not isinstance(rows, list):
        raise ParseError("expected an inventory array")
    return rows


def parse_guests(
    payload: bytes | str, *, node: str, guest_kind: Literal["qemu", "lxc"], envelope: RawEnvelope,
) -> tuple[Observation, ...]:
    """Pure VM/container inventory parser; missing stopped runtime metrics are unknown."""
    if guest_kind not in ("qemu", "lxc"):
        raise ParseError("unsupported guest kind")
    observations: list[Observation] = []
    seen: set[int] = set()
    for value in _inventory(payload):
        row = _object(value)
        guest_id = _integer(_required(row, "vmid"), positive=True)
        if guest_id in seen:
            raise ParseError("duplicate guest ID")
        seen.add(guest_id)
        state = _text(_required(row, "status"))
        if state not in ("running", "stopped", "paused"):
            raise ParseError("invalid guest state")
        if state != "stopped":
            for key in ("cpu", "mem", "maxmem"):
                _required(row, key)
        cpu = _ratio(row["cpu"]) if "cpu" in row else None
        used = _integer(row["mem"]) if "mem" in row else None
        total = _integer(row["maxmem"], positive=True) if "maxmem" in row else None
        if used is not None:
            if total is None:
                raise ParseError("memory usage requires capacity")
            _usage(used, total)
        name = _text(row["name"]) if "name" in row else None
        uptime = _integer(row["uptime"]) if "uptime" in row else None
        observations.append(_observation(envelope, f"{node}/{guest_kind}/{guest_id}", "guest_status", (
            ("node_id", node), ("guest_kind", guest_kind), ("guest_id", guest_id),
            ("name", name), ("state", state), ("cpu_percent", cpu),
            ("memory_used_bytes", used), ("memory_total_bytes", total), ("uptime_seconds", uptime),
        )))
    return tuple(observations)


def parse_storage(payload: bytes | str, *, node: str, envelope: RawEnvelope) -> tuple[Observation, ...]:
    """Pure storage parser; unavailable zero-capacity pools have no usage percentage."""
    observations: list[Observation] = []
    seen: set[str] = set()
    for value in _inventory(payload):
        row = _object(value)
        storage = _text(_required(row, "storage"))
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", storage) is None:
            raise ParseError("invalid storage ID")
        if storage in seen:
            raise ParseError("duplicate storage ID")
        seen.add(storage)
        active = _flag(_required(row, "active"))
        enabled = _flag(_required(row, "enabled"))
        total = _integer(_required(row, "total"), positive=active and enabled)
        used = _integer(_required(row, "used"))
        _usage(used, total)
        available = _integer(row["avail"]) if "avail" in row else None
        if available is not None:
            _usage(used + available, total)
        if "used_fraction" in row:
            _ratio(row["used_fraction"])
        entity_id = f"{node}/storage/{storage}"
        observations.append(_observation(envelope, entity_id, "pool_status", (
            ("node_id", node), ("storage_id", storage), ("canonical_pool_id", entity_id),
            ("used_bytes", used), ("total_bytes", total), ("available_bytes", available),
            ("usage_percent", used / total * 100 if total else None),
            ("active", active), ("enabled", enabled),
            ("health", "disabled" if not enabled else "active" if active else "inactive"),
        )))
    return tuple(observations)


def _parse(endpoint: str, payload: str, node: str, envelope: RawEnvelope) -> tuple[Observation, ...]:
    if endpoint == "status":
        return parse_node_status(payload, node=node, envelope=envelope)
    if endpoint == "storage":
        return parse_storage(payload, node=node, envelope=envelope)
    if endpoint == "qemu":
        return parse_guests(payload, node=node, guest_kind="qemu", envelope=envelope)
    return parse_guests(payload, node=node, guest_kind="lxc", envelope=envelope)


def _authorization(context: CollectionContext) -> str:
    value = context.config.proxmox.token_file.read()
    if re.fullmatch(r"PVEAPIToken=[^\s@!=]+@[^\s@!=]+![^\s@!=]+=[^\s=]+", value) is None:
        raise ConfigError("invalid Proxmox API token file format") from None
    return value


def _fetch(
    context: CollectionContext, authorization: str, url: str, marker: str, sequence: int,
) -> RawEnvelope:
    """Shared capture path; parse only this sanitized evidence, never raw credentials."""
    request = HTTPRequest(
        "GET", url, headers=(("Accept", "application/json"), ("Authorization", authorization)),
        timeout_seconds=context.config.runtime.http_timeout_seconds,
        ca_file=context.config.proxmox.ca_file,
    )
    payload: str | None = None
    code: ErrorCode | None = None
    status = ParseStatus.RAW
    try:
        response = context.http.request(request)
        if len(response.body) > request.max_response_bytes:
            raise IOFailure(ErrorCode.RESPONSE_TOO_LARGE)
        payload = response.body.decode("utf-8", errors="replace")
        if response.status_code in (401, 403):
            code = ErrorCode.AUTHENTICATION
        elif response.status_code != 200:
            code = ErrorCode.HTTP_STATUS
        else:
            try:
                response.body.decode("utf-8")
            except UnicodeError:
                code, status = ErrorCode.INVALID_RESPONSE, ParseStatus.INVALID
    except FixtureMismatch:
        raise
    except IOFailure as error:
        code = error.code
    except TimeoutError:
        code = ErrorCode.TIMEOUT
    except Exception:
        # Adapter exceptions may carry the request URL or authorization value.
        code = ErrorCode.INVALID_RESPONSE
    if code is not None and status != ParseStatus.INVALID:
        status = ParseStatus.ERROR
    return context.envelope(
        source_id=SOURCE_ID, collector=COLLECTOR, entity_id=marker, sequence=sequence,
        payload=payload, parse_status=status, error_code=code, request=request,
    )


@dataclass(frozen=True)
class TaskCursor:
    node: str
    through: datetime

    def __post_init__(self) -> None:
        require_utc(self.through)


@dataclass(frozen=True)
class TaskJobBinding:
    task_id: str
    job_id: str


@dataclass(frozen=True)
class TaskHistory:
    start: datetime
    cursors: tuple[TaskCursor, ...] = ()
    bindings: tuple[TaskJobBinding, ...] = ()
    overlap_seconds: int = 300
    page_size: int = 100
    max_pages: int = 100

    def __post_init__(self) -> None:
        require_utc(self.start)
        if self.start.timestamp() < 0:
            raise ValueError("task history start precedes the Unix epoch")
        for value, maximum in ((self.overlap_seconds, 86400), (self.page_size, 500), (self.max_pages, 1000)):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError("invalid task history bounds")
        object.__setattr__(self, "cursors", tuple(self.cursors))
        object.__setattr__(self, "bindings", tuple(self.bindings))
        if len({cursor.node for cursor in self.cursors}) != len(self.cursors):
            raise ValueError("duplicate task cursor node")

    def windows(self, nodes: tuple[str, ...], end: datetime) -> dict[str, int]:
        require_utc(end)
        if self.start >= end or any(cursor.node not in nodes or cursor.through > end for cursor in self.cursors):
            raise ValueError("invalid task history window or cursor")
        cursors = {cursor.node: int(cursor.through.timestamp()) for cursor in self.cursors}
        floor = int(self.start.timestamp())
        return {node: max(floor, cursors.get(node, floor) - self.overlap_seconds) for node in nodes}


@dataclass(frozen=True)
class TaskRecord:
    task_id: str
    node: str
    task_kind: str
    guest_id: int | None
    started_at: int
    ended_at: int | None
    result: Literal["pending", "success", "failure", "unknown"]
    exit_status: str | None
    job_ids: tuple[str, ...]
    envelope: RawEnvelope
    conflict: bool = False
    user: str | None = None
    empty_id: bool = False


@dataclass(frozen=True)
class BackupJob:
    job_id: str
    node: str | None
    enabled: bool
    schedule: str | None
    target_ids: tuple[int, ...]
    selection: str
    envelope: RawEnvelope


def _epoch(value: object) -> int:
    epoch = _integer(value)
    try:
        datetime.fromtimestamp(epoch, timezone.utc)
    except (ValueError, OverflowError, OSError):
        raise ParseError("invalid task timestamp") from None
    return epoch


def _iso(epoch: int | None) -> str | None:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat() if epoch is not None else None


def parse_tasks(payload: bytes | str, *, node: str, envelope: RawEnvelope) -> tuple[TaskRecord, ...]:
    """Pure task parser. End time AND a terminal status are required for success."""
    records: list[TaskRecord] = []
    for value in _inventory(payload):
        row = _object(value)
        if "node" in row and _text(row["node"]) != node:
            raise ParseError("task node disagrees with endpoint")
        started = _epoch(_required(row, "starttime"))
        ended = _epoch(row["endtime"]) if row.get("endtime") is not None else None
        if ended == 0:
            ended = None
        if ended is not None and ended < started:
            raise ParseError("task completion precedes start")
        status = _text(row["exitstatus"]) if row.get("exitstatus") is not None else (
            _text(row["status"]) if row.get("status") is not None else None
        )
        result: Literal["pending", "success", "failure", "unknown"]
        if ended is None:
            result = "pending"
        elif status is None or status.lower() in ("running", "stopped", "unknown") or row.get("status") == "running":
            result = "unknown"
        else:
            result = "success" if status == "OK" else "failure"
        guest = row.get("id")
        guest_id = None
        if type(guest) is int:
            guest_id = _integer(guest, positive=True)
        elif isinstance(guest, str) and guest.isascii() and guest.isdigit():
            guest_id = _positive_id(guest)
        records.append(TaskRecord(
            task_id=_text(_required(row, "upid")), node=node, task_kind=_text(_required(row, "type")),
            guest_id=guest_id, started_at=started, ended_at=ended, result=result, exit_status=status,
            job_ids=tuple(sorted({_text(row[key]) for key in ("jobid", "job-id", "job_id") if row.get(key) is not None})),
            envelope=envelope,
            user=_text(row["user"]) if row.get("user") is not None else None,
            empty_id=row.get("id") == "",
        ))
    return tuple(records)


def parse_backup_jobs(payload: bytes | str, *, envelope: RawEnvelope) -> tuple[BackupJob, ...]:
    """Parse job definitions without inferring their task executions or absence."""
    jobs: list[BackupJob] = []
    seen: set[str] = set()
    for value in _inventory(payload):
        row = _object(value)
        job_id = _text(_required(row, "id"))
        if job_id in seen:
            raise ParseError("duplicate backup job ID")
        seen.add(job_id)
        targets = row.get("vmid", "")
        if isinstance(targets, str):
            parts = re.split(r"[,;\s]+", targets.strip()) if targets.strip() else []
            if any(not part.isascii() or not part.isdigit() for part in parts):
                raise ParseError("invalid backup target IDs")
            target_ids = tuple(_positive_id(part) for part in parts)
        elif isinstance(targets, list):
            target_ids = tuple(_integer(item, positive=True) for item in targets)
        else:
            raise ParseError("invalid backup target IDs")
        if len(set(target_ids)) != len(target_ids):
            raise ParseError("duplicate backup target IDs")
        all_guests = _flag(row.get("all", 0))
        selection = "all" if all_guests else "pool" if row.get("pool") else "explicit" if target_ids else "unknown"
        jobs.append(BackupJob(
            job_id=job_id, node=_text(row["node"]) if row.get("node") is not None else None,
            enabled=_flag(_required(row, "enabled")),
            schedule=_text(row["schedule"]) if row.get("schedule") is not None else None,
            target_ids=target_ids, selection=selection, envelope=envelope,
        ))
    return tuple(jobs)


def _merge_task(old: TaskRecord, new: TaskRecord) -> TaskRecord:
    identity = lambda task: (task.node, task.task_kind, task.guest_id, task.started_at, task.user, task.empty_id)
    terminal = {"success", "failure"}
    conflict = old.conflict or identity(old) != identity(new) or (
        old.result in terminal and new.result in terminal
        and (old.result, old.ended_at, old.exit_status) != (new.result, new.ended_at, new.exit_status)
    )
    # Archive evidence wins over stale pending copies on a later overlapping page.
    chosen = old if old.result in terminal and new.result not in terminal else new
    return replace(chosen, result="unknown" if conflict else chosen.result, conflict=conflict,
                   job_ids=tuple(sorted(set(old.job_ids) | set(new.job_ids))))


def _job_mapping(
    task: TaskRecord, jobs: tuple[BackupJob, ...], bindings: tuple[TaskJobBinding, ...],
    zone: ZoneInfo, tolerance_minutes: int,
) -> tuple[str | None, str, set[str]]:
    if task.task_kind != "vzdump":
        return None, "not_backup", set()
    candidates = {job.job_id for job in jobs if (job.node is None or job.node == task.node) and (
        task.guest_id is None or job.selection != "explicit" or task.guest_id in job.target_ids
    )}
    explicit = set(task.job_ids) | {binding.job_id for binding in bindings if binding.task_id == task.task_id}
    if not task.conflict and len(explicit) == 1:
        job_id = next(iter(explicit))
        if job_id in candidates:
            return job_id, "explicit", set()
    if not explicit and not task.conflict and task.user == "root@pam" and task.empty_id:
        matches: set[str] = set()
        unsupported: set[str] = set()
        for job in jobs:
            if not job.enabled or job.job_id not in candidates:
                continue
            calendar = parse_calendar(job.schedule)
            if calendar is None:
                unsupported.add(job.job_id)
            elif calendar.matches(task.started_at, zone, tolerance_minutes):
                matches.add(job.job_id)
        if len(matches) == 1 and not unsupported:
            return next(iter(matches)), "schedule", set()
        return None, "ambiguous" if len(matches) > 1 else "unknown", matches | unsupported
    reason = "ambiguous" if len(explicit) > 1 or len(candidates) > 1 else "unknown"
    return None, reason, candidates | explicit


@dataclass(frozen=True)
class _HistoryBatch:
    expected: tuple[str, ...]
    received: tuple[str, ...]
    envelopes: tuple[RawEnvelope, ...]
    observations: tuple[Observation, ...]
    errors: tuple[CollectionError, ...]


@dataclass(frozen=True)
class _HistoryCoverage:
    since: int
    available: int | None
    complete: bool
    reason: str
    proof: RawEnvelope | None


def _collect_history(
    context: CollectionContext, authorization: str, base_url: str, options: TaskHistory,
    windows: dict[str, int], end: int, sequence_start: int,
) -> _HistoryBatch:
    envelopes: list[RawEnvelope] = []
    observations: list[Observation] = []
    errors: list[CollectionError] = []
    received: set[str] = set()
    job_marker = "source/proxmox/backup-jobs"
    configured = set(context.config.proxmox.backup_jobs)
    expected = {job_marker, *(f"{node}/tasks" for node in windows)} | configured
    tasks: dict[str, TaskRecord] = {}
    conflicting_sources: set[str] = set()
    # Each coverage row includes its own proof reference; no cursor is implicit.
    coverage: dict[str, _HistoryCoverage] = {}

    def error(envelope: RawEnvelope, code: ErrorCode, entity: str | None = None) -> None:
        errors.append(CollectionError(
            source_id=SOURCE_ID, collector=COLLECTOR, entity_id=entity or envelope.entity_id,
            occurred_at=envelope.collected_at, code=code, raw_record_id=envelope.record_id,
            retryable=code in (ErrorCode.TIMEOUT, ErrorCode.CONNECTION),
        ))

    def fetch(path: str, marker: str) -> RawEnvelope:
        envelope = _fetch(context, authorization, f"{base_url}/{path}", marker, sequence_start + len(envelopes))
        envelopes.append(envelope)
        if envelope.error_code is not None:
            error(envelope, envelope.error_code)
        return envelope

    def parsed(envelope: RawEnvelope, invalid: bool = False) -> RawEnvelope:
        envelope = replace(envelope, parse_status=ParseStatus.INVALID if invalid else ParseStatus.PARSED,
                           error_code=ErrorCode.INVALID_RESPONSE if invalid else None)
        envelopes[-1] = envelope
        if invalid:
            error(envelope, ErrorCode.INVALID_RESPONSE)
        return envelope

    jobs: tuple[BackupJob, ...] = ()
    job_envelope = fetch("cluster/backup", job_marker)
    if job_envelope.error_code is None:
        try:
            assert job_envelope.payload is not None
            jobs = parse_backup_jobs(job_envelope.payload, envelope=job_envelope)
        except ParseError:
            job_envelope = parsed(job_envelope, invalid=True)
        else:
            job_envelope = parsed(job_envelope)
            received.add(job_marker)
            for missing in sorted(configured - {job.job_id for job in jobs}):
                error(job_envelope, ErrorCode.INCOMPLETE, missing)

    for node, since in windows.items():
        marker = f"{node}/tasks"
        path = f"nodes/{quote(node, safe='')}/tasks"
        oldest: int | None = None
        proof: RawEnvelope | None = None
        exhausted = False
        reason = "page_limit"
        for page in range(options.max_pages):
            query = urlencode({"start": page * options.page_size, "limit": options.page_size,
                               "since": since, "until": end, "source": "all"})
            envelope = fetch(f"{path}?{query}", marker)
            if envelope.error_code is not None:
                reason = "page_failed"
                break
            try:
                assert envelope.payload is not None
                rows = parse_tasks(envelope.payload, node=node, envelope=envelope)
                if len(rows) > options.page_size or any(not since <= row.started_at <= end for row in rows):
                    raise ParseError("task page violates requested bounds")
            except ParseError:
                parsed(envelope, invalid=True)
                reason = "page_failed"
                break
            proof = parsed(envelope)
            for task in rows:
                oldest = task.started_at if oldest is None else min(oldest, task.started_at)
                if task.task_id in tasks and tasks[task.task_id].node != task.node:
                    conflicting_sources.update((task.node, tasks[task.task_id].node))
                tasks[task.task_id] = _merge_task(tasks[task.task_id], task) if task.task_id in tasks else task
            if len(rows) < options.page_size:
                exhausted = True
                break
        complete = False
        if exhausted:
            query = urlencode({"start": 0, "limit": 1, "until": since, "source": "archive"})
            envelope = fetch(f"{path}?{query}", marker)
            reason = "boundary_failed"
            if envelope.error_code is None:
                try:
                    assert envelope.payload is not None
                    boundary = parse_tasks(envelope.payload, node=node, envelope=envelope)
                    if len(boundary) > 1 or any(task.started_at > since or task.ended_at is None for task in boundary):
                        raise ParseError("invalid retained history boundary")
                except ParseError:
                    parsed(envelope, invalid=True)
                else:
                    proof = parsed(envelope)
                    complete = bool(boundary)
                    reason = "complete" if complete else "retention_unverified"
        if not complete and reason in ("retention_unverified", "page_limit") and proof is not None:
            error(proof, ErrorCode.INCOMPLETE, marker)
        coverage[node] = _HistoryCoverage(since, since if complete else oldest, complete, reason, proof)

    conflicted_nodes = {task.node for task in tasks.values() if task.conflict} | conflicting_sources
    uncertain_jobs: set[str] = set()
    zone = ZoneInfo(context.config.proxmox.timezone)
    for task in sorted(tasks.values(), key=lambda item: (item.started_at, item.task_id)):
        job_id, mapping, uncertain = _job_mapping(
            task, jobs, options.bindings, zone, context.config.proxmox.schedule_tolerance_minutes,
        )
        uncertain_jobs.update(uncertain & configured)
        if task.conflict:
            error(task.envelope, ErrorCode.INCOMPLETE, f"{task.node}/tasks")
        observations.append(_observation(task.envelope, task.task_id, "task_event", (
            ("task_id", task.task_id), ("node_id", task.node), ("task_kind", task.task_kind),
            ("guest_id", task.guest_id), ("started_at", _iso(task.started_at)), ("ended_at", _iso(task.ended_at)),
            ("result", task.result), ("exit_status", task.exit_status), ("job_id", job_id),
            ("job_mapping", mapping), ("conflicting_copies", task.conflict),
        )))
    for node, row in coverage.items():
        if node in conflicted_nodes:
            row = replace(row, complete=False, reason="conflicting_tasks")
        coverage[node] = row
        if row.complete:
            received.add(f"{node}/tasks")
        if row.proof is not None:
            can_advance = row.complete and all(task.result in ("success", "failure") for task in tasks.values() if task.node == node)
            observations.append(_observation(row.proof, f"{node}/tasks", "task_coverage", (
                ("node_id", node), ("requested_start", _iso(row.since)), ("requested_end", _iso(end)),
                ("coverage_start", _iso(row.available)), ("coverage_end", _iso(end) if row.complete else None),
                ("complete", row.complete), ("reason", row.reason), ("next_cursor", _iso(end) if can_advance else None),
            )))
    for job in jobs:
        if job.job_id not in configured:
            continue
        received.add(job.job_id)
        nodes = (job.node,) if job.node is not None else tuple(windows)
        rows = [coverage[node] for node in nodes if node in coverage]
        complete = bool(rows) and len(rows) == len(nodes) and all(row.complete for row in rows) and job.job_id not in uncertain_jobs
        if job.job_id in uncertain_jobs or len(rows) != len(nodes) or not rows:
            error(job.envelope, ErrorCode.INCOMPLETE, job.job_id)
        observations.append(_observation(job.envelope, job.job_id, "backup_job", (
            ("job_id", job.job_id), ("node_id", job.node), ("enabled", job.enabled), ("schedule", job.schedule),
            ("target_ids", json.dumps(job.target_ids)), ("selection", job.selection),
            ("coverage_start", _iso(max(row.since for row in rows)) if complete else None),
            ("coverage_end", _iso(end) if complete else None), ("coverage_complete", complete),
            ("mapping_known", job.job_id not in uncertain_jobs),
        )))
    return _HistoryBatch(tuple(sorted(expected)), tuple(sorted(received)), tuple(envelopes), tuple(observations), tuple(errors))


@dataclass(frozen=True)
class ProxmoxCollector:
    """Authentication is read once per call; history options contain no credentials."""

    history: TaskHistory | None = None
    backups: "BackupEnrichment | None" = None

    def collect(self, context: CollectionContext) -> CollectionResult:
        if self.backups is not None and self.history is None:
            raise ValueError("backup enrichment requires task history")
        started_at = context.clock.now()
        config = context.config.proxmox
        windows = self.history.windows(config.nodes, started_at) if self.history is not None else {}
        markers = {
            (node, endpoint): node if endpoint == "status" else f"{node}/{endpoint}"
            for node in config.nodes for endpoint in ENDPOINTS
        }
        configured_entities = set(config.expected_running_guests) | set(config.storage_pools)
        expected = set(markers.values()) | configured_entities
        if self.history is not None:
            expected.update({"source/proxmox/backup-jobs", *(f"{node}/tasks" for node in windows), *config.backup_jobs})
        envelopes: list[RawEnvelope] = []
        observations: list[Observation] = []
        errors: list[CollectionError] = []
        received: set[str] = set()
        inventory_records: dict[str, str] = {}

        def record_error(envelope: RawEnvelope, code: ErrorCode, *, entity: str | None = None) -> None:
            errors.append(CollectionError(
                source_id=SOURCE_ID, collector=COLLECTOR,
                entity_id=entity if entity is not None else envelope.entity_id,
                occurred_at=envelope.collected_at, code=code, raw_record_id=envelope.record_id,
                retryable=code in (ErrorCode.TIMEOUT, ErrorCode.CONNECTION),
            ))

        def finish() -> CollectionResult:
            usable = bool(received or observations or any(item.parse_status == ParseStatus.PARSED for item in envelopes))
            failed = bool(errors or expected - received or not usable)
            outcome = (CollectionOutcome.PARTIAL if usable and failed else
                       CollectionOutcome.SUCCESS if usable else CollectionOutcome.FAILED)
            return CollectionResult(
                run_id=context.run_id, source_id=SOURCE_ID, collector=COLLECTOR,
                started_at=started_at, completed_at=context.clock.now(),
                expected_entities=tuple(sorted(expected)), received_entities=tuple(sorted(received)),
                outcome=outcome, envelopes=tuple(envelopes), observations=tuple(observations),
                errors=tuple(errors), error_code=errors[0].code if errors else ErrorCode.INCOMPLETE if failed else None,
            )

        if not config.nodes and self.history is None:
            return finish()
        try:
            authorization = _authorization(context)
        except ConfigError:
            envelope = context.envelope(
                source_id=SOURCE_ID, collector=COLLECTOR, entity_id=None, sequence=0, payload=None,
                parse_status=ParseStatus.ERROR, error_code=ErrorCode.AUTHENTICATION,
            )
            envelopes.append(envelope)
            record_error(envelope, ErrorCode.AUTHENTICATION)
            return finish()

        base_url = config.base_url.rstrip("/")
        if not base_url.endswith("/api2/json"):
            base_url += "/api2/json"
        for sequence, ((node, endpoint), marker) in enumerate(markers.items()):
            envelope = _fetch(context, authorization, f"{base_url}/nodes/{quote(node, safe='')}/{endpoint}", marker, sequence)
            code = envelope.error_code
            if code is None:
                try:
                    assert envelope.payload is not None
                    parsed = _parse(endpoint, envelope.payload, node, envelope)
                except ParseError:
                    code = ErrorCode.INVALID_RESPONSE
                    envelope = replace(envelope, parse_status=ParseStatus.INVALID, error_code=code)
                else:
                    envelope = replace(envelope, parse_status=ParseStatus.PARSED)
                    observations.extend(parsed)
                    received.add(marker)
                    received.update(item.entity_id for item in parsed)
                    inventory_records[marker] = envelope.record_id
            envelopes.append(envelope)
            if code is not None:
                record_error(envelope, code)

        for entity in sorted(configured_entities - received):
            inventory = entity.rsplit("/", 1)[0]
            if inventory in inventory_records:
                envelope = next(item for item in envelopes if item.record_id == inventory_records[inventory])
                record_error(envelope, ErrorCode.INCOMPLETE, entity=entity)
        if self.history is not None:
            history = _collect_history(context, authorization, base_url, self.history, windows,
                                       int(started_at.timestamp()), len(envelopes))
            expected.update(history.expected)
            received.update(history.received)
            envelopes.extend(history.envelopes)
            observations.extend(history.observations)
            errors.extend(history.errors)
        if self.backups is not None:
            from labwatch.collectors.proxmox_backups import collect_backup_artifacts

            backups = collect_backup_artifacts(
                context, authorization, base_url, self.backups, tuple(observations), len(envelopes),
            )
            expected.update(backups.expected)
            received.update(backups.received)
            envelopes.extend(backups.envelopes)
            observations.extend(backups.observations)
            errors.extend(backups.errors)
        return finish()
