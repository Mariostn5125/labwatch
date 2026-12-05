"""Optional per-guest enrichment of Proxmox task history; no aggregation or storage.

Read bounded /nodes/{node}/tasks/{upid}/log pages and one
/nodes/{node}/storage/{storage}/content?content=backup per configured pool on
nodes with backup tasks. Only explicit archive identities join logs to metadata;
guest IDs or timestamps alone never prove which task created an archive.

Supported log evidence is the vzdump guest section, preflight status, archive
creation/size, and completion/failure lines. Unknown log variants remain unknown.
Log timestamps MUST carry an offset: timezone-less server-local times are not
silently interpreted as UTC. Storage size is archive bytes for vma/tar formats,
logical bytes for pbs-vm/pbs-ct. Transfer counters never substitute for either.
Raw captures are sanitized by the shared fetch path before any parser sees them.

The backup_artifact observation feeds DESIGN.md's backup_artifacts table. Size,
state and their reasons/provenance are independent. volume_category explicitly
separates successful, partial (failed/pending) and unknown measurements. Consumers
must filter this category and size_basis before summing backup_size_bytes.
"""

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from fractions import Fraction
import re
from urllib.parse import quote

from labwatch.collectors.base import CollectionContext
from labwatch.collectors.proxmox import (
    COLLECTOR, SOURCE_ID, ParseError, _HistoryBatch, _fetch, _integer,
    _inventory, _object, _observation, _required, _text,
)
from labwatch.models import CollectionError, ErrorCode, Observation, ParseStatus, RawEnvelope


@dataclass(frozen=True)
class BackupEnrichment:
    """Historical guest samples supplied by the caller; no implicit disk lookup."""

    guest_history: tuple[Observation, ...] = field(default=(), repr=False)
    log_page_size: int = 100
    max_log_pages: int = 100

    def __post_init__(self) -> None:
        object.__setattr__(self, "guest_history", tuple(self.guest_history))
        for value, maximum in ((self.log_page_size, 500), (self.max_log_pages, 1000)):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError("invalid backup log bounds")


@dataclass(frozen=True)
class LogLine:
    number: int
    text: str
    envelope: RawEnvelope


@dataclass(frozen=True)
class BackupMetadata:
    node: str
    guest_id: int
    guest_kind: str | None
    volume_id: str
    archive: str
    size: int | None
    basis: str
    envelope: RawEnvelope


@dataclass(frozen=True)
class GuestBackup:
    guest_id: int
    guest_kind: str
    envelope: RawEnvelope
    started_at: datetime | None = None
    ended_at: datetime | None = None
    archive: str | None = None
    size: int | None = None
    size_reason: str | None = "unavailable"
    size_unit: str | None = None
    size_record_id: str | None = None
    state: str | None = None
    state_reason: str | None = "no_preflight_state"
    state_record_id: str | None = None
    mode: str | None = None
    result: str = "pending"
    ambiguous: bool = False


def _timestamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        result = datetime.fromisoformat(value)
        if result.tzinfo is None or result.utcoffset() is None:
            return None
        return result.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def parse_log_page(payload: bytes | str, envelope: RawEnvelope) -> tuple[LogLine, ...]:
    """Validate API framing separately from the conservative text interpretation."""
    return tuple(LogLine(_integer(_required(row, "n"), positive=True),
                         _text(_required(row, "t")), envelope)
                 for item in _inventory(payload) for row in (_object(item),))


def parse_backup_metadata(payload: bytes | str, node: str, envelope: RawEnvelope) -> tuple[BackupMetadata, ...]:
    records = []
    for item in _inventory(payload):
        row = _object(item)
        if _required(row, "content") != "backup":
            raise ParseError("unexpected storage content")
        volid = _text(_required(row, "volid"))
        if ":" not in volid or not all(volid.split(":", 1)):
            raise ParseError("invalid backup volume identity")
        archive = volid.split(":", 1)[1]
        if archive.startswith("backup/"):
            archive = archive.removeprefix("backup/")
        format_name = _text(_required(row, "format"))
        basis = ("archive" if format_name in ("vma", "vma.gz", "vma.lzo", "vma.zst", "tar", "tar.gz", "tar.lzo", "tar.zst")
                 else "logical" if format_name in ("pbs-vm", "pbs-ct") else "unknown")
        guest_kind = ("qemu" if format_name.startswith("vma") or format_name == "pbs-vm" else
                      "lxc" if format_name.startswith("tar") or format_name == "pbs-ct" else None)
        size = _integer(row["size"]) if "size" in row and row["size"] is not None else None
        records.append(BackupMetadata(node, _integer(_required(row, "vmid"), positive=True),
                                      guest_kind, volid, archive, size, basis, envelope))
    return tuple(records)


def _size(text: str) -> tuple[int | None, str | None, str | None]:
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s+(B|bytes|KiB|MiB|GiB|TiB)", text)
    if match is None:
        return None, "unsupported_size_unit", None
    unit = match[2]
    try:
        value = Fraction(match[1]) * {"B": 1, "bytes": 1, "KiB": 1024, "MiB": 1024**2,
                                    "GiB": 1024**3, "TiB": 1024**4}[unit]
        if value.denominator != 1:
            return None, "non_integer_bytes", unit
        return int(value), None, unit
    except (ValueError, OverflowError):
        return None, "invalid_size", unit


def parse_guest_backups(lines: tuple[LogLine, ...]) -> tuple[GuestBackup, ...]:
    """Parent summaries, disk capacity and transferred counters are never sizes.

    Only the preflight status before backup mode/actions is historical state.
    Repeated guest sections are ambiguous, rather than a second counted artifact.
    """
    records: list[GuestBackup] = []
    current: GuestBackup | None = None
    preflight = False
    for line in lines:
        text = re.sub(r"^(?:INFO|ERROR|WARN):\s*", "", line.text)
        start = re.fullmatch(r"Starting Backup of (?:VM|CT) (\d+) \((qemu|lxc)\)", text)
        if start:
            if current is not None:
                records.append(current)
            try:
                guest_id = _integer(int(start[1]), positive=True)
            except ValueError:
                raise ParseError("invalid backup guest ID") from None
            current = GuestBackup(guest_id, start[2], line.envelope)
            preflight = True
            continue
        if current is None:
            if records and text.startswith("Backup finished at "):
                records[-1] = replace(records[-1], ended_at=_timestamp(text.removeprefix("Backup finished at ")))
            continue
        if text.startswith("Backup started at "):
            at = _timestamp(text.removeprefix("Backup started at "))
            current = replace(current, started_at=at, ambiguous=current.ambiguous or current.started_at is not None)
        elif text.startswith("status = "):
            state = text.removeprefix("status = ")
            if preflight:
                ambiguous = current.state_reason == "ambiguous_state" or (current.state is not None and current.state != state)
                valid = state in ("running", "stopped", "paused") and not ambiguous
                current = replace(current, state=state if valid else None,
                                  state_reason=None if valid else "ambiguous_state",
                                  state_record_id=line.envelope.record_id if valid else None)
            elif current.state is None and current.state_reason != "ambiguous_state":
                current = replace(current, state_reason="backup_transition")
        elif text.startswith("backup mode: "):
            current = replace(current, mode=text.removeprefix("backup mode: "))
            preflight = False
        elif text.startswith(("stopping ", "suspending ", "starting ", "resuming ")):
            preflight = False
        elif text.startswith(("creating vzdump archive '", "creating Proxmox Backup Server archive '")):
            preflight = False
            archive_match = re.fullmatch(r"creating (?:vzdump|Proxmox Backup Server) archive '([^']+)'", text)
            if archive_match:
                archive = archive_match[1]
                if text.startswith("creating vzdump"):
                    archive = archive.rsplit("/", 1)[-1]
                current = replace(current, archive=archive,
                                  ambiguous=current.ambiguous or current.archive not in (None, archive))
        elif text.startswith("archive file size: "):
            size, reason, unit = _size(text.removeprefix("archive file size: "))
            if current.size is not None and current.size != size:
                reason, size = "conflicting_sizes", None
            if current.size_reason == "conflicting_sizes":
                reason, size = "conflicting_sizes", None
            current = replace(current, size=size, size_reason=reason, size_unit=unit,
                              size_record_id=line.envelope.record_id if size is not None else None)
        elif text.startswith("transferred ") and current.size_reason == "unavailable":
            current = replace(current, size_reason="transfer_only")
        elif text.startswith("Backup finished at "):
            current = replace(current, ended_at=_timestamp(text.removeprefix("Backup finished at ")))
        elif re.match(r"(?:Finished Backup of|Backup of) (?:VM|CT) \d+", text):
            finish = re.match(r"(Finished Backup of|Backup of) (?:VM|CT) (\d+)", text)
            assert finish is not None
            if finish[2] != str(current.guest_id):
                current = replace(current, ambiguous=True)
            result = "success" if finish[1] == "Finished Backup of" else "failure" if "failed" in text else "unknown"
            records.append(replace(current, result=result))
            current = None  # Any following parent totals have no guest attribution.
    if current is not None:
        records.append(current)
    unique: dict[tuple[str, int], GuestBackup] = {}
    for record in records:
        key = (record.guest_kind, record.guest_id)
        unique[key] = replace(record, ambiguous=True) if key in unique else record
    return tuple(unique.values())


def _state(
    guest: GuestBackup, task: Observation, history: tuple[Observation, ...], max_age: int,
) -> tuple[str, str | None, datetime | None, str | None]:
    start = guest.started_at
    parent = dict(task.values)
    parent_start, parent_end = _timestamp(parent.get("started_at")), _timestamp(parent.get("ended_at"))
    if guest.ambiguous:
        return "unknown", "ambiguous_guest_section", None, None
    if start is None:
        return "unknown", "unknown_backup_start", None, None
    if parent_start is None or start < parent_start or start > min(parent_end or task.collected_at, task.collected_at):
        return "unknown", "invalid_backup_start", None, None
    if guest.state_reason == "ambiguous_state":
        return "unknown", "ambiguous_state", None, None
    if guest.state is not None:
        return guest.state, None, start, guest.state_record_id
    candidates: list[tuple[datetime, str, str]] = []
    reasons: set[str] = set()
    for sample in history:
        values = dict(sample.values)
        if (sample.kind != "guest_status" or sample.source_id != task.source_id or
                values.get("node_id") != parent["node_id"] or values.get("guest_id") != guest.guest_id or
                values.get("guest_kind") != guest.guest_kind):
            continue
        at = sample.observed_at or sample.collected_at
        if at > sample.collected_at:
            reasons.add("future_state")
        elif at > start or sample.collected_at > start:
            reasons.add("later_state")
        elif (start - at).total_seconds() > max_age:
            reasons.add("stale_state")
        else:
            state = values.get("state")
            candidates.append((at, state if state in ("running", "stopped", "paused") else "unknown", sample.raw_record_id))
    if candidates:
        latest = max(at for at, _, _ in candidates)
        rows = [row for row in candidates if row[0] == latest]
        states = {row[1] for row in rows}
        if len(states) != 1 or "unknown" in states:
            return "unknown", "ambiguous_state", None, None
        state = rows[0][1]
        if guest.mode == "stop" and state == "stopped" and latest == start:
            return "unknown", "backup_transition", None, None
        return state, None, latest, min(row[2] for row in rows)
    reason = next((item for item in ("future_state", "later_state", "stale_state") if item in reasons), guest.state_reason)
    return "unknown", reason or "no_historical_state", None, None


def enrich_artifacts(
    task: Observation, guests: tuple[GuestBackup, ...], metadata: tuple[BackupMetadata, ...],
    history: tuple[Observation, ...], max_age: int, *, logs_complete: bool,
) -> tuple[Observation, ...]:
    """Pure attribution. Unknown/partial evidence never becomes successful volume."""
    parent = dict(task.values)
    records = []
    for guest in guests:
        if not logs_complete:
            guest = replace(guest, state=None, state_record_id=None, state_reason="incomplete_log")
        size, basis, reason, unit = guest.size, "archive" if guest.size is not None else "unknown", guest.size_reason, guest.size_unit
        evidence = guest.size_record_id
        matches = [row for row in metadata if row.node == parent["node_id"] and row.guest_id == guest.guest_id
                   and row.guest_kind in (None, guest.guest_kind) and row.archive == guest.archive]
        if matches:
            choices = {(row.volume_id, row.size, row.basis) for row in matches}
            if len(choices) != 1:
                size, basis, reason = None, "unknown", "ambiguous_metadata"
            else:
                match = matches[0]
                if match.size is not None and match.basis != "unknown":
                    size, basis, reason, unit, evidence = match.size, match.basis, None, "bytes", match.envelope.record_id
                elif size is None:
                    reason = "unknown_size_basis" if match.basis == "unknown" else "unavailable"
        if guest.ambiguous:
            size, basis, reason = None, "unknown", "ambiguous_guest_section"
        state, state_reason, state_at, state_record = _state(guest, task, history, max_age)
        result = str(parent["result"])
        if result == "success":
            result = guest.result if logs_complete and not guest.ambiguous else "unknown"
        category = "successful" if result == "success" else "partial" if result in ("failure", "pending") else "unknown"
        artifact = guest.archive if guest.archive is not None and not guest.ambiguous else f"unknown/{guest.guest_kind}/{guest.guest_id}"
        records.append(_observation(guest.envelope, f"{task.entity_id}/{guest.guest_kind}/{guest.guest_id}/{artifact}", "backup_artifact", (
            ("task_id", task.entity_id), ("job_id", parent.get("job_id")), ("node_id", parent["node_id"]),
            ("guest_id", guest.guest_id), ("guest_kind", guest.guest_kind), ("artifact_id", artifact),
            ("started_at", guest.started_at.isoformat() if guest.started_at else None),
            ("ended_at", guest.ended_at.isoformat() if guest.ended_at else None),
            ("task_started_at", parent["started_at"]), ("task_ended_at", parent["ended_at"]),
            ("result", result), ("volume_category", category), ("backup_size_bytes", size),
            ("size_basis", basis), ("size_reason", reason), ("size_source_unit", unit),
            ("size_evidence_record_id", evidence if size is not None else None),
            ("guest_state_at_backup", state), ("state_reason", state_reason),
            ("state_observed_at", state_at.isoformat() if state_at else None),
            ("state_evidence_record_id", state_record), ("task_evidence_record_id", task.raw_record_id),
            ("backup_mode", guest.mode), ("logs_complete", logs_complete),
        )))
    return tuple(records)


def collect_backup_artifacts(
    context: CollectionContext, authorization: str, base_url: str, options: BackupEnrichment,
    observations: tuple[Observation, ...], sequence_start: int,
) -> _HistoryBatch:
    """Injected I/O only; every request joins the parent per-source outcome."""
    tasks = [row for row in observations if row.kind == "task_event" and dict(row.values)["task_kind"] == "vzdump"]
    envelopes: list[RawEnvelope] = []
    errors: list[CollectionError] = []
    expected: set[str] = set()
    received: set[str] = set()
    metadata: list[BackupMetadata] = []
    records: list[Observation] = []

    def error(envelope: RawEnvelope, code: ErrorCode) -> None:
        errors.append(CollectionError(source_id=SOURCE_ID, collector=COLLECTOR, entity_id=envelope.entity_id,
                                      occurred_at=envelope.collected_at, code=code, raw_record_id=envelope.record_id,
                                      retryable=code in (ErrorCode.TIMEOUT, ErrorCode.CONNECTION)))

    def fetch(path: str, marker: str) -> RawEnvelope:
        expected.add(marker)
        envelope = _fetch(context, authorization, f"{base_url}/{path}", marker, sequence_start + len(envelopes))
        envelopes.append(envelope)
        if envelope.error_code is not None:
            error(envelope, envelope.error_code)
        return envelope

    def parsed(envelope: RawEnvelope, code: ErrorCode | None = None) -> None:
        envelopes[-1] = replace(envelope, parse_status=ParseStatus.INVALID if code else ParseStatus.PARSED, error_code=code)
        if code:
            error(envelope, code)

    nodes = {dict(task.values)["node_id"] for task in tasks}
    for pool in context.config.proxmox.storage_pools:
        node, _, storage = pool.split("/")
        if node not in nodes:
            continue
        marker = f"{pool}/backup-content"
        envelope = fetch(f"nodes/{quote(node, safe='')}/storage/{quote(storage, safe='')}/content?content=backup", marker)
        if envelope.error_code is None:
            try:
                rows = parse_backup_metadata(envelope.payload or "", node, envelope)
            except ParseError:
                parsed(envelope, ErrorCode.INVALID_RESPONSE)
            else:
                parsed(envelope)
                metadata.extend(rows)
                received.add(marker)
    for task in tasks:
        node = str(dict(task.values)["node_id"])
        marker = f"{task.entity_id}/backup-log"
        lines: dict[int, LogLine] = {}
        complete = False
        for page in range(options.max_log_pages):
            envelope = fetch(f"nodes/{quote(node, safe='')}/tasks/{quote(task.entity_id, safe='')}/log"
                             f"?start={page * options.log_page_size}&limit={options.log_page_size}", marker)
            if envelope.error_code is not None:
                break
            try:
                rows = parse_log_page(envelope.payload or "", envelope)
                if len(rows) > options.log_page_size:
                    raise ParseError("oversized log page")
                seen = {number: line.text for number, line in lines.items()}
                for row in rows:
                    if row.number in seen and seen[row.number] != row.text:
                        raise ParseError("conflicting log lines")
                    seen[row.number] = row.text
            except ParseError:
                parsed(envelope, ErrorCode.INVALID_RESPONSE)
                break
            parsed(envelope)
            for row in rows:
                lines.setdefault(row.number, row)
            if len(rows) < options.log_page_size:
                complete = not lines or (min(lines) == 1 and max(lines) == len(lines))
                break
        if complete and lines:
            received.add(marker)
        elif envelope.error_code is None and not any(err.raw_record_id == envelope.record_id for err in errors):
            error(envelope, ErrorCode.INCOMPLETE)
        try:
            guests = parse_guest_backups(tuple(lines[number] for number in sorted(lines)))
        except ParseError:
            received.discard(marker)
            error(envelope, ErrorCode.INVALID_RESPONSE)
            continue
        if complete and lines and not guests:
            received.discard(marker)
            error(envelope, ErrorCode.INCOMPLETE)
        records.extend(enrich_artifacts(task, guests, tuple(metadata), options.guest_history + observations,
                                        context.config.quality.max_age_seconds, logs_complete=complete))
    return _HistoryBatch(tuple(sorted(expected)), tuple(sorted(received)), tuple(envelopes), tuple(records), tuple(errors))
