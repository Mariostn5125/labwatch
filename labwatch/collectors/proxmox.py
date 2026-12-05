"""Read-only Proxmox VE inventory collection through injected HTTP I/O.

One GET per node, in order, at the Proxmox API endpoints:
  /api2/json/nodes/{node}/status
  /api2/json/nodes/{node}/qemu
  /api2/json/nodes/{node}/lxc
  /api2/json/nodes/{node}/storage
The configured base URL may be a server/prefix or end in /api2/json. Provision
the token with read-only privileges externally; this collector performs no writes
or privilege-management requests. No retries, per-guest requests or task queries.

401/403 and unavailable/invalid token files yield AUTHENTICATION; other non-200
statuses yield HTTP_STATUS. Malformed JSON, missing required fields, invalid types
and impossible values yield INVALID_RESPONSE. Injected IOFailure codes propagate
as structured errors. A malformed inventory item invalidates that endpoint; valid
endpoints/nodes are retained. Missing configured guests/pools in an otherwise valid
inventory yield INCOMPLETE, never an invented stopped/empty observation.

Coverage includes node/status and node/{qemu,lxc,storage} inventory markers plus
configured guest/pool IDs. Backup-job coverage belongs to milestone 5. Observations
use node_status, guest_status and pool_status kinds with bytes and CPU percentages.
Stopped guests may omit runtime metrics (stored as None); active storage must have
positive capacity. Pool health describes availability, not underlying ZFS health.
Endpoints do not supply a sample timestamp, so observed_at remains None.
"""

from dataclasses import dataclass, replace
import json
import math
import re
from typing import Literal
from urllib.parse import quote

from labwatch.config import ConfigError
from labwatch.collectors.base import CollectionContext, HTTPRequest, IOFailure
from labwatch.models import (
    CollectionError, CollectionOutcome, CollectionResult, ErrorCode, Observation,
    ParseStatus, RawEnvelope, Scalar,
)


SOURCE_ID = "source/proxmox"
COLLECTOR = "proxmox"
ENDPOINTS = ("status", "qemu", "lxc", "storage")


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
        document = _object(json.loads(payload, parse_constant=_reject_constant, object_pairs_hook=_unique_object))
    except (UnicodeError, json.JSONDecodeError, RecursionError):
        raise ParseError("malformed JSON response") from None
    return _required(document, "data")


def _required(row: dict[str, object], key: str) -> object:
    if key not in row:
        raise ParseError(f"missing required field: {key}")
    return row[key]


def _integer(value: object, *, positive: bool = False) -> int:
    if type(value) is not int or value < (1 if positive else 0):
        raise ParseError("expected a nonnegative integer or positive capacity/ID")
    return value


def _ratio(value: object) -> float:
    if type(value) not in (int, float) or not 0 <= value <= 1 or not math.isfinite(value):
        raise ParseError("CPU or storage fraction must be finite and between zero and one")
    return float(value) * 100


def _text(value: object) -> str:
    if not isinstance(value, str) or not value.strip() or any(ord(char) < 32 or ord(char) == 127 for char in value):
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
            _usage(available, total)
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


@dataclass(frozen=True)
class ProxmoxCollector:
    """Stateless collector: authentication is read lazily once per collect call."""

    def collect(self, context: CollectionContext) -> CollectionResult:
        started_at = context.clock.now()
        config = context.config.proxmox
        markers = {
            (node, endpoint): node if endpoint == "status" else f"{node}/{endpoint}"
            for node in config.nodes for endpoint in ENDPOINTS
        }
        configured_entities = set(config.expected_running_guests) | set(config.storage_pools)
        expected = set(markers.values()) | configured_entities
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
            usable = bool(received)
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

        if not config.nodes:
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
            request = HTTPRequest(
                "GET", f"{base_url}/nodes/{quote(node, safe='')}/{endpoint}",
                headers=(("Accept", "application/json"), ("Authorization", authorization)),
                timeout_seconds=context.config.runtime.http_timeout_seconds,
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
            except IOFailure as error:
                code = error.code
            if code is not None and status != ParseStatus.INVALID:
                status = ParseStatus.ERROR
            envelope = context.envelope(
                source_id=SOURCE_ID, collector=COLLECTOR, entity_id=marker, sequence=sequence,
                payload=payload, parse_status=status, error_code=code, request=request,
            )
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
        return finish()
