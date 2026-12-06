"""Immutable collector records, independent of transport, persistence and alerts."""

from dataclasses import InitVar, dataclass
from datetime import datetime, timedelta
from enum import StrEnum
import json
import re


class ParseStatus(StrEnum):
    RAW = "raw"
    PARSED = "parsed"
    INVALID = "invalid"
    ERROR = "error"


class ErrorCode(StrEnum):
    TIMEOUT = "timeout"
    CONNECTION = "connection_error"
    CONNECTION_REFUSED = "connection_refused"
    DNS = "dns_error"
    TLS = "tls_error"
    AUTHENTICATION = "authentication_failed"
    HTTP_STATUS = "http_status"
    RESPONSE_TOO_LARGE = "response_too_large"
    COMMAND_FAILED = "command_failed"
    COMMAND_NOT_FOUND = "command_not_found"
    INVALID_RESPONSE = "invalid_response"
    INCOMPLETE = "incomplete"
    INTERRUPTED = "interrupted"


class CollectionOutcome(StrEnum):
    SUCCESS = "success"
    PARTIAL = "partial"
    FAILED = "failed"


type Scalar = str | int | float | bool | None


def require_utc(value: datetime) -> None:
    """Reject naive or non-UTC metadata; observed times may legitimately be old."""
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError("collector timestamps must be timezone-aware UTC")


def sensitive_name(name: str) -> bool:
    """Recognize credential fields/headers case-insensitively across separators."""
    normalized = re.sub(r"[^a-z0-9]", "", name.lower())
    return normalized in {"authorization", "proxyauthorization", "cookie", "setcookie", "credentials"} or normalized.endswith(
        ("token", "password", "secret", "apikey")
    )


def _safe_payload(payload: str | None, secrets: tuple[str, ...]) -> str | None:
    """Remove credential fields and redact explicitly known opaque secret values.

    Non-sensitive bodies retain their original text. JSON credential fields are
    dropped recursively. Credential-looking non-JSON text is withheld entirely
    (including malformed JSON and command/error output). Unknown opaque values
    cannot be identified by their spelling: pass them as secrets at capture time.
    """
    if payload is None:
        return None
    changed = False
    # Credential-name boundaries exclude suffixes inside public token identities
    # such as user@realm!other-token: in a UPID.
    sensitive_text = re.compile(
        r"(?i)(?<![\w@!.-])((?:proxy[-_ ]?)?authorization|cookie|credentials|token|password|secret|api[-_]?key)\s*[\"']?\s*[:=]"
    )
    known = {value for value in secrets if value}
    escaped = {json.dumps(value)[1:-1] for value in known}
    variants = sorted(known | escaped, key=len, reverse=True)

    def redact(value: str) -> str:
        for secret in variants:
            value = value.replace(secret, "[redacted]")
        return value

    def clean(value: object) -> object:
        nonlocal changed
        if isinstance(value, dict):
            result: dict[str, object] = {}
            for key, item in value.items():
                if sensitive_name(key):
                    changed = True
                else:
                    safe_key = redact(key)
                    changed = changed or safe_key != key
                    result[safe_key] = clean(item)
            return result
        if isinstance(value, list):
            return [clean(item) for item in value]
        if isinstance(value, str) and not isinstance(value, JSONNumber):
            safe = "[sensitive payload withheld]" if sensitive_text.search(value) else redact(value)
            changed = changed or safe != value
            return safe
        return value

    class JSONNumber(str):
        """Keep number spellings when a credential forces serialization."""

    def encode(value: object) -> str:
        if isinstance(value, JSONNumber):
            return str(value)
        if isinstance(value, dict):
            return "{" + ", ".join(f"{json.dumps(key)}: {encode(value[key])}" for key in sorted(value)) + "}"
        if isinstance(value, list):
            return "[" + ", ".join(map(encode, value)) + "]"
        return json.dumps(value)

    duplicate = False

    def object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        nonlocal duplicate
        result = dict(pairs)
        if len(result) != len(pairs):
            duplicate = True
            for key, value in pairs:
                clean({key: value})
        return result

    try:
        cleaned = clean(json.loads(payload, object_pairs_hook=object_pairs, parse_float=JSONNumber,
                                   parse_int=JSONNumber, parse_constant=JSONNumber))
        if duplicate and changed:
            # Reserializing a duplicate would silently select a different reading.
            return "[ambiguous payload withheld]"
        if changed:
            payload = encode(cleaned)
    except (ValueError, RecursionError):
        # Fail closed for header-like secrets even when the response cannot parse.
        if sensitive_text.search(payload):
            payload = "[sensitive payload withheld]"
    return redact(payload)


@dataclass(frozen=True, kw_only=True)
class RawEnvelope:
    """Persistable telemetry only; no request, URL, headers or exception text.

    `secrets` is constructor-only and is never retained or serialized. Callers
    must supply secrets used by their transport; CollectionContext does so for
    sensitive HTTP headers. Invalid payloads remain evidence unless withholding
    them is necessary to avoid disclosing credentials.
    """

    record_id: str
    run_id: str
    source_id: str
    collector: str
    entity_id: str | None
    collected_at: datetime
    payload: str | None
    observed_at: datetime | None = None
    schema_version: int = 1
    parse_status: ParseStatus = ParseStatus.RAW
    error_code: ErrorCode | None = None
    secrets: InitVar[tuple[str, ...]] = ()

    def __post_init__(self, secrets: tuple[str, ...]) -> None:
        require_utc(self.collected_at)
        if self.observed_at is not None:
            require_utc(self.observed_at)
        if type(self.schema_version) is not int or self.schema_version <= 0:
            raise ValueError("schema_version must be a positive integer")
        if not isinstance(self.parse_status, ParseStatus):
            raise ValueError("invalid parse status")
        if self.error_code is not None and not isinstance(self.error_code, ErrorCode):
            raise ValueError("invalid error code")
        failed = self.parse_status in (ParseStatus.INVALID, ParseStatus.ERROR)
        if failed != (self.error_code is not None):
            raise ValueError("failed envelopes require an error code; other envelopes must not have one")
        if self.payload is not None and not isinstance(self.payload, str):
            raise TypeError("raw payload must be text or None")
        object.__setattr__(self, "payload", _safe_payload(self.payload, secrets))


@dataclass(frozen=True, kw_only=True)
class Observation:
    """Normalized scalar fields with raw provenance; domain schemas come later.

    Names and scalar values are immutable pairs, not a mutable dictionary. This
    contract does not implement the later data-quality rules (for example ranges).
    Parsers must select telemetry fields rather than copy response credentials.
    """

    raw_record_id: str
    run_id: str
    source_id: str
    collector: str
    entity_id: str
    collected_at: datetime
    kind: str
    values: tuple[tuple[str, Scalar], ...]
    observed_at: datetime | None = None

    def __post_init__(self) -> None:
        require_utc(self.collected_at)
        if self.observed_at is not None:
            require_utc(self.observed_at)
        values = tuple((name, value) for name, value in self.values)
        if len({name for name, _ in values}) != len(values):
            raise ValueError("duplicate observation fields")
        if any(not isinstance(name, str) or type(value) not in (str, int, float, bool, type(None))
               for name, value in values):
            raise TypeError("observation fields must have string names and scalar values")
        if any(sensitive_name(name) for name, _ in values):
            raise ValueError("credential fields cannot be observations")
        object.__setattr__(self, "values", values)


@dataclass(frozen=True, kw_only=True)
class CollectionError:
    """Safe structured failure; deliberately excludes arbitrary exception text."""

    source_id: str
    collector: str
    entity_id: str | None
    occurred_at: datetime
    code: ErrorCode
    raw_record_id: str | None = None
    retryable: bool = False

    def __post_init__(self) -> None:
        require_utc(self.occurred_at)
        if not isinstance(self.code, ErrorCode):
            raise ValueError("invalid collection error code")


@dataclass(frozen=True, kw_only=True)
class CollectionResult:
    """One completed source run, including usable data and all failure evidence.

    received_entities lists successfully observed entities, even if their domain
    state is unhealthy. Discovery can add entities beyond the expected set. An
    empty inventory can succeed with a parsed envelope and no expected entities.
    No partial or failed run may masquerade as success. Failure counters and
    timeout handling for unfinished runs are later orchestration work.
    """

    run_id: str
    source_id: str
    collector: str
    started_at: datetime
    completed_at: datetime
    expected_entities: tuple[str, ...]
    received_entities: tuple[str, ...]
    outcome: CollectionOutcome
    envelopes: tuple[RawEnvelope, ...] = ()
    observations: tuple[Observation, ...] = ()
    errors: tuple[CollectionError, ...] = ()
    error_code: ErrorCode | None = None

    def __post_init__(self) -> None:
        require_utc(self.started_at)
        require_utc(self.completed_at)
        if self.completed_at < self.started_at:
            raise ValueError("collection completion precedes start")
        if not isinstance(self.outcome, CollectionOutcome):
            raise ValueError("invalid collection outcome")
        if self.error_code is not None and not isinstance(self.error_code, ErrorCode):
            raise ValueError("invalid collection result error code")
        for field in ("expected_entities", "received_entities", "envelopes", "observations", "errors"):
            object.__setattr__(self, field, tuple(getattr(self, field)))
        for entities in (self.expected_entities, self.received_entities):
            if len(set(entities)) != len(entities):
                raise ValueError("duplicate collection entities")
        records = {envelope.record_id for envelope in self.envelopes}
        if len(records) != len(self.envelopes):
            raise ValueError("duplicate raw record IDs")
        for item in (*self.envelopes, *self.observations, *self.errors):
            if item.source_id != self.source_id or item.collector != self.collector:
                raise ValueError("collection result contains another source or collector")
        for item in (*self.envelopes, *self.observations):
            if item.run_id != self.run_id:
                raise ValueError("collection result contains another run")
        for item in (*self.observations, *self.errors):
            if item.raw_record_id is not None and item.raw_record_id not in records:
                raise ValueError("collection result contains a missing raw reference")
        failed = bool(
            self.errors or self.error_code or set(self.expected_entities) - set(self.received_entities)
            or any(envelope.error_code is not None for envelope in self.envelopes)
        )
        usable = bool(self.received_entities or self.observations or any(
            envelope.parse_status == ParseStatus.PARSED for envelope in self.envelopes
        ))
        expected_outcome = (
            CollectionOutcome.PARTIAL if failed and usable else
            CollectionOutcome.FAILED if failed or not usable else CollectionOutcome.SUCCESS
        )
        if self.outcome != expected_outcome:
            raise ValueError("collection outcome disagrees with coverage and evidence")
