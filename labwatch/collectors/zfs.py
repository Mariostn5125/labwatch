"""Local ZFS telemetry through injected I/O; no shell, discovery or retries.

One command requests the configured pools, in configuration order:
    zpool list -Hp -o name,size,alloc,free,health <pools>
Timeout defaults to 10 seconds, with a caller override bounded to 300 seconds.

Missing configured pools yield INCOMPLETE. Malformed tab-separated rows,
noninteger/negative/out-of-range byte counts, inconsistent capacity and duplicate
or unexpected pools yield INVALID_RESPONSE. Valid rows survive other row errors.
DEGRADED/FAULTED and other recognized unhealthy states are valid observations.

Runner IOFailure codes (notably COMMAND_NOT_FOUND and TIMEOUT) are preserved.
Nonzero exits yield COMMAND_FAILED; valid stdout rows may still give a partial
result. Raw JSON preserves stdout, stderr, exit status and elapsed time through
standard envelope sanitization. Error records never contain exception text.

Disabled collection records a skipped envelope with no expected entities or
observations and does no I/O. Later orchestration must exclude disabled sources
from freshness evaluation. Enabled configuration without pools is INCOMPLETE,
not an unbounded 'list all pools' invocation.
"""

from dataclasses import dataclass, replace
import json
import re

from labwatch.collectors.base import CollectionContext, Command, IOFailure
from labwatch.models import (
    CollectionError, CollectionOutcome, CollectionResult, ErrorCode, Observation,
    ParseStatus, RawEnvelope,
)


SOURCE_ID = "source/zfs"
COLLECTOR = "zfs"
HEALTH_STATES = frozenset({"ONLINE", "DEGRADED", "FAULTED", "OFFLINE", "UNAVAIL", "REMOVED", "SUSPENDED"})


@dataclass(frozen=True)
class ZFSParseResult:
    observations: tuple[Observation, ...]
    errors: tuple[CollectionError, ...]


def _error(envelope: RawEnvelope, code: ErrorCode, entity_id: str | None) -> CollectionError:
    return CollectionError(
        source_id=SOURCE_ID, collector=COLLECTOR, entity_id=entity_id,
        occurred_at=envelope.collected_at, code=code, raw_record_id=envelope.record_id,
        retryable=code == ErrorCode.TIMEOUT,
    )


def _bytes(value: str) -> int:
    # zpool counters are unsigned 64-bit integers; never round human-readable units.
    if re.fullmatch(r"[0-9]{1,20}", value) is None or int(value) > 2**64 - 1:
        raise ValueError("invalid byte count")
    return int(value)


def parse_zpool_output(payload: bytes | str, *, pools: tuple[str, ...], envelope: RawEnvelope) -> ZFSParseResult:
    """Pure parser with independent pool validation and raw provenance.

    Invalid known pools are distinguished from absent pools. Any duplicate row
    invalidates that pool, including an otherwise valid earlier copy. Blank lines
    are ignored; headers, extra columns and unconfigured rows are not telemetry.
    """
    expected = set(pools)
    seen: set[str] = set()
    observations: dict[str, Observation] = {}
    errors: list[CollectionError] = []
    for raw_line in payload.splitlines():
        if not raw_line.strip():
            continue
        try:
            line = raw_line.decode("utf-8") if isinstance(raw_line, bytes) else raw_line
        except UnicodeError:
            errors.append(_error(envelope, ErrorCode.INVALID_RESPONSE, None))
            continue
        fields = line.split("\t")
        pool = fields[0]
        entity = f"zfs/{pool}" if pool in expected else None
        if pool not in expected:
            errors.append(_error(envelope, ErrorCode.INVALID_RESPONSE, None))
            continue
        duplicate = pool in seen
        seen.add(pool)
        try:
            if duplicate or len(fields) != 5 or fields[4] not in HEALTH_STATES:
                raise ValueError("invalid pool row")
            size, allocated, free = (_bytes(value) for value in fields[1:4])
            if size == 0 or allocated > size or free > size or allocated + free != size:
                raise ValueError("inconsistent pool capacity")
        except ValueError:
            observations.pop(pool, None)
            errors.append(_error(envelope, ErrorCode.INVALID_RESPONSE, entity))
            continue
        observations[pool] = Observation(
            raw_record_id=envelope.record_id, run_id=envelope.run_id, source_id=SOURCE_ID,
            collector=COLLECTOR, entity_id=f"zfs/{pool}", collected_at=envelope.collected_at,
            kind="pool_status", values=(
                ("pool_name", pool), ("canonical_pool_id", f"zfs/{pool}"),
                ("total_bytes", size), ("used_bytes", allocated), ("available_bytes", free),
                ("usage_percent", allocated / size * 100), ("health", fields[4]),
            ),
        )
    errors.extend(_error(envelope, ErrorCode.INCOMPLETE, f"zfs/{pool}") for pool in sorted(expected - seen))
    return ZFSParseResult(tuple(observations[pool] for pool in sorted(observations)), tuple(errors))


@dataclass(frozen=True)
class ZFSCollector:
    timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        if type(self.timeout_seconds) not in (int, float) or not 0 < self.timeout_seconds <= 300:
            raise ValueError("ZFS timeout must be positive and at most 300 seconds")

    def collect(self, context: CollectionContext) -> CollectionResult:
        started_at = context.clock.now()
        config = context.config.zfs
        expected = tuple(sorted(f"zfs/{pool}" for pool in config.pools)) if config.enabled else ()
        observations: tuple[Observation, ...] = ()
        errors: tuple[CollectionError, ...] = ()

        def capture(payload: str | None, status: ParseStatus, code: ErrorCode | None = None) -> RawEnvelope:
            return context.envelope(source_id=SOURCE_ID, collector=COLLECTOR, entity_id=None,
                                    sequence=0, payload=payload, parse_status=status, error_code=code)

        if not config.enabled:
            envelope = capture(json.dumps({"enabled": False, "skipped": True}), ParseStatus.PARSED)
        elif not config.pools:
            envelope = capture(json.dumps({"enabled": True, "pools": []}), ParseStatus.ERROR, ErrorCode.INCOMPLETE)
            errors = (_error(envelope, ErrorCode.INCOMPLETE, None),)
        else:
            command = Command(("zpool", "list", "-Hp", "-o", "name,size,alloc,free,health", *config.pools),
                              timeout_seconds=self.timeout_seconds)
            try:
                result = context.runner.run(command)
            except IOFailure as failure:
                envelope = capture(None, ParseStatus.ERROR, failure.code)
                errors = (_error(envelope, failure.code, None),)
            else:
                envelope = capture(json.dumps({
                    "stdout": result.stdout.decode("utf-8", errors="replace"),
                    "stderr": result.stderr.decode("utf-8", errors="replace"),
                    "returncode": result.returncode, "elapsed_ms": result.elapsed_ms,
                }), ParseStatus.RAW)
                # Parse only sanitized evidence, just as the HTTP collectors do.
                assert envelope.payload is not None
                parsed = parse_zpool_output(json.loads(envelope.payload)["stdout"], pools=config.pools, envelope=envelope)
                observations, errors = parsed.observations, parsed.errors
                if result.returncode != 0:
                    errors = (_error(envelope, ErrorCode.COMMAND_FAILED, None), *errors)
                    envelope = replace(envelope, parse_status=ParseStatus.ERROR, error_code=ErrorCode.COMMAND_FAILED)
                elif errors:
                    envelope = replace(envelope, parse_status=ParseStatus.INVALID, error_code=errors[0].code)
                else:
                    envelope = replace(envelope, parse_status=ParseStatus.PARSED)
        usable = bool(observations or envelope.parse_status == ParseStatus.PARSED)
        outcome = (CollectionOutcome.PARTIAL if errors and usable else CollectionOutcome.FAILED if errors
                   else CollectionOutcome.SUCCESS)
        return CollectionResult(
            run_id=context.run_id, source_id=SOURCE_ID, collector=COLLECTOR, started_at=started_at,
            completed_at=context.clock.now(), expected_entities=expected,
            received_entities=tuple(row.entity_id for row in observations), outcome=outcome,
            envelopes=(envelope,), observations=observations, errors=errors,
            error_code=errors[0].code if errors else None,
        )
