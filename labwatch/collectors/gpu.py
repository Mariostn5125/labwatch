"""Local NVIDIA GPU samples collected through one injected command.

An explicit no-device message is a successful empty inventory. Disabled
collection succeeds with a skipped envelope. Empty stdout on a successful
command is INCOMPLETE. Missing tooling and timeouts preserve the runner's error
codes. Other nonzero exits yield COMMAND_FAILED and retain usable rows.
"""

from collections.abc import Callable
import csv
from dataclasses import dataclass, replace
from decimal import Decimal
import json
import math
import re

from labwatch.collectors.base import CollectionContext, Command, IOFailure
from labwatch.models import (
    CollectionError, CollectionOutcome, CollectionResult, ErrorCode, Observation,
    ParseStatus, RawEnvelope, Scalar,
)


SOURCE_ID = "source/gpu"
COLLECTOR = "gpu"
_ARGV = (
    "nvidia-smi",
    "--query-gpu=index,uuid,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw",
    "--format=csv,noheader,nounits",
)
_UUID = re.compile(r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
_UNAVAILABLE = {"[N/A]": "not_available", "[Not Supported]": "not_supported"}


@dataclass(frozen=True)
class GPUParseResult:
    observations: tuple[Observation, ...] = ()
    errors: tuple[CollectionError, ...] = ()
    no_devices: bool = False


def _error(envelope: RawEnvelope, code: ErrorCode, entity_id: str | None = None) -> CollectionError:
    return CollectionError(
        source_id=SOURCE_ID, collector=COLLECTOR, entity_id=entity_id,
        occurred_at=envelope.collected_at, code=code, raw_record_id=envelope.record_id,
        retryable=code == ErrorCode.TIMEOUT,
    )


def _no_devices(text: str) -> bool:
    return text.strip().removesuffix(".") == "No devices were found"


def _unsigned(text: str) -> int:
    if re.fullmatch(r"[0-9]{1,20}", text) is None or int(text) >= 2**64:
        raise ValueError("expected an unsigned 64-bit integer")
    return int(text)


def _memory_bytes(text: str) -> int:
    value = _unsigned(text) * 2**20
    if value >= 2**64:
        raise ValueError("GPU memory bytes are out of range")
    return value


def _decimal(text: str) -> float:
    if re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text) is None:
        raise ValueError("expected a nonnegative decimal")
    value = float(text)
    if (value == 0 and any(digit in "123456789" for digit in text)) or not math.isfinite(value):
        raise ValueError("expected a finite value")
    return value


def _percent(text: str) -> float:
    value = _decimal(text)
    if Decimal(text) > 100:
        raise ValueError("utilization exceeds 100 percent")
    return value


def _name(text: str) -> str:
    if not text or not text.isprintable():
        raise ValueError("expected a GPU name")
    return text


_FIELDS: tuple[tuple[str, Callable[[str], Scalar]], ...] = (
    ("gpu_index", _unsigned),
    ("gpu_name", _name),
    ("utilization_percent", _percent),
    ("memory_used_bytes", _memory_bytes),
    ("memory_total_bytes", _memory_bytes),
    ("temperature_c", _decimal),
    ("power_w", _decimal),
)


def _values(gpu_id: str, fields: list[str]) -> tuple[tuple[str, Scalar], ...]:
    values: dict[str, Scalar] = {"gpu_id": gpu_id}
    for (name, parse), text in zip(_FIELDS, fields, strict=True):
        reason = _UNAVAILABLE.get(text)
        values[name] = parse(text) if reason is None else None
        values[f"{name}_reason"] = reason
    used = values["memory_used_bytes"]
    total = values["memory_total_bytes"]
    if isinstance(total, int) and (total == 0 or isinstance(used, int) and used > total):
        raise ValueError("inconsistent GPU memory capacity")
    return tuple(values.items())


def parse_nvidia_smi_output(payload: bytes | str, *, envelope: RawEnvelope) -> GPUParseResult:
    """Parse one CSV record per physical line so malformed rows stay isolated.

    Blank lines are ignored. Duplicate UUIDs invalidate every copy of that GPU.
    A row needs a valid UUID for identity even if all its metrics are unavailable.
    """
    if not isinstance(payload, (str, bytes)):
        return GPUParseResult(errors=(_error(envelope, ErrorCode.INVALID_RESPONSE),))
    text = payload.decode("utf-8", errors="replace") if isinstance(payload, bytes) else payload
    if _no_devices(text):
        return GPUParseResult(no_devices=True)
    if not text.strip():
        return GPUParseResult(errors=(_error(envelope, ErrorCode.INCOMPLETE),))

    seen: set[str] = set()
    indices: dict[int, str] = {}
    observations: dict[str, Observation] = {}
    errors: list[CollectionError] = []
    for line in text.split("\n"):
        if not line.strip():
            continue
        entity_id = None
        try:
            fields = [field.strip() for field in next(csv.reader([line], skipinitialspace=True, strict=True))]
            if len(fields) < 2 or _UUID.fullmatch(fields[1]) is None:
                raise ValueError("missing or malformed GPU UUID")
            gpu_id = "GPU-" + fields[1][4:].lower()
            entity_id = f"gpu/{gpu_id}"
            duplicate = entity_id in seen
            seen.add(entity_id)
            if duplicate or len(fields) != 8 or "\ufffd" in line:
                raise ValueError("invalid GPU row")
            index = None if fields[0] in _UNAVAILABLE else _unsigned(fields[0])
            if index is not None:
                previous = indices.setdefault(index, entity_id)
                if previous != entity_id:
                    if observations.pop(previous, None) is not None:
                        errors.append(_error(envelope, ErrorCode.INVALID_RESPONSE, previous))
                    raise ValueError("duplicate GPU index")
            values = _values(gpu_id, [fields[0], *fields[2:]])
        except (csv.Error, ValueError):
            if entity_id is not None:
                observations.pop(entity_id, None)
            errors.append(_error(envelope, ErrorCode.INVALID_RESPONSE, entity_id))
            continue
        observations[entity_id] = Observation(
            raw_record_id=envelope.record_id, run_id=envelope.run_id, source_id=SOURCE_ID,
            collector=COLLECTOR, entity_id=entity_id, collected_at=envelope.collected_at,
            kind="gpu_samples", values=values,
        )
    return GPUParseResult(tuple(observations[entity] for entity in sorted(observations)), tuple(errors))


@dataclass(frozen=True)
class GPUCollector:
    timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        if type(self.timeout_seconds) not in (int, float) or not 0 < self.timeout_seconds <= 300:
            raise ValueError("GPU timeout must be positive and at most 300 seconds")

    def collect(self, context: CollectionContext) -> CollectionResult:
        started_at = context.clock.now()
        observations: tuple[Observation, ...] = ()
        errors: tuple[CollectionError, ...] = ()

        def capture(payload: str | None, status: ParseStatus, code: ErrorCode | None = None) -> RawEnvelope:
            return context.envelope(source_id=SOURCE_ID, collector=COLLECTOR, entity_id=None,
                                    sequence=0, payload=payload, parse_status=status, error_code=code)

        if not context.config.gpu.enabled:
            envelope = capture(json.dumps({"enabled": False, "skipped": True}), ParseStatus.PARSED)
        else:
            try:
                result = context.runner.run(Command(_ARGV, timeout_seconds=self.timeout_seconds))
            except IOFailure as failure:
                envelope = capture(None, ParseStatus.ERROR, failure.code)
                errors = (_error(envelope, failure.code),)
            else:
                envelope = capture(json.dumps({
                    "stdout": result.stdout.decode("utf-8", errors="replace"),
                    "stderr": result.stderr.decode("utf-8", errors="replace"),
                    "returncode": result.returncode, "elapsed_ms": result.elapsed_ms,
                }), ParseStatus.RAW)
                # Normalize only sanitized evidence, as in the other collectors.
                assert envelope.payload is not None
                raw = json.loads(envelope.payload)
                stdout = raw["stdout"]
                output = raw["stderr"] if not stdout.strip() and _no_devices(raw["stderr"]) else stdout
                parsed = parse_nvidia_smi_output(output, envelope=envelope)
                observations, errors = parsed.observations, parsed.errors
                if result.returncode != 0 and not parsed.no_devices:
                    errors = (_error(envelope, ErrorCode.COMMAND_FAILED), *(errors if stdout.strip() else ()))
                    envelope = replace(envelope, parse_status=ParseStatus.ERROR, error_code=ErrorCode.COMMAND_FAILED)
                elif errors:
                    envelope = replace(envelope, parse_status=ParseStatus.INVALID, error_code=errors[0].code)
                else:
                    envelope = replace(envelope, parse_status=ParseStatus.PARSED)

        if errors:
            outcome = CollectionOutcome.PARTIAL if observations else CollectionOutcome.FAILED
        else:
            outcome = CollectionOutcome.SUCCESS
        return CollectionResult(
            run_id=context.run_id, source_id=SOURCE_ID, collector=COLLECTOR, started_at=started_at,
            completed_at=context.clock.now(), expected_entities=(),
            received_entities=tuple(row.entity_id for row in observations), outcome=outcome,
            envelopes=(envelope,), observations=observations, errors=errors,
            error_code=errors[0].code if errors else None,
        )
