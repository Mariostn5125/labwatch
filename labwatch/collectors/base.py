"""Injected collector contracts and strict, offline recorded-response replay.

Fixture manifests contain inline UTF-8 response/output text, exact public request
fields, and only the *names* of required sensitive headers. Those header values
are intentionally opaque: fixtures never store credentials. Exchanges are ordered;
extra, reordered or mismatched I/O raises AssertionError without echoing inputs.
Exhaustion checks also report mismatches caught by the collector or pipeline.
There is no network or operating-system subprocess fallback.
"""

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
import json
import math
from pathlib import Path
from typing import Any, Protocol, Self, runtime_checkable
from uuid import NAMESPACE_URL, uuid5

from labwatch.config import Config
from labwatch.models import (
    CollectionResult, ErrorCode, ParseStatus, RawEnvelope, require_utc, sensitive_name,
)


def _positive(value: float) -> None:
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
        raise ValueError("I/O timeout must be positive and finite")


def _elapsed(value: float) -> None:
    if isinstance(value, bool) or not math.isfinite(value) or value < 0:
        raise ValueError("I/O elapsed time must be nonnegative and finite")


def _headers(values: tuple[tuple[str, str], ...]) -> tuple[tuple[str, str], ...]:
    normalized = tuple(sorted((name.lower(), value) for name, value in values))
    if len({name for name, _ in normalized}) != len(normalized):
        raise ValueError("duplicate HTTP header names")
    return normalized


@dataclass(frozen=True)
class HTTPRequest:
    method: str
    url: str = field(repr=False)
    headers: tuple[tuple[str, str], ...] = field(default=(), repr=False)
    body: bytes | None = field(default=None, repr=False)
    timeout_seconds: float = 10.0
    max_response_bytes: int = 1_048_576
    ca_file: Path | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        _positive(self.timeout_seconds)
        if type(self.max_response_bytes) is not int or self.max_response_bytes <= 0:
            raise ValueError("response size limit must be a positive integer")
        object.__setattr__(self, "headers", _headers(self.headers))

    def secret_values(self) -> tuple[str, ...]:
        """Known values to remove if a response echoes request credentials."""
        values: set[str] = set()
        for name, value in self.headers:
            if sensitive_name(name):
                values.add(value)
                # HTTP authorization schemes and Proxmox's id=secret format.
                values.add(value.partition(" ")[2])
                values.add(value.rpartition("=")[2])
                if name == "authorization" and value.startswith("PVEAPIToken="):
                    values.add(value.removeprefix("PVEAPIToken=").rpartition("=")[0])
        return tuple(sorted(values - {""}))


@dataclass(frozen=True)
class HTTPResponse:
    status_code: int
    body: bytes = field(repr=False)
    elapsed_ms: float
    headers: tuple[tuple[str, str], ...] = field(default=(), repr=False)

    def __post_init__(self) -> None:
        if type(self.status_code) is not int or not 100 <= self.status_code <= 599:
            raise ValueError("invalid HTTP response status")
        if not isinstance(self.body, bytes):
            raise IOFailure(ErrorCode.INVALID_RESPONSE)
        _elapsed(self.elapsed_ms)
        object.__setattr__(self, "headers", _headers(self.headers))


@dataclass(frozen=True)
class Command:
    argv: tuple[str, ...] = field(repr=False)
    timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        _positive(self.timeout_seconds)
        if isinstance(self.argv, str) or not self.argv or any(not isinstance(arg, str) for arg in self.argv):
            raise ValueError("command must be a nonempty argument sequence, never a shell string")
        object.__setattr__(self, "argv", tuple(self.argv))


@dataclass(frozen=True)
class CommandResult:
    returncode: int
    stdout: bytes = field(repr=False)
    stderr: bytes = field(repr=False)
    elapsed_ms: float

    def __post_init__(self) -> None:
        _elapsed(self.elapsed_ms)


class FixtureMismatch(AssertionError):
    """The offline fixture did not match the attempted I/O."""


class IOFailure(Exception):
    """Transport adapters expose safe error codes, never raw exception messages."""

    def __init__(self, code: ErrorCode) -> None:
        if not isinstance(code, ErrorCode):
            raise ValueError("invalid I/O failure code")
        self.code = code
        super().__init__(code.value)


@runtime_checkable
class Clock(Protocol):
    def now(self) -> datetime: ...


@runtime_checkable
class HTTPTransport(Protocol):
    def request(self, request: HTTPRequest) -> HTTPResponse: ...


@runtime_checkable
class SubprocessRunner(Protocol):
    def run(self, command: Command) -> CommandResult: ...


@dataclass(frozen=True)
class FixedClock:
    instant: datetime

    def __post_init__(self) -> None:
        require_utc(self.instant)

    def now(self) -> datetime:
        return self.instant


@dataclass(frozen=True)
class CollectionContext:
    run_id: str
    config: Config
    clock: Clock
    http: HTTPTransport
    runner: SubprocessRunner

    def envelope(
        self, *, source_id: str, collector: str, entity_id: str | None,
        sequence: int, payload: str | None, observed_at: datetime | None = None,
        parse_status: ParseStatus = ParseStatus.RAW, error_code: ErrorCode | None = None,
        request: HTTPRequest | None = None, secrets: tuple[str, ...] = (),
    ) -> RawEnvelope:
        """Capture stable metadata and sanitized evidence without reading secrets.

        Supply the originating request to remove its known credentials, including
        echoed token values. Additional secrets can cover command output. Sequence
        must be unique within a run/source/collector, including retries. IDs do
        not depend on payloads, secrets, wall time or random UUID generation.
        """
        if type(sequence) is not int or sequence < 0:
            raise ValueError("envelope sequence must be a nonnegative integer")
        identity = json.dumps([self.run_id, source_id, collector, sequence])
        return RawEnvelope(
            record_id=str(uuid5(NAMESPACE_URL, identity)), run_id=self.run_id,
            source_id=source_id, collector=collector, entity_id=entity_id,
            collected_at=self.clock.now(), observed_at=observed_at, payload=payload,
            parse_status=parse_status, error_code=error_code,
            secrets=secrets + (request.secret_values() if request is not None else ()),
        )


@runtime_checkable
class Collector(Protocol):
    def collect(self, context: CollectionContext) -> CollectionResult: ...


@dataclass(frozen=True)
class HTTPExchange:
    request: HTTPRequest
    response: HTTPResponse | None = None
    error: ErrorCode | None = None
    sensitive_headers: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if (self.response is None) == (self.error is None):
            raise ValueError("HTTP fixture needs exactly one response or error")
        if any(sensitive_name(name) for name, _ in self.request.headers):
            raise ValueError("fixtures must not store sensitive header values")
        if any(not sensitive_name(name) for name in self.sensitive_headers):
            raise ValueError("only sensitive header names can have opaque fixture values")
        object.__setattr__(self, "sensitive_headers", tuple(sorted(name.lower() for name in self.sensitive_headers)))


@dataclass(frozen=True)
class CommandExchange:
    command: Command
    response: CommandResult | None = None
    error: ErrorCode | None = None

    def __post_init__(self) -> None:
        if (self.response is None) == (self.error is None):
            raise ValueError("command fixture needs exactly one response or error")


def _manifest(path: Path) -> dict[str, Any]:
    """All output bodies are inline; manifests cannot reference external files."""
    with path.open(encoding="utf-8") as stream:
        document = json.load(stream)
    if not isinstance(document, dict) or document.get("schema_version") != 1:
        raise ValueError("unsupported fixture manifest")
    return document


class FixtureTransport:
    def __init__(self, exchanges: tuple[HTTPExchange, ...]) -> None:
        self._exchanges = tuple(exchanges)
        self._position = 0
        self._unexpected = False

    @classmethod
    def from_manifest(cls, path: Path) -> Self:
        return cls.from_entries(_manifest(path)["http"])

    @classmethod
    def from_entries(cls, entries: Iterable[dict[str, Any]]) -> Self:
        exchanges: list[HTTPExchange] = []
        for item in entries:
            request = dict(item["request"])
            request["headers"] = tuple(request.get("headers", {}).items())
            if request.get("body") is not None:
                request["body"] = request["body"].encode("utf-8")
            if request.get("ca_file") is not None:
                request["ca_file"] = Path(request["ca_file"])
            response = item.get("response")
            exchanges.append(HTTPExchange(
                request=HTTPRequest(**request),
                response=HTTPResponse(
                    status_code=response["status_code"], body=response["body"].encode("utf-8"),
                    elapsed_ms=response["elapsed_ms"], headers=tuple(response.get("headers", {}).items()),
                ) if response is not None else None,
                error=ErrorCode(item["error"]) if "error" in item else None,
                sensitive_headers=tuple(item.get("sensitive_headers", ())),
            ))
        return cls(tuple(exchanges))

    def request(self, request: HTTPRequest) -> HTTPResponse:
        if self._position >= len(self._exchanges):
            self._unexpected = True
            raise FixtureMismatch("unexpected HTTP request after fixture exhaustion")
        exchange = self._exchanges[self._position]
        public_headers = tuple((name, value) for name, value in request.headers if not sensitive_name(name))
        sensitive_headers = tuple(name for name, _ in request.headers if sensitive_name(name))
        expected = exchange.request
        if (request.method, request.url, public_headers, request.body, request.timeout_seconds,
            request.max_response_bytes, request.ca_file, sensitive_headers) != (
            expected.method, expected.url, expected.headers, expected.body, expected.timeout_seconds,
            expected.max_response_bytes, expected.ca_file, exchange.sensitive_headers,
        ):
            self._unexpected = True
            raise FixtureMismatch(f"unexpected HTTP request at fixture index {self._position}")
        self._position += 1
        if exchange.error is not None:
            raise IOFailure(exchange.error)
        assert exchange.response is not None
        if len(exchange.response.body) > request.max_response_bytes:
            raise IOFailure(ErrorCode.RESPONSE_TOO_LARGE)
        return exchange.response

    def assert_exhausted(self) -> None:
        if self._unexpected:
            raise FixtureMismatch("unexpected HTTP fixture exchanges")
        if self._position != len(self._exchanges):
            raise FixtureMismatch("unused HTTP fixture exchanges")


class FixtureRunner:
    def __init__(self, exchanges: tuple[CommandExchange, ...]) -> None:
        self._exchanges = tuple(exchanges)
        self._position = 0
        self._unexpected = False

    @classmethod
    def from_manifest(cls, path: Path) -> Self:
        return cls.from_entries(_manifest(path)["commands"])

    @classmethod
    def from_entries(cls, entries: Iterable[dict[str, Any]]) -> Self:
        exchanges: list[CommandExchange] = []
        for item in entries:
            response = item.get("response")
            exchanges.append(CommandExchange(
                command=Command(item["argv"], item["timeout_seconds"]),
                response=CommandResult(
                    returncode=response["returncode"], stdout=response["stdout"].encode("utf-8"),
                    stderr=response["stderr"].encode("utf-8"), elapsed_ms=response["elapsed_ms"],
                ) if response is not None else None,
                error=ErrorCode(item["error"]) if "error" in item else None,
            ))
        return cls(tuple(exchanges))

    def run(self, command: Command) -> CommandResult:
        if self._position >= len(self._exchanges):
            self._unexpected = True
            raise FixtureMismatch("unexpected command after fixture exhaustion")
        exchange = self._exchanges[self._position]
        if command != exchange.command:
            self._unexpected = True
            raise FixtureMismatch(f"unexpected command at fixture index {self._position}")
        self._position += 1
        if exchange.error is not None:
            raise IOFailure(exchange.error)
        assert exchange.response is not None
        return exchange.response

    def assert_exhausted(self) -> None:
        if self._unexpected:
            raise FixtureMismatch("unexpected command fixture exchanges")
        if self._position != len(self._exchanges):
            raise FixtureMismatch("unused command fixture exchanges")
