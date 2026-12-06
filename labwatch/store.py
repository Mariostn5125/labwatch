"""Append-only Parquet evidence and run manifests for the Linux data directory."""

from collections import defaultdict
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
import ctypes
import errno
from datetime import date, datetime
import fcntl
import json
import math
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from typing import TypedDict
from uuid import NAMESPACE_URL, uuid5

import duckdb

from labwatch.models import CollectionOutcome, CollectionResult, ParseStatus, RawEnvelope, require_utc


METADATA_SCHEMA_VERSION = 2


class RunManifest(TypedDict):
    run_id: str
    started_at: str
    completed_at: str | None
    expected_collectors: list[str]
    collector_outcomes: dict[str, str]
    completed_parts: list[str]
    pending_parts: list[str]
    outcome: str


class DataDirectoryLockedError(RuntimeError):
    """Another writer holds the data-directory lock."""


_AT_FDCWD = -100
_RENAME_NOREPLACE = 1
_renameat2 = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
if _renameat2 is not None:
    _renameat2.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    _renameat2.restype = ctypes.c_int


def _rename_new(temporary: Path, destination: Path) -> None:
    """Publish atomically even if a destination appeared since the existence check."""
    if _renameat2 is not None:
        if not _renameat2(_AT_FDCWD, os.fsencode(temporary), _AT_FDCWD, os.fsencode(destination), _RENAME_NOREPLACE):
            return
        error = ctypes.get_errno()
        if error not in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP):
            raise OSError(error, os.strerror(error), str(destination))
    # Both paths are in the same directory. Linking also fails if the name exists.
    os.link(temporary, destination)


def _component(value: str, label: str) -> str:
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", value):
        raise ValueError(f"{label} must be a single safe path component")
    return value


@contextmanager
def _temporary_path(destination: Path) -> Iterator[Path]:
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=destination.parent, prefix=".labwatch-", suffix=".tmp", delete=False) as stream:
        temporary = Path(stream.name)
    try:
        yield temporary
    finally:
        temporary.unlink(missing_ok=True)


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_manifest(destination: Path, manifest: RunManifest, *, replace: bool, sync: bool = True) -> None:
    with _temporary_path(destination) as temporary:
        with temporary.open("w", encoding="utf-8") as stream:
            json.dump(manifest, stream, indent=2)
            stream.write("\n")
            if sync:
                stream.flush()
                os.fsync(stream.fileno())
        publish = os.replace if replace else _rename_new
        publish(temporary, destination)
        if sync:
            _sync_directory(destination.parent)


def _write_parquet(connection: duckdb.DuckDBPyConnection, destination: Path, envelopes: Sequence[RawEnvelope]) -> None:
    connection.execute("""
        CREATE OR REPLACE TEMP TABLE raw_envelopes (
            record_id VARCHAR, schema_version BIGINT, run_id VARCHAR, source_id VARCHAR,
            collector VARCHAR, entity_id VARCHAR, collected_at TIMESTAMPTZ,
            observed_at TIMESTAMPTZ, payload VARCHAR, parse_status VARCHAR, error_code VARCHAR
        )
    """)
    if envelopes:
        # Persist only the fields of the sanitized envelope contract.
        connection.executemany("INSERT INTO raw_envelopes VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", [
            (envelope.record_id, envelope.schema_version, envelope.run_id, envelope.source_id,
             envelope.collector, envelope.entity_id, envelope.collected_at, envelope.observed_at,
             envelope.payload, envelope.parse_status.value, envelope.error_code and envelope.error_code.value)
            for envelope in envelopes
        ])
    with _temporary_path(destination) as temporary:
        connection.execute("COPY raw_envelopes TO ? (FORMAT PARQUET)", [str(temporary)])
        with temporary.open("rb") as stream:
            os.fsync(stream.fileno())
        _rename_new(temporary, destination)
        _sync_directory(destination.parent)


def _metadata_record(
    run_id: str, source_id: str, collector: str, collected_at: datetime, part: int | str,
    payload: dict[str, object],
) -> RawEnvelope:
    identity = json.dumps([run_id, source_id, collector, "metadata", part])
    return RawEnvelope(
        record_id=str(uuid5(NAMESPACE_URL, identity)), schema_version=METADATA_SCHEMA_VERSION,
        run_id=run_id, source_id=source_id, collector=collector, entity_id=None,
        collected_at=collected_at, parse_status=ParseStatus.PARSED,
        payload=json.dumps(payload, allow_nan=False),
    )


def _result_record(result: CollectionResult, part_id: int) -> RawEnvelope:
    error_code = result.error_code or next((item.code for item in result.errors), None)
    if error_code is None:
        error_code = next((item.error_code for item in result.envelopes if item.error_code is not None), None)
    return _metadata_record(result.run_id, result.source_id, result.collector, result.completed_at, part_id, {
        "kind": "collection_result",
        "started_at": result.started_at.isoformat(),
        "expected_entities": result.expected_entities,
        "received_entities": result.received_entities,
        "outcome": result.outcome,
        "error_code": error_code,
        "errors": [{
            "entity_id": item.entity_id, "occurred_at": item.occurred_at.isoformat(),
            "error_code": item.code, "record_id": item.raw_record_id, "retryable": item.retryable,
        } for item in result.errors],
        "observations": [{
            "record_id": item.raw_record_id,
            "entity_id": item.entity_id,
            "kind": item.kind,
            "collected_at": item.collected_at.isoformat(),
            "observed_at": item.observed_at.isoformat() if item.observed_at is not None else None,
            "values": {
                name: value if not isinstance(value, float) or math.isfinite(value) else {"nonfinite": str(value)}
                for name, value in item.values
            },
        } for item in result.observations],
    })


class RawStore:
    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir.absolute()

    def raw_files(self) -> tuple[Path, ...]:
        """List published Parquet files for a DuckDB read."""
        return tuple(sorted(
            path for path in self.data_dir.glob("raw/source=*/date=*/*.parquet")
            if not path.name.startswith(".") and path.is_file()
        ))

    def _manifest_path(self, run_id: str) -> Path:
        return self.data_dir / "runs" / f"{_component(run_id, 'run ID')}.json"

    def read_manifest(self, run_id: str) -> RunManifest:
        with self._manifest_path(run_id).open(encoding="utf-8") as stream:
            manifest: RunManifest = json.load(stream)
        # The intent survives a crash between Parquet rename and manifest update.
        published = [path for path in manifest["pending_parts"] if (self.data_dir / path).is_file()]
        manifest["completed_parts"] = sorted(set(manifest["completed_parts"]) | set(published))
        manifest["pending_parts"] = [path for path in manifest["pending_parts"] if path not in published]
        return manifest

    @contextmanager
    def write_lock(self) -> Iterator[None]:
        """Serialize raw publication and analytics rebuilds."""
        self.data_dir.mkdir(parents=True, exist_ok=True)
        with (self.data_dir / ".write.lock").open("ab") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise DataDirectoryLockedError("data directory is locked by another writer") from None
            yield

    @contextmanager
    def start_run(
        self, run_id: str, *, started_at: datetime, expected_collectors: Sequence[str], record_details: bool = False,
        _sync_intermediate: bool = True,
    ) -> Iterator["RawRun"]:
        """Hold the write lock until exit; optionally include replayable collection metadata."""
        require_utc(started_at)
        path = self._manifest_path(run_id)
        expected = list(expected_collectors)
        if len(set(expected)) != len(expected):
            raise ValueError("duplicate expected collectors")
        with self.write_lock():
            manifest = RunManifest(
                run_id=run_id, started_at=started_at.isoformat(), completed_at=None, expected_collectors=expected,
                completed_parts=[], pending_parts=[], collector_outcomes={}, outcome="in_progress",
            )
            _write_manifest(path, manifest, replace=False)
            run = RawRun(self.data_dir, path, manifest, record_details=record_details,
                         sync_intermediate=_sync_intermediate)
            try:
                if record_details:
                    run._save(run._write_run_record(manifest, started_at, "start"))
                yield run
            finally:
                run._close()


class RawRun:
    """The writer yielded by RawStore.start_run, used within its lock scope."""

    def __init__(
        self, data_dir: Path, manifest_path: Path, manifest: RunManifest, *,
        record_details: bool, sync_intermediate: bool,
    ) -> None:
        self._data_dir = data_dir
        self._manifest_path = manifest_path
        self._manifest = manifest
        self._record_details = record_details
        self._sync_intermediate = sync_intermediate
        self._attempted: dict[tuple[str, int], tuple[Path, ...]] = {}
        self._closed = False
        self._connection: duckdb.DuckDBPyConnection | None = None

    def _close(self) -> None:
        self._closed = True
        if self._connection is not None:
            self._connection.close()

    def _parquet(self, path: Path, envelopes: Sequence[RawEnvelope]) -> None:
        if self._connection is None:
            self._connection = duckdb.connect(config={"autoinstall_known_extensions": "false", "threads": "1"})
        _write_parquet(self._connection, path, envelopes)

    def _require_active(self) -> None:
        if self._closed or self._manifest["completed_at"] is not None:
            raise RuntimeError("raw run is closed")

    def _save(self, manifest: RunManifest, *, final: bool = False) -> None:
        if final or self._sync_intermediate:
            _write_manifest(self._manifest_path, manifest, replace=True)
        else:
            _write_manifest(self._manifest_path, manifest, replace=True, sync=False)
        self._manifest = manifest

    def write_result(self, result: CollectionResult, *, part_id: int = 0) -> tuple[Path, ...]:
        """Append a source part, splitting its envelopes by UTC collection date."""
        self._require_active()
        if result.run_id != self._manifest["run_id"] or result.collector not in self._manifest["expected_collectors"]:
            raise ValueError("collection result does not belong to this run's expected collectors")
        source = _component(result.source_id.removeprefix("source/"), "source")
        if type(part_id) is not int or part_id < 0:
            raise ValueError("part ID must be a nonnegative integer")

        by_date: dict[date, list[RawEnvelope]] = defaultdict(list)
        envelopes = result.envelopes
        if self._record_details:
            envelopes += (_result_record(result, part_id),)
        for envelope in envelopes:
            by_date[envelope.collected_at.date()].append(envelope)
        if not by_date:
            by_date[result.completed_at.date()] = []
        source_dir = self._data_dir / "raw" / f"source={source}"
        filename = f"{result.run_id}-{part_id}.parquet"
        files = {source_dir / f"date={day.isoformat()}" / filename: by_date[day] for day in sorted(by_date)}
        key = (source, part_id)
        previous = self._attempted.get(key, ())
        for path in (*previous, *files):
            if os.path.lexists(path):
                raise FileExistsError(f"raw part already exists: {path}")

        names = [path.relative_to(self._data_dir).as_posix() for path in files]
        previous_names = {path.relative_to(self._data_dir).as_posix() for path in previous}
        pending = [name for name in self._manifest["pending_parts"] if name not in previous_names]
        self._save({**self._manifest, "pending_parts": pending + names})
        self._attempted[key] = tuple(files)
        for path, envelopes in files.items():
            try:
                self._parquet(path, envelopes)
            except FileExistsError:
                # A file published outside this run's lock does not complete this part.
                name = path.relative_to(self._data_dir).as_posix()
                self._save({**self._manifest, "pending_parts": [item for item in pending + names if item != name]})
                raise

        outcomes = self._manifest["collector_outcomes"].copy()
        outcome = result.outcome.value
        previous_outcome = outcomes.get(result.collector, outcome)
        outcomes[result.collector] = outcome if previous_outcome == outcome else CollectionOutcome.PARTIAL.value
        self._save({
            **self._manifest, "pending_parts": pending,
            "completed_parts": sorted(self._manifest["completed_parts"] + names), "collector_outcomes": outcomes,
        })
        return tuple(files)

    def _write_run_record(self, manifest: RunManifest, at: datetime, stage: str) -> RunManifest:
        record = _metadata_record(
            manifest["run_id"], "source/pipeline", "pipeline", at, stage,
            {"kind": "collection_run", "started_at": manifest["started_at"],
             "completed_at": manifest["completed_at"], "expected_collectors": manifest["expected_collectors"],
             "outcome": manifest["outcome"]},
        )
        path = self._data_dir / "raw" / "source=pipeline" / f"date={at.date()}" / f"{record.run_id}-{stage}.parquet"
        name = path.relative_to(self._data_dir).as_posix()
        self._save({**self._manifest, "pending_parts": [*self._manifest["pending_parts"], name]})
        self._parquet(path, (record,))
        return {**manifest, "completed_parts": sorted([*manifest["completed_parts"], name])}

    def finish(self, completed_at: datetime) -> None:
        """Record the final outcome, including collectors that never returned."""
        self._require_active()
        require_utc(completed_at)
        if completed_at < datetime.fromisoformat(self._manifest["started_at"]):
            raise ValueError("run completion precedes start")
        manifest = RawStore(self._data_dir).read_manifest(self._manifest["run_id"])
        expected = manifest["expected_collectors"]
        outcomes = manifest["collector_outcomes"]
        if not expected:
            outcome = "empty"
        elif not self._manifest["pending_parts"] and all(
            outcomes.get(collector) == CollectionOutcome.SUCCESS for collector in expected
        ):
            outcome = CollectionOutcome.SUCCESS.value
        elif any(value != CollectionOutcome.FAILED for value in outcomes.values()):
            outcome = CollectionOutcome.PARTIAL.value
        else:
            outcome = CollectionOutcome.FAILED.value
        manifest.update(completed_at=completed_at.isoformat(), outcome=outcome)
        if self._record_details:
            manifest = self._write_run_record(manifest, completed_at, "finish")
        self._save(manifest, final=True)
