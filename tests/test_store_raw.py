"""Offline coverage for immutable raw files, run manifests and writer locking."""

from contextlib import AbstractContextManager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb

from labwatch import store
from labwatch.collectors.base import HTTPRequest
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, ParseStatus, RawEnvelope


START = datetime(2026, 1, 2, 23, 58, tzinfo=UTC)
RECORDED = START + timedelta(minutes=1)
COMPLETED = START + timedelta(minutes=3)
REPO = Path(__file__).resolve().parents[1]


def sample_result(run_id: str = "sample-run", collector: str = "proxmox") -> CollectionResult:
    request = HTTPRequest("GET", "https://example.com", headers=(
        ("Authorization", "Bearer sample-opaque-value"),
        ("X-Sample-Header", "sample-header-value"),
    ))
    source_id = f"source/{collector}"
    envelopes = (
        RawEnvelope(
            record_id=f"{run_id}-{collector}-success", run_id=run_id, source_id=source_id,
            collector=collector, entity_id="sample-entity", collected_at=RECORDED,
            observed_at=START, schema_version=7, parse_status=ParseStatus.PARSED,
            payload=json.dumps({"data": 42, "Authorization": "sample-opaque-value", "echo": "sample-opaque-value"}),
            secrets=request.secret_values(),
        ),
        RawEnvelope(
            record_id=f"{run_id}-{collector}-error", run_id=run_id, source_id=source_id,
            collector=collector, entity_id=None, collected_at=RECORDED,
            payload="sample malformed output", parse_status=ParseStatus.INVALID,
            error_code=ErrorCode.INVALID_RESPONSE,
        ),
    )
    return CollectionResult(
        run_id=run_id, source_id=source_id, collector=collector, started_at=START, completed_at=COMPLETED,
        expected_entities=("sample-entity",), received_entities=("sample-entity",),
        outcome=CollectionOutcome.PARTIAL, envelopes=envelopes,
    )


class RawStoreTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = self.enterContext(TemporaryDirectory(dir=REPO))
        self.data_dir = Path(directory) / "sample data's storage"
        self.store = store.RawStore(self.data_dir)

    def start_run(
        self, run_id: str = "sample-run", expected: tuple[str, ...] = ("proxmox",)
    ) -> AbstractContextManager[store.RawRun]:
        return self.store.start_run(run_id, started_at=START, expected_collectors=expected)

    def test_runs_append_and_typed_rows_contain_only_safe_evidence(self) -> None:
        result = sample_result()
        with self.start_run() as run:
            (first,) = run.write_result(result, part_id=7)
            run.finish(COMPLETED)
        first_hash = hashlib.sha256(first.read_bytes()).digest()

        with self.start_run("sample-next-run") as run:
            (second,) = run.write_result(sample_result("sample-next-run"), part_id=7)
            run.finish(COMPLETED)

        self.assertEqual(first.relative_to(self.data_dir).as_posix(),
                         "raw/source=proxmox/date=2026-01-02/sample-run-7.parquet")
        self.assertEqual(second.relative_to(self.data_dir).as_posix(),
                         "raw/source=proxmox/date=2026-01-02/sample-next-run-7.parquet")
        self.assertCountEqual(self.store.raw_files(), (first, second))
        self.assertEqual(hashlib.sha256(first.read_bytes()).digest(), first_hash)

        with duckdb.connect() as connection:
            query = connection.execute(
                "SELECT * FROM read_parquet(?, hive_partitioning = false) ORDER BY record_id DESC", [str(first)]
            )
            self.assertEqual([column[0] for column in query.description], [
                "record_id", "schema_version", "run_id", "source_id", "collector", "entity_id",
                "collected_at", "observed_at", "payload", "parse_status", "error_code",
            ])
            rows = query.fetchall()
        self.assertEqual(rows, [
            (raw.record_id, raw.schema_version, raw.run_id, raw.source_id, raw.collector, raw.entity_id,
             raw.collected_at, raw.observed_at, raw.payload, raw.parse_status, raw.error_code)
            for raw in result.envelopes
        ])
        self.assertEqual(json.loads(rows[0][8]), {"data": 42, "echo": "[redacted]"})
        for marker in ("Authorization", "sample-opaque-value", "X-Sample-Header", "sample-header-value"):
            self.assertNotIn(marker, repr(rows))

    def test_duplicate_part_fails_and_leaves_prior_bytes_intact(self) -> None:
        result = sample_result()
        with self.start_run() as run:
            (path,) = run.write_result(result)
            contents = path.read_bytes()
            changed = replace(result, envelopes=tuple(
                replace(raw, collected_at=COMPLETED) for raw in result.envelopes
            ))
            for duplicate in (result, changed):
                with self.assertRaisesRegex(FileExistsError, "raw part already exists"):
                    run.write_result(duplicate)
            run.finish(COMPLETED)
        self.assertEqual(self.store.raw_files(), (path,))
        self.assertEqual(path.read_bytes(), contents)
        with self.assertRaises(FileExistsError), self.start_run():
            self.fail("an existing run acquired a second writer")

    def test_atomic_publish_refuses_a_destination_created_after_preflight(self) -> None:
        rename = store._rename_new

        def create_destination_first(temporary: Path, destination: Path) -> None:
            destination.write_bytes(b"sample existing content")
            rename(temporary, destination)

        with self.start_run() as run:
            with patch.object(store, "_rename_new", side_effect=create_destination_first):
                with self.assertRaises(FileExistsError):
                    run.write_result(sample_result())
        (path,) = self.store.raw_files()
        self.assertEqual(path.read_bytes(), b"sample existing content")
        self.assertEqual(self.store.read_manifest("sample-run")["completed_parts"], [])

    def test_utc_partition_uses_each_envelopes_collection_date(self) -> None:
        result = sample_result()
        result = replace(result, envelopes=(result.envelopes[0], replace(result.envelopes[1], collected_at=COMPLETED)))
        with self.start_run() as run:
            paths = run.write_result(result)
            run.finish(COMPLETED)
        self.assertEqual([path.parent.name for path in paths], ["date=2026-01-02", "date=2026-01-03"])
        with duckdb.connect() as connection:
            for path, envelope in zip(paths, result.envelopes, strict=True):
                self.assertEqual(connection.execute(
                    "SELECT record_id FROM read_parquet(?)", [str(path)]
                ).fetchall(), [(envelope.record_id,)])
        self.assertEqual(self.store.read_manifest(result.run_id)["completed_parts"],
                         [path.relative_to(self.data_dir).as_posix() for path in paths])

    def test_interrupt_before_rename_hides_temporary_and_leaves_run_visible(self) -> None:
        def interrupt(temporary: Path, destination: Path) -> None:
            self.assertEqual(temporary.parent, destination.parent)
            self.assertEqual(temporary.read_bytes()[:4], b"PAR1")
            self.assertEqual(self.store.raw_files(), ())
            raise RuntimeError("sample interruption")

        with self.assertRaisesRegex(RuntimeError, "sample interruption"), self.start_run() as run:
            with patch.object(store, "_rename_new", side_effect=interrupt):
                run.write_result(sample_result())
        manifest = self.store.read_manifest("sample-run")
        self.assertEqual(manifest["expected_collectors"], ["proxmox"])
        self.assertEqual(manifest["completed_parts"], [])
        self.assertIsNone(manifest["completed_at"])
        self.assertEqual(manifest["outcome"], "in_progress")
        self.assertEqual(self.store.raw_files(), ())
        self.assertEqual(list(self.data_dir.rglob("*.tmp")), [])
        (pending,) = manifest["pending_parts"]
        residue = (self.data_dir / pending).with_suffix(".parquet.tmp")
        residue.write_bytes(b"sample abandoned temporary file")
        self.assertEqual(self.store.raw_files(), ())

    def test_manifest_recovers_a_part_published_just_before_interruption(self) -> None:
        write_manifest = store._write_manifest

        def interrupt_after_publication(destination: Path, manifest: store.RunManifest, *, replace: bool) -> None:
            if manifest["completed_parts"]:
                raise RuntimeError("sample interruption")
            write_manifest(destination, manifest, replace=replace)

        with self.assertRaisesRegex(RuntimeError, "sample interruption"), self.start_run() as run:
            with patch.object(store, "_write_manifest", side_effect=interrupt_after_publication):
                run.write_result(sample_result())
        (path,) = self.store.raw_files()
        manifest = store.RawStore(self.data_dir).read_manifest("sample-run")
        self.assertEqual(manifest["completed_parts"], [path.relative_to(self.data_dir).as_posix()])
        self.assertEqual(manifest["pending_parts"], [])
        self.assertIsNone(manifest["completed_at"])
        self.assertEqual(manifest["outcome"], "in_progress")

    def test_partial_run_manifest_keeps_missing_collectors_visible(self) -> None:
        with self.start_run(expected=("proxmox", "zfs")) as run:
            (path,) = run.write_result(sample_result())
            run.finish(COMPLETED)
        manifest_path = self.data_dir / "runs" / "sample-run.json"
        self.assertEqual(json.loads(manifest_path.read_text(encoding="utf-8")), {
            "run_id": "sample-run", "started_at": START.isoformat(), "completed_at": COMPLETED.isoformat(),
            "expected_collectors": ["proxmox", "zfs"], "collector_outcomes": {"proxmox": "partial"},
            "completed_parts": [path.relative_to(self.data_dir).as_posix()], "pending_parts": [], "outcome": "partial",
        })

    def test_unpublished_part_can_retry_and_collectors_can_share_part_numbers(self) -> None:
        with self.start_run(expected=("proxmox", "zfs")) as run:
            result = sample_result()
            proxmox = replace(result, envelopes=result.envelopes[:1], outcome=CollectionOutcome.SUCCESS)
            with patch.object(store, "_rename_new", side_effect=RuntimeError("sample interruption")):
                with self.assertRaisesRegex(RuntimeError, "sample interruption"):
                    run.write_result(proxmox)
            self.assertEqual(self.store.raw_files(), ())
            (first,) = run.write_result(proxmox)
            result = sample_result(collector="zfs")
            (second,) = run.write_result(replace(result, envelopes=result.envelopes[:1], outcome=CollectionOutcome.SUCCESS))
            run.finish(COMPLETED)
        self.assertEqual(self.store.raw_files(), (first, second))
        self.assertEqual(first.name, second.name)
        manifest = self.store.read_manifest("sample-run")
        self.assertEqual(manifest["collector_outcomes"], {"proxmox": "success", "zfs": "success"})
        self.assertEqual(manifest["pending_parts"], [])
        self.assertEqual(manifest["outcome"], "success")

    def test_another_process_fails_to_lock_and_new_run_can_follow(self) -> None:
        with self.start_run():
            competing = subprocess.run(
                [sys.executable, "-c", """
from datetime import UTC, datetime
from pathlib import Path
import sys
from labwatch.store import RawStore

with RawStore(Path(sys.argv[1])).start_run('sample-next-run', started_at=datetime.now(UTC), expected_collectors=()) as run:
    run.finish(datetime.now(UTC))
""", str(self.data_dir)], cwd=REPO, capture_output=True, text=True, timeout=10, check=False,
            )
        self.assertNotEqual(competing.returncode, 0)
        self.assertIn("data directory is locked by another writer", competing.stderr)
        with self.start_run("sample-next-run", expected=()) as run:
            run.finish(COMPLETED)
        self.assertEqual(self.store.read_manifest("sample-next-run")["outcome"], "empty")

    def test_empty_failed_result_writes_a_typed_empty_part(self) -> None:
        result = replace(sample_result(), envelopes=(), received_entities=(), outcome=CollectionOutcome.FAILED)
        with self.start_run() as run:
            (path,) = run.write_result(result)
            run.finish(COMPLETED)
        self.assertEqual(path.parent.name, "date=2026-01-03")
        with duckdb.connect() as connection:
            query = connection.execute("SELECT schema_version FROM read_parquet(?)", [str(path)])
            self.assertEqual(str(query.description[0][1]), "BIGINT")
            self.assertEqual(query.fetchall(), [])
        self.assertEqual(self.store.read_manifest(result.run_id)["outcome"], "failed")
