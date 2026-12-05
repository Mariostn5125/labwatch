"""Offline Parquet replay, typed telemetry and weekly volume."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb

from labwatch.collectors.base import CollectionContext, FixedClock, FixtureRunner, FixtureTransport
from labwatch.config import load_config
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, Observation, ParseStatus, Scalar
from labwatch.rebuild import rebuild
from labwatch.store import DataDirectoryLockedError, RawStore


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
START = datetime(2030, 1, 1, tzinfo=UTC)
END = START + timedelta(days=7)
AT = END + timedelta(hours=12)
TABLES = (
    "collection_runs", "collection_results", "node_samples", "guest_samples", "pool_samples",
    "task_events", "backup_jobs", "backup_artifacts", "gpu_samples", "service_samples", "weekly_backup_volume",
)


class RebuildTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.store = RawStore(self.directory / "synthetic's data")
        self.config = load_config(FIXTURES / "config.toml")

    def snapshot(self, path: Path) -> dict[str, list[tuple]]:
        with duckdb.connect(str(path), read_only=True, config={"autoinstall_known_extensions": "false", "TimeZone": "UTC"}) as db:
            return {table: db.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall() for table in TABLES}

    def append(
        self, run_id: str, at: datetime, observations: list[tuple[str, str, dict[str, Scalar]]],
        *, source: str = "proxmox",
    ) -> list[str]:
        context = CollectionContext(run_id, self.config, FixedClock(at), FixtureTransport(()), FixtureRunner(()))
        records = tuple(context.envelope(
            source_id=f"source/{source}", collector=source, entity_id=entity, sequence=sequence,
            payload="{}", parse_status=ParseStatus.INVALID if entity == "invalid-evidence" else ParseStatus.PARSED,
            error_code=ErrorCode.INVALID_RESPONSE if entity == "invalid-evidence" else None,
        ) for sequence, (_, entity, _) in enumerate(observations))
        normalized = tuple(Observation(
            raw_record_id=row.record_id, run_id=run_id, source_id=row.source_id, collector=source,
            entity_id=entity, collected_at=at, kind=kind, values=tuple(values.items()),
        ) for row, (kind, entity, values) in zip(records, observations, strict=True))
        outcome = CollectionOutcome.PARTIAL if any(raw.error_code for raw in records) else CollectionOutcome.SUCCESS
        result = CollectionResult(
            run_id=run_id, source_id=f"source/{source}", collector=source, started_at=at, completed_at=at,
            expected_entities=(), received_entities=tuple(sorted({obs.entity_id for obs in normalized})),
            outcome=outcome, envelopes=records, observations=normalized,
        )
        with self.store.start_run(run_id, started_at=at, expected_collectors=(source,), record_details=True) as run:
            run.write_result(result)
            run.finish(at)
        return [raw.record_id for raw in records]

    def test_weekly_volume_uses_task_completion_deduplicates_and_preserves_basis(self) -> None:
        middle = START + timedelta(days=3)

        def artifact(
            task: str, guest: int, basis: str, size: int | None, state: str | None,
            completed: datetime, result: str = "success", job: str = "sample-job",
        ) -> tuple[str, str, dict[str, Scalar]]:
            return ("backup_artifact", f"{task}/{guest}", {
                "task_id": task, "guest_id": guest, "guest_kind": "qemu", "artifact_id": f"sample-archive-{guest}",
                "node_id": "sample-node", "job_id": job, "task_started_at": (completed - timedelta(hours=1)).isoformat(),
                "task_ended_at": completed.isoformat(), "ended_at": (completed - timedelta(minutes=5)).isoformat(),
                "result": result, "volume_category": "successful" if result == "success" else "partial",
                "size_basis": basis, "backup_size_bytes": size, "guest_state_at_backup": state,
                "task_evidence_record_id": "sample-parent-proof", "logs_complete": True,
                "size_reason": "unavailable" if size is None else None,
            })

        def job(job_id: str, start: datetime, end: datetime) -> tuple[str, str, dict[str, Scalar]]:
            return ("backup_job", job_id, {
                "job_id": job_id, "enabled": True, "target_ids": "[101, 102, 103, 104]",
                "coverage_start": start.isoformat(), "coverage_end": end.isoformat(), "coverage_complete": True,
            })

        retried = artifact("sample-first", 101, "archive", 12, "stopped", START)
        self.append("sample-first-run", AT, [
            job("sample-job", START, middle), job("sample-gap", START, middle),
            job("sample-short", START + timedelta(seconds=1), END),
            retried, artifact("sample-first", 102, "archive", 8, "running", START),
            artifact("sample-second", 103, "archive", 4, "unknown", middle),
            artifact("sample-null-state", 104, "archive", 6, None, middle),
            artifact("sample-zero", 101, "archive", 0, "running", middle),
            artifact("sample-pbs", 101, "logical", 220, "running", middle),
            artifact("sample-unknown", 101, "unknown", None, "unknown", middle),
            artifact("sample-failed", 101, "archive", 200, "stopped", middle, "failure"),
            artifact("sample-exclusive", 101, "archive", 300, "stopped", END),
            artifact("sample-before", 101, "archive", 300, "stopped", START - timedelta(seconds=1)),
            artifact("sample-uncovered", 101, "archive", 20, "stopped", middle, job="sample-gap"),
            artifact("sample-short-window", 101, "archive", 10, "running", middle, job="sample-short"),
        ])
        retry_record_id, *_ = self.append("sample-repeat-run", AT + timedelta(minutes=1), [
            retried, job("sample-job", middle, END), job("sample-gap", middle + timedelta(seconds=1), END),
        ])
        db_path = rebuild(self.store.data_dir, window_start=START, window_end=END)
        with duckdb.connect(str(db_path), read_only=True, config={"autoinstall_known_extensions": "false", "TimeZone": "UTC"}) as db:
            self.assertEqual(db.execute("""
                SELECT job_id, guest_id, size_basis, total_bytes, stopped_bytes, unknown_size_count,
                       unknown_state_bytes, coverage_complete FROM weekly_backup_volume
                ORDER BY job_id, guest_id, size_basis
            """).fetchall(), [
                ("sample-gap", 101, "archive", 20, 20, 0, 0, False),
                ("sample-job", 101, "archive", 12, 12, 0, 0, True),
                ("sample-job", 101, "logical", 220, 0, 0, 0, True),
                ("sample-job", 101, "unknown", 0, 0, 1, 0, True),
                ("sample-job", 102, "archive", 8, 0, 0, 0, True),
                ("sample-job", 103, "archive", 4, 0, 0, 4, True),
                ("sample-job", 104, "archive", 6, 0, 0, 6, True),
                ("sample-short", 101, "archive", 10, 0, 0, 0, False),
            ])
            self.assertEqual(db.execute("""
                SELECT size_basis, sum(total_bytes), sum(stopped_bytes), sum(unknown_state_bytes)
                FROM weekly_backup_volume WHERE job_id = 'sample-job' GROUP BY size_basis ORDER BY size_basis
            """).fetchall(), [("archive", 30, 12, 10), ("logical", 220, 0, 0), ("unknown", 0, 0, 0)])
            self.assertEqual(db.execute("""
                SELECT guest_state_at_backup FROM backup_artifacts WHERE task_id = 'sample-null-state'
            """).fetchone(), (None,))
            self.assertEqual(db.execute("""
                SELECT record_id FROM backup_artifacts WHERE task_id = 'sample-first' AND guest_id = 101
            """).fetchall(), [(retry_record_id,)])
            self.assertEqual(db.execute("SELECT count(*) FROM backup_artifacts WHERE result = 'failure'").fetchone(), (1,))
        initial = self.snapshot(db_path)
        self.assertEqual(self.snapshot(rebuild(self.store.data_dir)), initial)
        replay_dir = self.directory / "raw-replay"
        shutil.copytree(self.store.data_dir / "raw", replay_dir / "raw")
        for path in RawStore(replay_dir).raw_files():
            shutil.copyfile(path, path.with_name("copy-" + path.name))
        self.assertEqual(self.snapshot(rebuild(replay_dir)), initial)
        with duckdb.connect() as db:
            raw_ids = {row[0] for row in db.execute(
                "SELECT record_id FROM read_parquet(?)", [[str(p) for p in self.store.raw_files()]],
            ).fetchall()}
        self.assertTrue(all(row[0] in raw_ids for table in TABLES[:-1] for row in initial[table]))

    def test_latest_known_tasks_sample_tie_break_and_invalid_rows(self) -> None:
        def task(result: str) -> tuple[str, str, dict[str, Scalar]]:
            return ("task_event", "sample-task", {
                "task_id": "sample-task", "node_id": "sample-node", "task_kind": "vzdump",
                "started_at": START.isoformat(), "ended_at": END.isoformat() if result != "pending" else None,
                "result": result,
            })

        def sample(entity: str, value: Scalar) -> tuple[str, str, dict[str, Scalar]]:
            return ("node_status", entity, {
                "node_id": entity, "cpu_percent": value, "memory_used_bytes": 6,
                "memory_total_bytes": 8, "uptime_seconds": 4000,
            })

        _, first_sample = self.append("sample-pending-run", AT, [task("pending"), sample("sample-node", 39)])
        (known,) = self.append("sample-known-run", AT + timedelta(minutes=1), [task("success")])
        self.append("sample-stale-run", AT + timedelta(minutes=2), [task("pending")])
        self.append("sample-unknown-run", AT + timedelta(minutes=3), [task("unknown")])
        self.append("sample-other-source", AT, [task("failure")], source="sample-alt")
        second_sample, *_ = self.append("sample-values-run", AT, [
            sample("sample-node", 33), sample("out-of-range", 101), sample("nonfinite", float("nan")),
            sample("wrong-type", "23"), sample("invalid-evidence", 24),
        ])
        with duckdb.connect(str(rebuild(self.store.data_dir)), read_only=True) as db:
            self.assertEqual(db.execute("SELECT source_id, result FROM task_events ORDER BY source_id").fetchall(),
                             [("source/proxmox", "success"), ("source/sample-alt", "failure")])
            self.assertEqual(db.execute("SELECT record_id FROM task_events WHERE result = 'success'").fetchall(), [(known,)])
            self.assertEqual(db.execute("SELECT record_id FROM node_samples").fetchall(), [(max(first_sample, second_sample),)])

    def test_legacy_inventory_and_interrupted_manifest_survive(self) -> None:
        context = CollectionContext(
            "sample-legacy", self.config, FixedClock(AT), FixtureTransport(()), FixtureRunner(()),
        )
        record = context.envelope(
            source_id="source/proxmox", collector="proxmox", entity_id="sample-node", sequence=0,
            payload=(FIXTURES / "proxmox" / "node_status.json").read_text(encoding="utf-8"),
            parse_status=ParseStatus.PARSED,
        )
        result = CollectionResult(
            run_id=context.run_id, source_id=record.source_id, collector=record.collector,
            started_at=AT, completed_at=AT, expected_entities=(), received_entities=("sample-node",),
            outcome=CollectionOutcome.SUCCESS, envelopes=(record,),
        )
        with self.store.start_run(context.run_id, started_at=AT, expected_collectors=("proxmox",)) as run:
            run.write_result(result)
        with self.store.start_run("sample-aborted", started_at=AT, expected_collectors=("gpu",)):
            pass
        with self.store.start_run(
            "sample-new-aborted", started_at=AT, expected_collectors=("gpu",), record_details=True,
        ):
            pass
        path = rebuild(self.store.data_dir)
        with duckdb.connect(str(path), read_only=True) as db:
            self.assertEqual(db.execute("SELECT record_id, cpu_percent FROM node_samples").fetchall(), [(record.record_id, 25)])
            self.assertEqual(db.execute("""
                SELECT run_id, record_id, outcome, expected_collectors FROM collection_runs ORDER BY run_id
                LIMIT 2
            """).fetchall(), [
                ("sample-aborted", None, "in_progress", ["gpu"]),
                ("sample-legacy", record.record_id, "in_progress", ["proxmox"]),
            ])
            self.assertEqual(db.execute("""
                SELECT count(*) FROM collection_runs r
                JOIN read_parquet(?) raw ON r.record_id = raw.record_id
                WHERE r.run_id = 'sample-new-aborted' AND r.completed_at IS NULL AND r.outcome = 'in_progress'
            """, [[str(p) for p in self.store.raw_files()]]).fetchone(), (1,))
        with self.store.start_run("sample-locked", started_at=AT, expected_collectors=("gpu",)):
            with self.assertRaises(DataDirectoryLockedError):
                rebuild(self.store.data_dir)

    def test_failed_rebuild_rolls_back_all_tables_and_window(self) -> None:
        db_path = rebuild(self.store.data_dir)
        initial = self.snapshot(db_path)
        self.append("sample-pending-run", AT, [("unrecognized", "sample-entity", {})])
        with patch("labwatch.rebuild._weekly", side_effect=RuntimeError("sample rebuild failure")):
            with self.assertRaisesRegex(RuntimeError, "sample rebuild failure"):
                rebuild(self.store.data_dir)
        self.assertEqual(self.snapshot(db_path), initial)
        with self.assertRaises(ValueError):
            rebuild(self.store.data_dir, window_start=START)
        self.assertNotEqual(self.snapshot(rebuild(self.store.data_dir)), initial)
