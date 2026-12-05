"""Synthetic end-to-end coverage for the per-load quality gate and check command."""

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import io
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import duckdb

from labwatch.cli import main
from labwatch.collectors.base import CollectionContext, FixedClock, FixtureRunner, FixtureTransport
from labwatch.config import load_config
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, Observation, ParseStatus, Scalar
from labwatch.pipeline import collect
from labwatch.quality import FUTURE_TOLERANCE_SECONDS, QualityResult, load
from labwatch.store import RawStore


ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2030, 1, 8, 12, tzinfo=UTC)
type Sample = tuple[str, str, dict[str, Scalar]]


def node(entity: str = "sample-node", **overrides: Scalar) -> Sample:
    return "node_status", entity, {
        "node_id": entity, "cpu_percent": 100, "memory_used_bytes": 8, "memory_total_bytes": 8,
        "uptime_seconds": 0, **overrides,
    }


def streams(*, healthy: bool = True, complete: bool = True) -> dict[str, list[Sample]]:
    def pool(entity: str, **fields: Scalar) -> Sample:
        return "pool_status", entity, {
            "canonical_pool_id": entity, "used_bytes": 0, "total_bytes": 20, "available_bytes": 20,
            "usage_percent": 0, "health": "online", **fields,
        }

    return {
        "proxmox": [node(), ("guest_status", "sample-node/qemu/101", {
            "node_id": "sample-node", "guest_kind": "qemu", "guest_id": 101, "state": "stopped",
        }), pool("sample-node/storage/sample-pool"), ("backup_job", "sample-backup", {
            "job_id": "sample-backup", "enabled": True, "target_ids": "[101]", "coverage_complete": complete,
            "coverage_start": (NOW - timedelta(days=8)).isoformat(),
            "coverage_end": (NOW - timedelta(hours=3)).isoformat(),
        })],
        "zfs": [pool("zfs/sample-pool")],
        "http": [("service_samples", "sample-service", {
            "expected_status": 200, "status_code": 200 if healthy else None, "latency_ms": 0.0,
            "healthy": healthy, "error_code": None if healthy else "timeout",
        })],
    }


class QualityTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.config_path = directory / "config.toml"
        self.config_path.write_text((ROOT / "tests/fixtures/config.toml").read_text(encoding="utf-8"), encoding="utf-8")
        self.config = load_config(self.config_path)
        self.store = RawStore(self.config.runtime.data_dir)

    def append(
        self, run_id: str, at: datetime, samples: dict[str, list[Sample]], *,
        observed_at: datetime | None = None, envelope_time: bool = False,
        partial_source: str | None = None,
    ) -> None:
        ctx = CollectionContext(run_id, self.config, FixedClock(at), FixtureTransport(()), FixtureRunner(()))
        with self.store.start_run(run_id, started_at=at, expected_collectors=tuple(samples), record_details=True) as run:
            for source, rows in samples.items():
                envelopes = []
                observations = []
                for sequence, (kind, entity, fields) in enumerate(rows):
                    envelope = ctx.envelope(
                        source_id=f"source/{source}", collector=source, entity_id=entity, sequence=sequence,
                        payload="{}", parse_status=ParseStatus.PARSED,
                        observed_at=observed_at if envelope_time else None,
                    )
                    envelopes.append(envelope)
                    observations.append(Observation(
                        raw_record_id=envelope.record_id, run_id=run_id, source_id=envelope.source_id,
                        collector=source, entity_id=entity, collected_at=at, kind=kind, values=tuple(fields.items()),
                        observed_at=None if envelope_time else observed_at,
                    ))
                entities = tuple(sorted({item.entity_id for item in observations}))
                partial = source == partial_source
                run.write_result(CollectionResult(
                    run_id=run_id, source_id=f"source/{source}", collector=source, started_at=at, completed_at=at,
                    expected_entities=entities, received_entities=entities, envelopes=tuple(envelopes),
                    observations=tuple(observations), error_code=ErrorCode.INCOMPLETE if partial else None,
                    outcome=CollectionOutcome.PARTIAL if partial else CollectionOutcome.SUCCESS,
                ))
            run.finish(at)

    def check(self, at: datetime = NOW) -> tuple[QualityResult, ...]:
        _, failures = load(self.config, clock=FixedClock(at))
        return failures

    def query(self, sql: str) -> list[tuple]:
        path = self.config.runtime.data_dir / "analytics.duckdb"
        with duckdb.connect(str(path), read_only=True, config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC",
        }) as db:
            return db.execute(sql).fetchall()

    def test_clean_boundary_and_explicit_down_probe_are_usable(self) -> None:
        self.append("sample-earlier", NOW - timedelta(seconds=1800), streams())
        self.assertEqual(self.check(), ())
        self.append("sample-recent", NOW, streams(healthy=False))
        self.assertEqual(self.check(), ())
        self.assertEqual(self.query("""
            SELECT run_id, healthy, error_code FROM service_samples ORDER BY collected_at
        """), [("sample-earlier", True, None), ("sample-recent", False, "timeout")])
        self.assertEqual(self.query("SELECT count(*) FROM task_events"), [(0,)])

    def test_empty_and_missing_entity_are_named_failures(self) -> None:
        failures = self.check()
        self.assertEqual({result.rule for result in failures}, {"empty_dataset", "no_rows"})
        self.assertEqual([result.run_id for result in failures if result.rule == "empty_dataset"], [None])
        samples = streams()
        samples["proxmox"].pop(1)
        self.append("sample-missing", NOW, samples)
        self.assertEqual([(item.run_id, item.entity_id, item.rule) for item in self.check()], [
            ("sample-missing", "sample-node/qemu/101", "no_rows"),
        ])

    def test_replayed_older_evidence_and_invalid_samples_cannot_reset_age(self) -> None:
        earlier = NOW - timedelta(seconds=1801)
        self.append("sample-earlier", earlier, streams())
        self.append("sample-replayed", NOW, {"proxmox": [node()]}, observed_at=earlier, envelope_time=True)
        self.append("sample-invalid", NOW, {"proxmox": [node(cpu_percent=float("nan"))]})
        failures = [item for item in self.check() if item.entity_id == "sample-node"]
        self.assertEqual([(item.rule, item.observed_at) for item in failures], [("nonfinite", NOW), ("stale", earlier)])
        self.assertEqual(self.query("SELECT run_id, observed_at FROM node_samples ORDER BY collected_at"), [
            ("sample-earlier", None), ("sample-replayed", earlier),
        ])

    def test_gap_between_valid_samples_uses_effective_evidence_time(self) -> None:
        earlier = NOW - timedelta(seconds=1801)
        self.append("sample-earlier", NOW - timedelta(seconds=1800), {"proxmox": [node()]}, observed_at=earlier)
        self.append("sample-recent", NOW, streams())
        self.assertEqual([(item.run_id, item.entity_id, item.rule) for item in self.check()], [
            ("sample-recent", "sample-node", "missing_interval"),
        ])

    def test_numeric_type_and_required_field_failures_are_persisted_and_excluded(self) -> None:
        self.append("sample-valid", NOW, streams())
        self.append("sample-invalid", NOW, {"proxmox": [
            node("sample-nan", cpu_percent=float("nan")), node("sample-inf", cpu_percent=float("inf")),
            node("sample-neg-inf", cpu_percent=-float("inf")), node("sample-negative", memory_used_bytes=-1),
            node("sample-overfilled", memory_used_bytes=9), node("sample-over-percent", cpu_percent=100.1),
            node("sample-under-percent", cpu_percent=-0.1), node("sample-duration", uptime_seconds=-1),
            node("sample-wrong-type", cpu_percent="100"), node("sample-missing-value", cpu_percent=None),
            node("sample-no-capacity", memory_used_bytes=0, memory_total_bytes=0),
        ]})
        failures = self.check()
        self.assertEqual({item.entity_id: item.rule for item in failures}, {
            "sample-nan": "nonfinite", "sample-inf": "nonfinite", "sample-neg-inf": "nonfinite",
            "sample-negative": "negative_bytes", "sample-overfilled": "usage_above_capacity",
            "sample-over-percent": "percentage_range", "sample-under-percent": "percentage_range",
            "sample-duration": "negative_duration", "sample-wrong-type": "invalid_field",
            "sample-missing-value": "invalid_field", "sample-no-capacity": "invalid_record",
        })
        self.assertEqual(self.query("SELECT entity_id FROM node_samples"), [("sample-node",)])
        self.assertEqual(self.query("""
            SELECT * FROM quality_results ORDER BY entity_id, rule, observed_at, run_id, severity, detail
        """), list(failures))
        self.assertEqual(self.check(), failures)

    def test_future_observation_and_collection_time_and_tolerance(self) -> None:
        boundary = NOW + timedelta(seconds=FUTURE_TOLERANCE_SECONDS)
        self.append("sample-valid", NOW, streams(), observed_at=boundary)
        self.assertEqual(self.check(), ())
        future = boundary + timedelta(microseconds=1)
        self.append("sample-future-observation", NOW, {"proxmox": [node()]}, observed_at=future)
        self.append("sample-future-collection", future, {"proxmox": [node()]})
        failures = self.check()
        self.assertEqual({(item.run_id, item.detail) for item in failures if item.entity_id == "sample-node"}, {
            ("sample-future-observation", "node_samples.observed_at"),
            ("sample-future-collection", "node_samples.collected_at"),
        })
        self.assertTrue(all(item.rule == "future_timestamp" for item in failures))
        self.assertEqual(self.query("SELECT run_id FROM node_samples"), [("sample-valid",)])
        self.assertNotIn(("sample-future-collection",), self.query("SELECT run_id FROM collection_runs"))

    def test_disabled_sources_do_not_supply_evidence_or_failures(self) -> None:
        samples = streams()
        samples["gpu"] = [("gpu_samples", "sample-gpu", {"gpu_id": "sample-gpu", "power_w": float("inf")})]
        self.append("sample-with-disabled-source", NOW, samples, partial_source="gpu")
        self.assertEqual(self.check(), ())
        self.assertEqual(self.query("SELECT count(*) FROM gpu_samples"), [(0,)])

    def test_incomplete_coverage_and_unfinished_runs_preserve_valid_evidence(self) -> None:
        samples = streams(healthy=False, complete=False)
        samples["proxmox"].append(("task_event", "sample-task", {
            "task_id": "sample-task", "node_id": "sample-node", "job_id": "sample-backup", "task_kind": "vzdump",
            "started_at": (NOW - timedelta(minutes=10)).isoformat(), "ended_at": NOW.isoformat(), "result": "failure",
        }))
        self.append("sample-current", NOW, samples, partial_source="proxmox")
        with self.store.start_run("sample-overdue", started_at=NOW - timedelta(seconds=901),
                                  expected_collectors=("http",)):
            pass
        for run, source, age in (("sample-active", "http", 900), ("sample-disabled", "gpu", 901)):
            with self.store.start_run(run, started_at=NOW - timedelta(seconds=age), expected_collectors=(source,)):
                pass
        self.assertEqual([(item.run_id, item.rule) for item in self.check()], [
            ("sample-overdue", "unfinished_run"), ("sample-current", "incomplete_coverage"),
            ("sample-current", "collection_failed"),
        ])
        self.assertEqual(self.query("SELECT healthy FROM service_samples"), [(False,)])
        self.assertEqual(self.query("SELECT coverage_complete FROM backup_jobs"), [(False,)])
        self.assertEqual(self.query("SELECT outcome FROM collection_results WHERE collector = 'proxmox'"), [("partial",)])
        self.assertEqual(self.query("SELECT result FROM task_events"), [("failure",)])

    def test_collection_refresh_persists_quality_without_a_separate_check(self) -> None:
        config = replace(
            self.config, services=(), zfs=replace(self.config.zfs, enabled=False),
            proxmox=replace(self.config.proxmox, nodes=(), expected_running_guests=(), storage_pools=(), backup_jobs=()),
        )
        collect(CollectionContext("sample-empty-run", config, FixedClock(NOW), FixtureTransport(()), FixtureRunner(())))
        self.assertEqual(self.query("SELECT run_id, rule FROM quality_results ORDER BY rule"), [
            ("sample-empty-run", "collection_failed"), ("sample-empty-run", "empty_dataset"),
        ])

    def test_cli_status_summary_and_persistence(self) -> None:
        args = ["--config", str(self.config_path), "check"]
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(args, clock=FixedClock(NOW)), 1)
        lines = output.getvalue().splitlines()
        self.assertEqual(lines[0], "Quality check: 7 failure(s)")
        self.assertEqual(lines[1:], sorted(lines[1:]))
        self.assertIn("empty_dataset", lines[1])
        self.append("sample-recent", NOW, streams())
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(["check", *args[:2]], clock=FixedClock(NOW)), 0)
        self.assertEqual(output.getvalue(), "Quality check: 0 failure(s)\n")
        self.assertEqual(self.query("SELECT * FROM quality_results"), [])
        self.config_path.write_text("invalid sample configuration", encoding="utf-8")
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
            main(["check", *args[:2]], clock=FixedClock(NOW))
        self.assertEqual(caught.exception.code, 2)

    def test_module_entry_point_returns_quality_failure_for_empty_data(self) -> None:
        result = subprocess.run([sys.executable, "-m", "labwatch", "check", "--config", str(self.config_path)],
                                cwd=ROOT, capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("empty_dataset", result.stdout)
