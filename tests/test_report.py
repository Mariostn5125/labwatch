"""Offline weekly report acceptance tests using synthetic raw telemetry."""

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb

from labwatch.cli import main
from labwatch.collectors.base import CollectionContext, FixedClock, FixtureRunner, FixtureTransport
from labwatch.config import SecretFile, load_config
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, Observation, ParseStatus, Scalar
from labwatch.notify import _create_tables
from labwatch.report import run
from labwatch.store import RawStore


ROOT = Path(__file__).resolve().parents[1]
GIB = 2 ** 30
DAY = timedelta(days=1)
START = datetime(2030, 1, 1, tzinfo=UTC)
END = START + 7 * DAY
NOW = END + timedelta(hours=12)
CLOCK = FixedClock(NOW)
JOB = "sample-backup"
POOL = "sample-node/storage/sample-pool"
JOBS = (JOB, "sample-disabled", "sample-missing", "sample-uncovered", "sample-unseen")
ObservationFields = tuple[str, str, dict[str, Scalar]]


def task(task_id: str, completed: datetime, result: str = "success", job: str = JOB) -> ObservationFields:
    return "task_event", task_id, {
        "task_id": task_id, "job_id": job, "node_id": "sample-node", "task_kind": "vzdump",
        "started_at": (completed - timedelta(minutes=10)).isoformat(), "ended_at": completed.isoformat(),
        "result": result, "job_mapping": "explicit",
        "backup_size_bytes": 720 * GIB,  # Synthetic parent total, outside the clean task schema.
    }


def artifact(
    task_id: str, guest: int, completed: datetime, size: int | None, state: str | None,
    *, result: str = "success", basis: str = "archive", job_id: str = JOB,
) -> ObservationFields:
    return "backup_artifact", f"{task_id}/{guest}", {
        "task_id": task_id, "guest_id": guest, "guest_kind": "qemu", "artifact_id": f"sample-archive-{guest}",
        "node_id": "sample-node", "job_id": job_id, "task_started_at": (completed - timedelta(minutes=10)).isoformat(),
        "task_ended_at": completed.isoformat(), "result": result, "logs_complete": True,
        "volume_category": "successful" if result == "success" else "partial",
        "size_basis": basis, "backup_size_bytes": size, "guest_state_at_backup": state,
        "task_evidence_record_id": "sample-parent-proof",
    }


def job(
    job_id: str, *, enabled: bool = True, complete: bool = True, lower: datetime = START, upper: datetime = NOW,
) -> ObservationFields:
    return "backup_job", job_id, {
        "job_id": job_id, "enabled": enabled, "schedule": "wed 02:00", "target_ids": "[101, 102, 103]",
        "coverage_start": lower.isoformat() if complete else None, "coverage_end": upper.isoformat() if complete else None,
        "coverage_complete": complete, "mapping_known": True,
    }


def guest_sample(guest_id: int, state: str) -> ObservationFields:
    return "guest_status", f"sample-node/qemu/{guest_id}", {
        "node_id": "sample-node", "guest_id": guest_id, "guest_kind": "qemu", "state": state,
        "cpu_percent": 2.0, "memory_used_bytes": GIB, "memory_total_bytes": 2 * GIB,
    }


class ReportTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.config_path = self.directory / "config.toml"
        fixture = (ROOT / "tests/fixtures/config.toml").read_text(encoding="utf-8")
        fixture = fixture.replace('backup_jobs = ["sample-backup"]',
                                  "backup_jobs = [" + ", ".join(f'"{item}"' for item in JOBS) + "]")
        fixture = fixture.replace("collection_interval_seconds = 900", "collection_interval_seconds = 86400")
        fixture = fixture.replace("max_age_seconds = 1800", "max_age_seconds = 108000", 1)
        fixture = fixture.replace("max_gap_seconds = 1800", "max_gap_seconds = 90000")
        fixture = fixture.replace("[gpu]\nenabled = false", "[gpu]\nenabled = true")
        fixture = fixture.replace('topic = "sample-topic"', 'topic = "sample-topic"\ntoken_file = "ntfy-sample.txt"')
        fixture = fixture.replace('url = "https://example.com/heartbeat"',
                                  'url = "https://example.com/heartbeat"\ntoken_file = "heartbeat-sample.txt"')
        fixture = fixture.replace("threshold_percent = 60.0", "threshold_percent = 50.0")
        self.config_path.write_text(fixture, encoding="utf-8")
        self.config = load_config(self.config_path)
        self.store = RawStore(self.config.runtime.data_dir)
        self.cli_args = ["report", "--config", str(self.config_path)]

    def append(
        self, name: str, at: datetime, *values: ObservationFields, source: str = "proxmox",
        outcome: CollectionOutcome = CollectionOutcome.SUCCESS,
    ) -> None:
        run_id = f"sample-{name}"
        context = CollectionContext(run_id, self.config, FixedClock(at), FixtureTransport(()), FixtureRunner(()))
        records = tuple(
            context.envelope(source_id=f"source/{source}", collector=source, entity_id=entity, sequence=sequence,
                             payload="{}", parse_status=ParseStatus.PARSED)
            for sequence, (_, entity, _) in enumerate(values)
        )
        observations = tuple(
            Observation(raw_record_id=raw.record_id, run_id=run_id, source_id=raw.source_id, collector=source,
                        entity_id=entity, collected_at=at, kind=kind, values=tuple(fields.items()))
            for raw, (kind, entity, fields) in zip(records, values, strict=True)
        )
        entities = tuple(sorted({item.entity_id for item in observations}))
        result = CollectionResult(
            run_id=run_id, source_id=f"source/{source}", collector=source, started_at=at, completed_at=at,
            expected_entities=entities, received_entities=entities, outcome=outcome, envelopes=records,
            observations=observations,
            error_code=ErrorCode.INCOMPLETE if outcome is CollectionOutcome.PARTIAL else None,
        )
        with self.store.start_run(run_id, started_at=at, expected_collectors=(source,), record_details=True) as batch:
            batch.write_result(result)
            batch.finish(at)

    def complete_week(self) -> None:
        for index in range(8):
            at = START - timedelta(hours=12) + index * DAY
            self.append(f"pool-{index}", at, ("pool_status", POOL, {
                "canonical_pool_id": POOL, "used_bytes": (80 + index) * GIB, "total_bytes": 100 * GIB,
                "usage_percent": float(80 + index), "health": "available",
            }))
        success = (
            task("sample-group", START),
            artifact("sample-group", 101, START, 216 * GIB, "stopped"),
            artifact("sample-group", 102, START, 180 * GIB, "stopped"),
            artifact("sample-group", 103, START, 324 * GIB, "running"),
        )
        middle = START + 3 * DAY
        self.append(
            "group", middle, *success, job(JOB, upper=middle),
            task("sample-exclusive", START, job="sample-outside-job"),
            artifact("sample-exclusive", 102, START, 900 * GIB, "stopped", job_id="sample-outside-job"),
        )
        failure_at = END - DAY
        self.append(
            "repeat", NOW, *success, job(JOB, lower=middle), job("sample-disabled", enabled=False),
            job("sample-missing"), job("sample-uncovered", complete=False),
            task("sample-failure", failure_at, "failure"),
            artifact("sample-failure", 101, failure_at, 3 * GIB, "stopped", result="failure"),
            artifact("sample-failure", 102, failure_at, None, "stopped", result="failure", basis="unknown"),
            task("sample-exclusive", END, job="sample-outside-job"),
            artifact("sample-exclusive", 101, END, 900 * GIB, "stopped", job_id="sample-outside-job"),
            task("sample-before", START - timedelta(seconds=1)),
            artifact("sample-before", 101, START - timedelta(seconds=1), 800 * GIB, "stopped"),
        )
        self.append("guest", NOW - DAY, ("guest_status", "sample-node/qemu/101", {
            "node_id": "sample-node", "guest_id": 101, "guest_kind": "qemu", "state": "stopped",
        }))
        self.append("first-probe", START, ("service_samples", "sample-service", {
            "service_id": "sample-service", "expected_status": 200, "status_code": 200,
            "latency_ms": 10.0, "healthy": True,
        }), source="http")
        self.append("probe", END - DAY, ("service_samples", "sample-service", {
            "service_id": "sample-service", "expected_status": 200, "status_code": 503,
            "latency_ms": 14.0, "healthy": False, "error_code": "bad_status",
        }), source="http", outcome=CollectionOutcome.PARTIAL)
        self.append("gpu", END - DAY, ("gpu_samples", "sample-gpu", {
            "gpu_id": "sample-gpu", "utilization_percent": 20.25, "memory_used_bytes": GIB, "temperature_c": 35.5,
        }), source="gpu")

    @staticmethod
    def cells(markdown: str, *prefix: str) -> list[list[str]]:
        rows = [line.strip("|").strip().split(" | ") for line in markdown.splitlines() if line.startswith("| ")]
        return [row for row in rows if row[:len(prefix)] == list(prefix)]

    def backup_savings(self) -> str:
        return run(self.config, clock=CLOCK).split("## Backup savings\n\n", 1)[1].split("\n## ", 1)[0]

    def test_schedule_mapping_is_distinct_in_job_summary_and_task_evidence(self) -> None:
        scheduled = task("sample-scheduled", START + DAY)
        scheduled[2]["job_mapping"] = "schedule"
        explicit = task("sample-explicit", START + 2 * DAY)
        self.append("mapping", NOW, job(JOB), scheduled, explicit)
        markdown = run(self.config, clock=CLOCK)
        self.assertIn("Job mapping", markdown)
        self.assertIn("explicit: 1, schedule: 1", markdown)
        self.assertIn("sample-scheduled | 2030-01-02T00:00:00Z | success | Missing | schedule", markdown)
        self.assertIn("sample-explicit | 2030-01-03T00:00:00Z | success | Missing | explicit", markdown)

    def test_week_reconciles_bytes_and_reuses_forecasts_quality_and_alerts(self) -> None:
        self.complete_week()
        before = {path: path.read_bytes() for path in self.store.raw_files()}
        markdown = run(self.config, clock=CLOCK)
        self.assertEqual(markdown, run(self.config, clock=CLOCK))
        self.assertEqual(before, {path: path.read_bytes() for path in self.store.raw_files()})
        self.assertFalse((self.store.data_dir / "state.duckdb").exists())
        self.assertIn("2030-01-01T00:00:00Z (inclusive) to 2030-01-08T00:00:00Z (exclusive)", markdown)
        self.assertNotIn("### No data", markdown)
        self.assertNotIn("sample-exclusive", markdown)
        self.assertNotIn("sample-outside-job", markdown)
        self.assertNotIn("sample-before", markdown)
        self.assertIn("87.00% | available | 1,073,741,824.00 | 2030-01-20T12:00:00Z | medium", markdown)
        self.assertIn("Unknown (insufficient_data)", markdown)
        self.assertIn("storage_capacity | " + POOL + " | pool-exhaustion", markdown)
        self.assertIn("backup_volume | sample-backup | stopped-backup-volume", markdown)
        self.assertIn("backup_execution | sample-backup | backup-failure", markdown)
        self.assertIn("guest_availability | sample-node/qemu/101 | guest-state", markdown)
        self.assertIn("sample-node/qemu/101 | Yes | 0 | 1 | 0 | 0.00%", markdown)
        self.assertIn("sample-service | 1 | 1 | 50.00%", markdown)
        self.assertIn("sample-gpu | 1 | 20.25 | 1,073,741,824 B (1.00 GiB) | 35.50 | Unknown", markdown)
        self.assertIn("source/http | collection_failed", markdown)
        self.assertIn("sample-service | stale", markdown)
        self.assertIn("missing coverage", markdown)
        self.assertIn("sample-disabled | Disabled | wed 02:00", markdown)
        self.assertIn("sample-missing | Enabled | wed 02:00 | Complete | 0 | 0 | 0 | 0 | 0 | No successful backup", markdown)
        self.assertIn("sample-uncovered | Enabled | wed 02:00 | Missing or incomplete", markdown)
        self.assertIn("sample-unseen | Inventory missing | Unknown | Missing or incomplete", markdown)

        jobs = self.cells(markdown, "source/proxmox", JOB)
        self.assertIn(["source/proxmox", JOB, "Enabled", "wed 02:00", "Complete", "1", "1", "0", "0",
                       "0", "Success recorded", "55.00% (archive)", "explicit: 2"], jobs)
        guests = [row for row in jobs if row[2].startswith("qemu/")]
        self.assertEqual([row[2] for row in guests], ["qemu/101", "qemu/102", "qemu/103"])
        known = [row[4] for row in guests]
        self.assertEqual(known, [f"{value * GIB:,} B ({value:.2f} GiB)" for value in (216, 180, 324)])
        total, = self.cells(markdown, "source/proxmox", JOB, "Job total", "archive")
        self.assertEqual(total[4:6], ["773,094,113,280 B (720.00 GiB)", "425,201,762,304 B (396.00 GiB)"])
        savings = markdown.split("## Backup savings\n\n", 1)[1].split("\n## ", 1)[0]
        ranked_rows = self.cells(savings, "qemu/101") + self.cells(savings, "qemu/102")
        self.assertEqual([row[4] for row in ranked_rows], ["30.00%", "25.00%"])
        self.assertEqual([row[3] for row in ranked_rows], [row[-1] for row in ranked_rows])
        self.assertIn(f"**Potential weekly saving** — {total[5]}.", savings)
        self.assertIn("**Known stopped share after exclusion** — 0.00%.", savings)
        with duckdb.connect(str(self.store.data_dir / "analytics.duckdb"), read_only=True) as db:
            total_bytes, = db.execute("""
                SELECT sum(total_bytes) FROM weekly_backup_volume WHERE job_id = ?
            """, [JOB]).fetchone()
            count, = db.execute("""
                SELECT count(*) FROM task_events WHERE ended_at >= ? AND ended_at < ? AND job_id = ?
            """, [START, END, JOB]).fetchone()
        self.assertEqual(count, 2)
        self.assertEqual(total_bytes, sum(int(size.split()[0].replace(",", "")) for size in known))

    def test_backup_savings_rank_by_bytes_then_numeric_guest_id(self) -> None:
        self.append("last-running", START - DAY, guest_sample(20, "running"))
        self.append("after-window", END, guest_sample(20, "running"))
        self.append(
            "savings-ranking", NOW, task("sample-first", START),
            artifact("sample-first", 12, START, 4 * GIB, "stopped"),
            artifact("sample-first", 9, START, 4 * GIB, "stopped"),
            artifact("sample-first", 20, START, 3 * GIB, "stopped"),
            task("sample-second", END - DAY, job="sample-extra"),
            artifact("sample-second", 20, END - DAY, 9 * GIB, "stopped", job_id="sample-extra"),
        )
        savings = self.backup_savings()
        rows = [row for row in self.cells(savings) if row[0].startswith("qemu/")]
        self.assertEqual([row[0] for row in rows], ["qemu/20", "qemu/9", "qemu/12"])
        self.assertEqual(rows[0][1:6], [f"{JOB}, sample-extra", "2", f"{12 * GIB:,} B (12.00 GiB)",
                                        "60.00%", "2029-12-31T00:00:00Z"])
        self.assertEqual(rows[1][5], "Unknown")
        self.assertTrue(all(row[-2].startswith("Consider ") for row in rows))
        self.assertIn("Unknown (no remaining recorded bytes)", savings)

    def test_backup_savings_unknown_artifact_state_takes_precedence(self) -> None:
        self.append(
            "savings-unknown", NOW, task("sample-first", START),
            artifact("sample-first", 101, START, 5 * GIB, "stopped"),
            artifact("sample-first", 102, START, 4 * GIB, "stopped"),
            artifact("sample-first", 103, START, 3 * GIB, "stopped"),
            task("sample-second", END - DAY),
            artifact("sample-second", 101, END - DAY, 0, "unknown"),
            artifact("sample-second", 102, END - DAY, None, None, basis="unknown"),
        )
        self.append("unknown-running", START + DAY, guest_sample(101, "running"))
        savings = self.backup_savings()
        self.assertIn("**State unknown** — qemu/101, qemu/102.", savings)
        self.assertFalse(self.cells(savings, "qemu/101") or self.cells(savings, "qemu/102"))
        self.assertNotIn("**Partially stopped**", savings)
        ranked, = self.cells(savings, "qemu/103")
        self.assertEqual(ranked[4], "25.00%")
        self.assertIn(f"**Potential weekly saving** — {3 * GIB:,} B (3.00 GiB).", savings)

    def test_backup_savings_lists_partial_stops_without_suggestions(self) -> None:
        kind, entity, fields = task("sample-power", START + DAY)
        self.append(
            "savings-partial", NOW, task("sample-first", START),
            artifact("sample-first", 101, START, 6 * GIB, "stopped"),
            artifact("sample-first", 102, START, 8 * GIB, "stopped"),
            artifact("sample-first", 103, START, 12 * GIB, "stopped"),
            artifact("sample-first", 104, START, 10 * GIB, "stopped"),
            (kind, entity, fields | {"task_kind": "qmstart", "guest_id": 103, "job_id": None}),
            task("sample-second", START + DAY),
            artifact("sample-second", 101, START + DAY, 0, "running"),
        )
        self.append("partial-running", END - DAY, guest_sample(102, "running"))
        savings = self.backup_savings()
        self.assertIn("**Partially stopped** — qemu/101, qemu/102, qemu/103.", savings)
        rows = [row for row in self.cells(savings) if row[0].startswith("qemu/")]
        self.assertEqual([row[0] for row in rows], ["qemu/104"])
        self.assertIn("**Known stopped share after exclusion** — 100.00%.", savings)

    def test_backup_savings_cap_limits_rows_and_potential_saving(self) -> None:
        with self.config_path.open("a", encoding="utf-8") as config:
            config.write("\n[report]\nbackup_savings_max_rows = 1\n")
        self.config = load_config(self.config_path)
        self.append(
            "savings-cap", NOW, task("sample-first", START),
            artifact("sample-first", 101, START, 216 * GIB, "stopped"),
            artifact("sample-first", 102, START, 180 * GIB, "stopped"),
            artifact("sample-first", 103, START, 324 * GIB, "running"),
        )
        savings = self.backup_savings()
        self.assertTrue(self.cells(savings, "qemu/101"))
        self.assertFalse(self.cells(savings, "qemu/102"))
        self.assertIn("Showing 1 of 2 stopped guests.", savings)
        self.assertIn(f"**Potential weekly saving** — {216 * GIB:,} B (216.00 GiB).", savings)
        self.assertIn(f"**Known stopped share after exclusion** — {180 / (720 - 216):.2%}.", savings)

    def test_failed_partial_bytes_and_unknown_partial_size_are_separate(self) -> None:
        self.complete_week()
        markdown = run(self.config, clock=CLOCK)
        self.assertIn("sample-failure | 2030-01-07T00:00:00Z | failure | Recorded", markdown)
        self.assertIn("### Failed backup partial volume", markdown)
        self.assertIn("sample-backup | archive | 3,221,225,472 B (3.00 GiB) | 0", markdown)
        self.assertIn("sample-backup | unknown | Unknown | 1", markdown)
        self.assertIn("720.00 GiB", markdown)

    def test_unknown_sizes_and_unknown_guest_state_including_zero_are_explicit(self) -> None:
        cases = (
            (None, "stopped", "unknown", "unknown_backup_size", ["Unknown", "Unknown", "1", "0", "None"]),
            (4 * GIB, None, "archive", "unknown_backup_guest_state",
             ["4,294,967,296 B (4.00 GiB)", "0 B (0.00 GiB)", "0", "1", "4,294,967,296 B (4.00 GiB)"]),
            (0, "unknown", "archive", "unknown_backup_guest_state",
             ["0 B (0.00 GiB)", "0 B (0.00 GiB)", "0", "1", "0 B (0.00 GiB)"]),
            (0, "running", "archive", "zero_successful_backup_volume",
             ["0 B (0.00 GiB)", "0 B (0.00 GiB)", "0", "0", "None"]),
        )
        base_config = self.config
        for index, (size, state, basis, reason, cells) in enumerate(cases):
            with self.subTest(reason=reason, size=size):
                data_dir = self.directory / f"sample-case-{index}"
                self.config = replace(base_config, runtime=replace(base_config.runtime, data_dir=data_dir))
                self.store = RawStore(data_dir)
                self.append(f"unknown-{index}", NOW, job(JOB), task("sample-task", START),
                            artifact("sample-task", 101, START, size, state, basis=basis))
                markdown = run(self.config, clock=CLOCK)
                row, = self.cells(markdown, "source/proxmox", JOB, "qemu/101", basis)
                self.assertEqual(row[4:], cells)
                self.assertIn(f"Unknown ({reason})", markdown)

    def test_mixed_bases_and_missing_artifact_evidence_prevent_a_share(self) -> None:
        self.append("mixed", NOW, job(JOB), task("sample-mixed-task", START),
                    artifact("sample-mixed-task", 101, START, 2 * GIB, "stopped"),
                    artifact("sample-mixed-task", 102, START, 5 * GIB, "running", basis="logical"))
        text = run(self.config, clock=CLOCK)
        self.assertIn("Unknown (mixed_backup_size_basis)", text)
        self.assertIn("Job total | archive | 2,147,483,648 B (2.00 GiB)", text)
        self.assertIn("Job total | logical | 5,368,709,120 B (5.00 GiB)", text)
        self.assertIn("**Potential weekly saving** and **known stopped share after exclusion** are unknown", text)

        self.append("unenriched", NOW, job("sample-missing"), task("sample-no-artifact", START, job="sample-missing"))
        text = run(self.config, clock=CLOCK)
        self.assertIn("sample-no-artifact | 2030-01-01T00:00:00Z | success | Missing", text)
        self.assertIn("| 1 | Success recorded | Unknown (no_successful_backup_volume)", text)

    def test_historical_samples_do_not_hide_an_empty_week(self) -> None:
        self.append("old", START - DAY, ("pool_status", POOL, {
            "canonical_pool_id": POOL, "used_bytes": GIB, "total_bytes": 10 * GIB,
            "usage_percent": 10.0, "health": "available",
        }))
        markdown = run(self.config, clock=CLOCK)
        self.assertIn("### No data\n\nNo usable telemetry in this reporting period.", markdown)
        self.assertIn("No collection runs started in the period.", markdown)
        self.assertIn("No successful backup artifacts recorded in the period.", markdown)
        self.assertIn("## Backup savings\n\nNo stopped guests were backed up this week.\n", markdown)

    def test_cli_writes_stdout_or_atomic_file_without_delivery_or_secret_access(self) -> None:
        output = self.directory / "report.md"
        output.write_text("previous report", encoding="utf-8")
        transport = FixtureTransport(())
        stdout, stderr = StringIO(), StringIO()
        with (patch.object(SecretFile, "read", side_effect=AssertionError("unexpected secret access")),
              patch("labwatch.heartbeat.deliver", side_effect=AssertionError("unexpected heartbeat")),
              patch("labwatch.notify.run", side_effect=AssertionError("unexpected ntfy")),
              redirect_stdout(stdout), redirect_stderr(stderr)):
            self.assertEqual(main(self.cli_args, clock=CLOCK, http=transport), 0)
            self.assertEqual(main([*self.cli_args[1:], "report", "--output", str(output)],
                                  clock=CLOCK, http=transport), 0)
        self.assertEqual(stdout.getvalue(), output.read_text(encoding="utf-8"))
        self.assertIn("### No data", stdout.getvalue())
        self.assertNotIn("example.com", stdout.getvalue())
        self.assertNotIn("sample-topic", stdout.getvalue())
        self.assertNotIn("sample.txt", stdout.getvalue())
        self.assertEqual(stderr.getvalue(), "")
        self.assertFalse(list(self.directory.glob(".labwatch-*.tmp")))
        self.assertFalse(self.store.raw_files())

    def test_cli_exit_codes_and_failed_replace_preserve_output(self) -> None:
        output = self.directory / "report.md"
        output.write_text("previous report", encoding="utf-8")
        arguments = [*self.cli_args, "--output", str(output)]
        errors = StringIO()
        with redirect_stderr(errors), self.store.write_lock():
            self.assertEqual(main(arguments, clock=CLOCK), 1)
        self.assertIn("data directory is locked", errors.getvalue())
        with (redirect_stderr(errors),
              patch("labwatch.report.os.replace", side_effect=PermissionError("synthetic private marker"))):
            self.assertEqual(main(arguments, clock=CLOCK), 1)
        self.assertIn("could not write weekly report", errors.getvalue())
        self.assertNotIn("synthetic private marker", errors.getvalue())
        self.assertEqual(output.read_text(encoding="utf-8"), "previous report")
        self.assertFalse(list(self.directory.glob(".labwatch-*.tmp")))
        with redirect_stderr(errors):
            raw_path = self.store.data_dir / "raw/invalid.md"
            self.assertEqual(main([*self.cli_args, "--output", str(raw_path)], clock=CLOCK), 1)
        self.assertFalse(raw_path.exists())
        self.config_path.write_text("[runtime]\n", encoding="utf-8")
        for args in (["report"], self.cli_args):
            with redirect_stderr(errors), self.assertRaises(SystemExit) as caught:
                main(args, clock=CLOCK)
            self.assertEqual(caught.exception.code, 2)

    def test_delivery_summary_reads_counts_without_outbox_payloads(self) -> None:
        self.store.data_dir.mkdir()
        state_path = self.store.data_dir / "state.duckdb"
        with duckdb.connect(str(state_path)) as state:
            _create_tables(state)
            state.executemany("INSERT INTO alert_outbox VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", [
                ("sample-send", "sample-incident", "sample-hash", "sample-title", 1, "sample-message",
                 START, START, None),
                ("sample-fail", "sample-incident", "sample-hash", "sample-title", 1, "sample-message",
                 START, None, "http_503"),
                ("sample-next", "sample-incident", "sample-hash", "sample-title", 1, "sample-message",
                 END, END, None),
            ])
        saved = state_path.read_bytes()
        markdown = run(self.config, clock=CLOCK)
        self.assertIn("Sent in the period: 1. Pending as of report: 1. Outstanding delivery failures: 1.", markdown)
        self.assertNotIn("sample-message", markdown)
        self.assertEqual(state_path.read_bytes(), saved)
