"""Replay the installed demo inputs through the public command."""

from contextlib import ExitStack, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta
from functools import partial
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
import unittest
from unittest.mock import patch

import duckdb

from labwatch.cli import main
from labwatch.config import SecretFile
from labwatch.store import RawStore
from tests.test_adversarial import SECRET_MARKERS, assert_produced_files_clean


ROOT = Path(__file__).resolve().parents[1]
_DB_OPTIONS = {"TimeZone": "UTC", "autoinstall_known_extensions": "false"}


class DemoReplayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        directory = Path(cls.enterClassContext(TemporaryDirectory(dir=ROOT)))
        cls.manifest = json.loads((ROOT / "labwatch/demo_data/manifest.json").read_text(encoding="utf-8"))
        with ExitStack() as stack:
            guards = [
                stack.enter_context(patch(target, side_effect=AssertionError("unexpected live I/O")))
                for target in (
                    "socket.socket", "socket.getaddrinfo", "http.client.HTTPSConnection", "subprocess.Popen",
                    "labwatch.collectors.production.HTTPSConnection", "labwatch.notify.HTTPSConnection",
                    "labwatch.heartbeat.HTTPSConnection",
                )
            ]
            secrets = stack.enter_context(patch.object(
                SecretFile, "read", side_effect=AssertionError("unexpected secret file read"),
            ))
            with (
                patch("labwatch.demo.gettempdir", return_value=str(directory)),
                patch("labwatch.demo.mkdtemp", side_effect=partial(mkdtemp, dir=directory)) as temporary,
            ):
                default_stdout = cls.invoke("demo")
            temporary.assert_called_once()
            report_line, messages_line = default_stdout.splitlines()
            first_report = Path(report_line.removeprefix("Report: "))
            cls.first = first_report.parent
            if (report_line != f"Report: {cls.first / 'report.md'}"
                    or messages_line != f"Recorded notifications: {cls.first / 'fake-ntfy.json'}"):
                raise AssertionError(default_stdout)

            cls.second = directory / "explicit-replay"
            cls.second.mkdir()
            explicit_stdout = cls.invoke("demo", "--output-dir", str(cls.second))
            if explicit_stdout.splitlines() != [
                f"Report: {cls.second / 'report.md'}",
                f"Recorded notifications: {cls.second / 'fake-ntfy.json'}",
            ]:
                raise AssertionError(explicit_stdout)
            for guard in (*guards, secrets):
                guard.assert_not_called()

    @staticmethod
    def invoke(*args: str) -> str:
        output, errors = StringIO(), StringIO()
        with redirect_stdout(output), redirect_stderr(errors):
            code = main(args)
        if code != 0 or errors.getvalue():
            raise AssertionError(f"demo exited {code}: {errors.getvalue()}")
        return output.getvalue()

    def test_report_contains_the_reference_incidents_and_figures(self) -> None:
        report = (self.first / "report.md").read_text(encoding="utf-8").splitlines()
        self.assertNotIn("## Restore tests", report)
        self.assertFalse(any("source/reports" in line for line in report))
        expected = self.manifest["expected"]
        pool = next(line for line in report if line.startswith(f"| {expected['pool_id']} |"))
        self.assertIn(f"| {expected['pool_percent']:.2f}% |", pool)
        self.assertIn("| high |", pool)
        stale = next(line for line in report if "service-telemetry-stale" in line)
        self.assertIn(f"| monitoring | {expected['stale_source']} |", stale)
        self.assertIn(f"{expected['stale_hours']:.2f} hours", stale)
        self.assertIn(f"last_valid_at={expected['last_valid_at']}", stale)
        failed = next(line for line in report if "| failure | Recorded |" in line)
        self.assertIn(f"| {expected['failed_job']} | {expected['failed_task_id']} |", failed)
        guest = next(line for line in report if "monitoring-container-stopped" in line)
        self.assertIn(f"| {expected['stopped_guest']} |", guest)
        self.assertIn("state=stopped", guest)
        total = next(line for line in report if f"| {expected['weekly_job']} | Job total |" in line)
        self.assertIn(f"{expected['weekly_archive_bytes']:,} B (720.00 GiB)", total)
        self.assertIn(f"{expected['stopped_archive_bytes']:,} B (396.00 GiB)", total)
        share = f"{expected['stopped_percent']:.2f}% (archive)"
        self.assertTrue(any(f"| {expected['weekly_job']} |" in line and share in line for line in report))
        savings = report[report.index("## Backup savings") + 1:report.index("## Guest and service availability")]
        ranked = [line.split(" | ") for line in savings if line.startswith("| qemu/")]
        self.assertEqual([row[0].removeprefix("| ") for row in ranked], expected["backup_savings_guests"])
        self.assertEqual([row[4] for row in ranked], ["30.00%", "25.00%"])
        self.assertIn(f"**Potential weekly saving** — {expected['stopped_archive_bytes']:,} B (396.00 GiB).", savings)
        self.assertIn("**Known stopped share after exclusion** — 0.00%.", savings)
        self.assertTrue(any("6 / 7 (missing coverage)" in line and "| source/http |" in line for line in report))

    def test_each_of_four_weekly_tasks_has_the_expected_normalized_artifacts(self) -> None:
        expected = self.manifest["expected"]
        start = datetime.fromisoformat(self.manifest["window_start"])
        self.assertEqual(datetime.fromisoformat(self.manifest["report_at"]) - start, timedelta(days=28))
        with duckdb.connect(str(self.first / "analytics.duckdb"), read_only=True, config=_DB_OPTIONS) as db:
            artifacts = db.execute("""
                SELECT task_id, guest_id, backup_size_bytes, guest_state_at_backup
                FROM backup_artifacts WHERE job_id = ? AND result = 'success' AND size_basis = 'archive'
                ORDER BY task_id, guest_id
            """, [expected["weekly_job"]]).fetchall()
            tasks = db.execute("""
                SELECT task_id FROM task_events WHERE job_id = ? AND result = 'success' ORDER BY task_id
            """, [expected["weekly_job"]]).fetchall()
        self.assertEqual(tasks, [(task,) for task in expected["weekly_task_ids"]])
        self.assertEqual(artifacts, [
            (task, guest, size * 2**30, state)
            for task in expected["weekly_task_ids"]
            for guest, size, state in ((101, 324, "running"), (102, 216, "stopped"), (103, 180, "stopped"))
        ])

    def test_fake_delivery_retries_and_persisted_cooldown(self) -> None:
        messages = json.loads((self.first / "fake-ntfy.json").read_text(encoding="utf-8"))
        first, retry = messages[:2]
        self.assertEqual((first["response_status"], retry["response_status"]), (503, 200))
        self.assertEqual(first["body"], retry["body"])
        for title in ("Backup volume", "Guest availability", "Storage capacity", "Backup execution", "Monitoring"):
            with self.subTest(title=title):
                self.assertTrue(any(f"Labwatch: {title} - " in message["title"] for message in messages))
        monitoring, = [message for message in messages if "Labwatch: Monitoring - " in message["title"]]
        self.assertIn("service-telemetry-stale", monitoring["body"])
        self.assertIn("service-collection-failed", monitoring["body"])
        self.assertIn("failure_count=2", monitoring["body"])

        guest, = [message for message in messages if "Labwatch: Guest availability - " in message["title"]]
        with duckdb.connect(str(self.first / "state.duckdb"), read_only=True, config=_DB_OPTIONS) as db:
            active, last_seen, last_sent = db.execute("""
                SELECT active, last_seen_at, last_sent_at
                FROM alert_state WHERE incident_key = ?
            """, [f"guest_availability/{self.manifest['expected']['stopped_guest']}"]).fetchone()
        self.assertTrue(active)
        self.assertEqual(last_seen.isoformat(), self.manifest["report_at"])
        self.assertEqual(last_sent.isoformat(), guest["attempted_at"])
        self.assertGreater(last_seen, last_sent)

    def test_replay_outputs_exclude_fixture_credentials(self) -> None:
        markers = (*SECRET_MARKERS, "synthetic-demo", "demo-reader@demo-realm!demo-fixture")
        assert_produced_files_clean(self, self.first, markers)

    def test_replay_outputs_are_repeatable(self) -> None:
        for relative in ("report.md", "fake-ntfy.json", "demo.toml"):
            self.assertEqual((self.first / relative).read_bytes(), (self.second / relative).read_bytes())
        first_runs = sorted((self.first / "runs").glob("*.json"))
        second_runs = sorted((self.second / "runs").glob("*.json"))
        self.assertEqual(len(first_runs), sum("skipped" not in step for step in self.manifest["steps"]))
        self.assertEqual([path.name for path in first_runs], [path.name for path in second_runs])
        for first, second in zip(first_runs, second_runs, strict=True):
            self.assertEqual(first.read_bytes(), second.read_bytes())
        with (
            duckdb.connect(str(self.first / "analytics.duckdb"), read_only=True, config=_DB_OPTIONS) as first,
            duckdb.connect(str(self.second / "analytics.duckdb"), read_only=True, config=_DB_OPTIONS) as second,
        ):
            for table in ("collection_results", "pool_samples", "service_samples", "task_events", "backup_artifacts"):
                with self.subTest(table=table):
                    query = f"SELECT * FROM {table} ORDER BY ALL"
                    self.assertEqual(first.execute(query).fetchall(), second.execute(query).fetchall())


class DemoOutputTest(unittest.TestCase):
    def test_refuses_production_and_other_existing_data_directories(self) -> None:
        with TemporaryDirectory(dir=ROOT) as folder:
            root = Path(folder)
            default = root / "production-default"
            initialized = root / "production-custom"
            with RawStore(initialized).write_lock():
                pass
            alias = root / "data-alias"
            alias.symlink_to(initialized, target_is_directory=True)
            for path in (default, default / "child", initialized, initialized / "child", alias / "child"):
                with self.subTest(path=path), patch("labwatch.demo._PRODUCTION_DATA", default):
                    with redirect_stderr(StringIO()), self.assertRaises(SystemExit) as caught:
                        main(["demo", "--output-dir", str(path)])
                    self.assertEqual(caught.exception.code, 2)
            self.assertFalse(default.exists())
            self.assertEqual(list(initialized.iterdir()), [initialized / ".write.lock"])

    def test_rejects_external_configuration_without_reading_it(self) -> None:
        with patch("labwatch.cli.load_config") as load, redirect_stderr(StringIO()):
            with self.assertRaises(SystemExit) as caught:
                main(["--config", "production.toml", "demo"])
        self.assertEqual(caught.exception.code, 2)
        load.assert_not_called()
