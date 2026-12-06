"""Exercise the CLI, stage wiring, monitoring and heartbeat entirely offline."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb

from labwatch import forecast, heartbeat, notify, pipeline, quality
from labwatch.cli import main
from labwatch.collectors.base import (
    Command, CommandExchange, CommandResult, FixedClock, FixtureRunner, FixtureTransport,
    HTTPExchange, HTTPRequest, HTTPResponse,
)
from labwatch.collectors.http import ProbeRequest
from labwatch.config import SecretFile
from labwatch.models import ErrorCode
from labwatch.store import RawStore
from tests.test_pipeline import inventory, pve_exchange


ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2030, 1, 8, 12, tzinfo=UTC)
PROBE = "http://192.0.2.10/health"
HEARTBEAT = "https://example.com/heartbeat"
NTFY = "https://example.com/sample-topic"


class ScheduleTransport:
    def __init__(self, gets: tuple[HTTPExchange, ...], heartbeat_status: int = 204, ntfy_status: int = 204) -> None:
        self.gets = FixtureTransport(gets)
        self.posts: list[HTTPRequest] = []
        self.heartbeat_status = heartbeat_status
        self.ntfy_status = ntfy_status

    def request(self, request: HTTPRequest) -> HTTPResponse:
        if request.method == "POST":
            if request.url not in (HEARTBEAT, NTFY):
                raise AssertionError("unexpected delivery")
            self.posts.append(request)
            return HTTPResponse(self.heartbeat_status if request.url == HEARTBEAT else self.ntfy_status, b"", 1)
        return self.gets.request(request)


def exchanges(*, partial: bool = False, down: bool = False) -> tuple[HTTPExchange, ...]:
    gets = list(inventory())
    if partial:
        gets[0] = HTTPExchange(gets[0].request, error=ErrorCode.TIMEOUT, sensitive_headers=("Authorization",))
    return (*gets, HTTPExchange(ProbeRequest("GET", PROBE, max_response_bytes=16 * 1024),
                               HTTPResponse(503 if down else 200, b"", 1)))


def backup_exchanges(at: datetime, since: int) -> tuple[HTTPExchange, ...]:
    path = "nodes/sample-node/tasks?start=0"
    return (
        *inventory(), pve_exchange("cluster/backup", "artifact_jobs.json"),
        pve_exchange(f"{path}&limit=100&since={since}&until={int(at.timestamp())}&source=all", "tasks_empty.json"),
        pve_exchange(f"{path}&limit=1&until={since}&source=archive", "tasks_boundary.json"),
        exchanges()[-1],
    )


class ScheduleTest(unittest.TestCase):
    def setUp(self) -> None:
        for operation in ("socket.socket", "socket.getaddrinfo", "subprocess.Popen"):
            blocked = self.enterContext(patch(operation, side_effect=AssertionError("unexpected live I/O")))
            self.addCleanup(blocked.assert_not_called)
        self.enterContext(patch.object(
            SecretFile, "read", return_value="PVEAPIToken=sample-reader@sample-realm!sample-token=synthetic-fixture",  # privacy-gate: allow
        ))
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.path = self.directory / "config.toml"
        self.data = self.directory / "sample-data"
        self.store = RawStore(self.data)
        fixture = (ROOT / "tests/fixtures/config.toml").read_text(encoding="utf-8")
        self.config = fixture.replace('backup_jobs = ["sample-backup"]', "backup_jobs = []")
        for rule in ("pool-pressure", "backup-failure", "backup-absence", "stopped-backup-volume"):
            start = self.config.index(f'[[alerts]]\nid = "{rule}"')
            end = self.config.find("[[alerts]]", start + 1)
            self.config = self.config[:start] + (self.config[end:] if end != -1 else "")
        self.write_config(self.config.replace("consecutive_failures = 3", "consecutive_failures = 1"))

    def write_config(self, source: str) -> None:
        self.path.write_text(source, encoding="utf-8")

    def invoke(
        self, command: str, transport: ScheduleTransport, *, config_first: bool = False,
        clock: FixedClock = FixedClock(NOW), fixture_runner: FixtureRunner | None = None,
    ) -> tuple[int, str, str]:
        runner = fixture_runner if fixture_runner is not None else FixtureRunner((CommandExchange(
            Command(("zpool", "list", "-Hp", "-o", "name,size,alloc,free,health", "sample-pool")),
            CommandResult(0, b"sample-pool\t1000\t400\t600\tONLINE\n", b"", 1),
        ),))
        output, errors = StringIO(), StringIO()
        option = ["--config", str(self.path)]
        with redirect_stdout(output), redirect_stderr(errors):
            code = main([*option, command] if config_first else [command, *option],
                        clock=clock, http=transport, runner=runner)
        transport.gets.assert_exhausted()
        runner.assert_exhausted()
        return code, output.getvalue(), errors.getvalue()

    def test_collect_cli_uses_injected_io_and_clock(self) -> None:
        for config_first, partial in ((False, False), (True, True)):
            with self.subTest(config_first=config_first):
                transport = ScheduleTransport(exchanges(partial=partial))
                code, output, errors = self.invoke("collect", transport, config_first=config_first)
                self.assertEqual(code, int(partial))
                self.assertIn(f"source/proxmox: {'partial' if partial else 'success'}", output)
                self.assertEqual(errors, "")
                self.assertEqual(transport.posts, [])
        manifests = [self.store.read_manifest(path.stem) for path in (self.data / "runs").glob("*.json")]
        self.assertEqual({manifest["started_at"] for manifest in manifests}, {NOW.isoformat()})
        self.assertEqual({manifest["outcome"] for manifest in manifests}, {"success", "partial"})

    def test_collect_reuses_proven_task_cursor_on_next_run(self) -> None:
        self.write_config(self.config.replace("backup_jobs = []", 'backup_jobs = ["sample-backup"]'))
        floor = int(datetime(2030, 1, 1, tzinfo=UTC).timestamp())
        through = int(NOW.timestamp())
        for at, since in ((NOW, floor), (NOW + timedelta(minutes=15), through - 300)):
            with self.subTest(at=at):
                transport = ScheduleTransport(backup_exchanges(at, since))
                code, output, errors = self.invoke("collect", transport, clock=FixedClock(at))
                self.assertEqual(code, 0, output + errors)
        with duckdb.connect(str(self.data / "analytics.duckdb"), read_only=True) as db:
            self.assertEqual(db.execute("SELECT next_cursor FROM task_coverage ORDER BY next_cursor").fetchall(),
                             [(NOW,), (NOW + timedelta(minutes=15),)])

    def test_backup_absence_uses_the_completed_query_window(self) -> None:
        self.write_config(self.config.replace("backup_jobs = []", 'backup_jobs = ["sample-backup"]') + """
[[alerts]]
id = "backup-absence"
kind = "backup_missing"
entity = "sample-backup"
missing_days = 2
cooldown_seconds = 86400
""")
        at = NOW + timedelta(microseconds=500000)
        floor = int(datetime(2030, 1, 1, tzinfo=UTC).timestamp())
        transport = ScheduleTransport(backup_exchanges(at, floor))
        self.assertEqual(self.invoke("run", transport, clock=FixedClock(at)), (0, "", ""))
        incident, ping = transport.posts
        self.assertEqual((incident.url, ping.url), (NTFY, HEARTBEAT))
        self.assertIn(b"backup-absence", incident.body)
        self.assertIn(NOW.isoformat().encode(), incident.body)

    def test_full_sequence_delivers_service_incident_and_pings_once_after_unlock(self) -> None:
        transport = ScheduleTransport(exchanges(down=True))
        calls = []

        def watch(name, function):
            def watched(*args, **kwargs):
                calls.append(name)
                return function(*args, **kwargs)
            return watched

        deliver = heartbeat.deliver

        def after_stages(config, result, **kwargs):
            with self.store.write_lock():
                self.assertTrue(result.succeeded)
            return deliver(config, result, **kwargs)

        for module, name in ((pipeline, "collect"), (quality, "load"), (forecast, "run"),
                             (notify, "run"), (heartbeat, "deliver")):
            label = module.__name__.split(".")[-1]
            action = after_stages if module is heartbeat else getattr(module, name)
            self.enterContext(patch.object(module, name, side_effect=watch(label, action)))
        code, _, errors = self.invoke("run", transport)
        self.assertEqual((code, errors), (0, ""))
        self.assertEqual(calls, ["pipeline", "quality", "forecast", "notify", "heartbeat"])
        incident, ping = transport.posts
        self.assertEqual((incident.url, ping.url), (NTFY, HEARTBEAT))
        self.assertIn(b"service-state", incident.body)
        manifest_path, = (self.data / "runs").glob("*.json")
        self.assertEqual(json.loads(ping.body), {"run_id": manifest_path.stem, "completed_at": NOW.isoformat()})

    def test_partial_collection_still_delivers_monitoring_and_skips_ping(self) -> None:
        transport = ScheduleTransport(exchanges(partial=True))
        with patch.object(heartbeat, "deliver", wraps=heartbeat.deliver) as deliver:
            code, _, errors = self.invoke("run", transport)
        self.assertEqual(code, 1)
        self.assertIn("collect failed", errors)
        deliver.assert_called_once()
        self.assertFalse(deliver.call_args.args[1].collect_succeeded)
        incident, = transport.posts
        self.assertEqual(incident.url, NTFY)
        self.assertIn(b"collection-failures", incident.body)

    def test_collection_crash_still_evaluates_stale_evidence(self) -> None:
        self.assertEqual(self.invoke("collect", ScheduleTransport(exchanges()))[0], 0)
        transport = ScheduleTransport(())
        with patch.object(pipeline, "collect", side_effect=KeyError("synthetic private diagnostic")), \
             patch.object(heartbeat, "deliver", wraps=heartbeat.deliver) as deliver:
            code, _, errors = self.invoke("run", transport, clock=FixedClock(NOW + timedelta(hours=2)),
                                          fixture_runner=FixtureRunner(()))
        self.assertEqual(code, 1)
        self.assertIn("collect failed (KeyError)", errors)
        self.assertNotIn("synthetic private diagnostic", errors)
        deliver.assert_called_once()
        self.assertFalse(deliver.call_args.args[1].collect_succeeded)
        incident, = transport.posts
        self.assertEqual(incident.url, NTFY)
        self.assertIn(b"telemetry-stale", incident.body)

    def test_failed_check_still_delivers_monitoring_and_skips_ping(self) -> None:
        transport = ScheduleTransport(exchanges())
        as_of = FixedClock(NOW + timedelta(hours=2))
        load, send = quality.load, notify.run
        with patch.object(quality, "load", side_effect=lambda config, **_: load(config, clock=as_of)), \
             patch.object(notify, "run", side_effect=lambda config, **_: send(config, clock=as_of, http=transport)), \
             patch.object(heartbeat, "deliver", wraps=heartbeat.deliver) as deliver:
            code, _, errors = self.invoke("run", transport)
        self.assertEqual(code, 1)
        self.assertIn("check failed", errors)
        deliver.assert_called_once()
        self.assertTrue(deliver.call_args.args[1].collect_succeeded)
        self.assertFalse(deliver.call_args.args[1].check_succeeded)
        incident, = transport.posts
        self.assertEqual(incident.url, NTFY)
        self.assertIn(b"telemetry-stale", incident.body)

    def test_forecast_crash_still_delivers_alert_and_skips_ping(self) -> None:
        transport = ScheduleTransport(exchanges(down=True))
        with patch.object(forecast, "run", side_effect=RuntimeError("synthetic private diagnostic")):
            code, _, errors = self.invoke("run", transport)
        self.assertEqual(code, 1)
        self.assertEqual(errors, "labwatch: forecast failed (RuntimeError)\n")
        self.assertNotIn("synthetic private diagnostic", errors)
        self.assertEqual([request.url for request in transport.posts], [NTFY])

    def test_unavailable_telemetry_sends_explicit_monitoring_incident(self) -> None:
        transport = ScheduleTransport(exchanges())
        with patch.object(notify, "_run_locked", side_effect=duckdb.IOException("synthetic private diagnostic")):
            code, _, errors = self.invoke("run", transport)
        self.assertEqual(code, 1)
        self.assertEqual(errors, "labwatch: alert failed\n")
        incident, = transport.posts
        self.assertEqual(incident.url, NTFY)
        self.assertIn(b"telemetry_unavailable", incident.body)
        self.assertNotIn(b"synthetic private diagnostic", incident.body)

    def test_disabled_heartbeat_sends_nothing(self) -> None:
        self.write_config(self.config.replace("[heartbeat]\nenabled = true", "[heartbeat]\nenabled = false"))
        transport = ScheduleTransport(exchanges())
        with patch.object(heartbeat, "deliver", wraps=heartbeat.deliver) as deliver:
            self.assertEqual(self.invoke("run", transport), (0, "", ""))
        deliver.assert_called_once()
        self.assertEqual(transport.posts, [])

    def test_heartbeat_failure_returns_one_without_another_delivery(self) -> None:
        transport = ScheduleTransport(exchanges(), heartbeat_status=403)
        with patch.object(heartbeat, "deliver", wraps=heartbeat.deliver) as deliver:
            code, _, errors = self.invoke("run", transport)
        deliver.assert_called_once()
        self.assertEqual(code, 1)
        self.assertEqual(errors, "labwatch: heartbeat failed (http_403)\n")
        self.assertEqual([request.url for request in transport.posts], [HEARTBEAT])

    def test_alert_delivery_failure_withholds_heartbeat(self) -> None:
        transport = ScheduleTransport(exchanges(down=True), ntfy_status=403)
        with patch.object(heartbeat, "deliver", wraps=heartbeat.deliver) as deliver:
            code, _, errors = self.invoke("run", transport)
        deliver.assert_called_once()
        self.assertFalse(deliver.call_args.args[1].alert_succeeded)
        self.assertEqual((code, errors), (1, "labwatch: alert failed\n"))
        self.assertEqual([request.url for request in transport.posts], [NTFY])

    def test_invalid_run_config_exits_two_before_running_stages(self) -> None:
        self.write_config("[runtime]\n")
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit) as caught:
            main(["run", "--config", str(self.path)], clock=FixedClock(NOW))
        self.assertEqual(caught.exception.code, 2)
        self.assertFalse(self.data.exists())

    def test_lock_contention_fails_without_io_or_ping(self) -> None:
        transport = ScheduleTransport(())
        with self.store.write_lock(), patch.object(heartbeat, "deliver", wraps=heartbeat.deliver) as deliver:
            code, _, errors = self.invoke("run", transport, fixture_runner=FixtureRunner(()))
        deliver.assert_called_once()
        self.assertEqual(code, 1)
        self.assertIn("data directory is locked", errors)
        self.assertFalse(deliver.call_args.args[1].succeeded)
        self.assertEqual(transport.posts, [])
        self.assertFalse((self.data / "runs").exists())
