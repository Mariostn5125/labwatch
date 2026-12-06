"""Seeded parser, persistence, delivery, and command regressions using offline inputs."""

from concurrent.futures import ThreadPoolExecutor
from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
import ctypes
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import errno
from http.client import HTTPException
from io import StringIO
import json
import logging
from pathlib import Path
import random
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import duckdb

from labwatch import alerts, forecast, heartbeat, notify, pipeline, quality, report, store
from labwatch.cli import main
from labwatch.collectors import gpu, http, proxmox, proxmox_backups as backups, zfs
from labwatch.collectors.base import (
    Clock, CollectionContext, Command, CommandResult, FixedClock, FixtureRunner, FixtureTransport,
    HTTPRequest, HTTPResponse, IOFailure,
)
from labwatch.config import AlertConfig, AlertKind, SecretFile, load_config
from labwatch.models import ErrorCode, Observation, RawEnvelope

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "tests" / "fixtures" / "config.toml"
NOW = datetime(2030, 11, 3, 5, 5, tzinfo=UTC)
DB_OPTIONS = {"autoinstall_known_extensions": "false", "TimeZone": "UTC"}
PVE_AUTH = "PVEAPIToken=invented-reader@invented-realm!invented-identity=regression-q7vt-pve"  # privacy-gate: allow
PVE_IDENTITY, PVE_SECRET = PVE_AUTH.removeprefix("PVEAPIToken=").split("=")
NTFY_SECRET = "regression-q7vt-ntfy"
HEARTBEAT_PATH = "regression-q7vt-ping"
HEARTBEAT_QUERY = "regression-q7vt-query"
AUTH_VALUE = "regression-q7vt-header"
SECRET_MARKERS = (PVE_AUTH, PVE_SECRET, NTFY_SECRET, HEARTBEAT_PATH, HEARTBEAT_QUERY, AUTH_VALUE)


def assert_produced_files_clean(case: unittest.TestCase, directory: Path, markers: tuple[str, ...]) -> None:
    def scan(contents: bytes, origin: str) -> None:
        for marker in markers:
            case.assertFalse(marker.encode() in contents, f"credential marker in {origin}")

    parquet = []
    for path in directory.rglob("*"):
        if not path.is_file():
            continue
        scan(path.read_bytes(), path.name)
        if path.suffix == ".parquet":
            parquet.append(str(path))
        if path.suffix == ".duckdb":
            with duckdb.connect(str(path), read_only=True, config=DB_OPTIONS) as db:
                tables = db.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'").fetchall()
                for (table,) in tables:
                    quoted = table.replace('"', '""')
                    rows = db.execute(f'SELECT * FROM "{quoted}"').fetchall()
                    scan(json.dumps(rows, default=str).encode(), f"{path.name}/{table}")
    if parquet:
        with duckdb.connect(config=DB_OPTIONS) as db:
            rows = db.execute("SELECT * FROM read_parquet(?, hive_partitioning = false)", [parquet]).fetchall()
            scan(json.dumps(rows, default=str).encode(), "decoded Parquet")


type Reply = int | BaseException | Callable[[HTTPRequest], HTTPResponse]


class _Transport:
    def __init__(self, *replies: Reply) -> None:
        self.replies = iter(replies)
        self.requests: list[HTTPRequest] = []

    def request(self, request: HTTPRequest) -> HTTPResponse:
        self.requests.append(request)
        reply = next(self.replies)
        if isinstance(reply, BaseException):
            raise reply
        if callable(reply):
            return reply(request)
        return HTTPResponse(reply, b"", 0)


class OfflineCase(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.data = self.directory / "data"
        config = load_config(CONFIG)
        self.config = replace(config, runtime=replace(config.runtime, data_dir=self.data),
                              heartbeat=replace(config.heartbeat, enabled=False))
        self.raw = store.RawStore(self.data)
        self.clock = FixedClock(NOW)
        for target in ("socket.socket", "socket.getaddrinfo", "subprocess.Popen"):
            guard = self.enterContext(patch(target, side_effect=AssertionError("unexpected live I/O")))
            self.addCleanup(guard.assert_not_called)

    def cli(self, *args: str) -> tuple[int, str, str]:
        output, error = StringIO(), StringIO()
        with redirect_stdout(output), redirect_stderr(error):
            try:
                code = main(args, clock=self.clock)
            except SystemExit as exc:
                code = exc.code
        return code, output.getvalue(), error.getvalue()


class ParserTest(OfflineCase):
    def envelope(self, name: str) -> RawEnvelope:
        return RawEnvelope(record_id=f"record-{name}", run_id="run-parser", source_id=f"source/{name}",
                           collector=name, entity_id=None, collected_at=NOW, payload=None)

    def test_seeded_proxmox_numbers_and_wrong_shapes_are_typed(self) -> None:
        rng = random.Random(82731)
        envelope = self.envelope("proxmox")
        prefix = '{"data":{"memory":{"used":2,"total":8},"uptime":0,"cpu":'
        invalid = (
            "NaN", "Infinity", "-Infinity", "-0.01", "1.000000000000000000000000001", "1e-500",
            "9" * 5000, '"０.５"', "true", "[]", "{}", "null", '{"value":0}',
        )
        for field in [*invalid, *(rng.choice(invalid) for _ in range(120))]:
            with self.assertRaises(proxmox.ParseError):
                proxmox.parse_node_status(prefix + field + "}}", node="sample-node", envelope=envelope)
        valid = prefix + "0.5}}"
        for payload in [valid[:rng.randrange(len(valid))] for _ in range(80)] + [
            None, 2, b"\xff", "[", "[" * 1500, '{"data": [], "data": {}}',
            valid.replace('"total":8', f'"total":{2**64}'),
        ]:
            with self.assertRaises(proxmox.ParseError):
                proxmox.parse_node_status(payload, node="sample-node", envelope=envelope)
        for _ in range(50):
            percent = rng.randrange(101)
            record, = proxmox.parse_node_status(prefix + f"{percent / 100}" + "}}",
                                               node="sample-node", envelope=envelope)
            self.assertAlmostEqual(dict(record.values)["cpu_percent"], percent)
        row = dict(upid="sample-task", type="vzdump", starttime=20, id="9" * 5000)
        with self.assertRaises(proxmox.ParseError):
            proxmox.parse_tasks(json.dumps({"data": [row]}), node="sample-node", envelope=envelope)
        with self.assertRaises(proxmox.ParseError):
            proxmox.parse_backup_jobs(json.dumps({"data": [{"id": "sample-job", "vmid": row["id"]}]}),
                                      envelope=envelope)
        with self.assertRaises(proxmox.ParseError):
            proxmox.parse_storage(json.dumps({"data": [
                dict(storage="sample-pool", active=1, enabled=1, total=100, used=80, avail=50),
            ]}), node="sample-node", envelope=envelope)

    def test_redaction_cannot_choose_duplicate_json_values_or_round_an_invalid_fraction(self) -> None:
        request = HTTPRequest("GET", "https://example.com", (("Authorization", PVE_AUTH),))
        context = CollectionContext("run-parser", self.config, self.clock, FixtureTransport(()), FixtureRunner(()))
        for cpu in ('"cpu":0.2,"cpu":0.8', '"cpu":1.00000000000000000000001'):
            payload = '{"Authorization":' + json.dumps(PVE_AUTH) + (
                ',"data":{"memory":{"used":2,"total":8},"uptime":0,' + cpu + '}}'
            )
            envelope = context.envelope(source_id=proxmox.SOURCE_ID, collector=proxmox.COLLECTOR,
                                        entity_id=None, sequence=0, payload=payload, request=request)
            self.assertFalse(PVE_SECRET in envelope.payload)
            with self.assertRaises(proxmox.ParseError):
                proxmox.parse_node_status(envelope.payload, node="sample-node", envelope=envelope)

    def test_seeded_command_rows_never_publish_invalid_counters(self) -> None:
        rng = random.Random(31014)
        pool = "sample-pool"
        zfs_envelope = self.envelope("zfs")
        gpu_envelope = self.envelope("gpu")
        first = "GPU-00000000-0000-0000-0000-000000000001"
        second = "GPU-00000000-0000-0000-0000-000000000002"
        good_gpu = f'0, {first}, "Sample GPU, Mk I", 10, 2, 8, 34, 60'
        zpool = f"{pool}\t100\t20\t80\tONLINE"
        bad_values = ("-1", "nan", "Infinity", "Ⅳ", "１", "1e3", "2.5", "9" * 5000, str(2**64))
        for number in [*bad_values, *(rng.choice(bad_values) for _ in range(100))]:
            outcome = zfs.parse_zpool_output(f"{pool}\t100\t{number}\t80\tONLINE",
                                             pools=(pool,), envelope=zfs_envelope)
            self.assertFalse(outcome.observations)
            self.assertTrue(outcome.errors)
            outcome = gpu.parse_nvidia_smi_output(f"0,{first},Sample GPU,20,{number},8,34,60", envelope=gpu_envelope)
            self.assertFalse(outcome.observations)
            self.assertTrue(outcome.errors)
        for payload in [None, [], zpool[:12], zpool + "\n" + zpool, (zpool + "\n" + zpool[:-1]).encode() + b"\xff"]:
            outcome = zfs.parse_zpool_output(payload, pools=(pool,), envelope=zfs_envelope)
            self.assertFalse(outcome.observations)
            self.assertTrue(outcome.errors)
        for payload in (None, {}, "0," + first, good_gpu + "\n" + good_gpu,
                        good_gpu + "\n" + good_gpu.replace(first, second),
                        good_gpu.replace(", 2, 8", f", 2, {2**44}"),
                        good_gpu.replace(", 60", ", 0." + "0" * 500 + "1")):
            outcome = gpu.parse_nvidia_smi_output(payload, envelope=gpu_envelope)
            self.assertFalse(outcome.observations)
            self.assertTrue(outcome.errors)
        good, = gpu.parse_nvidia_smi_output(good_gpu, envelope=gpu_envelope).observations
        self.assertEqual(dict(good.values)["memory_used_bytes"], 2 * 2**20)

    def test_seeded_vzdump_sizes_and_timestamp_ambiguity(self) -> None:
        rng = random.Random(47220)
        envelope = self.envelope("proxmox")

        def guests(*texts: str) -> tuple[backups.GuestBackup, ...]:
            payload = json.dumps({"data": [{"n": n, "t": text} for n, text in enumerate(texts, 1)]})
            return backups.parse_guest_backups(backups.parse_log_page(payload, envelope))

        def log(size: str, *times: str) -> tuple[backups.GuestBackup, ...]:
            return guests("Starting Backup of VM 101 (qemu)", "status = stopped", *times,
                          f"archive file size: {size}", "Finished Backup of VM 101 (00:05:00)")

        for unknown in ("-1 GiB", "1,5 MB", "0.5 bytes", "NaN bytes", "Infinity GB", "9" * 5000 + " B",
                        "1e9 B", "１ MiB", f"{2**64} B", "10 widgets"):
            item, = log(unknown)
            self.assertIsNone(item.size)
            self.assertIsNotNone(item.size_reason)
        for _ in range(70):
            amount = rng.randrange(100_000)
            unit, factor = rng.choice((("KB", 1000), ("MiB", 2**20), ("B", 1)))
            item, = log(f"{amount}{rng.choice([' ', ''])}{unit}")
            self.assertEqual(item.size, amount * factor)
            self.assertIsNone(item.size_reason)

        def task(start: datetime, end: datetime) -> Observation:
            return Observation(raw_record_id=envelope.record_id, run_id=envelope.run_id, source_id=proxmox.SOURCE_ID,
                               collector=proxmox.COLLECTOR, entity_id="sample-task", collected_at=NOW,
                               kind="task_event", values=(("node_id", "sample-node"), ("result", "success"),
                                                         ("started_at", start.isoformat()), ("ended_at", end.isoformat())))

        def artifact(item: tuple[backups.GuestBackup, ...], start: datetime, end: datetime) -> dict:
            row, = backups.enrich_artifacts(task(start, end), item, (), (), 1800, logs_complete=True)
            return dict(row.values)

        start = datetime(2030, 11, 2, 23, 58, tzinfo=UTC)
        end = start + timedelta(minutes=5)
        crossing = log("1 MiB", "Backup started at 2030-11-02 23:58:00", "Backup finished at 2030-11-03 00:03:00")
        self.assertEqual((artifact(crossing, start, end)["started_at"], artifact(crossing, start, end)["ended_at"]),
                         (start.isoformat(), end.isoformat()))
        dst = log("1 MiB", "Backup started at 2030-11-03 01:05:00", "Backup finished at 2030-11-03 01:10:00")
        self.assertEqual(artifact(dst, NOW - timedelta(hours=2), NOW)["start_time_reason"],
                         "ambiguous_log_time_offset")
        for timestamp in ("2030-11-02", "2030-11-02T23:57:00+00:00", "", "2030-11-02T23:60:00+00:00"):
            derived = artifact(log("1 MiB", f"Backup started at {timestamp}"), start, end)
            self.assertIsNone(derived["started_at"])
            self.assertIsNone(derived["ended_at"])
            self.assertEqual(derived["guest_state_at_backup"], "unknown")
        conflicting = log("1 MiB", "Backup started at 2030-11-02T23:58:00Z",
                          "Backup finished at 2030-11-03T00:01:00Z", "Backup finished at 2030-11-03T00:02:00Z")
        self.assertEqual(artifact(conflicting, start, end)["end_time_reason"], "conflicting_backup_ends")
        backwards = log("1 MiB", "Backup started at 2030-11-03T00:02:00Z", "Backup finished at 2030-11-03T00:01:00Z")
        self.assertEqual(artifact(backwards, start, end)["end_time_reason"], "invalid_backup_end")
        (truncated,) = guests("Starting Backup of VM 101 (qemu)", "archive file size: unknown",
                              "archive file size: 2 MiB", "Finished Backup of VM 101 (00:05:")
        self.assertEqual((truncated.size, truncated.size_reason, truncated.result),
                         (None, "conflicting_sizes", "unknown"))

    def test_http_probe_ignores_body_bytes_but_rejects_bad_type_and_size(self) -> None:
        rng = random.Random(27631)
        bodies = [b"", b'{"value":NaN,"value":Infinity', b"\xff", b"x" * http.MAX_RESPONSE_BYTES]
        bodies.extend(rng.randbytes(rng.randrange(500)) for _ in range(45))
        bodies.extend([b"x" * (http.MAX_RESPONSE_BYTES + 1), True, {"body": "sample"}, "wrong type"])
        for body in bodies:
            transport = _Transport(lambda request: HTTPResponse(200, body, 1))
            context = CollectionContext("probe-run", self.config, self.clock, transport, FixtureRunner(()))
            result = http.HTTPCollector().collect(context)
            if not isinstance(body, bytes):
                self.assertEqual(result.error_code, ErrorCode.INVALID_RESPONSE)
                self.assertFalse(result.observations)
            else:
                record, = result.observations
                self.assertEqual(dict(record.values)["healthy"], len(body) <= http.MAX_RESPONSE_BYTES)
                self.assertEqual(json.loads(result.envelopes[0].payload)["response_size_bytes"], len(body))


def _incident(entity: str, *reasons: alerts.AlertReason, cooldown: int = 20) -> alerts.Incident:
    return alerts.Incident(f"service_availability/{entity}", entity, alerts.ProblemFamily.SERVICE_AVAILABILITY,
                           reasons or (alerts.AlertReason("service-down", "service_down", entity, (), (NOW,)),), cooldown)


class SecretsTest(OfflineCase):
    def test_credentials_stay_out_of_exceptions_streams_logs_and_persisted_outputs(self) -> None:
        auth_file = SecretFile(self.directory / "fixture-auth.txt")
        ntfy_file = SecretFile(self.directory / "fixture-ntfy.txt")
        config = replace(self.config, proxmox=replace(self.config.proxmox, token_file=auth_file),
                         ntfy=replace(self.config.ntfy, token_file=ntfy_file))
        heartbeat_url = f"https://example.com/{HEARTBEAT_PATH}?key={HEARTBEAT_QUERY}"
        config = replace(config, heartbeat=replace(config.heartbeat, enabled=True, url=heartbeat_url))
        output, errors, logs = StringIO(), StringIO(), StringIO()
        handler = logging.StreamHandler(logs)
        logging.getLogger().addHandler(handler)
        self.addCleanup(logging.getLogger().removeHandler, handler)

        def reply(request: HTTPRequest) -> HTTPResponse:
            if request.url.startswith("https://example.com:8006"):
                auth = dict(request.headers)["authorization"]
                self.assertEqual(auth, PVE_AUTH)
                if request.url.endswith("/status"):
                    body = json.dumps({
                        "data": {"cpu": 0.1, "memory": {"used": 2, "total": 8}, "uptime": 0},
                        "authorization": auth, "echo": PVE_SECRET, "identity": PVE_IDENTITY,
                    }).encode()
                    return HTTPResponse(200, body, 1)
                if request.url.endswith("/qemu"):
                    return HTTPResponse(403, f'{{"authorization": "{auth}", truncated'.encode(), 1)
                if request.url.endswith("/lxc"):
                    raise ValueError(f"{request.url} {dict(request.headers)}")
                return HTTPResponse(200, b'{"data":[]}', 1)
            return HTTPResponse(503, f"Authorization: {AUTH_VALUE}".encode(), 1)

        class Runner:
            def run(self, command: Command) -> CommandResult:
                return CommandResult(0, b"sample-pool\t100\t60\t40\tONLINE\n",
                                     f"Proxy-Authorization: {AUTH_VALUE}".encode(), 1)

        def read(secret: SecretFile) -> str:
            return PVE_AUTH if secret == auth_file else NTFY_SECRET

        def reject(request: HTTPRequest) -> HTTPResponse:
            self.assertEqual(dict(request.headers)["authorization"], f"Bearer {NTFY_SECRET}")
            raise ValueError(f"{request.url} {dict(request.headers)}")

        ping = _Transport(HTTPException(heartbeat_url))
        transport = _Transport(reply, reply, reply, reply, reply)
        with patch.object(SecretFile, "read", read), redirect_stdout(output), redirect_stderr(errors):
            context = CollectionContext("run-secrets", config, self.clock, transport, Runner())
            results = pipeline.collect(context)
            delivery = notify.run(config, clock=self.clock, http=_Transport(reject))
            ping_result = heartbeat.deliver(config, heartbeat.RunResult("run-secrets", NOW, True, True, True, True),
                                            http=ping)
            destination = self.data / "report.md"
            markdown = report.run(config, clock=self.clock, output=destination)
            with patch("labwatch.notify.HTTPSConnection", side_effect=ValueError(f"Bearer {NTFY_SECRET}")):
                with self.assertRaises(IOFailure) as caught:
                    notify._NtfyTransport().request(HTTPRequest("POST", "https://example.com/sample-topic"))
            self.assertIsNone(caught.exception.__context__)
            self.assertEqual(caught.exception.code, ErrorCode.INVALID_RESPONSE)
        self.assertTrue(delivery.failures)
        self.assertIn(ErrorCode.INVALID_RESPONSE, {error.code for error in results[0].errors})
        self.assertEqual(ping_result.error_code, ErrorCode.INVALID_RESPONSE.value)
        self.assertEqual(ping.requests[0].url, heartbeat_url)
        rendered = " ".join((output.getvalue(), errors.getvalue(), logs.getvalue(), repr(config),
                             repr(results), repr(delivery), repr(ping_result), repr(caught.exception), markdown))
        self.assertIn(PVE_IDENTITY, results[0].envelopes[0].payload)
        for marker in SECRET_MARKERS:
            self.assertFalse(marker in rendered)
        assert_produced_files_clean(self, self.data, SECRET_MARKERS)

    def test_rejected_heartbeat_query_does_not_echo_path_or_query(self) -> None:
        source = CONFIG.read_text(encoding="utf-8").replace(
            "https://example.com/heartbeat", f"https://example.com/{HEARTBEAT_PATH}?key={HEARTBEAT_QUERY}",
        )
        path = self.directory / "config.toml"
        path.write_text(source, encoding="utf-8")
        code, stdout, stderr = self.cli("check", "--config", str(path))
        self.assertEqual((code, stdout), (2, ""))
        self.assertIn("heartbeat.url", stderr)
        for marker in (HEARTBEAT_PATH, HEARTBEAT_QUERY):
            self.assertFalse(marker in stderr)


class StorageTest(OfflineCase):
    def test_interrupted_parquet_publish_and_enospc_leave_a_rebuildable_run(self) -> None:
        from tests.test_store_raw import sample_result

        at = datetime(2026, 1, 2, 23, 58, tzinfo=UTC)
        result = sample_result("interrupted-run")

        def crash_before_rename(temporary: Path, destination: Path) -> None:
            self.assertTrue(temporary.read_bytes().startswith(b"PAR1"))
            self.assertFalse(destination.exists())
            raise KeyboardInterrupt

        with self.assertRaises(KeyboardInterrupt):
            with self.raw.start_run(result.run_id, started_at=at, expected_collectors=("proxmox",)) as run:
                with patch("labwatch.store._rename_new", side_effect=crash_before_rename):
                    run.write_result(result)
        manifest = self.raw.read_manifest(result.run_id)
        self.assertEqual(manifest["outcome"], "in_progress")
        self.assertTrue(manifest["pending_parts"])
        self.assertEqual(self.raw.raw_files(), ())
        self.assertFalse(list(self.data.rglob("*.tmp")))
        snapshot, _ = quality.load(self.config, clock=FixedClock(at + timedelta(minutes=5)))
        with duckdb.connect(str(snapshot), read_only=True, config=DB_OPTIONS) as db:
            self.assertEqual(db.execute("SELECT run_id, outcome FROM collection_runs").fetchall(),
                             [(result.run_id, "in_progress")])

        later = sample_result("disk-full-run")
        with self.raw.start_run(later.run_id, started_at=at, expected_collectors=("proxmox",)) as run:
            with patch("labwatch.store._rename_new", side_effect=OSError(errno.ENOSPC, "synthetic disk full")):
                with self.assertRaises(OSError) as caught:
                    run.write_result(later)
                self.assertEqual(caught.exception.errno, errno.ENOSPC)
            self.assertEqual(self.raw.raw_files(), ())
            with patch("labwatch.store.os.fsync", side_effect=[None, None, OSError(errno.ENOSPC, "disk full")]):
                with self.assertRaises(OSError) as caught:
                    run.write_result(later)
                self.assertEqual(caught.exception.errno, errno.ENOSPC)
            self.assertEqual(self.raw.raw_files(), ())
            self.assertEqual(len(run.write_result(later)), 1)
            run.finish(at + timedelta(minutes=5))
        self.assertFalse(self.raw.read_manifest(later.run_id)["pending_parts"])
        self.assertFalse(list(self.data.rglob("*.tmp")))

    def test_concurrent_alias_writers_duplicate_run_ids_and_backward_completion(self) -> None:
        alias = self.directory / "data-alias"
        alias.symlink_to(self.data, target_is_directory=True)
        other = store.RawStore(alias)

        def attempt() -> None:
            with other.start_run("same-run", started_at=NOW, expected_collectors=()):
                self.fail("competing writer acquired the lock")

        with self.raw.start_run("same-run", started_at=NOW, expected_collectors=()) as run:
            with ThreadPoolExecutor(max_workers=1) as pool:
                with self.assertRaises(store.DataDirectoryLockedError):
                    pool.submit(attempt).result(timeout=5)
            with self.assertRaisesRegex(ValueError, "precedes start"):
                run.finish(NOW - timedelta(seconds=1))
            self.assertEqual(self.raw.read_manifest("same-run")["outcome"], "in_progress")
            run.finish(NOW)
        before = (self.data / "runs" / "same-run.json").read_bytes()
        with self.assertRaises(FileExistsError):
            attempt()
        self.assertEqual((self.data / "runs" / "same-run.json").read_bytes(), before)

    def test_rename_fallback_publishes_without_overwriting(self) -> None:
        def unavailable(*args) -> int:
            ctypes.set_errno(error)
            return -1

        temporary, destination = self.directory / "part.tmp", self.directory / "part.parquet"
        for error in (errno.EINVAL, errno.ENOSYS, errno.EOPNOTSUPP):
            with self.subTest(error=error), patch("labwatch.store._renameat2", side_effect=unavailable):
                temporary.write_bytes(b"synthetic part")
                store._rename_new(temporary, destination)
                temporary.unlink()
                temporary.write_bytes(b"competing part")
                with self.assertRaises(FileExistsError):
                    store._rename_new(temporary, destination)
                self.assertEqual(destination.read_bytes(), b"synthetic part")
                destination.unlink()
        with patch("labwatch.store._renameat2", None):
            store._rename_new(temporary, destination)
        self.assertEqual(destination.read_bytes(), b"competing part")

    def test_deleted_analytics_preserves_expectations_and_corruption_alerts(self) -> None:
        rule = AlertConfig("offline-stale", AlertKind.DATA_STALE, "source/http", 20, max_age_seconds=60)
        config = replace(self.config, alerts=(rule,))
        first = alerts.run(config, clock=self.clock)
        self.assertFalse(first.incidents)
        analytics = self.data / "analytics.duckdb"
        analytics.unlink()
        later = FixedClock(NOW + timedelta(minutes=2))
        restored = alerts.run(config, clock=later)
        self.assertEqual([item.key for item in restored.incidents], ["monitoring/source/http"])
        self.assertIn("analytics_database_missing", {item.rule for item in restored.quality_results})
        with duckdb.connect(str(analytics), read_only=True, config=DB_OPTIONS) as db:
            first_expected, = db.execute("""
                SELECT first_expected_at FROM monitoring_expectations WHERE entity_id = 'sample-service'
            """).fetchone()
        self.assertEqual(first_expected, NOW)
        sent = _Transport(204)
        self.assertEqual(notify.run(config, clock=later, http=sent).sent, 1)
        self.assertIn(b"offline-stale", sent.requests[0].body)
        analytics.write_bytes(b"synthetic unreadable analytics database")
        unavailable = _Transport(204)
        result = notify.run(config, clock=later, http=unavailable)
        self.assertTrue(result.evaluation_failed)
        self.assertEqual(result.sent, 1)
        self.assertIn(b"telemetry-unavailable", unavailable.requests[0].body)
        self.assertEqual(analytics.read_bytes(), b"synthetic unreadable analytics database")

    def test_corrupt_delivery_state_fails_closed_and_report_exposes_gap(self) -> None:
        self.data.mkdir()
        state = self.data / "state.duckdb"
        state.write_bytes(b"synthetic unreadable state database")
        transport = _Transport()
        with self.assertRaises(duckdb.Error):
            notify.run(self.config, clock=self.clock, http=transport)
        self.assertEqual(transport.requests, [])
        self.assertIn("Alert delivery history is unavailable.", report.run(self.config, clock=self.clock))
        self.assertEqual(state.read_bytes(), b"synthetic unreadable state database")


class DeliveryTest(OfflineCase):
    def deliver(self, incidents: tuple[alerts.Incident, ...], transport: _Transport, *,
                at: datetime = NOW, clock: Clock | None = None,
                sleep: Callable[[float], None] = lambda _delay: None) -> notify.DeliveryResult:
        with patch("labwatch.notify._run_locked", return_value=alerts.AlertEvaluation(incidents, (), ())):
            return notify.run(self.config, http=transport, clock=clock or FixedClock(at), sleep=sleep)

    def test_statuses_and_slow_response_keep_stable_pending_delivery(self) -> None:
        incident = _incident("service-a")
        transport = _Transport(302, 401, 429, 503, TimeoutError("synthetic slow response"), 204)
        delays: list[float] = []
        for status in ("http_302", "http_401", "timeout"):
            result = self.deliver((incident,), transport, sleep=delays.append)
            failure, = result.failures
            self.assertEqual(failure.code, status)
        self.assertEqual(delays, [1.0, 2.0])
        connection = Mock()
        connection.getresponse.side_effect = TimeoutError("synthetic slow response")
        with patch("labwatch.notify.HTTPSConnection", return_value=connection) as connect:
            with self.assertRaises(IOFailure) as caught:
                notify._NtfyTransport().request(HTTPRequest("POST", "https://example.com/sample-topic",
                                                            timeout_seconds=0.25))
        self.assertEqual(caught.exception.code, ErrorCode.TIMEOUT)
        connect.assert_called_once_with("example.com", timeout=0.25)
        connection.close.assert_called_once()
        self.assertEqual(self.deliver((incident,), transport).sent, 1)
        self.assertEqual(len(transport.requests), 6)
        self.assertEqual(len({request.body for request in transport.requests}), 1)

    def test_delivery_clock_rollback_and_flapping_respect_exact_cooldown(self) -> None:
        class MovingClock:
            instant = NOW

            def now(self) -> datetime:
                return self.instant

        clock = MovingClock()

        def accepted(request: HTTPRequest) -> HTTPResponse:
            clock.instant = NOW - timedelta(seconds=600)
            return HTTPResponse(204, b"", 0)

        incident = _incident("service-a")
        transport = _Transport(accepted, 204)
        self.assertEqual(self.deliver((incident,), transport, clock=clock).sent, 1)
        self.deliver((), transport, at=clock.instant)
        with duckdb.connect(str(self.data / "state.duckdb"), read_only=True, config=DB_OPTIONS) as db:
            self.assertEqual(db.execute("SELECT active, last_seen_at, last_sent_at FROM alert_state").fetchall(),
                             [(True, NOW, NOW)])
        self.deliver((), transport, at=NOW + timedelta(seconds=1))
        self.assertEqual(self.deliver((incident,), transport, at=NOW + timedelta(seconds=19, microseconds=999999)).suppressed, 1)
        self.assertEqual(self.deliver((incident,), transport, at=NOW + timedelta(seconds=20)).sent, 1)
        self.assertEqual(len(transport.requests), 2)
        self.deliver((), transport, at=NOW + timedelta(seconds=60))
        self.assertEqual(self.deliver((incident,), transport, at=NOW + timedelta(seconds=59)).suppressed, 1)
        with duckdb.connect(str(self.data / "state.duckdb"), read_only=True, config=DB_OPTIONS) as db:
            self.assertEqual(db.execute("SELECT active FROM alert_state").fetchall(), [(False,)])

    def test_many_grouped_reasons_are_bounded_and_restart_resumes_pending_only(self) -> None:
        rules = tuple(AlertConfig(f"rule-{i:03d}", AlertKind.SERVICE_DOWN, "sample-service", 20) for i in range(90))
        with duckdb.connect(config=DB_OPTIONS) as db:
            quality.create_results(db)
            db.execute("""
                CREATE TABLE service_samples AS
                SELECT 'source/http' AS source_id, 'sample-service' AS entity_id,
                    ?::TIMESTAMPTZ AS collected_at, NULL::TIMESTAMPTZ AS observed_at,
                    false AS healthy, 200 AS expected_status, 503 AS status_code, 'http_status' AS error_code
            """, [NOW])
            group, = alerts.evaluate(db, replace(self.config, alerts=rules), as_of=NOW).incidents
        self.assertEqual(len(group.reasons), len(rules))
        group = replace(group, reasons=tuple(replace(reason, observed=(("detail", "état" * 25),))
                                             for reason in group.reasons))
        incidents = (group, *(_incident(f"service-b-{i:03d}") for i in range(40)))
        first = _Transport(204, KeyboardInterrupt())
        with self.assertRaises(KeyboardInterrupt):
            self.deliver(incidents, first)
        retry = _Transport(*([204] * 40))
        result = self.deliver(incidents, retry)
        self.assertEqual((result.sent, result.suppressed, result.failures), (40, 1, ()))
        self.assertEqual(first.requests[1].body, retry.requests[0].body)
        payload = first.requests[0].body
        self.assertLessEqual(len(payload), 4096)
        self.assertIn("état".encode(), payload)
        self.assertIn(b"Additional reasons omitted", payload)
        self.assertIn(b"Delivery ID: ", payload)
        self.assertEqual(len({request.body for request in [first.requests[0], *retry.requests]}), 41)
        with duckdb.connect(str(self.data / "state.duckdb"), read_only=True, config=DB_OPTIONS) as db:
            self.assertEqual(db.execute("SELECT count(*), count(sent_at) FROM alert_outbox").fetchone(), (41, 41))


class ForecastAndCLITest(OfflineCase):
    def test_seeded_forecast_regimes_are_bounded_and_explicit(self) -> None:
        rng = random.Random(69271)
        config = replace(self.config, runtime=replace(self.config.runtime, collection_interval_seconds=86400))
        day = timedelta(days=1)
        target = forecast.Forecast("zfs/sample-pool", NOW, NOW - 30 * day)

        def estimate(values: list[int], capacity: int = 1000) -> forecast.Forecast:
            samples = [forecast._Sample(NOW - (len(values) - 1 - index) * day, used, capacity)
                       for index, used in enumerate(values)]
            return forecast._estimate(target, samples, config).forecast

        self.assertEqual(estimate([30] * 14).reason, "not_growing")
        self.assertEqual(estimate(list(range(50, 20, -2))).reason, "not_growing")
        self.assertEqual(estimate([25]).reason, "insufficient_data")
        self.assertEqual(estimate([1000]).full_at, NOW)
        shift = estimate([80 + index for index in range(12)] + [790, 792])
        self.assertEqual((shift.reason, shift.sample_count, shift.full_at), ("usage_discontinuity", 2, None))
        for _ in range(30):
            noisy = [100 + 5 * index + rng.randrange(-10, 11) for index in range(14)]
            fit = estimate(noisy)
            self.assertGreater(fit.daily_rate_bytes, 0)
            self.assertGreater(fit.full_at, NOW)
        expanded = [forecast._Sample(NOW - (9 - index) * day, 100 + index * 10, 1000) for index in range(10)]
        expanded[-1] = forecast._Sample(NOW, 5000, 10_000)
        fit = forecast._estimate(target, expanded, config).forecast
        self.assertEqual((fit.reason, fit.sample_count, fit.full_at), ("insufficient_data", 1, None))

    def test_forecast_does_not_select_an_arbitrary_conflicting_latest_reading(self) -> None:
        config = replace(self.config, proxmox=replace(self.config.proxmox, storage_pools=()))
        with duckdb.connect(config=DB_OPTIONS) as db:
            db.execute("""
                CREATE TABLE pool_samples (entity_id VARCHAR, source_id VARCHAR, collected_at TIMESTAMPTZ,
                    observed_at TIMESTAMPTZ, used_bytes UBIGINT, total_bytes UBIGINT)
            """)
            for collected, used in ((NOW, 1000), (NOW + timedelta(seconds=1), 900)):
                db.execute("INSERT INTO pool_samples VALUES ('zfs/sample-pool', 'source/zfs', ?, ?, ?, 1000)",
                           [collected, NOW, used])
            (estimate,) = forecast.evaluate(db, config, as_of=NOW)
        self.assertEqual((estimate.forecast.reason, estimate.forecast.full_at), ("ambiguous_sample", None))

    def test_cli_fails_safely_on_bad_args_config_and_demo_aliases(self) -> None:
        path = self.directory / "config.toml"
        for args in ((), ("sample-command",), ("check",), ("report", "--output"), ("check", "--bad-option"),
                     ("check", "--config", str(path))):
            code, output, error = self.cli(*args)
            self.assertEqual((code, output), (2, ""))
            self.assertIn("error:", error)
        with patch.object(Path, "open", side_effect=PermissionError("synthetic unreadable configuration")):
            code, _, error = self.cli("check", "--config", str(path))
        self.assertEqual(code, 2)
        self.assertNotIn("synthetic unreadable configuration", error)
        source = CONFIG.read_text(encoding="utf-8")
        path.write_text("extra_key = true\n" + source, encoding="utf-8")
        self.assertIn("unknown keys", self.cli("check", "--config", str(path))[2])
        path.write_text("nested = " + "[" * 1600 + "1" + "]" * 1600, encoding="utf-8")
        code, _, error = self.cli("check", "--config", str(path))
        self.assertEqual(code, 2)
        self.assertIn("cannot read valid TOML", error)

        self.data.mkdir()
        alias = self.directory / "sample-data"
        alias.symlink_to(self.data, target_is_directory=True)
        path.write_text(source, encoding="utf-8")
        self.assertEqual(load_config(path.relative_to(ROOT)).runtime.data_dir, alias)
        self.cli("check", "--config", str(path.relative_to(ROOT)))
        self.assertTrue((self.data / "analytics.duckdb").is_file())
        for dest in (alias, alias / "new-demo"):
            self.assertEqual(self.cli("demo", "--output-dir", str(dest))[0], 2)
        with patch("labwatch.demo.gettempdir", return_value=str(alias)), patch("labwatch.demo.mkdtemp") as create:
            self.assertEqual(self.cli("demo")[0], 2)
            create.assert_not_called()
        self.assertFalse((self.data / "new-demo").exists())
