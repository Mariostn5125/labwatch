"""Offline collection orchestration through the real collectors and Parquet store."""

from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import duckdb

from labwatch.collectors.base import (
    CollectionContext, Collector, Command, CommandExchange, CommandResult, FixedClock,
    FixtureRunner, FixtureTransport, HTTPExchange, HTTPRequest, HTTPResponse,
)
from labwatch.collectors.http import ProbeRequest
from labwatch.collectors.proxmox import ProxmoxCollector, TaskHistory
from labwatch.collectors.proxmox_backups import BackupEnrichment
from labwatch.config import SecretFile, load_config
from labwatch.models import CollectionOutcome, ErrorCode
from labwatch.pipeline import collect
from labwatch.store import RawStore


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
NOW = datetime(2030, 1, 8, 12, tzinfo=UTC)
INVENTORY = (
    ("status", "node_status.json"), ("qemu", "qemu.json"),
    ("lxc", "lxc.json"), ("storage", "storage.json"),
)


def pve_exchange(path: str, fixture: str) -> HTTPExchange:
    return HTTPExchange(
        HTTPRequest("GET", "https://example.com:8006/api2/json/" + path,
                    headers=(("Accept", "application/json"),)),
        HTTPResponse(200, (FIXTURES / "proxmox" / fixture).read_bytes(), 1),
        sensitive_headers=("Authorization",),
    )


def inventory(lxc: str = "lxc.json") -> tuple[HTTPExchange, ...]:
    return tuple(pve_exchange(
        f"nodes/sample-node/{endpoint}", lxc if endpoint == "lxc" else fixture,
    ) for endpoint, fixture in INVENTORY)


class PipelineTest(unittest.TestCase):
    def setUp(self) -> None:
        for target in ("socket.socket", "socket.getaddrinfo", "subprocess.Popen"):
            self.enterContext(patch(target, side_effect=AssertionError("live I/O is forbidden")))
        self.enterContext(patch.object(
            SecretFile, "read", return_value="PVEAPIToken=sample-reader@sample-realm!sample-token=synthetic-fixture",  # privacy-gate: allow
        ))
        data_dir = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.store = RawStore(data_dir)
        self.database = data_dir / "analytics.duckdb"
        config = load_config(FIXTURES / "config.toml")
        self.config = replace(config, runtime=replace(config.runtime, data_dir=data_dir))

    def test_runs_enabled_collectors_and_keeps_good_rows_from_partial_sources(self) -> None:
        config = replace(
            self.config, zfs=replace(self.config.zfs, pools=("sample-pool", "sample-spare")),
            gpu=replace(self.config.gpu, enabled=True),
        )
        service = config.services[0]
        transport = FixtureTransport((*inventory(), HTTPExchange(
            ProbeRequest("GET", service.url, max_response_bytes=16 * 1024),
            error=ErrorCode.TIMEOUT,
        )))
        runner = FixtureRunner((
            CommandExchange(Command((
                "zpool", "list", "-Hp", "-o", "name,size,alloc,free,health", "sample-pool", "sample-spare",
            ), 10), CommandResult(0, (FIXTURES / "zfs" / "partial.tsv").read_bytes(), b"", 3)),
            CommandExchange(Command((
                "nvidia-smi", "--query-gpu=index,uuid,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw",
                "--format=csv,noheader,nounits",
            ), 10), CommandResult(0, (FIXTURES / "gpu" / "multi.csv").read_bytes(), b"", 4)),
        ))
        results = collect(CollectionContext("sample-full-run", config, FixedClock(NOW), transport, runner))
        transport.assert_exhausted()
        runner.assert_exhausted()
        self.assertEqual([(result.collector, result.outcome) for result in results], [
            ("proxmox", CollectionOutcome.SUCCESS), ("zfs", CollectionOutcome.PARTIAL),
            ("gpu", CollectionOutcome.SUCCESS), ("http", CollectionOutcome.SUCCESS),
        ])
        manifest = self.store.read_manifest("sample-full-run")
        self.assertEqual(manifest["outcome"], "partial")
        self.assertEqual(manifest["collector_outcomes"], {
            "proxmox": "success", "zfs": "partial", "gpu": "success", "http": "success",
        })
        self.assertCountEqual(
            manifest["completed_parts"], [path.relative_to(self.store.data_dir).as_posix() for path in self.store.raw_files()],
        )
        with duckdb.connect(str(self.database), read_only=True) as db:
            self.assertEqual(db.execute("""
                SELECT started_at, completed_at, expected_collectors, outcome FROM collection_runs
            """).fetchall(), [(NOW, NOW, ["proxmox", "zfs", "gpu", "http"], "partial")])
            self.assertEqual(db.execute("""
                SELECT expected_entities, received_entities, outcome, error_code FROM collection_results
                WHERE source_id = 'source/zfs'
            """).fetchall(), [(["zfs/sample-pool", "zfs/sample-spare"], ["zfs/sample-pool"], "partial", "invalid_response")])
            self.assertEqual(db.execute("SELECT canonical_pool_id FROM pool_samples ORDER BY 1").fetchall(),
                             [("sample-node/storage/sample-pool",), ("sample-node/storage/sample-reserve",),
                              ("zfs/sample-pool",)])
            self.assertEqual(db.execute("SELECT count(*) FROM guest_samples").fetchone(), (4,))
            self.assertEqual(db.execute("""
                SELECT utilization_percent, power_w FROM gpu_samples ORDER BY gpu_id
            """).fetchall(), [(0, 18.25), (None, None)])
            self.assertEqual(db.execute("""
                SELECT service_id, status_code, healthy, error_code FROM service_samples
            """).fetchall(), [(service.id, None, False, "timeout")])

    def test_raised_failure_is_persisted_and_remaining_collectors_run(self) -> None:
        config = replace(self.config, zfs=replace(self.config.zfs, enabled=False))
        raising = Mock(spec=Collector)
        raising.collect.side_effect = RuntimeError("synthetic private diagnostic")
        disabled = Mock(spec=Collector)
        transport = FixtureTransport((HTTPExchange(
            ProbeRequest("GET", config.services[0].url, max_response_bytes=16 * 1024),
            HTTPResponse(200, b"synthetic response body", 2),
        ),))
        context = CollectionContext("sample-partial-run", config, FixedClock(NOW), transport, FixtureRunner(()))
        failed, succeeded = collect(context, collectors={"proxmox": raising, "zfs": disabled, "gpu": disabled})
        transport.assert_exhausted()
        raising.collect.assert_called_once_with(context)
        disabled.collect.assert_not_called()
        self.assertEqual(failed.outcome, CollectionOutcome.FAILED)
        self.assertEqual(failed.errors[0].code, ErrorCode.INTERRUPTED)
        self.assertEqual(succeeded.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(self.store.read_manifest(context.run_id)["expected_collectors"], ["proxmox", "http"])
        with duckdb.connect(str(self.database), read_only=True) as db:
            self.assertEqual(db.execute("""
                SELECT source_id, outcome, error_code FROM collection_results ORDER BY source_id
            """).fetchall(), [("source/http", "success", None), ("source/proxmox", "failed", "interrupted")])
            rows = db.execute("SELECT record_id, error_code, payload FROM read_parquet(?)", [
                [str(path) for path in self.store.raw_files()],
            ]).fetchall()
        self.assertIn((failed.envelopes[0].record_id, "interrupted", None), rows)
        self.assertNotIn("synthetic private diagnostic", repr(rows))
        self.assertNotIn("synthetic response body", repr(rows))

    def test_history_uses_previous_raw_guest_evidence_and_rebuilds_real_artifacts(self) -> None:
        def at(seconds: int) -> datetime:
            return datetime.fromtimestamp(seconds, UTC)

        config = replace(self.config, services=(), zfs=replace(self.config.zfs, enabled=False))
        prior_http = FixtureTransport(inventory("lxc.json"))
        prior, = collect(CollectionContext("sample-prior-run", config, FixedClock(at(2400)), prior_http, FixtureRunner(())))
        prior_http.assert_exhausted()
        earlier = next(row for row in prior.observations if row.entity_id == "sample-node/lxc/201")
        historical_state = dict(earlier.values)["state"]
        recent_http = FixtureTransport((*inventory(),
            pve_exchange("cluster/backup", "artifact_jobs.json"),
            pve_exchange("nodes/sample-node/tasks?start=0&limit=100&since=1000&until=10000&source=all", "artifact_tasks.json"),
            pve_exchange("nodes/sample-node/tasks?start=0&limit=1&until=1000&source=archive", "tasks_boundary.json"),
            pve_exchange("nodes/sample-node/storage/sample-pool/content?content=backup", "artifact_content.json"),
            pve_exchange("nodes/sample-node/tasks/sample-task-group/log?start=0&limit=100", "artifact_group_log.json"),
            pve_exchange("nodes/sample-node/tasks/sample-task-partial/log?start=0&limit=100", "artifact_partial_log.json"),
        ))
        result, = collect(
            CollectionContext("sample-backup-run", config, FixedClock(at(10000)), recent_http, FixtureRunner(())),
            collectors={"proxmox": ProxmoxCollector(TaskHistory(at(1000)), BackupEnrichment())},
            window_start=at(1000), window_end=at(9000),
        )
        recent_http.assert_exhausted()
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        with duckdb.connect(str(self.database), read_only=True) as db:
            self.assertEqual(db.execute("""
                SELECT guest_id, backup_size_bytes, guest_state_at_backup, state_evidence_record_id
                FROM backup_artifacts WHERE guest_id = 201
            """).fetchall(), [(201, 1536, historical_state, earlier.raw_record_id)])
            self.assertEqual(db.execute("SELECT count(*) FROM task_events").fetchone(), (2,))
            self.assertEqual(db.execute("""
                SELECT job_id, target_ids, coverage_complete FROM backup_jobs ORDER BY job_id
            """).fetchall(), [("sample-backup", [101, 102, 201], True)])
            self.assertEqual(db.execute("""
                SELECT guest_id, total_bytes, stopped_bytes, coverage_complete FROM weekly_backup_volume ORDER BY guest_id
            """).fetchall(), [(101, 2097168, 0, True), (102, 0, 0, True)])
