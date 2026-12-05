"""Monitoring rule evidence, grouping, and persistence through raw replay."""

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb

from labwatch.alerts import AlertEvaluation, ProblemFamily, evaluate, run
from labwatch.collectors.base import CollectionContext, FixedClock, FixtureRunner, FixtureTransport
from labwatch.config import AlertConfig, AlertKind, load_config
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, Observation, ParseStatus, Scalar
from labwatch.quality import load
from labwatch.store import RawStore


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/config.toml"
NOW = datetime(2030, 2, 1, 18, tzinfo=UTC)
DAY = timedelta(days=1)
TICK = timedelta(microseconds=1)
PROXMOX = "source/proxmox"
HTTP = "source/http"
GPU = "source/gpu"
ZFS = "source/zfs"
JOB = "sample-backup"
SERVICE = "sample-service"
SECOND_SERVICE = "sample-other-service"
AGE_SECONDS = 1800
AGE = timedelta(seconds=AGE_SECONDS)


def stale(entity: str, cooldown: int = 20) -> AlertConfig:
    return AlertConfig(f"stale-{entity}", AlertKind.DATA_STALE, entity, cooldown, max_age_seconds=AGE_SECONDS)


def failures(source: str) -> AlertConfig:
    return AlertConfig(f"failed-{source}", AlertKind.COLLECTION_FAILED, source, 60, consecutive_failures=3)


@dataclass(frozen=True)
class Sample:
    entity: str
    kind: str
    fields: dict[str, Scalar]
    observed_at: datetime | None = None


def probe(
    entity: str = SERVICE, *, healthy: bool = True, latency: int = 4, observed_at: datetime | None = None,
) -> Sample:
    return Sample(entity, "service_samples", {
        "healthy": healthy, "expected_status": 200, "status_code": 200 if healthy else None,
        "error_code": None if healthy else "timeout", "latency_ms": latency,
    }, observed_at)


class MonitoringTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        config = load_config(FIXTURE)
        self.config = replace(config, runtime=replace(config.runtime, data_dir=self.directory), alerts=())
        self.store = RawStore(self.directory)
        self.sequence = 0

    def add_second_service(self) -> None:
        self.config = replace(self.config, services=(
            *self.config.services, replace(self.config.services[0], id=SECOND_SERVICE),
        ))

    def record(
        self, at: datetime, source: str, outcome: CollectionOutcome, *samples: Sample,
        expected: tuple[str, ...] = (), received_markers: tuple[str, ...] = (),
    ) -> None:
        self.sequence += 1
        run_id = f"sample-monitor-run-{self.sequence:02d}"
        collector = source.removeprefix("source/")
        context = CollectionContext(run_id, self.config, FixedClock(at), FixtureTransport(()), FixtureRunner(()))
        code = None if outcome == CollectionOutcome.SUCCESS else ErrorCode.INCOMPLETE
        status = ParseStatus.ERROR if outcome == CollectionOutcome.FAILED else ParseStatus.PARSED
        envelope = context.envelope(
            source_id=source, collector=collector, entity_id=None, sequence=0, payload="{}", parse_status=status,
            error_code=code if status == ParseStatus.ERROR else None,
        )
        observations = tuple(Observation(
            raw_record_id=envelope.record_id, run_id=run_id, source_id=source, collector=collector,
            entity_id=sample.entity, collected_at=at, observed_at=sample.observed_at,
            kind=sample.kind, values=tuple(sample.fields.items()),
        ) for sample in samples)
        with self.store.start_run(run_id, started_at=at, expected_collectors=(collector,), record_details=True) as raw:
            raw.write_result(CollectionResult(
                run_id=run_id, source_id=source, collector=collector, started_at=at, completed_at=at,
                expected_entities=expected, received_entities=(*[sample.entity for sample in samples], *received_markers),
                outcome=outcome, envelopes=(envelope,), observations=observations, error_code=code,
            ))
            raw.finish(at)

    def check_rules(self, at: datetime) -> AlertEvaluation:
        return run(self.config, clock=FixedClock(at))

    def test_two_days_stale_and_three_failures_group_per_source_with_domain_incident(self) -> None:
        self.add_second_service()
        domain = AlertConfig("service-state", AlertKind.SERVICE_DOWN, SERVICE, 10)
        self.config = replace(self.config, alerts=(
            stale(HTTP), stale(SECOND_SERVICE, 45), failures(HTTP), stale(ZFS), domain,
        ))
        expected = (SERVICE, SECOND_SERVICE)
        self.record(NOW, HTTP, CollectionOutcome.SUCCESS, probe(), probe(SECOND_SERVICE), expected=expected)
        self.assertEqual(self.check_rules(NOW).incidents, ())

        later = NOW + 2 * DAY
        self.record(later - AGE, HTTP, CollectionOutcome.FAILED, expected=expected)
        self.record(later - TICK, HTTP, CollectionOutcome.PARTIAL,
                    probe(SECOND_SERVICE, observed_at=NOW), expected=expected)
        self.record(later, HTTP, CollectionOutcome.PARTIAL,
                    probe(healthy=False), probe(SECOND_SERVICE, latency=-1), expected=expected)
        result = self.check_rules(later)
        http, zfs, service = result.incidents
        self.assertEqual((http.key, http.entity, http.family, http.cooldown_seconds),
                         ("monitoring/source/http", HTTP, ProblemFamily.MONITORING, 60))
        failed, entity, source = http.reasons
        self.assertEqual(failed.entity, HTTP)
        self.assertEqual(dict(failed.observed), {"failure_count": 3, "consecutive_failures": 3})
        self.assertEqual(failed.evidence_times, (later - AGE, later))
        self.assertEqual([source.entity, entity.entity], [HTTP, SECOND_SERVICE])
        for reason in (source, entity):
            self.assertEqual(dict(reason.observed), {
                "last_valid_at": NOW.isoformat(), "age_seconds": 172800.0, "max_age_seconds": AGE_SECONDS,
                "stale_entities": SECOND_SERVICE,
            })
            self.assertEqual(reason.evidence_times, (NOW,))
        self.assertEqual(zfs.key, "monitoring/source/zfs")
        self.assertEqual(service.family, ProblemFamily.SERVICE_AVAILABILITY)
        self.assertEqual(service.entity, SERVICE)
        self.assertIn((SECOND_SERVICE, "negative_duration"),
                      {(issue.entity_id, issue.rule) for issue in result.quality_results})
        self.assertEqual(result.diagnostics, ())

    def test_startup_grace_survives_rebuilds_and_a_read_only_snapshot(self) -> None:
        self.config = replace(self.config, alerts=(stale(HTTP), stale(SERVICE)))
        load(self.config, clock=FixedClock(NOW))
        boundary = NOW + AGE
        self.assertEqual(self.check_rules(boundary).incidents, ())
        with duckdb.connect(str(self.directory / "analytics.duckdb"), read_only=True, config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC",
        }) as snapshot:
            reopened = evaluate(snapshot, self.config, as_of=boundary + TICK)
        self.assertEqual(reopened.incidents, self.check_rules(boundary + TICK).incidents)
        incident, = reopened.incidents
        self.assertEqual(incident.rule_ids, (f"stale-{SERVICE}", f"stale-{HTTP}"))
        for reason in incident.reasons:
            self.assertIsNone(dict(reason.observed)["last_valid_at"])
            self.assertEqual(reason.evidence_times, (NOW,))
        self.add_second_service()
        self.config = replace(self.config, alerts=(stale(SECOND_SERVICE),))
        self.assertEqual(self.check_rules(NOW + 2 * DAY).incidents, ())
        self.assertEqual(self.check_rules(NOW + 2 * DAY + AGE + TICK).incidents[0].entity, HTTP)

    def test_persisted_history_establishes_when_an_entity_was_first_expected(self) -> None:
        self.config = replace(self.config, alerts=(stale(HTTP),))
        self.record(NOW, HTTP, CollectionOutcome.FAILED, expected=(SERVICE,))
        incident, = self.check_rules(NOW + 2 * DAY).incidents
        reason, = incident.reasons
        self.assertEqual(dict(reason.observed)["stale_entities"], SERVICE)
        self.assertIsNone(dict(reason.observed)["last_valid_at"])
        self.assertEqual(reason.evidence_times, (NOW,))

    def test_valid_down_probe_resets_failures_and_unfinished_run_does_not_increment(self) -> None:
        domain = AlertConfig("service-state", AlertKind.SERVICE_DOWN, SERVICE, 10)
        self.config = replace(self.config, alerts=(stale(HTTP), failures(HTTP), domain))
        expected = (SERVICE,)
        for step in (1, 2, 3):
            self.record(NOW + step * TICK, HTTP, CollectionOutcome.FAILED, expected=expected)
        self.assertEqual(self.check_rules(NOW + 3 * TICK).incidents[0].rule_ids, (f"failed-{HTTP}",))

        self.record(NOW + 4 * TICK, HTTP, CollectionOutcome.SUCCESS, probe(healthy=False), expected=expected)
        self.record(NOW + 5 * TICK, HTTP, CollectionOutcome.FAILED, expected=expected)
        self.record(NOW + 6 * TICK, HTTP, CollectionOutcome.FAILED, expected=expected)
        with self.store.start_run("sample-unfinished", started_at=NOW + 7 * TICK,
                                  expected_collectors=("http",), record_details=True):
            pass
        service, = self.check_rules(NOW + 7 * TICK).incidents
        self.assertEqual(service.family, ProblemFamily.SERVICE_AVAILABILITY)
        self.record(NOW + 8 * TICK, HTTP, CollectionOutcome.FAILED, expected=expected)
        monitoring, service = self.check_rules(NOW + 8 * TICK).incidents
        self.assertEqual(dict(monitoring.reasons[0].observed)["failure_count"], 3)
        self.assertEqual(service.family, ProblemFamily.SERVICE_AVAILABILITY)

    def test_rejected_normalized_sample_does_not_reset_persisted_failures(self) -> None:
        self.config = replace(self.config, alerts=(failures(HTTP),))
        expected = (SERVICE,)
        for step in (1, 2):
            self.record(NOW + step * TICK, HTTP, CollectionOutcome.FAILED, expected=expected)
        self.record(NOW + 3 * TICK, HTTP, CollectionOutcome.SUCCESS, probe(latency=-1), expected=expected)
        self.assertEqual(self.check_rules(NOW + 3 * TICK).incidents, ())
        self.record(NOW + 4 * TICK, HTTP, CollectionOutcome.FAILED, expected=expected)
        incident, = self.check_rules(NOW + 4 * TICK).incidents
        self.assertEqual(dict(incident.reasons[0].observed)["failure_count"], 3)

    def test_disabled_sources_and_their_entities_are_excluded(self) -> None:
        self.config = replace(self.config, alerts=(stale(HTTP), stale(SERVICE), failures(HTTP),
                                                   stale(ZFS), stale("zfs/sample-pool"), failures(ZFS)))
        for step in (1, 2, 3):
            self.record(NOW + step * TICK, HTTP, CollectionOutcome.FAILED, expected=(SERVICE,))
            self.record(NOW + step * TICK, ZFS, CollectionOutcome.FAILED, expected=("zfs/sample-pool",))
        self.assertEqual(len(self.check_rules(NOW + DAY).incidents), 2)
        self.config = replace(self.config, services=(), zfs=replace(self.config.zfs, enabled=False))
        result = self.check_rules(NOW + 2 * DAY)
        self.assertEqual(result.incidents, ())
        self.assertFalse(any(issue.entity_id in (HTTP, ZFS, SERVICE, "zfs/sample-pool")
                             for issue in result.quality_results))

    def test_gpu_freshness_requires_a_complete_inventory_and_accepts_empty_success(self) -> None:
        self.config = replace(self.config, gpu=replace(self.config.gpu, enabled=True), alerts=(stale(GPU),))
        cards = tuple(Sample(f"gpu/sample-{letter}", "gpu_samples", {"gpu_id": f"sample-{letter}"})
                      for letter in ("a", "b"))
        self.record(NOW, GPU, CollectionOutcome.SUCCESS, *cards)
        self.record(NOW + DAY, GPU, CollectionOutcome.PARTIAL, cards[0])
        incident, = self.check_rules(NOW + DAY).incidents
        self.assertEqual(incident.reasons[0].evidence_times, (NOW,))
        self.record(NOW + DAY + TICK, GPU, CollectionOutcome.SUCCESS)
        self.assertEqual(self.check_rules(NOW + DAY + TICK).incidents, ())

    def test_proxmox_source_checks_empty_stream_coverage_and_backup_query_time(self) -> None:
        node = Sample("sample-node", "node_status", {
            "node_id": "sample-node", "cpu_percent": 5, "memory_used_bytes": 100,
            "memory_total_bytes": 200, "uptime_seconds": 60,
        })
        job = Sample(JOB, "backup_job", {
            "job_id": JOB, "enabled": True, "target_ids": "[]", "mapping_known": True,
            "coverage_start": (NOW - DAY).isoformat(), "coverage_end": NOW.isoformat(),
            "coverage_complete": True,
        })
        self.config = replace(self.config, alerts=(stale(PROXMOX), stale(JOB)), proxmox=replace(
            self.config.proxmox, storage_pools=(), expected_running_guests=(),
        ))
        marker = "sample-node/qemu"
        expected = (node.entity, JOB, marker)
        self.record(NOW, PROXMOX, CollectionOutcome.SUCCESS, node, job,
                    expected=expected, received_markers=(marker,))
        self.assertEqual(self.check_rules(NOW).incidents, ())
        later = NOW + AGE + TICK
        self.record(later, PROXMOX, CollectionOutcome.PARTIAL, node, job, expected=expected)
        incident, = self.check_rules(later).incidents
        reasons = {reason.entity: dict(reason.observed) for reason in incident.reasons}
        self.assertEqual(reasons[JOB]["last_valid_at"], NOW.isoformat())
        self.assertEqual(reasons[PROXMOX]["stale_entities"], f"{JOB}, {marker}")
