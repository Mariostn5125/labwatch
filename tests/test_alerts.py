"""Domain rule boundaries, evidence diagnostics, and incident grouping."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb

from labwatch.alerts import AlertEvaluation, ProblemFamily, evaluate, run
from labwatch.collectors.base import CollectionContext, FixedClock, FixtureRunner, FixtureTransport
from labwatch.config import AlertKind, load_config
from labwatch.forecast import run as forecast
from labwatch.models import CollectionOutcome, CollectionResult, Observation, ParseStatus
from labwatch.quality import create_results
from labwatch.rebuild import _columns, _weekly
from labwatch.store import RawStore


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/config.toml"
NOW = datetime(2030, 2, 1, 18, tzinfo=UTC)
DAY = timedelta(days=1)
TICK = timedelta(microseconds=1)
WEEK_END = NOW.replace(hour=0)
WEEK_START = WEEK_END - 7 * DAY
POOL = "sample-node/storage/sample-pool"
ZFS = "zfs/sample-pool"
JOB = "sample-backup"
GUEST = "sample-node/qemu/101"
SERVICE = "sample-service"
PROXMOX = "source/proxmox"


class DomainRulesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = load_config(FIXTURE)
        self.rules = {rule.kind: rule for rule in self.config.alerts}
        self.db = self.enterContext(duckdb.connect(config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC",
        }))
        create_results(self.db)
        for table in ("pool_samples", "guest_samples", "service_samples", "backup_jobs", "task_events",
                      "backup_artifacts"):
            columns = ", ".join(f"{name} {dtype.removesuffix('?')}" for name, dtype in _columns(table))
            self.db.execute(f"CREATE TABLE {table} ({columns})")

    def insert(self, table: str, **fields: object) -> None:
        columns = ", ".join(fields)
        placeholders = ", ".join("?" for _ in fields)
        self.db.execute(f"INSERT INTO {table} ({columns}) VALUES ({placeholders})", list(fields.values()))

    def pool(self, used: int = 850, *, entity: str = POOL, at: datetime = NOW,
             observed: datetime | None = None, capacity: int = 1000, canonical: str | None = None) -> None:
        source = "source/zfs" if entity == ZFS else PROXMOX
        self.insert("pool_samples", source_id=source, entity_id=entity, collected_at=at, observed_at=observed,
                    canonical_pool_id=canonical or entity, used_bytes=used, total_bytes=capacity,
                    usage_percent=0.0 if capacity else None)

    def estimate(self, full_at: datetime | None, *, at: datetime = NOW, confidence: str = "medium",
                 reason: str | None = None, entity: str = POOL) -> None:
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS forecasts (
                pool_id VARCHAR PRIMARY KEY, as_of TIMESTAMPTZ,
                full_at TIMESTAMPTZ, confidence VARCHAR, reason VARCHAR
            )
        """)
        self.db.execute("INSERT OR REPLACE INTO forecasts VALUES (?, ?, ?, ?, ?)",
                        [entity, at, full_at, confidence, reason])

    def job(self, start: datetime = WEEK_START, end: datetime = NOW, *, enabled: bool = True,
            at: datetime = NOW, complete: bool = True, mapping: bool = True) -> None:
        self.insert("backup_jobs", source_id=PROXMOX, entity_id=JOB, job_id=JOB, collected_at=at, enabled=enabled,
                    coverage_start=start if complete else None, coverage_end=end if complete else None,
                    coverage_complete=complete, mapping_known=mapping)

    def task(self, task_id: str, result: str, *, end: datetime | None = NOW, start: datetime | None = None,
             at: datetime = NOW, job: str | None = JOB, kind: str = "vzdump", conflict: bool = False) -> None:
        self.insert("task_events", source_id=PROXMOX, task_id=task_id, job_id=job, task_kind=kind, collected_at=at,
                    started_at=start or (end or at) - DAY, ended_at=end, result=result, conflicting_copies=conflict)

    def artifact(self, guest: int, size: int | None, state: str | None, *, at: datetime = WEEK_START,
                 basis: str = "archive", result: str = "success", job: str = JOB) -> None:
        self.insert("backup_artifacts", source_id=PROXMOX, job_id=job, task_id="sample-volume-task", guest_id=guest,
                    guest_kind="qemu", size_basis=basis, backup_size_bytes=size, guest_state_at_backup=state,
                    task_ended_at=at, result=result,
                    volume_category={"success": "successful", "failure": "partial", "unknown": "unknown"}[result])

    def check_rules(self, *kinds: AlertKind, as_of: datetime = NOW) -> AlertEvaluation:
        config = replace(self.config, alerts=tuple(self.rules[kind] for kind in kinds))
        return evaluate(self.db, config, as_of=as_of)

    def check_share(self) -> AlertEvaluation:
        _weekly(self.db, WEEK_START, WEEK_END)
        return self.check_rules(AlertKind.BACKUP_STOPPED_SHARE)

    def assert_decided(self, result: AlertEvaluation, triggers: bool) -> None:
        self.assertEqual(len(result.incidents), int(triggers))
        self.assertEqual(result.diagnostics, ())

    def assert_unknown(self, result: AlertEvaluation, code: str) -> None:
        self.assertEqual(result.incidents, ())
        self.assertEqual([diagnostic.code for diagnostic in result.diagnostics], [code])

    def test_pool_percentage_inclusive_boundary_uses_byte_ratio_and_latest_sample(self) -> None:
        for used, triggers in ((849, False), (850, True), (851, True)):
            with self.subTest(used=used):
                self.db.execute("DELETE FROM pool_samples")
                self.pool(999, at=NOW - TICK)
                self.pool(used)
                result = self.check_rules(AlertKind.POOL_USAGE)
                self.assert_decided(result, triggers)
                if triggers:
                    reason = result.incidents[0].reasons[0]
                    self.assertAlmostEqual(dict(reason.observed)["usage_percent"], used / 10)
                    self.assertEqual(reason.evidence_times, (NOW,))

    def test_fill_horizon_inclusive_boundary_and_confidence(self) -> None:
        self.pool()
        horizon = NOW + 14 * DAY
        for offset, confidence, triggers in ((-TICK, "medium", True), (timedelta(), "high", True),
                                             (TICK, "medium", False)):
            with self.subTest(offset=offset):
                self.estimate(horizon + offset, confidence=confidence)
                self.assert_decided(self.check_rules(AlertKind.POOL_FULL_WITHIN), triggers)
        self.estimate(horizon, confidence="low")
        self.assert_unknown(self.check_rules(AlertKind.POOL_FULL_WITHIN), "low_forecast_confidence")

    def test_forecast_unknown_stale_and_resized(self) -> None:
        self.pool()
        self.assert_unknown(self.check_rules(AlertKind.POOL_FULL_WITHIN), "no_forecast")
        self.estimate(None, reason="insufficient_data")
        self.assert_unknown(self.check_rules(AlertKind.POOL_FULL_WITHIN), "insufficient_data")
        age = timedelta(seconds=self.config.quality.max_age_seconds)
        self.estimate(NOW + DAY, at=NOW - age - TICK)
        self.assert_unknown(self.check_rules(AlertKind.POOL_FULL_WITHIN), "stale_forecast")
        self.estimate(NOW + DAY, at=NOW - TICK)
        self.pool(850, at=NOW - TICK, capacity=2000)
        self.assert_unknown(self.check_rules(AlertKind.POOL_FULL_WITHIN), "forecast_capacity_changed")

    def test_pool_source_is_selected_from_configuration(self) -> None:
        entity = "zfs/storage/sample-pool"
        self.config = replace(self.config, proxmox=replace(self.config.proxmox, storage_pools=(entity,)))
        self.rules[AlertKind.POOL_USAGE] = replace(self.rules[AlertKind.POOL_USAGE], entity=entity)
        self.pool(entity=entity)
        self.assert_decided(self.check_rules(AlertKind.POOL_USAGE), True)

    def test_latest_completed_backup_and_success_relative_to_failure(self) -> None:
        self.job()
        for offset, triggers in ((-TICK, True), (timedelta(), False), (TICK, False)):
            with self.subTest(offset=offset):
                self.db.execute("DELETE FROM task_events")
                failed = NOW - DAY
                self.task("sample-failure", "failure", end=failed)
                self.task("sample-success", "success", end=failed + offset)
                self.task("sample-pending", "pending", end=None, start=NOW - TICK)
                self.task("sample-future", "success", end=NOW + TICK)
                self.task("sample-unassigned", "success", end=NOW, job=None)
                self.task("sample-other-kind", "success", end=NOW, kind="sample-other")
                result = self.check_rules(AlertKind.BACKUP_FAILED)
                if not offset:
                    self.assert_unknown(result, "ambiguous_backup_result")
                else:
                    self.assert_decided(result, triggers)
                if triggers:
                    self.assertEqual(result.incidents[0].reasons[0].evidence_times, (failed, NOW))

    def test_weekly_backup_failure_stays_active_with_fresh_complete_query_coverage(self) -> None:
        kind = AlertKind.BACKUP_FAILED
        failed = NOW - 6 * DAY
        collected = failed + TICK
        age = timedelta(seconds=self.config.quality.max_age_seconds)
        self.task("sample-weekly-failure", "failure", end=failed, at=collected)
        self.job(end=NOW - age - TICK)
        self.job(complete=False)
        self.job(end=NOW + TICK)
        self.assert_unknown(self.check_rules(kind), "stale_backup_evidence")

        self.job(end=NOW - age)
        outcome = self.check_rules(kind)
        self.assert_decided(outcome, True)
        self.assertEqual(outcome.incidents[0].reasons[0].evidence_times, (failed, collected, NOW - age))
        self.task("sample-next-success", "success", end=NOW - TICK)
        self.assert_decided(self.check_rules(kind), False)

    def test_failed_backup_unknown_outcome_mapping_and_stale_query(self) -> None:
        kind = AlertKind.BACKUP_FAILED
        self.task("sample-pending", "pending", end=None)
        self.assert_unknown(self.check_rules(kind), "no_completed_backup")
        self.task("sample-failure", "failure", end=NOW - 3 * DAY, at=NOW - DAY)
        self.assert_unknown(self.check_rules(kind), "stale_backup_evidence")
        self.task("sample-unknown", "unknown", end=NOW - DAY)
        self.assert_unknown(self.check_rules(kind), "ambiguous_backup_result")
        self.task("sample-fresh-failure", "failure", end=NOW - TICK)
        self.task("sample-unknown-time", "unknown", end=None)
        self.assert_unknown(self.check_rules(kind), "ambiguous_backup_result")
        self.db.execute("DELETE FROM task_events WHERE task_id = 'sample-unknown-time'")
        self.job(complete=False, mapping=False)
        self.assert_unknown(self.check_rules(kind), "ambiguous_job_mapping")

    def test_last_backup_completion_inclusive_at_missing_interval_start(self) -> None:
        self.job()
        for offset, triggers in ((-TICK, True), (timedelta(), False), (TICK, False)):
            with self.subTest(offset=offset):
                self.db.execute("DELETE FROM task_events")
                self.task("sample-success", "success", end=NOW - 2 * DAY + offset)
                self.assert_decided(self.check_rules(AlertKind.BACKUP_MISSING), triggers)

    def test_missing_requires_enabled_fresh_inventory_and_contiguous_entire_interval(self) -> None:
        kind = AlertKind.BACKUP_MISSING
        self.assert_unknown(self.check_rules(kind), "no_usable_sample")
        self.job(enabled=False, complete=False)
        self.assert_decided(self.check_rules(kind), False)
        self.db.execute("DELETE FROM backup_jobs")
        self.job(at=NOW - DAY, complete=False)
        self.assert_unknown(self.check_rules(kind), "stale_sample")
        start = NOW - 2 * DAY
        for lower, upper in ((start + TICK, NOW), (start, NOW - TICK), (start, NOW - DAY)):
            with self.subTest(lower=lower, upper=upper):
                self.db.execute("DELETE FROM backup_jobs")
                self.job(lower, upper)
                self.assert_unknown(self.check_rules(kind), "incomplete_backup_coverage")

        self.db.execute("DELETE FROM backup_jobs")
        self.job(start, NOW - DAY, at=NOW - DAY)
        self.job(NOW - DAY + TICK, NOW)
        self.assert_unknown(self.check_rules(kind), "incomplete_backup_coverage")
        self.job(NOW - DAY, NOW, at=NOW - TICK)
        self.assert_decided(self.check_rules(kind), True)

    def test_missing_ignores_pending_but_reports_unknown_result_or_mapping(self) -> None:
        kind = AlertKind.BACKUP_MISSING
        self.job()
        self.task("sample-pending", "pending", end=None)
        self.assert_decided(self.check_rules(kind), True)
        self.task("sample-unknown", "unknown", end=NOW - DAY)
        self.assert_unknown(self.check_rules(kind), "ambiguous_backup_result")
        self.db.execute("DELETE FROM backup_jobs")
        self.job(mapping=False, complete=False)
        self.assert_unknown(self.check_rules(kind), "ambiguous_job_mapping")

    def test_explicit_guest_and_probe_states_and_freshness_boundary(self) -> None:
        age = timedelta(seconds=self.config.quality.max_age_seconds)
        for offset in (-TICK, timedelta(), TICK):
            for state, healthy in (("running", True), ("paused", True), ("stopped", False)):
                with self.subTest(offset=offset, state=state):
                    self.db.execute("DELETE FROM guest_samples")
                    self.db.execute("DELETE FROM service_samples")
                    observed = NOW - age + offset
                    self.insert("guest_samples", source_id=PROXMOX, entity_id=GUEST, collected_at=NOW,
                                observed_at=observed, state=state)
                    self.insert("service_samples", source_id="source/http", entity_id=SERVICE, collected_at=NOW,
                                observed_at=observed, healthy=healthy, expected_status=200,
                                status_code=200 if healthy else None, error_code=None if healthy else "timeout")
                    for kind in (AlertKind.GUEST_STOPPED, AlertKind.SERVICE_DOWN):
                        outcome = self.check_rules(kind)
                        if offset < timedelta():
                            self.assert_unknown(outcome, "stale_sample")
                        else:
                            self.assert_decided(outcome, not healthy)

    def test_samples_missing_or_ambiguous_never_trigger(self) -> None:
        self.assert_unknown(self.check_rules(AlertKind.GUEST_STOPPED), "no_usable_sample")
        self.assert_unknown(self.check_rules(AlertKind.SERVICE_DOWN), "no_usable_sample")
        self.pool(0, capacity=0)
        self.assert_unknown(self.check_rules(AlertKind.POOL_USAGE), "unknown_pool_capacity")
        for state, at in (("running", NOW - TICK), ("stopped", NOW)):
            self.insert("guest_samples", source_id=PROXMOX, entity_id=GUEST, collected_at=at,
                        observed_at=NOW - DAY / 100, state=state)
        self.assert_unknown(self.check_rules(AlertKind.GUEST_STOPPED), "ambiguous_sample")

    def test_quality_accepted_clock_drift_uses_the_older_evidence_time(self) -> None:
        self.pool(900, at=NOW - TICK)
        self.pool(800, observed=NOW + timedelta(seconds=1))
        self.assert_decided(self.check_rules(AlertKind.POOL_USAGE), False)

    def test_stopped_share_strict_boundary_sums_guests_and_uses_report_window(self) -> None:
        self.job()
        for stopped, triggers in ((599, False), (600, False), (601, True)):
            with self.subTest(stopped=stopped):
                self.db.execute("DELETE FROM backup_artifacts")
                self.artifact(101, stopped, "stopped")
                self.artifact(102, 1000 - stopped, "running")
                self.artifact(103, 5000, "running", at=WEEK_START - TICK)
                self.artifact(104, 5000, "running", at=WEEK_END)
                self.artifact(105, 5000, "running", result="failure")
                self.artifact(106, 5000, "running", job="sample-other-backup")
                outcome = self.check_share()
                self.assert_decided(outcome, triggers)
                if triggers:
                    reason = outcome.incidents[0].reasons[0]
                    self.assertEqual(dict(reason.observed), {
                        "stopped_share_percent": 60.1, "stopped_bytes": 601,
                        "total_bytes": 1000, "size_basis": "archive",
                    })
                    self.assertEqual(reason.evidence_times, (WEEK_START, WEEK_END))

    def test_stopped_share_diagnostics_for_incomplete_empty_zero_and_ambiguous_volume(self) -> None:
        self.artifact(101, 100, "stopped")
        self.assert_unknown(self.check_share(), "incomplete_backup_coverage")
        self.job()
        self.db.execute("DELETE FROM backup_artifacts")
        self.assert_unknown(self.check_share(), "no_successful_backup_volume")
        self.artifact(101, 0, "running")
        self.assert_unknown(self.check_share(), "zero_successful_backup_volume")
        cases = (
            (None, "stopped", "archive", "success", "unknown_backup_size"),
            (3, "unknown", "archive", "success", "unknown_backup_guest_state"),
            (0, None, "archive", "success", "unknown_backup_guest_state"),
            (0, "running", "logical", "success", "mixed_backup_size_basis"),
            (3, "running", "archive", "unknown", "unknown_backup_volume"),
        )
        for size, state, basis, result, code in cases:
            with self.subTest(code=code, bytes=size):
                self.db.execute("DELETE FROM backup_artifacts")
                self.artifact(101, 100, "stopped")
                self.artifact(102, size, state, basis=basis, result=result)
                self.assert_unknown(self.check_share(), code)
        self.db.execute("DELETE FROM backup_artifacts WHERE guest_id = 102")
        self.task("sample-unenriched-success", "success", end=WEEK_START)
        self.assert_unknown(self.check_share(), "unknown_backup_volume")

    def test_stopped_share_keeps_one_byte_difference_and_ignores_a_different_report_week(self) -> None:
        self.job()
        self.artifact(101, 6 * 10**17, "stopped")
        self.artifact(102, 4 * 10**17 - 1, "running")
        self.assert_decided(self.check_share(), True)
        _weekly(self.db, WEEK_START - DAY, WEEK_END - DAY)
        self.assert_unknown(self.check_rules(AlertKind.BACKUP_STOPPED_SHARE), "no_successful_backup_volume")

    def test_incidents_are_sorted_by_family_and_canonical_entity_with_stable_keys(self) -> None:
        self.pool(canonical="sample-canonical-pool")
        self.pool(950, entity=ZFS)
        self.estimate(NOW + DAY)
        self.job()
        self.task("sample-failure", "failure", end=NOW - DAY)
        self.artifact(101, 100, "stopped")
        _weekly(self.db, WEEK_START, WEEK_END)
        zfs_rule = replace(self.rules[AlertKind.POOL_USAGE], id="local-pool", entity=ZFS)
        missing_rule = replace(self.rules[AlertKind.BACKUP_MISSING], cooldown_seconds=40)
        usage_rule = replace(self.rules[AlertKind.POOL_USAGE], cooldown_seconds=5)
        rules = (zfs_rule, missing_rule, usage_rule, self.rules[AlertKind.POOL_FULL_WITHIN],
                 self.rules[AlertKind.BACKUP_FAILED], self.rules[AlertKind.BACKUP_STOPPED_SHARE])
        result = evaluate(self.db, replace(self.config, alerts=rules), as_of=NOW)
        self.assertEqual(result, evaluate(self.db, replace(self.config, alerts=rules[::-1]), as_of=NOW))
        self.assertEqual(result.diagnostics, ())
        execution, volume, storage, local = result.incidents
        self.assertEqual(execution.family, ProblemFamily.BACKUP_EXECUTION)
        self.assertEqual(execution.rule_ids, ("backup-absence", "backup-failure"))
        self.assertEqual(execution.cooldown_seconds, 86400)
        self.assertEqual((volume.entity, volume.family), (JOB, ProblemFamily.BACKUP_VOLUME))
        self.assertEqual((storage.entity, storage.family), ("sample-canonical-pool", ProblemFamily.STORAGE_CAPACITY))
        self.assertEqual(storage.rule_ids, ("pool-exhaustion", "pool-pressure"))
        self.assertEqual(storage.cooldown_seconds, 86400)
        self.assertEqual(local.entity, ZFS)
        single = evaluate(self.db, replace(self.config, alerts=(usage_rule, missing_rule)), as_of=NOW)
        self.assertEqual([item.key for item in single.incidents], [execution.key, storage.key])
        self.assertEqual([item.cooldown_seconds for item in single.incidents], [40, 5])


class QualityLoadTest(unittest.TestCase):
    def test_run_rebuilds_quality_evidence_and_reads_persisted_forecast(self) -> None:
        directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        config = load_config(FIXTURE)
        config = replace(config, runtime=replace(config.runtime, data_dir=directory, collection_interval_seconds=86400),
                         alerts=tuple(rule for rule in config.alerts if rule.kind in (
                             AlertKind.POOL_USAGE, AlertKind.POOL_FULL_WITHIN, AlertKind.SERVICE_DOWN,
                         )))
        store = RawStore(directory)
        started = NOW - 8 * DAY
        run_id = "sample-alert-run"
        observations = []
        envelopes = []
        for index, used in enumerate((*range(200, 901, 100), 1001)):
            at = started + index * DAY
            context = CollectionContext(run_id, config, FixedClock(at), FixtureTransport(()), FixtureRunner(()))
            envelope = context.envelope(source_id=PROXMOX, collector="proxmox", entity_id=POOL, sequence=index,
                                        payload="{}", parse_status=ParseStatus.PARSED)
            envelopes.append(envelope)
            observations.append(Observation(
                raw_record_id=envelope.record_id, run_id=run_id, source_id=PROXMOX, collector="proxmox",
                entity_id=POOL, collected_at=at, observed_at=None, kind="pool_status",
                values=(("canonical_pool_id", POOL), ("used_bytes", used), ("total_bytes", 1000),
                        ("usage_percent", min(100, used / 10)), ("health", "online")),
            ))
        with store.start_run(run_id, started_at=started, expected_collectors=("proxmox",), record_details=True) as raw:
            raw.write_result(CollectionResult(
                run_id=run_id, source_id=PROXMOX, collector="proxmox", started_at=started,
                completed_at=NOW, expected_entities=(POOL,), received_entities=(POOL,),
                outcome=CollectionOutcome.SUCCESS, envelopes=tuple(envelopes), observations=tuple(observations),
            ))
            raw.finish(NOW)

        at = NOW - DAY
        forecast(config, clock=FixedClock(at))
        result = run(config, clock=FixedClock(at))
        self.assertEqual(len(result.incidents), 1)
        self.assertEqual(result.incidents[0].rule_ids, ("pool-exhaustion", "pool-pressure"))
        self.assertEqual([issue.rule_id for issue in result.diagnostics], ["service-state"])

        stale = run(config, clock=FixedClock(NOW))
        self.assertEqual(stale.incidents, ())
        self.assertIn((POOL, "usage_above_capacity"),
                      {(issue.entity_id, issue.rule) for issue in stale.quality_results})
        self.assertEqual([issue.code for issue in stale.diagnostics],
                         ["stale_sample", "stale_sample", "no_usable_sample"])
