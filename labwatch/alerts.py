"""Evaluate rules against quality-checked telemetry and group incidents."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from fractions import Fraction
from pathlib import Path
from typing import Literal, NamedTuple

import duckdb

from labwatch.collectors.base import Clock
from labwatch.collectors.reports import SOURCE_ID as REPORT_SOURCE, display_text
from labwatch.config import AlertConfig, AlertKind, Config
from labwatch.forecast import Forecast, ForecastSummary
from labwatch.models import Scalar, require_utc
from labwatch.quality import QualityResult, _expected_entities, enabled_collectors
from labwatch.rebuild import _rebuild_locked
from labwatch.store import RawStore


class ProblemFamily(StrEnum):
    STORAGE_CAPACITY = "storage_capacity"
    BACKUP_EXECUTION = "backup_execution"
    BACKUP_VOLUME = "backup_volume"
    RESTORE_TEST = "restore_test"
    GUEST_AVAILABILITY = "guest_availability"
    SERVICE_AVAILABILITY = "service_availability"
    MONITORING = "monitoring"


_FAMILIES = {
    AlertKind.POOL_USAGE: ProblemFamily.STORAGE_CAPACITY,
    AlertKind.POOL_FULL_WITHIN: ProblemFamily.STORAGE_CAPACITY,
    AlertKind.BACKUP_FAILED: ProblemFamily.BACKUP_EXECUTION,
    AlertKind.BACKUP_MISSING: ProblemFamily.BACKUP_EXECUTION,
    AlertKind.BACKUP_STOPPED_SHARE: ProblemFamily.BACKUP_VOLUME,
    AlertKind.RESTORE_TEST_FAILED: ProblemFamily.RESTORE_TEST,
    AlertKind.RESTORE_TEST_STALE: ProblemFamily.RESTORE_TEST,
    AlertKind.GUEST_STOPPED: ProblemFamily.GUEST_AVAILABILITY,
    AlertKind.SERVICE_DOWN: ProblemFamily.SERVICE_AVAILABILITY,
    AlertKind.DATA_STALE: ProblemFamily.MONITORING,
    AlertKind.COLLECTION_FAILED: ProblemFamily.MONITORING,
}


@dataclass(frozen=True)
class AlertReason:
    rule_id: str
    kind: AlertKind | Literal["telemetry_unavailable"]
    entity: str
    observed: tuple[tuple[str, Scalar], ...]
    evidence_times: tuple[datetime, ...]


@dataclass(frozen=True)
class Incident:
    key: str
    entity: str
    family: ProblemFamily
    reasons: tuple[AlertReason, ...]
    cooldown_seconds: int

    @property
    def rule_ids(self) -> tuple[str, ...]:
        return tuple(reason.rule_id for reason in self.reasons)


@dataclass(frozen=True)
class AlertDiagnostic:
    rule_id: str
    entity: str
    code: str
    evidence_times: tuple[datetime, ...] = ()


@dataclass(frozen=True)
class AlertEvaluation:
    incidents: tuple[Incident, ...]
    diagnostics: tuple[AlertDiagnostic, ...]
    quality_results: tuple[QualityResult, ...]


def report_week(as_of: datetime) -> tuple[datetime, datetime]:
    end = as_of.replace(hour=0, minute=0, second=0, microsecond=0)
    return end - timedelta(days=7), end


def run(config: Config, *, clock: Clock | None = None) -> AlertEvaluation:
    """Refresh quality-checked evidence for the report week and read the forecasts snapshot."""
    store = RawStore(config.runtime.data_dir)
    with store.write_lock():
        as_of = clock.now() if clock is not None else datetime.now(UTC)
        return _run_locked(config, store, as_of)


def _run_locked(config: Config, store: RawStore, as_of: datetime) -> AlertEvaluation:
    """Refresh and evaluate while the caller owns the data-directory lock."""
    require_utc(as_of)
    path = _rebuild_locked(store, *report_week(as_of), config=config, as_of=as_of)
    return _evaluate_snapshot(path, config, as_of)


def _evaluate_snapshot(path: Path, config: Config, as_of: datetime) -> AlertEvaluation:
    with duckdb.connect(str(path), read_only=True, config={
        "autoinstall_known_extensions": "false", "TimeZone": "UTC", "threads": "1",
    }) as db:
        return evaluate(db, config, as_of=as_of)


def evaluate(
    db: duckdb.DuckDBPyConnection, config: Config, *, as_of: datetime,
    forecasts: tuple[ForecastSummary, ...] | None = None,
) -> AlertEvaluation:
    """Read an existing quality load. The caller owns the connection and snapshot."""
    require_utc(as_of)
    evidence = _Evidence(db, config, as_of, forecasts)
    monitoring = _monitoring_reasons(db, config, as_of)
    groups: dict[tuple[ProblemFamily, str], list[tuple[AlertConfig, AlertReason]]] = defaultdict(list)
    diagnostics = []
    for rule in sorted(config.alerts, key=lambda rule: rule.id):
        family = _FAMILIES.get(rule.kind)
        if family is None:
            continue
        if family == ProblemFamily.MONITORING:
            if triggered := monitoring.get(rule.id):
                source, reason = triggered
                groups[family, source].append((rule, reason))
            continue
        outcome = evidence.check(rule)
        if isinstance(outcome, AlertDiagnostic):
            diagnostics.append(outcome)
        elif outcome is not None:
            groups[family, outcome.entity].append((rule, outcome))

    incidents = tuple(
        Incident(f"{family}/{entity}", entity, family, tuple(reason for _, reason in entries),
                 max(rule.cooldown_seconds for rule, _ in entries))
        for (family, entity), entries in sorted(groups.items())
    )
    quality_results = tuple(QualityResult(*row) for row in db.execute("""
        SELECT run_id, entity_id, rule, severity, observed_at, detail
        FROM quality_results ORDER BY entity_id, rule, observed_at, run_id, severity, detail
    """).fetchall())
    return AlertEvaluation(incidents, tuple(diagnostics), quality_results)


def backup_coverage(
    db: duckdb.DuckDBPyConnection, source: str, job_id: str, start: datetime, end: datetime, as_of: datetime,
) -> bool:
    """Check whether validated task-query intervals cover the entire window."""
    intervals = db.execute("""
        SELECT coverage_start, coverage_end FROM backup_jobs
        WHERE source_id = ? AND entity_id = ? AND job_id = ?
            AND coverage_complete AND coverage_start <= ? AND coverage_end >= ?
            AND greatest(least(collected_at, observed_at), coverage_end) <= ?
        ORDER BY coverage_start, coverage_end
    """, [source, job_id, job_id, end, start, as_of]).fetchall()
    covered_to = start
    for lower, upper in intervals:
        if lower > covered_to:
            return False
        covered_to = max(covered_to, upper)
        if covered_to >= end:
            return True
    return False


class WeeklyShare(NamedTuple):
    basis: str
    total_bytes: int
    stopped_bytes: int

    @property
    def percent(self) -> float:
        return 100 * self.stopped_bytes / self.total_bytes


def weekly_share(db: duckdb.DuckDBPyConnection, source: str, job_id: str, as_of: datetime) -> WeeklyShare | str:
    """Return the supported share inputs or the reason the share is unknown."""
    start, end = report_week(as_of)
    rows = db.execute("""
        SELECT size_basis, sum(total_bytes), sum(stopped_bytes),
               sum(unknown_size_count), sum(unknown_state_count), bool_and(coverage_complete)
        FROM weekly_backup_volume
        WHERE source_id = ? AND job_id = ? AND window_start = ? AND window_end = ?
        GROUP BY size_basis
        ORDER BY size_basis
    """, [source, job_id, start, end]).fetchall()
    if not backup_coverage(db, source, job_id, start, end, as_of) or any(not row[5] for row in rows):
        return "incomplete_backup_coverage"
    if not rows:
        return "no_successful_backup_volume"
    if any(row[3] for row in rows):
        return "unknown_backup_size"
    if len(rows) != 1:
        return "mixed_backup_size_basis"
    basis, total, stopped, _, unknown_state_count, _ = rows[0]
    if basis not in ("archive", "logical"):
        return "unknown_backup_size_basis"

    # A complete task query does not guarantee that enrichment recovered
    # every successful artifact. Missing logs cannot establish a denominator.
    unknown_volume = db.execute("""
        SELECT EXISTS (
            SELECT 1 FROM task_events t
            WHERE t.source_id = ? AND t.job_id = ? AND t.task_kind = 'vzdump'
                AND coalesce(t.ended_at, t.started_at) >= ? AND coalesce(t.ended_at, t.started_at) < ?
                AND (t.result = 'unknown' OR coalesce(t.conflicting_copies, false)
                    OR t.job_mapping IN ('ambiguous', 'unknown')
                    OR (t.result = 'success' AND NOT EXISTS (
                        SELECT 1 FROM backup_artifacts a
                        WHERE a.source_id = t.source_id AND a.job_id = t.job_id AND a.task_id = t.task_id
                            AND a.result = 'success' AND a.task_ended_at = t.ended_at
                    )))
            UNION ALL
            SELECT 1 FROM backup_artifacts a
            WHERE a.source_id = ? AND a.job_id = ? AND a.result = 'unknown'
                AND a.task_ended_at >= ? AND a.task_ended_at < ?
                AND NOT EXISTS (
                    SELECT 1 FROM task_events t WHERE t.source_id = a.source_id AND t.task_id = a.task_id
                        AND t.result IN ('failure', 'pending')
                )
        )
    """, [source, job_id, start, end, source, job_id, start, end]).fetchone()[0]
    if unknown_volume:
        return "unknown_backup_volume"

    if unknown_state_count:
        return "unknown_backup_guest_state"
    if not total:
        return "zero_successful_backup_volume"

    return WeeklyShare(basis, total, stopped)


def _diagnostic(rule: AlertConfig, code: str, *times: datetime) -> AlertDiagnostic:
    return AlertDiagnostic(rule.id, rule.entity, code, tuple(sorted(set(times))))


def _reason(
    rule: AlertConfig, *times: datetime, entity: str | None = None, **observed: Scalar,
) -> AlertReason:
    return AlertReason(rule.id, rule.kind, entity or rule.entity, tuple(observed.items()), tuple(sorted(set(times))))


def _threshold(rule: AlertConfig, total: int) -> Fraction:
    assert rule.threshold_percent is not None
    return Fraction(str(rule.threshold_percent)) * total


_SOURCE_STREAMS = {
    "source/proxmox": ("node_samples", "guest_samples", "pool_samples", "backup_jobs"),
    "source/zfs": ("pool_samples",),
    "source/gpu": ("gpu_samples",),
    "source/http": ("service_samples",),
    REPORT_SOURCE: ("backup_report_runs",),
}


@dataclass(frozen=True)
class _Collection:
    run_id: str
    started_at: datetime
    completed_at: datetime
    expected: list[str] | None
    received: list[str] | None
    outcome: str
    error_code: str | None


@dataclass(frozen=True)
class _Freshness:
    first_expected_at: datetime
    last_valid_at: datetime | None = None

    @property
    def reference_at(self) -> datetime:
        return self.last_valid_at or self.first_expected_at


class _MonitoringSource:
    def __init__(
        self, db: duckdb.DuckDBPyConnection, source: str, as_of: datetime,
        expected: list[tuple[str, str]], markers: set[str], first_expected: dict[str, datetime],
    ) -> None:
        self.as_of = as_of
        self.source = source
        self.markers = markers
        self.collections = [_Collection(*row) for row in db.execute("""
            SELECT run_id, started_at, completed_at, expected_entities, received_entities, outcome, error_code
            FROM collection_results
            WHERE source_id = ? AND collector = ? AND completed_at <= ?
            ORDER BY completed_at DESC, started_at DESC, run_id DESC
        """, [source, source.removeprefix("source/"), as_of]).fetchall()]
        self.valid_by_run: dict[str, dict[str, datetime]] = defaultdict(dict)
        latest: dict[tuple[str, str], datetime] = {}
        for stream in _SOURCE_STREAMS[source]:
            # Backup-job freshness follows task-query coverage, independent of executions.
            freshness = """max(least(collected_at, observed_at, coverage_end))
                FILTER (WHERE coverage_complete AND coverage_end <= $as_of)
            """ if stream == "backup_jobs" else "max(least(collected_at, observed_at))"
            for run_id, entity, valid_at, fresh_at in db.execute(f"""
                SELECT run_id, entity_id, max(least(collected_at, observed_at)), {freshness}
                FROM {stream}
                WHERE source_id = $source AND least(collected_at, observed_at) <= $as_of
                GROUP BY run_id, entity_id
            """, {"source": source, "as_of": as_of}).fetchall():
                by_entity = self.valid_by_run[run_id]
                by_entity[entity] = max(valid_at, by_entity.get(entity, valid_at))
                if fresh_at is not None:
                    key = stream, entity
                    latest[key] = max(fresh_at, latest.get(key, fresh_at))
        self.entities = {
            (stream, entity): _Freshness(min(first_expected.get(entity, as_of), as_of), latest.get((stream, entity)))
            for stream, entity in expected
        }
        self.first_expected_at = min(first_expected.get(source, as_of), as_of)

    def _complete(self, result: _Collection) -> bool:
        received = set(result.received or ())
        return (
            result.outcome == "success" and result.error_code is None
            and received.issuperset(result.expected or ())
            and (received - self.markers).issubset(self.valid_by_run.get(result.run_id, {}))
        )

    def _source_freshness(self) -> list[tuple[str, _Freshness]]:
        covered = [(entity, freshness) for (_, entity), freshness in self.entities.items()]
        if not covered:
            # A complete device inventory can legitimately contain zero devices.
            at = max((
                min(self.valid_by_run.get(result.run_id, {}).values(), default=result.completed_at)
                for result in self.collections if self._complete(result)
            ), default=None)
            return [(self.source, _Freshness(self.first_expected_at, at))]

        # Inventory endpoints can return a valid empty listing, leaving only
        # the persisted result's coverage marker as evidence for that stream.
        started: dict[str, datetime] = {}
        received: dict[str, datetime] = {}
        for result in self.collections:
            for marker in self.markers.intersection(result.expected or ()):
                started[marker] = min(result.started_at, started.get(marker, result.started_at))
            for marker in self.markers.intersection(result.received or ()):
                received.setdefault(marker, result.completed_at)
        covered.extend((marker, _Freshness(at, received.get(marker))) for marker, at in started.items())
        return covered

    def stale(self, rule: AlertConfig) -> AlertReason | None:
        assert rule.max_age_seconds is not None
        covered = (
            self._source_freshness() if rule.entity == self.source else
            [(entity, freshness) for (_, entity), freshness in self.entities.items() if entity == rule.entity]
        )
        stale = sorted({
            entity for entity, item in covered
            if (self.as_of - item.reference_at).total_seconds() > rule.max_age_seconds
        })
        if not stale:
            return None
        oldest = min((item for _, item in covered), key=lambda item: item.reference_at)
        last_valid_at = oldest.last_valid_at if all(item.last_valid_at is not None for _, item in covered) else None
        return _reason(
            rule, oldest.reference_at, last_valid_at=last_valid_at.isoformat() if last_valid_at else None,
            age_seconds=(self.as_of - oldest.reference_at).total_seconds(), max_age_seconds=rule.max_age_seconds,
            stale_entities=", ".join(stale),
        )

    def failures(self, rule: AlertConfig) -> AlertReason | None:
        assert rule.consecutive_failures is not None
        failed_at = []
        for result in self.collections:
            if result.outcome in ("partial", "failed"):
                failed_at.append(result.completed_at)
            elif self._complete(result):
                break
            # A reported success with rejected samples cannot clear the streak.
        if len(failed_at) < rule.consecutive_failures:
            return None
        return _reason(rule, failed_at[-1], failed_at[0], failure_count=len(failed_at),
                       consecutive_failures=rule.consecutive_failures)


def _first_expected_times(
    db: duckdb.DuckDBPyConnection, sources: list[str],
) -> dict[str, dict[str, datetime]]:
    first_expected: dict[str, dict[str, datetime]] = defaultdict(dict)
    # Older quality snapshots may predate the expectation table.
    if db.execute("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
            WHERE table_catalog = current_database() AND table_name = 'monitoring_expectations'
        )
    """).fetchone()[0]:
        for source, entity, at in db.execute("""
            SELECT source_id, entity_id, first_expected_at FROM monitoring_expectations
            WHERE source_id IN (SELECT unnest(?::VARCHAR[]))
        """, [sources]).fetchall():
            first_expected[source][entity] = at
    return first_expected


def _monitoring_reasons(
    db: duckdb.DuckDBPyConnection, config: Config, as_of: datetime,
) -> dict[str, tuple[str, AlertReason]]:
    sources = {f"source/{name}" for name in enabled_collectors(config)}
    entities: dict[str, list[tuple[str, str]]] = defaultdict(list)
    owners: dict[str, set[str]] = defaultdict(set)
    for stream, source, entity in _expected_entities(config):
        entities[source].append((stream, entity))
        owners[entity].add(source)
    rules: dict[str, list[AlertConfig]] = defaultdict(list)
    for rule in config.alerts:
        if rule.kind in (AlertKind.DATA_STALE, AlertKind.COLLECTION_FAILED) and rule.entity in sources:
            rules[rule.entity].append(rule)
        elif rule.kind == AlertKind.DATA_STALE and len(owners[rule.entity]) == 1:
            rules[next(iter(owners[rule.entity]))].append(rule)
    if not rules:
        return {}
    first_expected = _first_expected_times(db, sorted(rules))
    proxmox_markers = {"source/proxmox/backup-jobs"} | {
        f"{node}/{endpoint}" for node in config.proxmox.nodes for endpoint in ("qemu", "lxc", "storage", "tasks")
    }
    reasons = {}
    for source, source_rules in rules.items():
        markers = proxmox_markers if source == "source/proxmox" else set()
        evidence = _MonitoringSource(db, source, as_of, entities[source], markers, first_expected[source])
        for rule in source_rules:
            reason = evidence.stale(rule) if rule.kind == AlertKind.DATA_STALE else evidence.failures(rule)
            if reason is not None:
                reasons[rule.id] = (source, reason)
    return reasons


class _Evidence:
    def __init__(
        self, db: duckdb.DuckDBPyConnection, config: Config, as_of: datetime,
        forecasts: tuple[ForecastSummary, ...] | None,
    ) -> None:
        self.db = db
        self.config = config
        self.as_of = as_of
        self.forecasts = None if forecasts is None else {item.forecast.pool_id: item.forecast for item in forecasts}
        self.report_age_hours = {report.id: report.max_age_hours for report in config.backup_reports}
        self.reports_expected = (_first_expected_times(db, [REPORT_SOURCE])[REPORT_SOURCE]
                                 if self.report_age_hours else {})

    def _stale(self, at: datetime) -> bool:
        return (self.as_of - at).total_seconds() > self.config.quality.max_age_seconds

    def _latest(
        self, rule: AlertConfig, table: str, source: str, fields: str, *, cutoff: datetime | None = None,
    ) -> tuple | AlertDiagnostic:
        # Keep conflicting readings at the same effective time visible.
        cutoff = self.as_of if cutoff is None else cutoff
        rows = self.db.execute(f"""
            SELECT DISTINCT least(collected_at, observed_at) AS evidence_at, {fields}
            FROM {table}
            WHERE source_id = ? AND entity_id = ? AND least(collected_at, observed_at) <= ?
            QUALIFY dense_rank() OVER (ORDER BY evidence_at DESC) = 1
        """, [source, rule.entity, cutoff]).fetchall()
        if not rows:
            return _diagnostic(rule, "no_usable_sample")
        at = rows[0][0]
        if self._stale(at):
            return _diagnostic(rule, "stale_sample", at)
        if len(rows) != 1:
            return _diagnostic(rule, "ambiguous_sample", at)
        return rows[0]

    def _pool(self, rule: AlertConfig) -> AlertReason | AlertDiagnostic | None:
        source = "source/proxmox" if rule.entity in self.config.proxmox.storage_pools else "source/zfs"
        fields = "canonical_pool_id, used_bytes, total_bytes"
        sample = self._latest(rule, "pool_samples", source, fields)
        if isinstance(sample, AlertDiagnostic):
            return sample
        at, canonical, used, capacity = sample
        if not capacity:
            return _diagnostic(rule, "unknown_pool_capacity", at)
        if rule.kind == AlertKind.POOL_USAGE:
            if 100 * used >= _threshold(rule, capacity):
                return _reason(rule, at, entity=canonical, usage_percent=100 * used / capacity,
                               used_bytes=used, total_bytes=capacity)
            return None

        forecast = self._pool_forecast(rule.entity)
        if forecast is None:
            return _diagnostic(rule, "no_forecast")
        forecast_at, full_at, confidence, reason = forecast
        if forecast_at > self.as_of or self._stale(forecast_at):
            return _diagnostic(rule, "future_forecast" if forecast_at > self.as_of else "stale_forecast", forecast_at)
        if full_at is None or reason is not None:
            return _diagnostic(rule, reason or "unknown_fill_date", forecast_at)
        if confidence not in ("medium", "high"):
            return _diagnostic(rule, "low_forecast_confidence", forecast_at)
        fitted = self._latest(rule, "pool_samples", source, fields, cutoff=forecast_at)
        if isinstance(fitted, AlertDiagnostic):
            return fitted
        fitted_at, fitted_canonical, _, fitted_capacity = fitted
        if (fitted_canonical, fitted_capacity) != (canonical, capacity):
            return _diagnostic(rule, "forecast_capacity_changed", fitted_at, at, forecast_at)

        assert rule.within_days is not None
        if (full_at - self.as_of) <= timedelta(days=min(rule.within_days, timedelta.max.days)):
            return _reason(rule, fitted_at, forecast_at, entity=canonical,
                           full_at=full_at.isoformat(), confidence=confidence)
        return None

    def _pool_forecast(self, pool_id: str) -> tuple[datetime, datetime | None, str, str | None] | None:
        if self.forecasts is not None:
            item: Forecast | None = self.forecasts.get(pool_id)
            return (item.as_of, item.full_at, item.confidence, item.reason) if item else None
        if not self.db.execute("""
            SELECT count(*) FROM information_schema.tables
            WHERE table_catalog = current_database() AND table_name = 'forecasts'
        """).fetchone()[0]:
            return None
        return self.db.execute("""
            SELECT as_of, full_at, confidence, reason FROM forecasts WHERE pool_id = ?
        """, [pool_id]).fetchone()

    def _backup_failed(self, rule: AlertConfig) -> AlertReason | AlertDiagnostic | None:
        rows = self.db.execute("""
            SELECT task_id, result, coalesce(ended_at, least(collected_at, observed_at)) AS event_at,
                   least(collected_at, observed_at) AS evidence_at,
                   coalesce(conflicting_copies, false) OR job_mapping IN ('ambiguous', 'unknown') AS ambiguous
            FROM task_events
            WHERE source_id = 'source/proxmox' AND task_kind = 'vzdump' AND job_id = ?
                AND result <> 'pending'
                AND greatest(least(collected_at, observed_at), started_at, ended_at) <= ?
            QUALIFY dense_rank() OVER (ORDER BY event_at DESC) = 1
            ORDER BY task_id
        """, [rule.entity, self.as_of]).fetchall()
        if not rows:
            return _diagnostic(rule, "no_completed_backup")
        completed_at = rows[0][2]
        results = {row[1] for row in rows}
        if len(results) != 1 or "unknown" in results or any(row[4] for row in rows):
            return _diagnostic(rule, "ambiguous_backup_result", completed_at)
        task_id, _, _, at, _ = max(rows, key=lambda row: row[3])
        # Partial collection can retain an explicit outcome, but ambiguous job
        # attribution can hide a newer completed execution.
        job = self._latest(rule, "backup_jobs", "source/proxmox", "enabled, mapping_known")
        if isinstance(job, AlertDiagnostic):
            if job.code == "ambiguous_sample":
                return job
        elif job[2] is False:
            return _diagnostic(rule, "ambiguous_job_mapping", job[0])
        coverage_at = self._backup_coverage_end(rule.entity)
        if coverage_at is None:
            return _diagnostic(rule, "stale_backup_evidence", at, completed_at)
        if self._stale(coverage_at):
            return _diagnostic(rule, "stale_backup_evidence", at, completed_at, coverage_at)
        if "failure" in results:
            return _reason(rule, completed_at, at, coverage_at, result="failure", task_id=task_id)
        return None

    def _backup_coverage_end(self, job_id: str) -> datetime | None:
        return self.db.execute("""
            SELECT max(coverage_end) FROM backup_jobs
            WHERE source_id = 'source/proxmox' AND entity_id = ? AND job_id = ?
                AND coverage_complete AND greatest(least(collected_at, observed_at), coverage_end) <= ?
        """, [job_id, job_id, self.as_of]).fetchone()[0]

    def _backup_missing(self, rule: AlertConfig) -> AlertReason | AlertDiagnostic | None:
        job = self._latest(rule, "backup_jobs", "source/proxmox", "enabled, mapping_known")
        if isinstance(job, AlertDiagnostic):
            return job
        at, enabled, mapping_known = job
        if not enabled:
            return None
        if mapping_known is False:
            return _diagnostic(rule, "ambiguous_job_mapping", at)
        assert rule.missing_days is not None
        end = self._backup_coverage_end(rule.entity)
        if end is None or self._stale(end) or rule.missing_days > (end - datetime.min.replace(tzinfo=UTC)).days:
            return _diagnostic(rule, "incomplete_backup_coverage", at)
        # A collection's query ends before the later alert stage can evaluate it.
        start = end - timedelta(days=rule.missing_days)
        if not backup_coverage(self.db, "source/proxmox", rule.entity, start, end, self.as_of):
            return _diagnostic(rule, "incomplete_backup_coverage", start, at, end)

        results = {result for result, in self.db.execute("""
            SELECT DISTINCT CASE WHEN coalesce(conflicting_copies, false)
                OR job_mapping IN ('ambiguous', 'unknown') THEN 'unknown' ELSE result END
            FROM task_events
            WHERE source_id = 'source/proxmox' AND task_kind = 'vzdump' AND job_id = ?
                AND result <> 'pending'
                AND greatest(least(collected_at, observed_at), started_at, ended_at) <= ?
                AND (ended_at >= ? OR (ended_at IS NULL AND result = 'unknown'))
        """, [rule.entity, self.as_of, start]).fetchall()}
        if "success" in results:
            return None
        if "unknown" in results:
            return _diagnostic(rule, "ambiguous_backup_result", start, at, end)
        return _reason(rule, start, at, end, successful_completions=0)

    def _backup_share(self, rule: AlertConfig) -> AlertReason | AlertDiagnostic | None:
        start, end = report_week(self.as_of)
        volume = weekly_share(self.db, "source/proxmox", rule.entity, self.as_of)
        if isinstance(volume, str):
            return _diagnostic(rule, volume, start, end)
        if 100 * volume.stopped_bytes > _threshold(rule, volume.total_bytes):
            return _reason(rule, start, end, stopped_share_percent=volume.percent,
                           stopped_bytes=volume.stopped_bytes, total_bytes=volume.total_bytes, size_basis=volume.basis)
        return None

    def _restore_test(self, rule: AlertConfig) -> AlertReason | AlertDiagnostic | None:
        latest = self.db.execute("""
            SELECT record_id, finished_at, collected_at, ok, failed_count, stale_count
            FROM backup_report_runs
            WHERE report_id = ? AND finished_at <= ? AND collected_at <= ?
            ORDER BY finished_at DESC, collected_at DESC, record_id DESC
            LIMIT 1
        """, [rule.entity, self.as_of, self.as_of]).fetchone()
        if rule.kind == AlertKind.RESTORE_TEST_STALE:
            finished_at = latest[1] if latest else None
            reference = finished_at or min(self.reports_expected.get(rule.entity, self.as_of), self.as_of)
            age_seconds = (self.as_of - reference).total_seconds()
            max_age_hours = self.report_age_hours[rule.entity]
            if age_seconds > max_age_hours * 3600:
                return _reason(rule, reference, last_finished_at=finished_at.isoformat() if finished_at else None,
                               age_seconds=age_seconds, max_age_hours=max_age_hours)
            return None

        if latest is None:
            return _diagnostic(rule, "no_valid_report")
        record_id, finished_at, collected_at, ok, failed_count, stale_count = latest
        if ok and not (failed_count or stale_count):
            return None
        guests = self.db.execute("""
            SELECT guest, result, error FROM backup_report_results
            WHERE record_id = ? AND result IN ('failed', 'stale')
            ORDER BY result_index
        """, [record_id]).fetchall()
        details = []
        # Bound the guest list within ntfy's message budget, keeping whole UTF-8 entries.
        remaining = 1600
        for guest, result, error in guests:
            name = display_text(guest)
            name = name if len(name) <= 100 else name[:99] + "…"
            message = display_text(error or "")
            entry = f"{name} ({result})" + (f": {message}" if message else "")
            remaining -= len(entry.encode("utf-8")) + 2
            if remaining < 0:
                details.append("…")
                break
            details.append(entry)
        return _reason(rule, finished_at, collected_at, ok=ok, failed_count=failed_count,
                       stale_count=stale_count, failing_guests="; ".join(details) if details else None)

    def check(self, rule: AlertConfig) -> AlertReason | AlertDiagnostic | None:
        match rule.kind:
            case AlertKind.POOL_USAGE | AlertKind.POOL_FULL_WITHIN:
                return self._pool(rule)
            case AlertKind.BACKUP_FAILED:
                return self._backup_failed(rule)
            case AlertKind.BACKUP_MISSING:
                return self._backup_missing(rule)
            case AlertKind.BACKUP_STOPPED_SHARE:
                return self._backup_share(rule)
            case AlertKind.RESTORE_TEST_FAILED | AlertKind.RESTORE_TEST_STALE:
                return self._restore_test(rule)
            case AlertKind.GUEST_STOPPED:
                sample = self._latest(rule, "guest_samples", "source/proxmox", "state")
                if isinstance(sample, AlertDiagnostic):
                    return sample
                at, state = sample
                if state == "stopped":
                    return _reason(rule, at, state=state)
            case AlertKind.SERVICE_DOWN:
                sample = self._latest(rule, "service_samples", "source/http",
                                      "healthy, expected_status, status_code, error_code")
                if isinstance(sample, AlertDiagnostic):
                    return sample
                at, healthy, expected, status, error = sample
                configured = next(service.expected_status for service in self.config.services if service.id == rule.entity)
                if expected != configured:
                    return _diagnostic(rule, "probe_expectation_changed", at)
                if healthy is False:
                    return _reason(rule, at, healthy=healthy, status_code=status, error_code=error)
        return None
