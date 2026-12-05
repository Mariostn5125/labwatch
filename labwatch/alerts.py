"""Evaluate domain rules against quality-checked telemetry and group incidents."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from fractions import Fraction

import duckdb

from labwatch.collectors.base import Clock
from labwatch.config import AlertConfig, AlertKind, Config
from labwatch.models import Scalar, require_utc
from labwatch.quality import QualityResult
from labwatch.rebuild import _rebuild_locked
from labwatch.store import RawStore


class ProblemFamily(StrEnum):
    STORAGE_CAPACITY = "storage_capacity"
    BACKUP_EXECUTION = "backup_execution"
    BACKUP_VOLUME = "backup_volume"
    GUEST_AVAILABILITY = "guest_availability"
    SERVICE_AVAILABILITY = "service_availability"


_FAMILIES = {
    AlertKind.POOL_USAGE: ProblemFamily.STORAGE_CAPACITY,
    AlertKind.POOL_FULL_WITHIN: ProblemFamily.STORAGE_CAPACITY,
    AlertKind.BACKUP_FAILED: ProblemFamily.BACKUP_EXECUTION,
    AlertKind.BACKUP_MISSING: ProblemFamily.BACKUP_EXECUTION,
    AlertKind.BACKUP_STOPPED_SHARE: ProblemFamily.BACKUP_VOLUME,
    AlertKind.GUEST_STOPPED: ProblemFamily.GUEST_AVAILABILITY,
    AlertKind.SERVICE_DOWN: ProblemFamily.SERVICE_AVAILABILITY,
}


@dataclass(frozen=True)
class AlertReason:
    rule_id: str
    kind: AlertKind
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


def _week(as_of: datetime) -> tuple[datetime, datetime]:
    end = as_of.replace(hour=0, minute=0, second=0, microsecond=0)
    return end - timedelta(days=7), end


def run(config: Config, *, clock: Clock | None = None) -> AlertEvaluation:
    """Refresh quality-checked evidence for the report week and read the forecasts snapshot."""
    store = RawStore(config.runtime.data_dir)
    with store.write_lock():
        as_of = clock.now() if clock is not None else datetime.now(UTC)
        require_utc(as_of)
        path = _rebuild_locked(store, *_week(as_of), config=config, as_of=as_of)
        with duckdb.connect(str(path), read_only=True, config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC",
        }) as db:
            return evaluate(db, config, as_of=as_of)


def evaluate(db: duckdb.DuckDBPyConnection, config: Config, *, as_of: datetime) -> AlertEvaluation:
    """Read an existing quality load. The caller owns the connection and snapshot."""
    require_utc(as_of)
    evidence = _Evidence(db, config, as_of)
    groups: dict[tuple[ProblemFamily, str], list[tuple[AlertConfig, AlertReason]]] = defaultdict(list)
    diagnostics = []
    for rule in sorted(config.alerts, key=lambda rule: rule.id):
        family = _FAMILIES.get(rule.kind)
        if family is None:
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


def _diagnostic(rule: AlertConfig, code: str, *times: datetime) -> AlertDiagnostic:
    return AlertDiagnostic(rule.id, rule.entity, code, tuple(sorted(set(times))))


def _reason(
    rule: AlertConfig, *times: datetime, entity: str | None = None, **observed: Scalar,
) -> AlertReason:
    return AlertReason(rule.id, rule.kind, entity or rule.entity, tuple(observed.items()), tuple(sorted(set(times))))


def _threshold(rule: AlertConfig, total: int) -> Fraction:
    assert rule.threshold_percent is not None
    return Fraction(str(rule.threshold_percent)) * total


class _Evidence:
    def __init__(self, db: duckdb.DuckDBPyConnection, config: Config, as_of: datetime) -> None:
        self.db = db
        self.config = config
        self.as_of = as_of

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

        if not self.db.execute("""
            SELECT count(*) FROM information_schema.tables
            WHERE table_catalog = current_database() AND table_name = 'forecasts'
        """).fetchone()[0]:
            return _diagnostic(rule, "no_forecast")
        forecast = self.db.execute("""
            SELECT as_of, full_at, confidence, reason FROM forecasts WHERE pool_id = ?
        """, [rule.entity]).fetchone()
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
        if self._stale(at):
            return _diagnostic(rule, "stale_backup_evidence", at, completed_at)
        # Partial collection can retain an explicit outcome, but ambiguous job
        # attribution can hide a newer completed execution.
        job = self._latest(rule, "backup_jobs", "source/proxmox", "enabled, mapping_known")
        if isinstance(job, AlertDiagnostic):
            if job.code == "ambiguous_sample":
                return job
        elif job[2] is False:
            return _diagnostic(rule, "ambiguous_job_mapping", job[0])
        if "failure" in results:
            return _reason(rule, completed_at, at, result="failure", task_id=task_id)
        return None

    def _coverage(self, rule: AlertConfig, start: datetime, end: datetime) -> bool:
        intervals = self.db.execute("""
            SELECT coverage_start, coverage_end FROM backup_jobs
            WHERE source_id = 'source/proxmox' AND entity_id = ? AND job_id = ?
                AND coverage_complete AND coverage_start <= ? AND coverage_end >= ?
                AND greatest(least(collected_at, observed_at), coverage_end) <= ?
            ORDER BY coverage_start, coverage_end
        """, [rule.entity, rule.entity, end, start, self.as_of]).fetchall()
        covered_to = start
        for lower, upper in intervals:
            if lower > covered_to:
                return False
            covered_to = max(covered_to, upper)
            if covered_to >= end:
                return True
        return False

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
        if rule.missing_days > (self.as_of - datetime.min.replace(tzinfo=UTC)).days:
            return _diagnostic(rule, "incomplete_backup_coverage", at)
        start = self.as_of - timedelta(days=rule.missing_days)
        if not self._coverage(rule, start, self.as_of):
            return _diagnostic(rule, "incomplete_backup_coverage", start, at, self.as_of)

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
            return _diagnostic(rule, "ambiguous_backup_result", start, at, self.as_of)
        return _reason(rule, start, at, self.as_of, successful_completions=0)

    def _backup_share(self, rule: AlertConfig) -> AlertReason | AlertDiagnostic | None:
        start, end = _week(self.as_of)
        rows = self.db.execute("""
            SELECT size_basis, sum(total_bytes), sum(stopped_bytes),
                   sum(unknown_size_count), sum(unknown_state_bytes), bool_and(coverage_complete)
            FROM weekly_backup_volume
            WHERE source_id = 'source/proxmox' AND job_id = ? AND window_start = ? AND window_end = ?
            GROUP BY size_basis
            ORDER BY size_basis
        """, [rule.entity, start, end]).fetchall()
        if not self._coverage(rule, start, end) or any(not row[5] for row in rows):
            return _diagnostic(rule, "incomplete_backup_coverage", start, end)
        if not rows:
            return _diagnostic(rule, "no_successful_backup_volume", start, end)
        if any(row[3] for row in rows):
            return _diagnostic(rule, "unknown_backup_size", start, end)
        if len(rows) != 1:
            return _diagnostic(rule, "mixed_backup_size_basis", start, end)
        basis, total, stopped, _, unknown_state_bytes, _ = rows[0]
        if basis not in ("archive", "logical"):
            return _diagnostic(rule, "unknown_backup_size_basis", start, end)

        # A complete task query does not guarantee that enrichment recovered
        # every successful artifact. Missing logs cannot establish a denominator.
        unknown_volume = self.db.execute("""
            SELECT EXISTS (
                SELECT 1 FROM task_events t
                WHERE t.source_id = 'source/proxmox' AND t.job_id = ? AND t.task_kind = 'vzdump'
                    AND coalesce(t.ended_at, t.started_at) >= ? AND coalesce(t.ended_at, t.started_at) < ?
                    AND (t.result = 'unknown' OR coalesce(t.conflicting_copies, false)
                        OR (t.result = 'success' AND NOT EXISTS (
                            SELECT 1 FROM backup_artifacts a
                            WHERE a.source_id = t.source_id AND a.job_id = t.job_id AND a.task_id = t.task_id
                                AND a.result = 'success'
                        )))
                UNION ALL
                SELECT 1 FROM backup_artifacts a
                WHERE a.source_id = 'source/proxmox' AND a.job_id = ? AND a.result = 'unknown'
                    AND a.task_ended_at >= ? AND a.task_ended_at < ?
                    AND NOT EXISTS (
                        SELECT 1 FROM task_events t WHERE t.source_id = a.source_id AND t.task_id = a.task_id
                            AND t.result IN ('failure', 'pending')
                    )
            )
        """, [rule.entity, start, end, rule.entity, start, end]).fetchone()[0]
        if unknown_volume:
            return _diagnostic(rule, "unknown_backup_volume", start, end)

        # The weekly rollup tracks unknown-state bytes. A zero-byte artifact
        # with unknown state still leaves the evidence incomplete.
        unknown_state = unknown_state_bytes or self.db.execute("""
            SELECT EXISTS (
                SELECT 1 FROM backup_artifacts a
                WHERE a.source_id = 'source/proxmox' AND a.job_id = ?
                    AND a.result = 'success' AND a.volume_category = 'successful'
                    AND a.task_ended_at >= ? AND a.task_ended_at < ?
                    AND (a.guest_state_at_backup IS NULL OR a.guest_state_at_backup = 'unknown')
                    AND NOT EXISTS (
                        SELECT 1 FROM task_events t WHERE t.source_id = a.source_id AND t.task_id = a.task_id
                            AND t.result <> 'success'
                    )
            )
        """, [rule.entity, start, end]).fetchone()[0]
        if unknown_state:
            return _diagnostic(rule, "unknown_backup_guest_state", start, end)
        if not total:
            return _diagnostic(rule, "zero_successful_backup_volume", start, end)

        if 100 * stopped > _threshold(rule, total):
            return _reason(rule, start, end, stopped_share_percent=100 * stopped / total,
                           stopped_bytes=stopped, total_bytes=total, size_basis=basis)
        return None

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
