"""Estimate storage fill dates from quality-validated daily pool usage."""

from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from itertools import groupby, takewhile
from pathlib import Path
import statistics
from typing import NamedTuple

import duckdb

from labwatch.collectors.base import Clock
from labwatch.config import Config
from labwatch.rebuild import _rebuild_locked
from labwatch.store import RawStore


class Forecast(NamedTuple):
    pool_id: str
    as_of: datetime
    window_start: datetime
    daily_rate_bytes: float | None = None
    full_at: datetime | None = None
    confidence: str = "low"
    r_squared: float | None = None
    residual_std_bytes: float | None = None
    sample_count: int = 0
    reason: str | None = None


class ForecastSummary(NamedTuple):
    forecast: Forecast
    span_days: int = 0
    coverage: float = 0.0
    usage_drops: int = 0
    outliers: int = 0


class _Sample(NamedTuple):
    at: datetime
    used: int
    capacity: int


def _grade(count: int, coverage: float, r_squared: float | None) -> str:
    if r_squared is not None:
        if count >= 14 and coverage >= 0.90 and r_squared >= 0.8:
            return "high"
        if count >= 7 and coverage >= 0.80 and r_squared >= 0.5:
            return "medium"
    return "low"


def _estimate(result: Forecast, samples: Sequence[_Sample], config: Config) -> ForecastSummary:
    if not samples:
        return ForecastSummary(result._replace(reason="insufficient_data"))

    latest = samples[-1]
    segment = list(takewhile(
        lambda sample: sample.at >= result.window_start and sample.capacity == latest.capacity,
        reversed(samples),
    ))
    segment.reverse()
    stale = (result.as_of - latest.at).total_seconds() > config.quality.max_age_seconds
    full_at = latest.at if not stale and latest.used == latest.capacity else None
    if not segment:
        reason = "insufficient_data" if full_at is None else None
        if stale:
            reason = "stale"
        return ForecastSummary(result._replace(full_at=full_at, reason=reason))

    # A lasting step across half the capacity is a new usage regime. A single
    # interior spike that immediately returns to the prior range stays an outlier.
    discontinuity = False
    for index in range(len(segment) - 1, 0, -1):
        previous, current = segment[index - 1:index + 1]
        if 2 * abs(current.used - previous.used) < latest.capacity:
            continue
        if index + 1 < len(segment) and 2 * abs(segment[index + 1].used - previous.used) < latest.capacity:
            continue
        if index >= 2 and 2 * abs(current.used - segment[index - 2].used) < latest.capacity:
            continue
        segment = segment[index:]
        discontinuity = True
        break
    first = segment[0]
    # Count occupied cadence slots over the observed segment, with half an interval of jitter.
    cadence = config.runtime.collection_interval_seconds
    slots = {round((sample.at - first.at).total_seconds() / cadence) for sample in segment}
    coverage = len(slots) / (max(slots) + 1)
    days = []
    medians = []
    for day, samples_on_day in groupby(segment, key=lambda sample: sample.at.date()):
        days.append((day - first.at.date()).days)
        # Center byte counts before using floats so small changes on large pools remain visible.
        medians.append(statistics.median(sample.used - first.used for sample in samples_on_day))
    result = result._replace(sample_count=len(days))
    drops = sum(current < previous for previous, current in zip(medians, medians[1:]))
    summary = ForecastSummary(result, days[-1], coverage, drops)
    if stale:
        return summary._replace(forecast=result._replace(reason="stale"))

    if (len(days) < max(2, config.forecast.minimum_samples)
            or days[-1] < config.forecast.minimum_days or coverage < 0.80):
        reason = ("usage_discontinuity" if discontinuity else "insufficient_data") if full_at is None else None
        return summary._replace(forecast=result._replace(full_at=full_at, reason=reason))

    slope, intercept = statistics.linear_regression(days, medians)
    residuals = [used - (intercept + slope * day) for day, used in zip(days, medians)]
    residual_std = statistics.pstdev(residuals)
    r_squared = min(1.0, statistics.correlation(days, medians) ** 2) if min(medians) != max(medians) else None
    outliers = sum(abs(residual) > max(1.0, 3 * residual_std) for residual in residuals)
    reason = None
    if full_at is None:
        if slope <= 0:
            reason = "not_growing"
        else:
            remaining_days = (latest.capacity - latest.used) / slope
            try:
                full_at = latest.at + timedelta(days=remaining_days)
            except OverflowError:
                reason = "out_of_range"

    return summary._replace(forecast=result._replace(
        daily_rate_bytes=slope, full_at=full_at, confidence=_grade(len(days), coverage, r_squared),
        r_squared=r_squared, residual_std_bytes=residual_std, reason=reason,
    ), outliers=outliers)


def evaluate(db: duckdb.DuckDBPyConnection, config: Config, *, as_of: datetime) -> tuple[ForecastSummary, ...]:
    """Estimate from the caller's quality-checked snapshot."""
    window_days = config.forecast.window_days
    if window_days <= (as_of.date() - date.min).days:
        window_start = as_of - timedelta(days=window_days)
    else:
        window_start = datetime.min.replace(tzinfo=UTC)
    proxmox_pools = config.proxmox.storage_pools
    zfs_pools = tuple(f"zfs/{pool}" for pool in config.zfs.pools) if config.zfs.enabled else ()
    pools: dict[str, list[_Sample]] = {pool_id: [] for pool_id in sorted(proxmox_pools + zfs_pools)}
    ambiguous: set[str] = set()

    rows = db.execute("""
        WITH distinct_samples AS (
            SELECT DISTINCT entity_id, least(collected_at, observed_at) AS sample_at, used_bytes, total_bytes
            FROM pool_samples
            WHERE ((source_id = 'source/proxmox' AND entity_id IN (SELECT unnest(?::VARCHAR[])))
                OR (source_id = 'source/zfs' AND entity_id IN (SELECT unnest(?::VARCHAR[]))))
                AND total_bytes > 0 AND least(collected_at, observed_at) <= ?
        ), samples AS (
            SELECT entity_id, sample_at, first(used_bytes) AS used_bytes,
                first(total_bytes) AS total_bytes, count(*) > 1 AS conflicting
            FROM distinct_samples GROUP BY entity_id, sample_at
        )
        SELECT * FROM samples
        QUALIFY sample_at >= ? OR row_number() OVER (PARTITION BY entity_id ORDER BY sample_at DESC) = 1
        ORDER BY entity_id, sample_at
    """, [list(proxmox_pools), list(zfs_pools), as_of, window_start]).fetchall()
    for pool_id, at, used, capacity, conflicting in rows:
        if conflicting:
            pools[pool_id].clear()
            ambiguous.add(pool_id)
        else:
            ambiguous.discard(pool_id)
            pools[pool_id].append(_Sample(at, used, capacity))
    return tuple(
        ForecastSummary(Forecast(pool_id, as_of, window_start, reason="ambiguous_sample"))
        if pool_id in ambiguous else _estimate(Forecast(pool_id, as_of, window_start), samples, config)
        for pool_id, samples in pools.items()
    )



def run(
    config: Config, *, clock: Clock | None = None, _snapshot: Path | None = None,
) -> tuple[ForecastSummary, ...]:
    """Atomically replace the forecasts, refreshing telemetry unless replay supplied it."""
    store = RawStore(config.runtime.data_dir)
    as_of = clock.now() if clock is not None else datetime.now(UTC)
    with store.write_lock():
        # Use the configured rebuild from quality.load and hold its lock through forecast publication.
        path = _snapshot or _rebuild_locked(store, None, None, config=config, as_of=as_of)
        with duckdb.connect(str(path), config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC", "threads": "1",
        }) as db:
            db.begin()
            summaries = evaluate(db, config, as_of=as_of)
            db.execute("""
                CREATE OR REPLACE TABLE forecasts (
                    pool_id VARCHAR PRIMARY KEY, as_of TIMESTAMPTZ NOT NULL, window_start TIMESTAMPTZ NOT NULL,
                    daily_rate_bytes DOUBLE, full_at TIMESTAMPTZ, confidence VARCHAR NOT NULL,
                    r_squared DOUBLE, residual_std_bytes DOUBLE, sample_count BIGINT NOT NULL, reason VARCHAR
                )
            """)
            if summaries:
                db.executemany("INSERT INTO forecasts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                               [summary.forecast for summary in summaries])
            db.commit()
    return summaries


def format_summary(summaries: Sequence[ForecastSummary]) -> str:
    lines = [f"Storage forecasts for {len(summaries)} pool(s). Estimates assume unchanged capacity and workload."]
    for item, span, coverage, drops, outliers in summaries:
        full_at = item.full_at.isoformat() if item.full_at is not None else "-"
        rate = f"{item.daily_rate_bytes:.6g}" if item.daily_rate_bytes is not None else "-"
        r_squared = f"{item.r_squared:.6g}" if item.r_squared is not None else "-"
        residual = f"{item.residual_std_bytes:.6g}" if item.residual_std_bytes is not None else "-"
        lines.append(
            f"{item.pool_id}\tfull_at={full_at}\treason={item.reason or '-'}\tconfidence={item.confidence}"
            f"\tdaily_rate_bytes={rate}\tsample_count={item.sample_count}\tspan_days={span}\tcoverage={coverage:.1%}"
            f"\tr_squared={r_squared}\tresidual_std_bytes={residual}\tusage_drops={drops}\toutliers={outliers}"
        )
    return "\n".join(lines)
