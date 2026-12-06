"""Per-load validation and diagnostics for rebuilt telemetry."""

from datetime import UTC, datetime
import math
from pathlib import Path
from typing import Any, NamedTuple

import duckdb

from labwatch.collectors.base import Clock
from labwatch.config import Config
from labwatch.store import RawStore


FUTURE_TOLERANCE_SECONDS = 60
_DATASET = "dataset"


class QualityResult(NamedTuple):
    run_id: str | None
    entity_id: str
    rule: str
    severity: str
    observed_at: datetime
    detail: str


def load(config: Config, *, clock: Clock | None = None) -> tuple[Path, tuple[QualityResult, ...]]:
    """Rebuild usable tables and return the persisted diagnostics from that load."""
    from labwatch.rebuild import _rebuild_locked

    store = RawStore(config.runtime.data_dir)
    with store.write_lock():
        as_of = clock.now() if clock is not None else datetime.now(UTC)
        path = _rebuild_locked(store, None, None, config=config, as_of=as_of)
        return path, _read_failures(path)


def _read_failures(path: Path) -> tuple[QualityResult, ...]:
    with duckdb.connect(str(path), read_only=True, config={
        "autoinstall_known_extensions": "false", "TimeZone": "UTC", "threads": "1",
    }) as db:
        rows = db.execute("""
            SELECT run_id, entity_id, rule, severity, observed_at, detail
            FROM quality_results ORDER BY entity_id, rule, observed_at, run_id, severity, detail
        """).fetchall()
    return tuple(QualityResult(*row) for row in rows)


def enabled_collectors(config: Config) -> set[str]:
    names = {"proxmox"}
    if config.zfs.enabled:
        names.add("zfs")
    if config.gpu.enabled:
        names.add("gpu")
    if config.services:
        names.add("http")
    if config.backup_reports:
        names.add("reports")
    return names


def _expected_entities(config: Config) -> list[tuple[str, str, str]]:
    zfs_pools = tuple(f"zfs/{pool}" for pool in config.zfs.pools) if config.zfs.enabled else ()
    streams = (
        ("node_samples", "source/proxmox", config.proxmox.nodes),
        ("guest_samples", "source/proxmox", config.proxmox.expected_running_guests),
        ("pool_samples", "source/proxmox", config.proxmox.storage_pools),
        ("backup_jobs", "source/proxmox", config.proxmox.backup_jobs),
        ("pool_samples", "source/zfs", zfs_pools),
        ("service_samples", "source/http", (service.id for service in config.services)),
        ("backup_report_runs", "source/reports", (report.id for report in config.backup_reports)),
    )
    return [(table, source, entity) for table, source, entities in streams for entity in entities]


def invalid_value_rule(field: str, value: object, as_of: datetime | None) -> str | None:
    # The raw store encodes nonfinite normalized numbers as tagged JSON values.
    if (isinstance(value, float) and not math.isfinite(value)) or (
        isinstance(value, dict) and value.get("nonfinite") in ("nan", "inf", "-inf")
    ):
        return "nonfinite"
    if type(value) in (int, float):
        if field.endswith("_bytes") and value < 0:
            return "negative_bytes"
        if field.endswith("_percent") and not 0 <= value <= 100:
            return "percentage_range"
        if field in ("uptime_seconds", "latency_ms") and value < 0:
            return "negative_duration"
    if (as_of is not None and isinstance(value, datetime)
            and (value - as_of).total_seconds() > FUTURE_TOLERANCE_SECONDS):
        return "future_timestamp"
    return None


def usage_issues(values: dict[str, Any]) -> list[tuple[str, str]]:
    return [
        ("usage_above_capacity", used)
        for used, capacity in (("used_bytes", "total_bytes"), ("available_bytes", "total_bytes"),
                               ("memory_used_bytes", "memory_total_bytes"))
        if values.get(used) is not None and values.get(capacity) is not None and values[used] > values[capacity]
    ]


def create_results(db: duckdb.DuckDBPyConnection) -> None:
    db.execute("""
        CREATE OR REPLACE TABLE quality_results (
            run_id VARCHAR, entity_id VARCHAR NOT NULL, rule VARCHAR NOT NULL,
            severity VARCHAR NOT NULL, observed_at TIMESTAMPTZ NOT NULL, detail VARCHAR NOT NULL
        )
    """)


def finish(
    db: duckdb.DuckDBPyConnection, config: Config, as_of: datetime, observation_tables: tuple[str, ...],
) -> None:
    expected = _expected_entities(config)
    collectors = sorted(enabled_collectors(config))
    db.execute("CREATE TEMP TABLE expected_entities (stream VARCHAR, source_id VARCHAR, entity_id VARCHAR)")
    if expected:
        db.executemany("INSERT INTO expected_entities VALUES (?, ?, ?)", expected)
    # A configured job's clock is its inventory/coverage sample, independent of task execution.
    series = " UNION ALL ".join(f"""
        SELECT '{table}' AS stream, source_id, entity_id, run_id, collected_at, record_id,
            least(collected_at, observed_at) AS evidence_at
        FROM {table}
    """ for table in sorted({table for table, _, _ in expected}))
    db.execute("""
        CREATE TEMP TABLE latest_quality_run AS
        SELECT (SELECT run_id FROM collection_runs ORDER BY started_at DESC, run_id DESC LIMIT 1) AS run_id
    """)
    if series:
        db.execute(f"""
            INSERT INTO quality_results
            WITH samples AS (
                SELECT stream, source_id, entity_id, evidence_at, run_id
                FROM ({series}) JOIN expected_entities USING (stream, source_id, entity_id)
                QUALIFY row_number() OVER (
                    PARTITION BY stream, source_id, entity_id, evidence_at
                    ORDER BY collected_at DESC, run_id DESC, record_id DESC
                ) = 1
            ), intervals AS (
                SELECT *, lag(evidence_at) OVER entity AS previous_at,
                    max(evidence_at) OVER (PARTITION BY stream, source_id, entity_id) AS latest_at
                FROM samples
                WINDOW entity AS (PARTITION BY stream, source_id, entity_id ORDER BY evidence_at)
            ), limits AS (
                SELECT ?::TIMESTAMPTZ AS as_of, ?::DOUBLE AS max_age, ?::DOUBLE AS max_gap
            )
            SELECT run_id, entity_id, 'stale', 'error', evidence_at, stream || ' latest sample exceeds max age'
            FROM intervals, limits
            WHERE evidence_at = latest_at AND epoch(as_of - evidence_at) > max_age
            UNION ALL
            SELECT run_id, entity_id, 'missing_interval', 'error', evidence_at, stream || ' gap exceeds max gap'
            FROM intervals, limits
            WHERE epoch(evidence_at - previous_at) > max_gap
            UNION ALL
            SELECT latest_quality_run.run_id, entity_id, 'no_rows', 'error', as_of, stream || ' has no usable samples'
            FROM expected_entities e, limits, latest_quality_run
            WHERE NOT EXISTS (
                SELECT 1 FROM samples s WHERE (s.stream, s.source_id, s.entity_id) = (e.stream, e.source_id, e.entity_id)
            )
        """, [as_of, _seconds(config.quality.max_age_seconds), _seconds(config.quality.max_gap_seconds)])
    empty = " AND ".join(f"NOT EXISTS (SELECT 1 FROM {table})" for table in observation_tables)
    db.execute(f"""
        INSERT INTO quality_results
        SELECT run_id, ?, 'empty_dataset', 'error', ?, 'No usable telemetry'
        FROM latest_quality_run WHERE {empty}
    """, [_DATASET, as_of])
    _monitoring_results(db, config, as_of, collectors)


def _seconds(value: int) -> int:
    # DuckDB intervals between supported Python datetimes fit below this bound.
    return min(value, 3652500 * 86400)


def _monitoring_results(
    db: duckdb.DuckDBPyConnection, config: Config, as_of: datetime, collectors: list[str],
) -> None:
    db.execute("""
        INSERT INTO quality_results
        SELECT run_id, entity_id, 'incomplete_coverage', 'error', collected_at, 'Backup job task-query coverage is incomplete'
        FROM (
            SELECT j.* FROM backup_jobs j JOIN expected_entities e USING (source_id, entity_id)
            WHERE e.stream = 'backup_jobs'
            QUALIFY row_number() OVER (
                PARTITION BY source_id, entity_id
                ORDER BY least(collected_at, observed_at) DESC, collected_at DESC, record_id DESC
            ) = 1
        ) latest WHERE enabled AND NOT coverage_complete
    """)
    db.execute("""
        INSERT INTO quality_results
        SELECT run_id, source_id, 'collection_failed', 'error', completed_at, 'Latest collection outcome is ' || outcome
        FROM (
            SELECT * FROM collection_results WHERE collector IN (SELECT unnest(?::VARCHAR[]))
            QUALIFY row_number() OVER (PARTITION BY source_id ORDER BY completed_at DESC, run_id DESC) = 1
        ) latest WHERE outcome IN ('partial', 'failed')
        UNION ALL
        SELECT run_id, ?, 'unfinished_run', 'error', started_at, 'Collection run exceeded one collection interval'
        FROM collection_runs
        WHERE outcome = 'in_progress' AND list_has_any(expected_collectors, ?::VARCHAR[])
            AND epoch(?::TIMESTAMPTZ - started_at) > ?
    """, [collectors, _DATASET, collectors, as_of, _seconds(config.runtime.collection_interval_seconds)])
