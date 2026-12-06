"""Rebuild DuckDB telemetry and weekly volume from immutable raw evidence."""

from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import groupby
import json
import math
import os
from pathlib import Path
from typing import Any
import warnings

import duckdb

from labwatch import quality
from labwatch.collectors import gpu, proxmox, reports, zfs
from labwatch.config import Config
from labwatch.models import ErrorCode, Observation, ParseStatus, RawEnvelope, require_utc
from labwatch.store import METADATA_SCHEMA_VERSION, RawStore, _sync_directory, _temporary_path


@dataclass(frozen=True)
class _Table:
    # A trailing ? denotes nullable fields. Predicates check relationships across columns.
    fields: str
    key: str
    check: str = "true"
    priority: str = ""


_SAMPLE = "source_id, entity_id, collected_at"
_STATES = "('running', 'stopped', 'paused')"
_RESULTS = "('pending', 'success', 'failure', 'unknown')"
_RECORD = "record_id VARCHAR"
_SAMPLE_FIELDS = (
    "record_id VARCHAR, run_id VARCHAR, source_id VARCHAR, entity_id VARCHAR, "
    "collected_at TIMESTAMPTZ, observed_at TIMESTAMPTZ?"
)
_TABLES = {
    "collection_runs": _Table(
        "record_id VARCHAR?, run_id VARCHAR, started_at TIMESTAMPTZ, completed_at TIMESTAMPTZ?, "
        "expected_collectors VARCHAR[], outcome VARCHAR", "run_id",
        """(completed_at IS NULL OR completed_at >= started_at)
        AND outcome IN ('in_progress', 'empty', 'success', 'partial', 'failed')""",
        "completed_at DESC NULLS LAST, ",
    ),
    "collection_results": _Table(
        f"{_RECORD}, run_id VARCHAR, source_id VARCHAR, collector VARCHAR, started_at TIMESTAMPTZ, "
        "completed_at TIMESTAMPTZ, expected_entities VARCHAR[]?, received_entities VARCHAR[]?, "
        "outcome VARCHAR, error_code VARCHAR?", "run_id, source_id",
        "completed_at >= started_at AND outcome IN ('success', 'partial', 'failed')",
        "completed_at DESC, ",
    ),
    "node_samples": _Table(
        "node_id VARCHAR, cpu_percent DOUBLE, memory_used_bytes UBIGINT, memory_total_bytes UBIGINT, "
        "uptime_seconds UBIGINT", _SAMPLE,
        "cpu_percent BETWEEN 0 AND 100 AND memory_total_bytes > 0 AND memory_used_bytes <= memory_total_bytes",
    ),
    "guest_samples": _Table(
        "node_id VARCHAR, guest_kind VARCHAR, guest_id UBIGINT, name VARCHAR?, state VARCHAR, cpu_percent DOUBLE?, "
        "memory_used_bytes UBIGINT?, memory_total_bytes UBIGINT?, uptime_seconds UBIGINT?", _SAMPLE,
        f"""guest_kind IN ('qemu', 'lxc') AND guest_id > 0 AND state IN {_STATES}
        AND (cpu_percent IS NULL OR cpu_percent BETWEEN 0 AND 100)
        AND (memory_total_bytes IS NULL OR memory_total_bytes > 0)
        AND (memory_used_bytes IS NULL OR memory_used_bytes <= memory_total_bytes)
        AND (state = 'stopped' OR (cpu_percent IS NOT NULL AND memory_used_bytes IS NOT NULL))""",
    ),
    "pool_samples": _Table(
        "canonical_pool_id VARCHAR, node_id VARCHAR?, storage_id VARCHAR?, pool_name VARCHAR?, "
        "used_bytes UBIGINT, total_bytes UBIGINT, available_bytes UBIGINT?, usage_percent DOUBLE?, "
        "active BOOLEAN?, enabled BOOLEAN?, health VARCHAR", _SAMPLE,
        """used_bytes <= total_bytes AND (available_bytes IS NULL OR available_bytes <= total_bytes)
        AND ((total_bytes = 0 AND active IS NOT NULL AND NOT (active AND enabled) AND usage_percent IS NULL)
             OR (total_bytes > 0 AND usage_percent BETWEEN 0 AND 100))""",
    ),
    "task_events": _Table(
        "task_id VARCHAR, job_id VARCHAR?, node_id VARCHAR, guest_id UBIGINT?, task_kind VARCHAR, "
        "started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ?, result VARCHAR, exit_status VARCHAR?, "
        "job_mapping VARCHAR?, conflicting_copies BOOLEAN?", "source_id, task_id",
        f"""result IN {_RESULTS} AND (ended_at IS NULL OR ended_at >= started_at)
        AND (result NOT IN ('success', 'failure') OR ended_at IS NOT NULL)
        AND (result <> 'pending' OR ended_at IS NULL)""",
        "(result IN ('success', 'failure') OR coalesce(conflicting_copies, false)) DESC, collected_at DESC, ",
    ),
    "task_coverage": _Table(
        "node_id VARCHAR, requested_start TIMESTAMPTZ, requested_end TIMESTAMPTZ, "
        "complete BOOLEAN, next_cursor TIMESTAMPTZ?", "source_id, run_id, node_id",
        """source_id = 'source/proxmox' AND entity_id = node_id || '/tasks'
        AND requested_start <= requested_end AND requested_end <= collected_at
        AND (next_cursor IS NULL OR (complete AND next_cursor = requested_end))""",
    ),
    "backup_jobs": _Table(
        "job_id VARCHAR, node_id VARCHAR?, enabled BOOLEAN, schedule VARCHAR?, target_ids UBIGINT[], "
        "selection VARCHAR?, coverage_start TIMESTAMPTZ?, coverage_end TIMESTAMPTZ?, "
        "coverage_complete BOOLEAN, mapping_known BOOLEAN?", _SAMPLE,
        "NOT coverage_complete OR (coverage_start < coverage_end AND coalesce(mapping_known, true))",
    ),
    "backup_artifacts": _Table(
        "task_id VARCHAR, guest_id UBIGINT, guest_kind VARCHAR, artifact_id VARCHAR, job_id VARCHAR?, "
        "node_id VARCHAR, started_at TIMESTAMPTZ?, ended_at TIMESTAMPTZ?, start_time_reason VARCHAR?, "
        "end_time_reason VARCHAR?, log_time_offset_minutes BIGINT?, task_started_at TIMESTAMPTZ, "
        "task_ended_at TIMESTAMPTZ?, result VARCHAR, volume_category VARCHAR, backup_size_bytes UBIGINT?, "
        "size_basis VARCHAR, size_reason VARCHAR?, size_source_unit VARCHAR?, size_evidence_record_id VARCHAR?, "
        "guest_state_at_backup VARCHAR?, state_reason VARCHAR?, state_observed_at TIMESTAMPTZ?, "
        "state_evidence_record_id VARCHAR?, task_evidence_record_id VARCHAR, backup_mode VARCHAR?, logs_complete BOOLEAN",
        "source_id, task_id, guest_kind, guest_id, artifact_id",
        f"""guest_id > 0 AND guest_kind IN ('qemu', 'lxc') AND result IN {_RESULTS}
        AND (ended_at IS NULL OR started_at IS NULL OR ended_at >= started_at)
        AND (task_ended_at IS NULL OR task_ended_at >= task_started_at)
        AND (state_observed_at IS NULL OR state_observed_at <= started_at)
        AND (guest_state_at_backup IS NULL OR guest_state_at_backup IN {_STATES} OR guest_state_at_backup = 'unknown')
        AND size_basis IN ('archive', 'logical', 'transferred', 'unknown')
        AND (backup_size_bytes IS NULL OR size_basis <> 'unknown')
        AND volume_category = CASE result WHEN 'success' THEN 'successful'
            WHEN 'unknown' THEN 'unknown' ELSE 'partial' END
        AND (result <> 'success' OR (task_ended_at IS NOT NULL AND logs_complete))""",
        "collected_at DESC, ",
    ),
    "gpu_samples": _Table(
        "gpu_id VARCHAR, gpu_index UBIGINT?, gpu_name VARCHAR?, utilization_percent DOUBLE?, "
        "memory_used_bytes UBIGINT?, memory_total_bytes UBIGINT?, temperature_c DOUBLE?, power_w DOUBLE?, "
        "gpu_index_reason VARCHAR?, gpu_name_reason VARCHAR?, utilization_percent_reason VARCHAR?, "
        "memory_used_bytes_reason VARCHAR?, memory_total_bytes_reason VARCHAR?, "
        "temperature_c_reason VARCHAR?, power_w_reason VARCHAR?", _SAMPLE,
        """(utilization_percent IS NULL OR utilization_percent BETWEEN 0 AND 100)
        AND (memory_total_bytes IS NULL OR memory_total_bytes > 0)
        AND (memory_total_bytes IS NULL OR memory_used_bytes IS NULL OR memory_used_bytes <= memory_total_bytes)
        AND (temperature_c IS NULL OR temperature_c >= 0) AND (power_w IS NULL OR power_w >= 0)""",
    ),
    "service_samples": _Table(
        "service_id VARCHAR, expected_status UBIGINT, status_code UBIGINT?, latency_ms DOUBLE, "
        "healthy BOOLEAN, error_code VARCHAR?", _SAMPLE,
        """expected_status BETWEEN 100 AND 599 AND latency_ms >= 0
        AND (status_code IS NULL OR status_code BETWEEN 100 AND 599)
        AND ((healthy AND status_code = expected_status AND error_code IS NULL)
             OR (NOT healthy AND error_code IS NOT NULL))""",
    ),
    "backup_report_runs": _Table(
        "report_id VARCHAR, job VARCHAR, host TEXT, started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ, "
        "ok BOOLEAN, ok_count UBIGINT, failed_count UBIGINT, stale_count UBIGINT", "record_id",
    ),
    "backup_report_results": _Table(
        "result_index UBIGINT, guest TEXT, archive_id TEXT?, archive_age_hours DOUBLE?, "
        "restore_seconds DOUBLE?, result VARCHAR, error TEXT?", "record_id, result_index",
    ),
}
_OBSERVATIONS = {
    "node_status": "node_samples", "guest_status": "guest_samples", "pool_status": "pool_samples",
    "task_event": "task_events", "task_coverage": "task_coverage",
    "backup_job": "backup_jobs", "backup_artifact": "backup_artifacts",
    "gpu_samples": "gpu_samples", "service_samples": "service_samples",
}
_EVIDENCE_TABLES = {*_OBSERVATIONS.values(), "backup_report_runs", "backup_report_results"}


def _columns(table: str) -> list[tuple[str, str]]:
    fields = _TABLES[table].fields
    if table in _EVIDENCE_TABLES:
        fields = f"{_SAMPLE_FIELDS}, {fields}"
    return [tuple(field.split()) for field in fields.split(", ")]


def _typed(value: Any, dtype: str) -> Any:
    """Check types before insertion so DuckDB cannot coerce invalid scalars."""
    if dtype.endswith("?"):
        return None if value is None else _typed(value, dtype[:-1])
    match dtype:
        case "VARCHAR" if isinstance(value, str) and value.strip() and value.isprintable():
            return value
        case "TEXT" if isinstance(value, str):
            return value
        case "TIMESTAMPTZ" if isinstance(value, (str, datetime)):
            value = datetime.fromisoformat(value) if isinstance(value, str) else value
            require_utc(value)
            return value
        case "UBIGINT" if type(value) is int and 0 <= value < 2**64:
            return value
        case "BIGINT" if type(value) is int and -(2**63) <= value < 2**63:
            return value
        case "DOUBLE" if type(value) in (float, int) and math.isfinite(value):
            return float(value)
        case "BOOLEAN" if type(value) is bool:
            return value
        case "VARCHAR[]" | "UBIGINT[]":
            if dtype == "UBIGINT[]" and isinstance(value, str):
                value = json.loads(value)
            if isinstance(value, (list, tuple)):
                return [_typed(item, dtype[:-2]) for item in value]
    raise ValueError("invalid clean field")


def _stage(
    connection: duckdb.DuckDBPyConnection, columns: dict[str, list[tuple[str, str]]],
    rows: dict[str, list[dict[str, Any]]], as_of: datetime | None,
) -> None:
    diagnostics = []
    for table, records in rows.items():
        fields = columns[table]
        # Run timestamps are checked at publication, including manifest-only rows.
        field_as_of = None if table == "collection_runs" else as_of
        valid = []
        for record in records:
            values = {}
            for name, dtype in fields:
                raw = record.get(name)
                try:
                    value = _typed(raw, dtype)
                except (ValueError, OverflowError):
                    rule = quality.invalid_value_rule(name, raw, None) or "invalid_field"
                else:
                    rule = quality.invalid_value_rule(name, value, field_as_of)
                    if rule is None:
                        values[name] = value
                        continue
                diagnostics.append(_diagnostic(table, record, rule, name, as_of))
            issues = quality.usage_issues(values)
            diagnostics.extend(_diagnostic(table, record, rule, name, as_of) for rule, name in issues)
            if len(values) == len(fields) and not issues:
                valid.append(tuple(values.values()))
        if valid:
            columns_sql = ", ".join(f"unnest(?::{dtype.removesuffix('?')}[])" for _, dtype in fields)
            connection.execute(f"INSERT INTO stage_{table} SELECT {columns_sql}",
                               list(zip(*valid, strict=True)))
    if diagnostics:
        connection.executemany("INSERT INTO quality_results VALUES (?, ?, ?, ?, ?, ?)", diagnostics)


def _diagnostic(
    table: str, record: dict[str, Any], rule: str, field: str, as_of: datetime | None,
) -> quality.QualityResult:
    timestamp = record.get("collected_at") or record.get("completed_at") or record.get("started_at")
    try:
        timestamp = _typed(timestamp, "TIMESTAMPTZ")
    except ValueError:
        timestamp = as_of or datetime(1970, 1, 1, tzinfo=UTC)
    return quality.QualityResult(
        record.get("run_id"), record.get("entity_id") or record.get("source_id") or "dataset",
        rule, "error", timestamp, f"{table}.{field}",
    )


def _records(paths: Iterable[Path]) -> Iterator[RawEnvelope]:
    files = list(map(str, paths))
    if not files:
        return
    unknown = set()
    with duckdb.connect(config={"autoinstall_known_extensions": "false", "TimeZone": "UTC", "threads": "1"}) as reader:
        reader.execute("""
            SELECT DISTINCT record_id, schema_version, run_id, source_id, collector, entity_id,
                            collected_at, observed_at, payload, parse_status, error_code
            FROM read_parquet(?, hive_partitioning = false)
            ORDER BY run_id, source_id, collector, schema_version DESC, collected_at, record_id, payload
        """, [files])
        while batch := reader.fetchmany(512):
            for record_id, version, run_id, source_id, collector, entity_id, at, observed, payload, status, code in batch:
                if version not in (1, METADATA_SCHEMA_VERSION):
                    unknown.add(version)
                    continue
                yield RawEnvelope(
                    record_id=record_id, schema_version=version, run_id=run_id, source_id=source_id,
                    collector=collector, entity_id=entity_id, collected_at=at, observed_at=observed,
                    payload=payload, parse_status=ParseStatus(status), error_code=ErrorCode(code) if code else None,
                )
    if unknown:
        warnings.warn(f"Unsupported raw schema versions: {', '.join(map(str, sorted(unknown)))}", stacklevel=2)


def _json_object(text: str | None) -> dict[str, Any]:
    try:
        value = json.loads(text or "")
    except (ValueError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}


def _observation_row(
    rows: dict[str, list[dict[str, Any]]], raw: RawEnvelope, kind: str, entity_id: str,
    values: dict[str, Any], observed_at: datetime | str | None,
) -> None:
    if table := _OBSERVATIONS.get(kind):
        if table == "service_samples":
            values = {**values, "service_id": entity_id}
        rows[table].append({
            **values, "entity_id": entity_id, "record_id": raw.record_id, "run_id": raw.run_id,
        "source_id": raw.source_id, "collected_at": raw.collected_at,
        "observed_at": raw.observed_at if observed_at is None else observed_at,
        })


def _legacy_proxmox(row: RawEnvelope) -> tuple[Observation, ...]:
    """Recover v1 inventory and task evidence whose endpoint is in the envelope."""
    marker = row.entity_id or ""
    payload = row.payload or ""
    if marker == "source/proxmox/backup-jobs":
        return tuple(proxmox._observation(row, job.job_id, "backup_job", (
            ("job_id", job.job_id), ("node_id", job.node), ("enabled", job.enabled),
            ("schedule", job.schedule), ("target_ids", json.dumps(job.target_ids)),
            ("selection", job.selection), ("coverage_complete", False),
        )) for job in proxmox.parse_backup_jobs(payload, envelope=row))
    node, _, endpoint = marker.partition("/")
    if endpoint == "tasks":
        tasks: dict[str, proxmox.TaskRecord] = {}
        for task in proxmox.parse_tasks(payload, node=node, envelope=row):
            previous = tasks.get(task.task_id)
            tasks[task.task_id] = proxmox._merge_task(previous, task) if previous is not None else task
        return tuple(proxmox._observation(row, task.task_id, "task_event", (
            ("task_id", task.task_id), ("node_id", task.node), ("task_kind", task.task_kind),
            ("guest_id", task.guest_id), ("started_at", proxmox._iso(task.started_at)),
            ("ended_at", proxmox._iso(task.ended_at)), ("result", task.result),
            ("exit_status", task.exit_status), ("conflicting_copies", task.conflict),
        )) for task in tasks.values())
    if marker and endpoint in ("", "qemu", "lxc", "storage"):
        return proxmox._parse(endpoint or "status", payload, node, row)
    return ()


def _usable(raw: RawEnvelope) -> bool:
    # A command envelope can contain both invalid rows and valid sibling rows.
    return raw.parse_status == ParseStatus.PARSED or (
        raw.collector in ("gpu", "zfs") and raw.payload is not None
        and raw.error_code in (ErrorCode.COMMAND_FAILED, ErrorCode.INVALID_RESPONSE, ErrorCode.INCOMPLETE)
    )


def _legacy_observations(rows: dict[str, list[dict[str, Any]]], records: tuple[RawEnvelope, ...]) -> None:
    for raw in records:
        if not _usable(raw):
            continue
        payload = _json_object(raw.payload)
        stdout = payload.get("stdout")
        observations = ()
        try:
            if raw.collector == "proxmox":
                observations = _legacy_proxmox(raw)
            elif raw.collector == "gpu" and isinstance(stdout, str):
                observations = gpu.parse_nvidia_smi_output(stdout, envelope=raw).observations
            elif raw.collector == "zfs" and isinstance(stdout, str) and raw.parse_status == ParseStatus.PARSED:
                # Only a successfully parsed v1 listing proves which pools were configured.
                pools = tuple({line.split("\t")[0] for line in stdout.splitlines() if "\t" in line})
                observations = zfs.parse_zpool_output(stdout, pools=pools, envelope=raw).observations
            elif raw.collector == "http" and raw.entity_id is not None:
                _observation_row(rows, raw, "service_samples", raw.entity_id, payload, raw.observed_at)
        except (ValueError, OverflowError):
            continue
        for item in observations:
            _observation_row(rows, raw, item.kind, item.entity_id, dict(item.values), item.observed_at)


def _source_rows(
    records: tuple[RawEnvelope, ...],
    outcomes: dict[str, str],
) -> dict[str, list[dict[str, Any]]]:
    rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
    evidence = {row.record_id: row for row in records if row.schema_version == 1}
    for raw in evidence.values():
        if raw.source_id == reports.SOURCE_ID and raw.collector == reports.COLLECTOR:
            _report_rows(rows, raw)
    metadata = [row for row in records if row.schema_version == METADATA_SCHEMA_VERSION
                and row.parse_status == ParseStatus.PARSED]
    for raw in metadata:
        payload = _json_object(raw.payload)
        identity = {"record_id": raw.record_id, "source_id": raw.source_id, "run_id": raw.run_id,
                    "collector": raw.collector, "completed_at": raw.collected_at}
        if (payload.get("kind") == "collection_run" and raw.source_id == "source/pipeline"
                and raw.collector == "pipeline"):
            rows["collection_runs"].append({
                **identity, "started_at": payload.get("started_at"),
                "completed_at": payload.get("completed_at"),
                "expected_collectors": payload.get("expected_collectors"), "outcome": payload.get("outcome"),
            })
        elif payload.get("kind") == "collection_result":
            rows["collection_results"].append({
                **identity, **{key: payload.get(key) for key in
                                ("started_at", "expected_entities", "received_entities", "outcome", "error_code")},
            })
            observations = payload.get("observations")
            if not isinstance(observations, list):
                continue
            for item in observations:
                if not isinstance(item, dict) or not isinstance(item.get("record_id"), str):
                    continue
                proof = evidence.get(item["record_id"])
                values = item.get("values")
                if (proof is not None and _usable(proof) and isinstance(values, dict)
                        and isinstance(item.get("kind"), str) and isinstance(item.get("entity_id"), str)
                        and item.get("collected_at") == proof.collected_at.isoformat()):
                    _observation_row(rows, proof, item["kind"], item["entity_id"], values, item.get("observed_at"))
    if not metadata and evidence:
        _legacy_observations(rows, records)
        first, last = records[0], records[-1]
        errors = [row.error_code for row in records if row.error_code is not None]
        usable = any(table in rows for table in _OBSERVATIONS.values()) or any(
            row.parse_status == ParseStatus.PARSED for row in records
        )
        outcome = outcomes.get(first.collector) or (
            "partial" if errors and usable else "success" if usable else "failed"
        )
        rows["collection_results"].append({
            "record_id": last.record_id, "run_id": first.run_id, "source_id": first.source_id,
            "collector": first.collector, "started_at": first.collected_at, "completed_at": last.collected_at,
            "outcome": outcome, "error_code": errors[0] if errors else None,
        })
    return rows


def _report_rows(rows: dict[str, list[dict[str, Any]]], raw: RawEnvelope) -> None:
    if raw.parse_status != ParseStatus.PARSED or raw.payload is None or raw.entity_id is None:
        return
    try:
        report = reports.parse_report(raw.payload)
    except ValueError:
        return
    identity = {
        "record_id": raw.record_id, "run_id": raw.run_id, "source_id": raw.source_id,
        "entity_id": raw.entity_id, "collected_at": raw.collected_at,
    }
    counts = Counter(item.result for item in report.results)
    rows["backup_report_runs"].append({
        **identity, "report_id": raw.entity_id, "job": report.job, "host": report.host,
        "started_at": report.started_at, "finished_at": report.finished_at, "ok": report.ok,
        "ok_count": counts["ok"], "failed_count": counts["failed"], "stale_count": counts["stale"],
    })
    for index, item in enumerate(report.results):
        rows["backup_report_results"].append({
            **identity, "observed_at": report.finished_at, "result_index": index, "guest": item.guest,
            "archive_id": item.archive_id, "archive_age_hours": item.archive_age_hours,
            "restore_seconds": item.restore_seconds, "result": item.result, "error": item.error,
        })


def _build_runs(connection: duckdb.DuckDBPyConnection, store: RawStore) -> None:
    # Manifests keep an interrupted run visible even if it published no Parquet.
    connection.execute("""
        CREATE TEMP TABLE run_manifests (
            run_id VARCHAR, started_at TIMESTAMPTZ, completed_at TIMESTAMPTZ,
            expected_collectors VARCHAR[], outcome VARCHAR
        )
    """)
    manifests = [store.read_manifest(path.stem) for path in sorted((store.data_dir / "runs").glob("*.json"))]
    if manifests:
        connection.executemany("INSERT INTO run_manifests VALUES (?, ?, ?, ?, ?)", [
            (row["run_id"], row["started_at"], row["completed_at"], row["expected_collectors"], row["outcome"])
            for row in manifests
        ])
    connection.execute("""
        INSERT INTO stage_collection_runs
        WITH sources AS (
            SELECT run_id, min(record_id) AS record_id, min(started_at) AS started_at,
                list(DISTINCT collector ORDER BY collector) AS expected_collectors
            FROM collection_results GROUP BY run_id
        )
        SELECT sources.record_id, coalesce(manifest.run_id, sources.run_id) AS run_id,
            coalesce(manifest.started_at, sources.started_at), manifest.completed_at,
            coalesce(manifest.expected_collectors, sources.expected_collectors),
            coalesce(manifest.outcome, 'in_progress')
        FROM sources FULL JOIN run_manifests manifest USING (run_id)
        WHERE NOT EXISTS (
            SELECT 1 FROM stage_collection_runs r WHERE r.run_id = coalesce(manifest.run_id, sources.run_id)
        )
    """)


def _publish(
    connection: duckdb.DuckDBPyConnection, table: str, spec: _Table, as_of: datetime | None = None,
) -> None:
    if table in _EVIDENCE_TABLES:
        entity, timestamp = "entity_id", "collected_at"
    elif table == "collection_results":
        entity, timestamp = "source_id", "completed_at"
    else:
        entity, timestamp = "'dataset'", "started_at"
        if as_of is not None:
            connection.execute("""
                INSERT INTO quality_results
                SELECT DISTINCT run_id, 'dataset', 'future_timestamp', 'error', event_at, 'collection_runs.' || field
                FROM stage_collection_runs,
                    LATERAL (VALUES ('started_at', started_at), ('completed_at', completed_at)) AS times(field, event_at)
                WHERE epoch(event_at - ?::TIMESTAMPTZ) > ?
            """, [as_of, quality.FUTURE_TOLERANCE_SECONDS])
            connection.execute("""
                DELETE FROM stage_collection_runs WHERE epoch(greatest(started_at, completed_at) - ?::TIMESTAMPTZ) > ?
            """, [as_of, quality.FUTURE_TOLERANCE_SECONDS])
    connection.execute(f"""
        INSERT INTO quality_results
        SELECT run_id, {entity}, 'invalid_record', 'error', {timestamp}, '{table} field consistency'
        FROM stage_{table} WHERE ({spec.check}) IS NOT TRUE
    """)
    connection.execute(f"""
        CREATE OR REPLACE TABLE {table} AS
        SELECT *
        FROM stage_{table} AS evidence
        WHERE ({spec.check}) IS TRUE
        QUALIFY row_number() OVER (
            PARTITION BY {spec.key} ORDER BY {spec.priority} record_id DESC NULLS LAST, to_json(evidence)
        ) = 1
        ORDER BY ALL
    """)


def _validate_window(window_start: datetime | None, window_end: datetime | None) -> None:
    if window_start is None and window_end is None:
        return
    if window_start is None or window_end is None:
        raise ValueError("both weekly window bounds are required")
    require_utc(window_start)
    require_utc(window_end)
    if window_start >= window_end:
        raise ValueError("weekly window start must precede end")


def _weekly(
    connection: duckdb.DuckDBPyConnection, window_start: datetime | None, window_end: datetime | None,
) -> None:
    if window_start is None and window_end is None:
        # Anchor the default to the evidence so historical replays are repeatable.
        row = connection.execute("""
            SELECT date_trunc('day', max(coalesce(completed_at, started_at))) FROM collection_runs
        """).fetchone()
        window_end = row[0] if row and row[0] else datetime(1970, 1, 8, tzinfo=UTC)
        window_start = window_end - timedelta(days=7)
    connection.execute("""
        CREATE OR REPLACE TABLE weekly_backup_volume AS
        WITH report_window AS (
            SELECT ?::TIMESTAMPTZ AS window_start, ?::TIMESTAMPTZ AS window_end
        ), coverage_intervals AS (
            SELECT source_id, job_id, coverage_start, coverage_end, record_id,
                max(coverage_end) OVER (
                    PARTITION BY source_id, job_id ORDER BY coverage_start, coverage_end, record_id
                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                ) AS prior_end
            FROM backup_jobs, report_window
            WHERE coverage_complete AND coverage_start < window_end AND coverage_end > window_start
        ), coverage_groups AS (
            SELECT *, count(*) FILTER (WHERE prior_end IS NULL OR coverage_start > prior_end) OVER (
                PARTITION BY source_id, job_id ORDER BY coverage_start, coverage_end, record_id
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS coverage_group
            FROM coverage_intervals
        ), covered_jobs AS (
            SELECT DISTINCT source_id, job_id FROM coverage_groups, report_window
            GROUP BY source_id, job_id, coverage_group, window_start, window_end
            HAVING min(coverage_start) <= window_start AND max(coverage_end) >= window_end
        )
        SELECT window_start, window_end, a.source_id, a.job_id, a.guest_kind, a.guest_id, a.size_basis,
            coalesce(sum(a.backup_size_bytes), 0) AS total_bytes,
            coalesce(sum(a.backup_size_bytes) FILTER (WHERE a.guest_state_at_backup = 'stopped'), 0) AS stopped_bytes,
            count(a.backup_size_bytes) AS known_size_count,
            count(*) FILTER (WHERE a.backup_size_bytes IS NULL) AS unknown_size_count,
            count(*) FILTER (WHERE a.guest_state_at_backup IS NULL
                OR a.guest_state_at_backup = 'unknown') AS unknown_state_count,
            coalesce(sum(a.backup_size_bytes) FILTER (WHERE a.guest_state_at_backup IS NULL
                OR a.guest_state_at_backup = 'unknown'), 0)
                AS unknown_state_bytes,
            c.job_id IS NOT NULL AS coverage_complete
        FROM backup_artifacts a
        CROSS JOIN report_window
        LEFT JOIN covered_jobs c ON a.source_id = c.source_id AND a.job_id = c.job_id
        WHERE a.volume_category = 'successful' AND a.result = 'success'
            AND a.task_ended_at >= window_start AND a.task_ended_at < window_end
            AND NOT EXISTS (
                SELECT 1 FROM task_events t WHERE t.source_id = a.source_id AND t.task_id = a.task_id
                    AND (t.result <> 'success' OR t.conflicting_copies
                        OR t.ended_at IS DISTINCT FROM a.task_ended_at OR t.job_id IS DISTINCT FROM a.job_id)
            )
        GROUP BY ALL
        ORDER BY ALL
    """, [window_start, window_end])


MONITORING_EXPECTATIONS_FILE = "monitoring-expectations.json"


def _remember_monitoring_expectations(
    connection: duckdb.DuckDBPyConnection, config: Config, as_of: datetime,
    journal: Path, *, analytics_existed: bool,
) -> None:
    try:
        contents = journal.read_text(encoding="utf-8")
    except FileNotFoundError:
        persisted = None
    else:
        persisted = json.loads(contents)
        if not isinstance(persisted, list) or not persisted or not all(
            isinstance(row, list) and len(row) == 3 and all(isinstance(value, str) for value in row)
            for row in persisted
        ):
            raise ValueError("invalid monitoring expectations journal")
        for _, _, timestamp in persisted:
            require_utc(datetime.fromisoformat(timestamp))
        (has_expectations,) = connection.execute("""
            SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'monitoring_expectations')
        """).fetchone()
        if not has_expectations:
            rule = "monitoring_expectations_missing" if analytics_existed else "analytics_database_missing"
            connection.execute("INSERT INTO quality_results VALUES (NULL, 'dataset', ?, 'error', ?, ?)",
                               [rule, as_of, "restored monitoring expectations from journal"])

    connection.execute("""
        CREATE TABLE IF NOT EXISTS monitoring_expectations (
            source_id VARCHAR, entity_id VARCHAR, first_expected_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (source_id, entity_id)
        )
    """)
    if persisted:
        connection.execute("""
            INSERT INTO monitoring_expectations
            SELECT unnest(?::VARCHAR[]), unnest(?::VARCHAR[]), unnest(?::TIMESTAMPTZ[])
            ON CONFLICT (source_id, entity_id) DO UPDATE SET
                first_expected_at = least(monitoring_expectations.first_expected_at, excluded.first_expected_at)
        """, list(zip(*persisted, strict=True)))
    expected = {(source, entity) for _, source, entity in quality._expected_entities(config)}
    expected.update((f"source/{name}", f"source/{name}") for name in quality.enabled_collectors(config))
    connection.execute("""
        CREATE TEMP TABLE current_monitoring_expectations (source_id VARCHAR, entity_id VARCHAR)
    """)
    connection.executemany("INSERT INTO current_monitoring_expectations VALUES (?, ?)", sorted(expected))
    # Earlier replayed runs can establish when a source or entity was already expected.
    # A run for an existing source alone cannot establish the age of a newly added entity.
    connection.execute("""
        INSERT INTO monitoring_expectations
        SELECT e.source_id, e.entity_id, least(?::TIMESTAMPTZ, min(r.started_at))
        FROM current_monitoring_expectations e
        LEFT JOIN collection_results r ON r.source_id = e.source_id AND r.completed_at <= ?
            AND (e.entity_id = e.source_id OR list_contains(r.expected_entities, e.entity_id))
        WHERE NOT EXISTS (
            SELECT 1 FROM monitoring_expectations previous
            WHERE previous.source_id = e.source_id AND previous.entity_id = e.entity_id
        )
        GROUP BY e.source_id, e.entity_id
    """, [as_of, as_of])
    rows = [[source, entity, first.isoformat()] for source, entity, first in connection.execute("""
        SELECT source_id, entity_id, first_expected_at
        FROM monitoring_expectations ORDER BY source_id, entity_id
    """).fetchall()]
    if rows != persisted:
        with _temporary_path(journal) as temporary:
            with temporary.open("w", encoding="utf-8") as stream:
                json.dump(rows, stream)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, journal)
            _sync_directory(journal.parent)


type _Rows = dict[str, list[dict[str, Any]]]


def _rows_by_run(
    store: RawStore, paths: Iterable[Path], collectors: set[str] | None,
) -> Iterator[tuple[str, _Rows]]:
    for run_id, run in groupby(_records(paths), key=lambda row: row.run_id):
        try:
            outcomes = store.read_manifest(run_id)["collector_outcomes"]
        except FileNotFoundError:
            outcomes = {}
        rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for (_, collector), source in groupby(run, key=lambda row: (row.source_id, row.collector)):
            if collectors is not None and collector not in collectors and collector != "pipeline":
                continue
            for table, records in _source_rows(tuple(source), outcomes).items():
                rows[table].extend(records)
        yield run_id, rows


class _ReplayEvidence:
    """Reuse decoded evidence across complete, append-only demo runs."""

    def __init__(self) -> None:
        self.files: set[Path] = set()
        self.rows: dict[str, _Rows] = {}

    def load(
        self, store: RawStore, paths: tuple[Path, ...], collectors: set[str] | None,
    ) -> list[tuple[str, _Rows]]:
        published = set(paths)
        additions = dict(_rows_by_run(store, sorted(published - self.files), collectors))
        if not self.files <= published or self.rows.keys() & additions.keys():
            self.rows = dict(_rows_by_run(store, paths, collectors))
        else:
            self.rows.update(additions)
        self.files = published
        return sorted(self.rows.items())


def _rebuild_locked(
    store: RawStore, window_start: datetime | None, window_end: datetime | None,
    *, config: Config | None = None, as_of: datetime | None = None, replay: _ReplayEvidence | None = None,
) -> Path:
    if as_of is not None:
        require_utc(as_of)
    collectors = quality.enabled_collectors(config) if config is not None else None
    path = store.data_dir / "analytics.duckdb"
    analytics_existed = path.exists()
    columns = {table: _columns(table) for table in _TABLES}
    with duckdb.connect(str(path), config={"autoinstall_known_extensions": "false", "TimeZone": "UTC", "threads": "1"}) as connection:
        connection.begin()
        quality.create_results(connection)
        for table, fields in columns.items():
            schema = ", ".join(f"{name} {dtype.removesuffix('?')}" for name, dtype in fields)
            connection.execute(f"CREATE TEMP TABLE stage_{table} ({schema})")
        staged: dict[str, list[dict[str, Any]]] = defaultdict(list)
        files = store.raw_files()
        runs = _rows_by_run(store, files, collectors) if replay is None else replay.load(store, files, collectors)
        for _, run in runs:
            for table, records in run.items():
                staged[table].extend(records)
            if len(staged["collection_runs"]) + len(staged["collection_results"]) >= 128:
                _stage(connection, columns, staged, as_of)
                staged.clear()
        _stage(connection, columns, staged, as_of)
        _publish(connection, "collection_results", _TABLES["collection_results"])
        _build_runs(connection, store)
        if collectors is not None:
            connection.execute("""
                DELETE FROM stage_collection_runs
                WHERE len(expected_collectors) > 0 AND NOT list_has_any(expected_collectors, ?::VARCHAR[])
            """, [sorted(collectors)])
        for table, spec in _TABLES.items():
            if table != "collection_results":
                _publish(connection, table, spec, as_of)
        _weekly(connection, window_start, window_end)
        if config is not None and as_of is not None:
            quality.finish(connection, config, as_of, tuple(
                table for table in _OBSERVATIONS.values() if table != "task_coverage"
            ) + ("backup_report_runs",))
            _remember_monitoring_expectations(
                connection, config, as_of, store.data_dir / MONITORING_EXPECTATIONS_FILE,
                analytics_existed=analytics_existed,
            )
        connection.commit()
    return path


def rebuild(
    data_dir: Path, *, window_start: datetime | None = None, window_end: datetime | None = None,
) -> Path:
    """Replay raw evidence without config, using an explicit or evidence-anchored UTC week."""
    _validate_window(window_start, window_end)
    store = RawStore(data_dir)
    with store.write_lock():
        return _rebuild_locked(store, window_start, window_end)
