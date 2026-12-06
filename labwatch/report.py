"""Render a weekly Markdown report from quality-checked telemetry."""

from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import UTC, datetime
from html import escape
import os
from pathlib import Path
from typing import NamedTuple

import duckdb

from labwatch import alerts, forecast, quality
from labwatch.collectors.base import Clock
from labwatch.collectors.reports import display_text
from labwatch.config import Config
from labwatch.models import Scalar, require_utc
from labwatch.rebuild import MONITORING_EXPECTATIONS_FILE, _OBSERVATIONS, _rebuild_locked
from labwatch.store import RawStore, _sync_directory, _temporary_path


_GIB = 2 ** 30
_PROXMOX = "source/proxmox"
_DB_CONFIG = {"autoinstall_known_extensions": "false", "TimeZone": "UTC"}
_CURRENT_QUALITY = {
    "collection_failed", "empty_dataset", "incomplete_coverage", "no_rows", "stale", "unfinished_run",
}


def _bytes(value: int | None) -> str:
    return "Unknown" if value is None else f"{value:,} B ({value / _GIB:,.2f} GiB)"


def _time(value: datetime | None) -> str:
    return value.isoformat().replace("+00:00", "Z") if value is not None else "Unknown"


def _number(value: float | None) -> str:
    return "Unknown" if value is None else f"{value:,.2f}"


def _observed_value(name: str, value: Scalar) -> str:
    if name == "age_seconds" and isinstance(value, (int, float)):
        return f"{_number(value)} ({value / 3600:.2f} hours)"
    return _number(value) if value is None or isinstance(value, float) else str(value)


def _cell(value: object) -> str:
    return escape(" ".join(str(value).split()), quote=False).replace("|", "&#124;")


def _table(headers: tuple[str, ...], rows: Iterable[tuple], empty: str) -> list[str]:
    formatted = ["| " + " | ".join(map(_cell, row)) + " |" for row in rows]
    if not formatted:
        return [empty, ""]
    return [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join("---" for _ in headers) + " |",
        *formatted, "",
    ]


def _summary(db: duckdb.DuckDBPyConnection, start: datetime, end: datetime) -> list[str]:
    outcomes = db.execute("""
        SELECT outcome, count(*) FROM collection_runs
        WHERE started_at >= ? AND started_at < ? GROUP BY outcome ORDER BY outcome
    """, [start, end]).fetchall()
    # Use sample time for series and completion (or start if pending) for tasks.
    evidence = [
        (table, "least(collected_at, observed_at)") for table in sorted(_OBSERVATIONS.values())
        if table.endswith("_samples") or table == "backup_jobs"
    ] + [
        ("task_events", "coalesce(ended_at, started_at)"),
        ("backup_artifacts", "coalesce(task_ended_at, task_started_at)"),
        ("backup_report_runs", "finished_at"),
    ]
    queries = " UNION ALL ".join(
        f"SELECT 1 FROM {table} WHERE {at} >= $start AND {at} < $end" for table, at in evidence
    )
    has_data = db.execute(f"SELECT EXISTS ({queries})", {"start": start, "end": end}).fetchone()[0]
    lines = ["## Summary", ""]
    if not has_data:
        lines.extend(["### No data", "", "No usable telemetry in this reporting period.", ""])
    if outcomes:
        counts = ", ".join(f"{count:,} {outcome.replace('_', ' ')}" for outcome, count in outcomes)
        lines.append(f"Collection runs started in the period: {counts}.")
    else:
        lines.append("No collection runs started in the period.")
    return [*lines, ""]


def _collections(
    db: duckdb.DuckDBPyConnection, config: Config, start: datetime, end: datetime, as_of: datetime,
) -> list[str]:
    enabled = quality.enabled_collectors(config)
    window_seconds = int((end - start).total_seconds())
    cadence = min(config.runtime.collection_interval_seconds, window_seconds)
    counts = db.execute("""
        SELECT e.source_id, e.first_expected_at,
            count(DISTINCT floor(epoch(r.started_at - $start::TIMESTAMPTZ) / $cadence))
                FILTER (WHERE r.started_at >= greatest($start, e.first_expected_at) AND r.started_at < $end),
            count(*) FILTER (WHERE r.started_at >= $start AND r.started_at < $end AND r.outcome = 'success'),
            count(*) FILTER (WHERE r.started_at >= $start AND r.started_at < $end AND r.outcome = 'partial'),
            count(*) FILTER (WHERE r.started_at >= $start AND r.started_at < $end AND r.outcome = 'failed'),
            max(r.completed_at), arg_max(r.outcome, r.completed_at ORDER BY r.run_id DESC)
        FROM monitoring_expectations e
        LEFT JOIN collection_results r ON r.source_id = e.source_id AND r.completed_at <= $as_of
        WHERE e.entity_id = e.source_id
        GROUP BY e.source_id, e.first_expected_at
        ORDER BY e.source_id
    """, {"start": start, "end": end, "as_of": as_of, "cadence": cadence}).fetchall()
    rows = []
    for source, since, slots, success, partial, failed, latest, outcome in counts:
        if source.removeprefix("source/") not in enabled:
            continue
        first_slot = int((max(start, since) - start).total_seconds()) // cadence
        expected_slots = max(0, (window_seconds - 1) // cadence + 1 - first_slot) if since < end else 0
        last = f"{outcome} at {_time(latest)}" if latest is not None else "No result recorded"
        coverage = f"{slots:,} / {expected_slots:,}"
        if slots < expected_slots:
            coverage += " (missing coverage)"
        rows.append((source, _time(since), coverage, success, partial, failed, last))
    for collector in sorted({"proxmox", "zfs", "gpu", "http"} - enabled):
        rows.append((f"source/{collector}", "Disabled", "—", "—", "—", "—", "—"))
    return [
        "### Collection coverage", "",
        f"Configured collection interval: {config.runtime.collection_interval_seconds:,} seconds. "
        "Coverage counts collection intervals with a recorded source result since each source was first expected.",
        "",
        *_table(("Source", "Expected since", "Intervals seen / expected", "Successful", "Partial", "Failed",
                 "Latest result as of report"), sorted(rows), "No configured sources."),
    ]


def _pools(
    db: duckdb.DuckDBPyConnection, config: Config, forecasts: tuple[forecast.ForecastSummary, ...],
    start: datetime, end: datetime,
) -> list[str]:
    samples = {(source, pool): (at, used, total, health) for source, pool, at, used, total, health in db.execute("""
        SELECT source_id, entity_id, least(collected_at, observed_at) AS evidence_at, used_bytes, total_bytes, health
        FROM pool_samples WHERE evidence_at >= ? AND evidence_at < ?
        QUALIFY row_number() OVER (
            PARTITION BY source_id, entity_id
            ORDER BY evidence_at DESC, collected_at DESC, run_id DESC, record_id DESC
        ) = 1
        ORDER BY source_id, entity_id
    """, [start, end]).fetchall()}
    rows = []
    for fit, span, coverage, drops, outliers in forecasts:
        source = _PROXMOX if fit.pool_id in config.proxmox.storage_pools else "source/zfs"
        at, used, total, health = samples.get((source, fit.pool_id), (None, None, None, "Unknown"))
        usage = f"{used / total:.2%}" if total and used is not None else "Unknown"
        fill = _time(fit.full_at) if fit.full_at is not None else f"Unknown ({fit.reason or 'unknown_fill_date'})"
        rows.append((
            fit.pool_id, _time(at), _bytes(used), _bytes(total), usage, health,
            _number(fit.daily_rate_bytes), fill, fit.confidence,
            fit.sample_count, span, f"{coverage:.2%}", _number(fit.r_squared), _number(fit.residual_std_bytes),
            drops, outliers,
        ))
    return [
        "## Storage and pool usage", "",
        "Usage is the last sample in the week. Forecasts use available history as of the report clock "
        "and assume unchanged capacity and workload. Confidence is a heuristic grade.",
        "",
        *_table(("Pool", "Week sample (UTC)", "Used", "Capacity", "Usage", "Health", "B/day", "Fill date (UTC)",
                 "Confidence", "Daily points", "Span (days)", "Coverage", "R²", "Residual SD (B)",
                 "Usage drops", "Outliers"), rows, "No configured pools."),
    ]


def _backups(
    db: duckdb.DuckDBPyConnection, config: Config, start: datetime, end: datetime, as_of: datetime,
) -> list[str]:
    inventories = db.execute("""
        SELECT source_id, job_id, enabled, schedule, mapping_known,
            bool_or(NOT enabled) FILTER (WHERE least(collected_at, observed_at) >= $start
                AND least(collected_at, observed_at) < $end) OVER (PARTITION BY source_id, job_id)
        FROM backup_jobs
        WHERE least(collected_at, observed_at) <= $as_of
        QUALIFY row_number() OVER (
            PARTITION BY source_id, job_id ORDER BY least(collected_at, observed_at) DESC,
                collected_at DESC, run_id DESC, record_id DESC
        ) = 1
    """, {"start": start, "end": end, "as_of": as_of}).fetchall()
    inventory = {(source, job): (enabled, schedule, mapping, disabled_in_week)
                 for source, job, enabled, schedule, mapping, disabled_in_week in inventories}
    outcomes: dict[tuple[str, str | None], Counter[str]] = defaultdict(Counter)
    mappings: dict[tuple[str, str | None], Counter[str]] = defaultdict(Counter)
    exceptions = []
    for source, job, task, at, result, unmapped, has_artifact, mapping in db.execute("""
        SELECT t.source_id, t.job_id, t.task_id, coalesce(t.ended_at, t.started_at) AS event_at,
            CASE WHEN t.conflicting_copies THEN 'unknown' ELSE t.result END AS outcome,
            t.job_id IS NULL OR coalesce(t.job_mapping IN ('ambiguous', 'unknown'), false),
            EXISTS (
                SELECT 1 FROM backup_artifacts a
                WHERE a.source_id = t.source_id AND a.task_id = t.task_id
                    AND a.job_id IS NOT DISTINCT FROM t.job_id AND a.result = t.result
                    AND a.task_ended_at IS NOT DISTINCT FROM t.ended_at
            ), t.job_mapping
        FROM task_events t WHERE t.task_kind = 'vzdump' AND event_at >= ? AND event_at < ?
        ORDER BY t.source_id, t.job_id, event_at, t.task_id
    """, [start, end]).fetchall():
        counts = outcomes[source, None if unmapped else job]
        mappings[source, None if unmapped else job][mapping or "unknown"] += 1
        counts[result] += 1
        if result == "success" and not has_artifact:
            counts["without_artifacts"] += 1
        if result != "success" or unmapped or not has_artifact:
            evidence = "Recorded" if has_artifact else "Missing"
            exceptions.append((source, "Unassigned" if unmapped else job, task, _time(at), result, evidence, mapping or "unknown"))

    volume = db.execute("""
        SELECT source_id, job_id, guest_kind, guest_id, size_basis,
            sum(total_bytes) FILTER (WHERE known_size_count > 0),
            sum(stopped_bytes), sum(unknown_size_count), sum(unknown_state_count), sum(unknown_state_bytes)
        FROM weekly_backup_volume WHERE window_start = ? AND window_end = ?
        GROUP BY GROUPING SETS ((source_id, job_id, guest_kind, guest_id, size_basis), (source_id, job_id, size_basis))
        ORDER BY source_id, job_id, guest_kind, guest_id, size_basis
    """, [start, end]).fetchall()
    partials = db.execute("""
        SELECT a.source_id, a.job_id, a.size_basis, sum(a.backup_size_bytes),
            count(*) FILTER (WHERE a.backup_size_bytes IS NULL)
        FROM backup_artifacts a LEFT JOIN task_events t USING (source_id, task_id)
        WHERE a.result = 'failure' AND a.volume_category = 'partial'
            AND a.task_ended_at >= ? AND a.task_ended_at < ?
            AND (t.task_id IS NULL OR (t.result IN ('failure', 'success') AND NOT coalesce(t.conflicting_copies, false)
                AND t.ended_at = a.task_ended_at AND t.job_id IS NOT DISTINCT FROM a.job_id))
        GROUP BY ALL ORDER BY a.source_id, a.job_id, a.size_basis
    """, [start, end]).fetchall()

    volume_jobs = {(source, job) for source, job, *_ in volume}
    partial_jobs = {(source, job) for source, job, *_ in partials}
    jobs = set(inventory) | set(outcomes) | {(_PROXMOX, job) for job in config.proxmox.backup_jobs}
    jobs |= volume_jobs | partial_jobs
    job_rows = []
    for source, job in sorted(jobs, key=lambda key: (key[0], key[1] is None, key[1] or "")):
        enabled, schedule, mapping, disabled_in_week = inventory.get((source, job), (None, None, None, None))
        status = {True: "Enabled", False: "Disabled", None: "Inventory missing"}[enabled]
        if enabled and disabled_in_week:
            status += " (disabled earlier in week)"
        counts = outcomes.get((source, job), Counter())
        covered = job is not None and mapping is not False and alerts.backup_coverage(db, source, job, start, end, as_of)
        coverage = "Complete" if covered else "Missing or incomplete"
        if mapping is False:
            coverage += " (ambiguous job mapping)"
        week_result = "Success recorded" if counts["success"] else "Unknown"
        if not counts["success"] and (source, job) in volume_jobs:
            week_result = "Successful guest artifacts recorded"
        elif not counts["success"] and enabled and covered and not counts["unknown"] and not disabled_in_week:
            week_result = "No successful backup in week"
        share = "unassigned_job"
        if job is not None:
            share = alerts.weekly_share(db, source, job, as_of) if covered else "incomplete_backup_coverage"
        if isinstance(share, str):
            share_text = f"Unknown ({share})"
        else:
            share_text = f"{share.percent:.2f}% ({share.basis})"
        job_rows.append((
            source, job or "Unassigned", status, schedule or "Unknown", coverage,
            counts["success"], counts["failure"], counts["pending"], counts["unknown"],
            counts["without_artifacts"], week_result, share_text,
            ", ".join(f"{method}: {count}" for method, count in sorted(mappings[source, job].items())) or "No tasks",
        ))
    return [
        "## Backup outcomes and schedule coverage", "",
        "Task counts use distinct source/task IDs. Completions use the task end time, "
        "and tasks without an end use the start time. Job status and schedule use the latest inventory. "
        "Job mapping distinguishes explicit identity from schedule inference. "
        "Open incidents show whether configured missing-backup rules fired.",
        "",
        *_table(("Source", "Job", "Inventory status", "Schedule", "Task-query coverage", "Success", "Failed",
                 "Pending", "Unknown result", "Success without artifacts", "Weekly success evidence",
                 "Stopped-guest share", "Job mapping"), job_rows, "No backup jobs or task evidence in the period."),
        "### Failed tasks and other incomplete backup evidence", "",
        *_table(("Source", "Job", "Task", "Task time (UTC)", "Outcome", "Guest artifact evidence", "Job mapping"), exceptions,
                "No failed, pending, unknown, unassigned, or unenriched backup tasks recorded in the period."),
        "## Successful backup volume", "",
        "Job totals sum deduplicated guest artifacts within each size basis. Stopped-guest share uses "
        "known successful bytes from guests stopped before backup divided by all successful bytes for that job. "
        "A definitive share requires complete task coverage, known sizes and guest states, "
        "and a positive total in a single archive or logical size basis. One GiB is 2³⁰ bytes.",
        "",
        *_table(("Source", "Job", "Guest", "Size basis", "Known bytes", "Known stopped bytes", "Unknown size artifacts",
                 "Unknown state artifacts", "Known bytes with unknown state"), (
            (source, job or "Unassigned", f"{kind}/{guest}" if guest is not None else "Job total", basis,
             _bytes(total), _bytes(stopped if total is not None else None), unknown_sizes, unknown_states,
             _bytes(unknown_bytes) if unknown_states and total is not None else ("None" if not unknown_states else "Unknown"))
            for source, job, kind, guest, basis, total, stopped, unknown_sizes, unknown_states, unknown_bytes in volume
        ), "No successful backup artifacts recorded in the period. Volume and stopped-guest share are unknown."),
        "### Failed backup partial volume", "",
        "Failed tasks without guest artifact evidence have unknown partial volume.", "",
        *_table(("Source", "Job", "Size basis", "Known partial bytes", "Unknown size artifacts"), (
            (source, job or "Unassigned", basis, _bytes(size), unknown) for source, job, basis, size, unknown in partials
        ), "No failed backup artifacts with partial volume evidence."),
    ]


class _GuestBackupVolume(NamedTuple):
    source: str
    kind: str
    guest_id: int
    jobs: list[str | None]
    artifacts: int
    total_bytes: int | None
    stopped_bytes: int
    size_bases: list[str] | None
    unknown_state: bool
    seen_stopped: bool
    seen_other_state: bool
    transitioned: bool
    last_running: datetime | None

    @property
    def label(self) -> str:
        return f"{self.kind}/{self.guest_id}"


def _backup_savings(
    db: duckdb.DuckDBPyConnection, start: datetime, end: datetime, max_rows: int,
) -> list[str]:
    # Match the successful, deduplicated artifact population of weekly_backup_volume.
    # Count states independently of bytes so zero-sized and unmeasured artifacts still matter.
    guests = [_GuestBackupVolume(*row) for row in db.execute("""
        WITH successful_artifacts AS (
            SELECT a.* FROM backup_artifacts a
            WHERE a.volume_category = 'successful' AND a.result = 'success' AND a.task_ended_at < $end
                AND NOT EXISTS (
                    SELECT 1 FROM task_events t WHERE t.source_id = a.source_id AND t.task_id = a.task_id
                        AND (t.result <> 'success' OR t.conflicting_copies
                            OR t.ended_at IS DISTINCT FROM a.task_ended_at OR t.job_id IS DISTINCT FROM a.job_id)
                )
        ), volumes AS (
            SELECT source_id, guest_kind, guest_id, list(DISTINCT job_id ORDER BY job_id) AS jobs,
                count(*) AS artifacts, sum(backup_size_bytes) AS total_bytes,
                coalesce(sum(backup_size_bytes) FILTER (WHERE guest_state_at_backup = 'stopped'), 0) AS stopped_bytes,
                list(DISTINCT size_basis ORDER BY size_basis) FILTER (WHERE backup_size_bytes IS NOT NULL) AS size_bases,
                bool_or(guest_state_at_backup IS NULL OR guest_state_at_backup = 'unknown') AS unknown_state,
                count(*) FILTER (WHERE guest_state_at_backup = 'stopped') > 0 AS seen_stopped,
                count(*) FILTER (WHERE guest_state_at_backup IN ('running', 'paused')) > 0 AS seen_other_state
            FROM successful_artifacts WHERE task_ended_at >= $start
            GROUP BY source_id, guest_kind, guest_id
        ), history AS (
            SELECT source_id, guest_kind, guest_id, state, least(collected_at, observed_at) AS evidence_at,
                true AS is_sample FROM guest_samples WHERE least(collected_at, observed_at) < $end
            UNION ALL
            SELECT source_id, guest_kind, guest_id, 'running', coalesce(state_observed_at, started_at), false
            FROM successful_artifacts WHERE guest_state_at_backup = 'running'
        ), guest_history AS (
            SELECT source_id, guest_kind, guest_id,
                max(evidence_at) FILTER (WHERE state = 'running' AND evidence_at < $end) AS last_running,
                count(*) FILTER (WHERE is_sample AND evidence_at >= $start AND state = 'stopped') > 0 AS seen_stopped,
                count(*) FILTER (WHERE is_sample AND evidence_at >= $start AND state <> 'stopped') > 0 AS seen_other_state
            FROM history GROUP BY source_id, guest_kind, guest_id
        ), transitions AS (
            SELECT DISTINCT source_id, guest_kind, guest_id FROM task_events
            JOIN (VALUES ('qmstart', 'qemu'), ('qmstop', 'qemu'), ('qmshutdown', 'qemu'),
                         ('vzstart', 'lxc'), ('vzstop', 'lxc'), ('vzshutdown', 'lxc')) AS power(task_kind, guest_kind)
                USING (task_kind)
            WHERE result = 'success' AND NOT coalesce(conflicting_copies, false)
                AND ended_at >= $start AND ended_at < $end
        )
        SELECT v.source_id, v.guest_kind, v.guest_id, v.jobs, v.artifacts, v.total_bytes, v.stopped_bytes,
            v.size_bases, v.unknown_state, v.seen_stopped OR coalesce(h.seen_stopped, false),
            v.seen_other_state OR coalesce(h.seen_other_state, false), t.guest_id IS NOT NULL, h.last_running
        FROM volumes v LEFT JOIN guest_history h USING (source_id, guest_kind, guest_id)
        LEFT JOIN transitions t USING (source_id, guest_kind, guest_id)
        ORDER BY v.guest_id, v.source_id, v.guest_kind
    """, {"start": start, "end": end}).fetchall()]

    unknown = [guest.label for guest in guests if guest.unknown_state]
    partial = [guest.label for guest in guests if not guest.unknown_state
               and (guest.transitioned or (guest.seen_stopped and guest.seen_other_state))]
    stopped = [guest for guest in guests if not guest.unknown_state and guest.seen_stopped
               and not guest.seen_other_state and not guest.transitioned]
    stopped.sort(key=lambda guest: (guest.total_bytes is None, -(guest.total_bytes or 0), guest.guest_id))
    shown = stopped[:max_rows]
    bases = {basis for guest in guests for basis in guest.size_bases or ()}
    comparable = bases in ({"archive"}, {"logical"})
    total = sum(guest.total_bytes or 0 for guest in guests)
    lines = ["## Backup savings", ""]
    if shown:
        lines.extend([
            "Ranked guests were stopped in the recorded evidence for the week. Shares and estimates use "
            "recorded successful backup bytes in a single archive or logical size basis.", "",
            *_table(("Guest ID", "Job IDs", "Artifacts", "Recorded bytes", "Share of week",
                     "Last seen running (UTC)", "Suggestion", "Estimated weekly saving"), (
                (guest.label, ", ".join(job or "Unassigned" for job in guest.jobs), guest.artifacts,
                 _bytes(guest.total_bytes),
                 f"{guest.total_bytes / total:.2%}" if comparable and total and guest.total_bytes is not None else "Unknown",
                 _time(guest.last_running), "Consider excluding this guest from the backup jobs listed.",
                 _bytes(guest.total_bytes if comparable else None))
                for guest in shown
            ), ""),
        ])
        if len(stopped) > len(shown):
            lines.extend([f"Showing {len(shown)} of {len(stopped)} stopped guests. Savings cover the guests shown.", ""])
        if comparable:
            saving = sum(guest.total_bytes or 0 for guest in shown)
            remaining = total - saving
            stopped_after = sum(guest.stopped_bytes for guest in guests) - saving
            share = f"{stopped_after / remaining:.2%}" if remaining else "Unknown (no remaining recorded bytes)"
            lines.extend([f"**Potential weekly saving** — {_bytes(saving)}.",
                          f"**Known stopped share after exclusion** — {share}.", ""])
        else:
            lines.extend(["**Potential weekly saving** and **known stopped share after exclusion** are unknown "
                          "without recorded bytes in a single archive or logical size basis.", ""])
    else:
        lines.extend(["No stopped guests were backed up this week.", ""])
    if partial:
        lines.extend(["**Partially stopped** — " + ", ".join(partial) + ".", ""])
    if unknown:
        lines.extend(["**State unknown** — " + ", ".join(unknown) + ".", ""])
    return lines


def _restore_tests(
    db: duckdb.DuckDBPyConnection, config: Config, start: datetime, end: datetime, as_of: datetime,
) -> list[str]:
    if not config.backup_reports:
        return []
    lines = ["## Restore tests", ""]
    for report in sorted(config.backup_reports, key=lambda report: report.id):
        lines.extend([f"### {report.id}", ""])
        latest = db.execute("""
            SELECT record_id, finished_at, ok, job, host
            FROM backup_report_runs
            WHERE report_id = ? AND finished_at >= ? AND finished_at < ? AND collected_at <= ?
            ORDER BY finished_at DESC, collected_at DESC, record_id DESC
            LIMIT 1
        """, [report.id, start, end, as_of]).fetchone()
        if latest is None:
            lines.extend(["no valid report in window", ""])
            continue
        record_id, finished_at, ok, job, host = latest
        lines.extend(_table(("Last run (UTC)", "OK", "Job", "Host"),
                            [(_time(finished_at), str(ok).lower(), job, display_text(host))], ""))
        results = db.execute("""
            SELECT guest, result, archive_id, archive_age_hours, restore_seconds, error
            FROM backup_report_results WHERE record_id = ? ORDER BY result_index
        """, [record_id]).fetchall()
        lines.extend(_table(("Guest", "Result", "Archive", "Archive age (hours)", "Restore (seconds)", "Error"), (
            (display_text(guest), result, display_text(archive_id) if archive_id is not None else "—",
             _number(age), _number(seconds), display_text(error or "") or "—")
            for guest, result, archive_id, age, seconds, error in results
        ), "No guest results recorded."))
    return lines


def _availability(db: duckdb.DuckDBPyConnection, config: Config, start: datetime, end: datetime) -> list[str]:
    guests = {entity: (running, stopped, paused) for entity, running, stopped, paused in db.execute("""
        SELECT entity_id, count(*) FILTER (WHERE state = 'running'),
            count(*) FILTER (WHERE state = 'stopped'), count(*) FILTER (WHERE state = 'paused')
        FROM guest_samples WHERE least(collected_at, observed_at) >= ? AND least(collected_at, observed_at) < ?
        GROUP BY entity_id
    """, [start, end]).fetchall()}
    services = {entity: (healthy, total) for entity, healthy, total in db.execute("""
        SELECT entity_id, count(*) FILTER (WHERE healthy), count(*)
        FROM service_samples WHERE least(collected_at, observed_at) >= ? AND least(collected_at, observed_at) < ?
        GROUP BY entity_id
    """, [start, end]).fetchall()}

    expected_guests = set(config.proxmox.expected_running_guests)
    guest_rows = []
    for guest in sorted(guests.keys() | expected_guests):
        running, stopped, paused = guests.get(guest, (0, 0, 0))
        total = running + stopped + paused
        guest_rows.append((guest, "Yes" if guest in expected_guests else "—", running, stopped, paused,
                           f"{running / total:.2%}" if total else "Unknown (no samples)"))
    service_rows = []
    for service in sorted(services.keys() | {service.id for service in config.services}):
        healthy, total = services.get(service, (0, 0))
        service_rows.append((service, healthy, total - healthy,
                             f"{healthy / total:.2%}" if total else "Unknown (no probes)"))
    return [
        "## Guest and service availability", "",
        "Shares are based on observed samples and probes in the period.", "",
        *_table(("Guest", "Expected running", "Running", "Stopped", "Paused", "Running share"), guest_rows,
                "No guest availability samples in the period."),
        *_table(("Service", "Healthy probes", "Failed probes", "Healthy share"), service_rows,
                "No service availability probes in the period."),
    ]


def _gpu(db: duckdb.DuckDBPyConnection, config: Config, start: datetime, end: datetime) -> list[str]:
    rows = db.execute("""
        SELECT entity_id, count(*), avg(utilization_percent ORDER BY collected_at, record_id),
            max(memory_used_bytes), max(temperature_c), max(power_w)
        FROM gpu_samples WHERE least(collected_at, observed_at) >= ? AND least(collected_at, observed_at) < ?
        GROUP BY entity_id ORDER BY entity_id
    """, [start, end]).fetchall()
    return [
        "## GPU activity", "",
        *_table(("GPU", "Samples", "Mean utilization (%)", "Peak memory used", "Peak temperature (°C)", "Peak power (W)"),
                ((gpu, count, _number(use), _bytes(memory), _number(temp), _number(power))
                 for gpu, count, use, memory, temp, power in rows),
                "No GPU samples in the period." if config.gpu.enabled else "GPU collection disabled."),
    ]


def _quality_and_incidents(
    evaluation: alerts.AlertEvaluation, start: datetime, end: datetime, as_of: datetime,
) -> list[str]:
    return [
        "## Data quality and stale or failed sources", "",
        "Quality findings include issues in the reporting period and current freshness and collection failures.", "",
        *_table(("Entity", "Rule", "Severity", "Evidence time (UTC)", "Detail"), (
            (item.entity_id, item.rule, item.severity, _time(item.observed_at), item.detail)
            for item in evaluation.quality_results
            if (start <= item.observed_at < end or item.rule in _CURRENT_QUALITY
                or item.rule == "future_timestamp" and item.observed_at > as_of)
        ), "No quality failures recorded for the period or current sources."),
        "## Open incidents", "",
        *_table(("Family", "Entity", "Rule", "Kind", "Observed evidence", "Evidence times (UTC)"), (
            (incident.family, incident.entity, reason.rule_id, reason.kind,
             ", ".join(f"{key}={_observed_value(key, value)}" for key, value in reason.observed),
             ", ".join(map(_time, reason.evidence_times)))
            for incident in evaluation.incidents for reason in incident.reasons
        ), "No open incidents from configured rules."),
        "### Alert evidence gaps", "",
        *_table(("Entity", "Rule", "Reason", "Evidence times (UTC)"), (
            (item.entity, item.rule_id, item.code, ", ".join(map(_time, item.evidence_times)))
            for item in evaluation.diagnostics
        ), "No alert evidence gaps recorded."),
    ]


def _delivery(state_path: Path, start: datetime, end: datetime, as_of: datetime) -> list[str]:
    lines = ["### Alert delivery", ""]
    if state_path.exists():
        try:
            with duckdb.connect(str(state_path), read_only=True, config=_DB_CONFIG) as state:
                has_outbox = state.execute("""
                    SELECT EXISTS (
                        SELECT 1 FROM information_schema.tables
                        WHERE table_catalog = current_database() AND table_name = 'alert_outbox'
                    )
                """).fetchone()[0]
                if has_outbox:
                    sent, pending, failures = state.execute("""
                        SELECT count(*) FILTER (WHERE sent_at >= $start AND sent_at < $end),
                            count(*) FILTER (WHERE sent_at IS NULL OR sent_at > $as_of),
                            count(*) FILTER (WHERE sent_at IS NULL AND last_error IS NOT NULL)
                        FROM alert_outbox WHERE queued_at <= $as_of
                    """, {"start": start, "end": end, "as_of": as_of}).fetchone()
                    return [*lines, f"Sent in the period: {sent:,}. Pending as of report: {pending:,}. "
                            f"Outstanding delivery failures: {failures:,}.", ""]
        except duckdb.Error:
            return [*lines, "Alert delivery history is unavailable.", ""]
    return [*lines, "No alert delivery history recorded.", ""]


def _write_output(destination: Path, data_dir: Path, markdown: str) -> None:
    parent = destination.parent.resolve()
    data_dir = data_dir.resolve()
    protected = {
        ".write.lock", "analytics.duckdb", "analytics.duckdb.wal", "state.duckdb", "state.duckdb.wal",
        MONITORING_EXPECTATIONS_FILE,
    }
    protected_dirs = (data_dir / "raw", data_dir / "runs")
    if ((parent == data_dir and destination.name in protected)
            or any(parent.is_relative_to(path.resolve()) or parent / destination.name == path
                   for path in protected_dirs)):
        raise ValueError("report output overlaps telemetry storage")
    with _temporary_path(destination) as temporary:
        with temporary.open("w", encoding="utf-8", newline="\n") as stream:
            stream.write(markdown)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, destination)
        _sync_directory(destination.parent)


def run(config: Config, *, clock: Clock, output: Path | None = None) -> str:
    """Refresh clean telemetry and render the report under the data-directory lock."""
    store = RawStore(config.runtime.data_dir)
    with store.write_lock():
        as_of = clock.now()
        require_utc(as_of)
        as_of = as_of.astimezone(UTC)
        start, end = alerts.report_week(as_of)
        path = _rebuild_locked(store, start, end, config=config, as_of=as_of)
        with duckdb.connect(str(path), read_only=True, config=_DB_CONFIG) as db:
            forecasts = forecast.evaluate(db, config, as_of=as_of)
            evaluation = alerts.evaluate(db, config, as_of=as_of, forecasts=forecasts)
            lines = [
                "# Labwatch weekly report", "",
                f"UTC window: {_time(start)} (inclusive) to {_time(end)} (exclusive).",
                f"Current findings evaluated at {_time(as_of)}.", "",
                *_summary(db, start, end),
                *_collections(db, config, start, end, as_of),
                *_pools(db, config, forecasts, start, end),
                *_backups(db, config, start, end, as_of),
                *_backup_savings(db, start, end, config.report.backup_savings_max_rows),
                *_restore_tests(db, config, start, end, as_of),
                *_availability(db, config, start, end),
                *_gpu(db, config, start, end),
                *_quality_and_incidents(evaluation, start, end, as_of),
                *_delivery(store.data_dir / "state.duckdb", start, end, as_of),
            ]
        markdown = "\n".join(lines)
        if output is not None:
            _write_output(output, store.data_dir, markdown)
    return markdown
