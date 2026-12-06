"""Run enabled collectors using injected I/O, then refresh clean telemetry."""

from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import duckdb

from labwatch.collectors import gpu, http, proxmox, reports, zfs
from labwatch.collectors.base import CollectionContext, Collector, IOFailure
from labwatch.collectors.proxmox_backups import BackupEnrichment
from labwatch.models import CollectionError, CollectionOutcome, CollectionResult, ErrorCode, Observation, ParseStatus
from labwatch.rebuild import _ReplayEvidence, _rebuild_locked, _validate_window
from labwatch.store import RawStore


def _backup_collector(context: CollectionContext, store: RawStore, as_of: datetime) -> proxmox.ProxmoxCollector:
    # Cover the report week and the longest configured backup absence window.
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    midnight = as_of.replace(hour=0, minute=0, second=0, microsecond=0)
    days = max((rule.missing_days or 0 for rule in context.config.alerts), default=0)
    start = min(midnight - timedelta(days=7), as_of - timedelta(days=min(days, (as_of - epoch).days)))
    start = max(start, epoch)
    path = store.data_dir / "analytics.duckdb"
    cursors: tuple[proxmox.TaskCursor, ...] = ()
    if path.exists():
        with duckdb.connect(str(path), read_only=True, config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC", "threads": "1",
        }) as db:
            if db.execute("""
                SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'task_coverage')
            """).fetchone()[0]:
                rows = db.execute("""
                    SELECT node_id, max(next_cursor)
                    FROM task_coverage JOIN collection_results USING (source_id, run_id)
                    JOIN collection_runs USING (run_id)
                    WHERE collection_results.outcome = 'success' AND collection_runs.completed_at <= ?
                        AND next_cursor IS NOT NULL AND node_id IN (SELECT unnest(?::VARCHAR[]))
                    GROUP BY node_id HAVING min(requested_start) <= ?
                    ORDER BY node_id
                """, [as_of, list(context.config.proxmox.nodes), start]).fetchall()
                cursors = tuple(proxmox.TaskCursor(node, through) for node, through in rows)
    return proxmox.ProxmoxCollector(history=proxmox.TaskHistory(start, cursors), backups=BackupEnrichment())


def _with_guest_history(
    collector: proxmox.ProxmoxCollector, context: CollectionContext, store: RawStore, as_of: datetime,
) -> proxmox.ProxmoxCollector:
    history, backups = collector.history, collector.backups
    if history is None or backups is None:
        return collector
    path = store.data_dir / "analytics.duckdb"
    if not path.exists():
        if not any(raw.parent.parent.name == "source=proxmox" for raw in store.raw_files()):
            return collector
        _rebuild_locked(store, None, None, config=context.config, as_of=as_of)
    earliest = min(history.windows(context.config.proxmox.nodes, as_of).values(), default=history.start.timestamp())
    oldest = datetime.fromtimestamp(earliest, UTC)
    oldest -= timedelta(seconds=min(context.config.quality.max_age_seconds,
                                    int((oldest - datetime.min.replace(tzinfo=UTC)).total_seconds())))
    with duckdb.connect(str(path), read_only=True, config={"autoinstall_known_extensions": "false", "TimeZone": "UTC"}) as db:
        records = db.execute("""
            SELECT record_id, run_id, entity_id, collected_at, observed_at, node_id, guest_kind, guest_id, state
            FROM guest_samples
            WHERE source_id = ? AND collected_at BETWEEN ? AND ?
            ORDER BY collected_at, record_id, entity_id
        """, [proxmox.SOURCE_ID, oldest, as_of]).fetchall()
    samples = tuple(Observation(
        raw_record_id=record_id, run_id=run_id, source_id=proxmox.SOURCE_ID, collector=proxmox.COLLECTOR,
        entity_id=entity_id, collected_at=collected_at, observed_at=observed_at, kind="guest_status",
        values=(("node_id", node), ("guest_kind", kind), ("guest_id", guest), ("state", state)),
    ) for record_id, run_id, entity_id, collected_at, observed_at, node, kind, guest, state in records)
    return replace(collector, backups=replace(backups, guest_history=backups.guest_history + samples))


def _failed_result(
    context: CollectionContext, collector: str, source_id: str, started_at: datetime, code: ErrorCode,
) -> CollectionResult:
    raw = context.envelope(
        source_id=source_id, collector=collector, entity_id=None, sequence=0,
        payload=None, parse_status=ParseStatus.ERROR, error_code=code,
    )
    return CollectionResult(
        run_id=context.run_id, source_id=source_id, collector=collector, started_at=started_at,
        completed_at=raw.collected_at, expected_entities=(), received_entities=(),
        outcome=CollectionOutcome.FAILED, error_code=code, envelopes=(raw,),
        errors=(CollectionError(
            source_id=source_id, collector=collector, entity_id=None, occurred_at=raw.collected_at,
            code=code, raw_record_id=raw.record_id,
        ),),
    )


def collect(
    context: CollectionContext, *, collectors: Mapping[str, Collector] | None = None,
    window_start: datetime | None = None, window_end: datetime | None = None, backup_history: bool = False,
    _replay: _ReplayEvidence | None = None,
) -> tuple[CollectionResult, ...]:
    """Collect and persist in source order. Overrides can supply Proxmox history options."""
    _validate_window(window_start, window_end)
    config = context.config
    enabled: dict[str, Collector] = {proxmox.COLLECTOR: proxmox.ProxmoxCollector()}
    if config.zfs.enabled:
        enabled[zfs.COLLECTOR] = zfs.ZFSCollector()
    if config.gpu.enabled:
        enabled[gpu.COLLECTOR] = gpu.GPUCollector()
    if config.services:
        enabled[http.COLLECTOR] = http.HTTPCollector()
    if config.backup_reports:
        enabled[reports.COLLECTOR] = reports.ReportsCollector()

    store = RawStore(config.runtime.data_dir)
    results = []
    with store.start_run(
        context.run_id, started_at=context.clock.now(), expected_collectors=tuple(enabled), record_details=True,
        # Demo output is disposable until the replay completes. Its completed
        # manifests and every Parquet part are still synced before publication.
        _sync_intermediate=_replay is None,
    ) as run:
        for name, default in enabled.items():
            collector = collectors.get(name, default) if collectors is not None else default
            started_at = context.clock.now()
            source_id = f"source/{name}"
            try:
                if backup_history and collector is default and name == proxmox.COLLECTOR and config.proxmox.backup_jobs:
                    collector = _backup_collector(context, store, started_at)
                if isinstance(collector, proxmox.ProxmoxCollector):
                    collector = _with_guest_history(collector, context, store, started_at)
                result = collector.collect(context)
                if (result.run_id, result.source_id, result.collector) != (context.run_id, source_id, name):
                    raise ValueError("collector returned a result for another source or run")
            except Exception as failure:
                code = failure.code if isinstance(failure, IOFailure) else ErrorCode.INTERRUPTED
                result = _failed_result(context, name, source_id, started_at, code)
            run.write_result(result)
            results.append(result)
        completed_at = context.clock.now()
        run.finish(completed_at)
        _rebuild_locked(store, window_start, window_end, config=config, as_of=completed_at, replay=_replay)
    return tuple(results)
