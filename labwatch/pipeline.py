"""Run enabled collectors using injected I/O, then refresh clean telemetry."""

from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime, timedelta

import duckdb

from labwatch.collectors import gpu, http, proxmox, zfs
from labwatch.collectors.base import CollectionContext, Collector, IOFailure
from labwatch.models import CollectionError, CollectionOutcome, CollectionResult, ErrorCode, Observation, ParseStatus
from labwatch.rebuild import _rebuild_locked, _validate_window
from labwatch.store import RawStore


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
    oldest = history.start - timedelta(seconds=context.config.quality.max_age_seconds)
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
    window_start: datetime | None = None, window_end: datetime | None = None,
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

    store = RawStore(config.runtime.data_dir)
    results = []
    with store.start_run(
        context.run_id, started_at=context.clock.now(), expected_collectors=tuple(enabled), record_details=True,
    ) as run:
        for name, default in enabled.items():
            collector = collectors.get(name, default) if collectors is not None else default
            started_at = context.clock.now()
            source_id = f"source/{name}"
            if isinstance(collector, proxmox.ProxmoxCollector):
                collector = _with_guest_history(collector, context, store, started_at)
            try:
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
        _rebuild_locked(store, window_start, window_end, config=config, as_of=completed_at)
    return tuple(results)
