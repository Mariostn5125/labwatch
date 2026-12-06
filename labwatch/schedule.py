"""Run the frequent pipeline and deliver its external heartbeat."""

from collections.abc import Callable
from pathlib import Path
from uuid import UUID

from labwatch import alerts, forecast, heartbeat, notify, pipeline, quality
from labwatch.collectors.base import CollectionContext, FixedClock, HTTPTransport
from labwatch.models import CollectionOutcome
from labwatch.rebuild import _ReplayEvidence
from labwatch.store import DataDirectoryLockedError


def run(
    context: CollectionContext, *, delivery_http: HTTPTransport | None = None,
    delivery_id_factory: Callable[[], UUID] | None = None,
    _replay: _ReplayEvidence | None = None,
) -> tuple[str, ...]:
    """Return safe diagnostics for failed stages in execution order."""
    config, clock = context.config, context.clock
    if _replay is not None and not isinstance(clock, FixedClock):
        raise ValueError("snapshot reuse requires a fixed replay clock")
    snapshot: Path | None = None
    failures: list[str] = []

    def attempt(stage: str, action: Callable[[], bool]) -> bool:
        try:
            if action():
                return True
        except DataDirectoryLockedError as error:
            failures.append(f"{stage} failed ({type(error).__name__}): data directory is locked by another writer")
            return False
        except Exception as error:
            # Stage exceptions can include raw evidence or adapter request details.
            failures.append(f"{stage} failed ({type(error).__name__})")
            return False
        failures.append(f"{stage} failed")
        return False

    def collect() -> bool:
        nonlocal snapshot
        if _replay is None:
            results = pipeline.collect(context, backup_history=True)
        else:
            start, end = alerts.report_week(clock.now())
            results = pipeline.collect(context, backup_history=True, window_start=start, window_end=end,
                                       _replay=_replay)
            snapshot = config.runtime.data_dir / "analytics.duckdb"
        return bool(results) and all(result.outcome == CollectionOutcome.SUCCESS for result in results)

    def alert() -> bool:
        delivery = notify.run(config, clock=clock, http=delivery_http, delivery_id_factory=delivery_id_factory,
                              _snapshot=snapshot)
        return not delivery.failures and not delivery.evaluation_failed

    def forecast_storage() -> bool:
        forecast.run(config, clock=clock, _snapshot=snapshot)
        return True

    collected = attempt("collect", collect)
    checked = attempt("check", lambda: not (
        quality._read_failures(snapshot) if snapshot is not None else quality.load(config, clock=clock)[1]
    ))
    forecasted = attempt("forecast", forecast_storage)
    alerted = attempt("alert", alert)
    result = heartbeat.RunResult(context.run_id, clock.now(), collected, checked, forecasted, alerted)
    try:
        delivery = heartbeat.deliver(config, result, http=delivery_http)
    except Exception as error:
        failures.append(f"heartbeat failed ({type(error).__name__})")
    else:
        if delivery.status == heartbeat.DeliveryStatus.FAILED:
            failures.append(f"heartbeat failed ({delivery.error_code})")
    return tuple(failures)
