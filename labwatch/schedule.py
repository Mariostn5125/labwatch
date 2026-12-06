"""Run the frequent pipeline and deliver its external heartbeat."""

from collections.abc import Callable

from labwatch import forecast, heartbeat, notify, pipeline, quality
from labwatch.collectors.base import CollectionContext, HTTPTransport
from labwatch.models import CollectionOutcome
from labwatch.store import DataDirectoryLockedError


def run(context: CollectionContext, *, delivery_http: HTTPTransport | None = None) -> tuple[str, ...]:
    """Return safe diagnostics for failed stages in execution order."""
    config, clock = context.config, context.clock
    failures: list[str] = []

    def attempt(stage: str, action: Callable[[], bool]) -> bool:
        try:
            if action():
                return True
        except DataDirectoryLockedError:
            failures.append(f"{stage} failed (data directory is locked by another writer)")
            return False
        except Exception:
            # Stage exceptions can include raw evidence or adapter request details.
            pass
        failures.append(f"{stage} failed")
        return False

    def collect() -> bool:
        results = pipeline.collect(context, backup_history=True)
        return bool(results) and all(result.outcome == CollectionOutcome.SUCCESS for result in results)

    def alert() -> bool:
        delivery = notify.run(config, clock=clock, http=delivery_http)
        return not delivery.failures and not delivery.evaluation_failed

    def forecast_storage() -> bool:
        forecast.run(config, clock=clock)
        return True

    collected = attempt("collect", collect)
    checked = attempt("check", lambda: not quality.load(config, clock=clock)[1])
    forecasted = attempt("forecast", forecast_storage)
    alerted = attempt("alert", alert)
    result = heartbeat.RunResult(context.run_id, clock.now(), collected, checked, forecasted, alerted)
    try:
        delivery = heartbeat.deliver(config, result, http=delivery_http)
    except Exception:
        failures.append("heartbeat failed")
    else:
        if delivery.status == heartbeat.DeliveryStatus.FAILED:
            failures.append(f"heartbeat failed ({delivery.error_code})")
    return tuple(failures)
