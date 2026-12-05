"""Synthetic storage forecasts and their CLI, quality and DuckDB integration."""

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb

from labwatch.cli import main
from labwatch.collectors.base import CollectionContext, FixedClock, FixtureRunner, FixtureTransport
from labwatch.config import load_config
from labwatch.forecast import Forecast, _Sample, _estimate, _grade, run
from labwatch.models import CollectionOutcome, CollectionResult, Observation, ParseStatus
from labwatch.store import RawStore


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/config.toml"
NOW = datetime(2030, 2, 1, 18, tzinfo=UTC)
PROXMOX_POOL = "sample-node/storage/sample-pool"
ZFS_POOL = "zfs/sample-pool"
DAY = timedelta(days=1)


def daily(usage: list[int], *, latest_at: datetime = NOW, capacity: int = 1000) -> list[_Sample]:
    return [_Sample(latest_at - DAY * (len(usage) - 1 - index), used, capacity)
            for index, used in enumerate(usage)]


class EstimateTest(unittest.TestCase):
    def setUp(self) -> None:
        config = load_config(FIXTURE)
        self.config = replace(config, runtime=replace(config.runtime, collection_interval_seconds=86400))
        self.result = Forecast(PROXMOX_POOL, NOW, NOW - 30 * DAY)

    def test_exact_linear_date_uses_latest_sample_and_daily_medians(self) -> None:
        config = replace(self.config, runtime=replace(self.config.runtime, collection_interval_seconds=21600))
        latest_at = NOW - timedelta(minutes=10)
        points = daily(list(range(100, 240, 10)), latest_at=latest_at)
        samples = [
            _Sample(point.at.replace(hour=hour, minute=minute), point.used + offset, point.capacity)
            for index, point in enumerate(points)
            for hour, minute, offset in ((0, 0, -20 - 5 * index), (6, 0, 0), (12, 0, 0), (17, 50, 20))
        ]
        estimate = _estimate(self.result, samples, config)
        self.assertEqual(estimate.coverage, 1.0)
        self.assertEqual(estimate.span_days, 13)
        self.assertEqual(estimate.forecast.sample_count, 14)
        self.assertEqual(estimate.forecast.daily_rate_bytes, 10.0)
        self.assertEqual(estimate.forecast.full_at, latest_at + 75 * DAY)
        self.assertEqual(estimate.forecast.confidence, "high")
        self.assertEqual(estimate.forecast.r_squared, 1.0)
        self.assertEqual(estimate.forecast.residual_std_bytes, 0.0)

    def test_flat_and_declining_series_have_named_reason(self) -> None:
        for values, expected_rate, expected_grade, expected_r in (
            ([200] * 8, 0.0, "low", None),
            (list(range(200, 120, -10)), -10.0, "medium", 1.0),
        ):
            with self.subTest(expected_rate=expected_rate):
                result = _estimate(self.result, daily(values), self.config).forecast
                self.assertEqual(result.reason, "not_growing")
                self.assertIsNone(result.full_at)
                self.assertEqual(result.daily_rate_bytes, expected_rate)
                self.assertEqual(result.r_squared, expected_r)
                self.assertEqual(result.confidence, expected_grade)

    def test_noisy_fit_retains_outlier_and_reports_usage_drops(self) -> None:
        usage = list(range(100, 240, 10))
        usage[6] += 500
        summary = _estimate(self.result, daily(usage), self.config)
        self.assertEqual(summary.forecast.sample_count, 14)
        self.assertEqual(summary.forecast.confidence, "low")
        self.assertIsNone(summary.forecast.reason)
        self.assertIsNotNone(summary.forecast.full_at)
        self.assertGreater(summary.forecast.residual_std_bytes, 0.0)
        self.assertEqual((summary.usage_drops, summary.outliers), (1, 1))
        self.assertNotEqual(summary.forecast.daily_rate_bytes, 10.0)

    def test_capacity_changes_discard_prior_segments_even_if_capacity_returns(self) -> None:
        before = daily([70] * 8, latest_at=NOW - 9 * DAY, capacity=500)
        resized = [_Sample(NOW - 7 * DAY - timedelta(hours=4), 100, 1000)]
        after = daily(list(range(160, 240, 10)), capacity=500)
        fit = _estimate(self.result, before + resized + after, self.config).forecast
        self.assertEqual(fit.sample_count, 8)
        self.assertEqual(fit.daily_rate_bytes, 10.0)
        self.assertEqual(fit.full_at, NOW + 27 * DAY)
        self.assertEqual(fit.confidence, "medium")
        short = _estimate(self.result, before + daily([180, 190], capacity=1000), self.config).forecast
        self.assertEqual((short.sample_count, short.reason), (2, "insufficient_data"))

    def test_window_count_span_and_cadence_coverage_are_required(self) -> None:
        full = daily(list(range(100, 240, 10)))
        gap_heavy = full[1::2]
        short_window = self.result._replace(window_start=NOW - 6 * DAY)
        for result, samples, count in (
            (self.result, full[-6:], 6),
            (self.result, gap_heavy, 7),
            (short_window, full, 7),
        ):
            with self.subTest(samples=len(samples), count=count):
                estimate = _estimate(result, samples, self.config)
                self.assertEqual(estimate.forecast.sample_count, count)
                self.assertEqual(estimate.forecast.reason, "insufficient_data")
                self.assertIsNone(estimate.forecast.full_at)
                self.assertIsNone(estimate.forecast.daily_rate_bytes)
        sparse_intervals = replace(self.config, runtime=replace(self.config.runtime, collection_interval_seconds=900))
        self.assertEqual(_estimate(self.result, full, sparse_intervals).forecast.reason, "insufficient_data")

    def test_freshness_boundary_and_full_sample_without_a_fit(self) -> None:
        max_age = timedelta(seconds=self.config.quality.max_age_seconds)
        latest_at = NOW - max_age
        full = [_Sample(latest_at, 1000, 1000)]
        on_boundary = _estimate(self.result, full, self.config).forecast
        self.assertEqual(on_boundary.full_at, latest_at)
        self.assertIsNone(on_boundary.reason)
        self.assertIsNone(on_boundary.daily_rate_bytes)
        for late in (max_age + timedelta(microseconds=1), 31 * DAY):
            stale = _estimate(self.result, [_Sample(NOW - late, 1000, 1000)], self.config).forecast
            self.assertEqual(stale.reason, "stale")
            self.assertIsNone(stale.full_at)

    def test_large_byte_counts_keep_small_changes_and_overflow_is_explicit(self) -> None:
        capacity = 2**64 - 1
        data = daily([capacity - 12 + day for day in range(8)], capacity=capacity)
        fit = _estimate(self.result, data, self.config).forecast
        self.assertEqual((fit.daily_rate_bytes, fit.full_at), (1.0, NOW + 5 * DAY))
        distant = _estimate(self.result, daily(list(range(8)), capacity=capacity), self.config).forecast
        self.assertEqual(distant.reason, "out_of_range")
        self.assertIsNone(distant.full_at)

    def test_confidence_thresholds(self) -> None:
        for count, coverage, r_squared, grade in (
            (14, 0.90, 0.8, "high"), (13, 0.90, 0.8, "medium"), (14, 0.899, 0.8, "medium"),
            (14, 0.90, 0.799, "medium"), (7, 0.80, 0.5, "medium"), (6, 0.80, 0.5, "low"),
            (7, 0.799, 0.5, "low"), (7, 0.80, 0.499, "low"), (14, 1.0, None, "low"),
        ):
            with self.subTest(count=count, coverage=coverage, r_squared=r_squared):
                self.assertEqual(_grade(count, coverage, r_squared), grade)


class ForecastCommandTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.config_path = directory / "config.toml"
        text = FIXTURE.read_text(encoding="utf-8").replace("interval_seconds = 900", "interval_seconds = 86400")
        self.config_path.write_text(text, encoding="utf-8")
        self.config = load_config(self.config_path)
        self.store = RawStore(self.config.runtime.data_dir)
        self.args = ["forecast", "--config", str(self.config_path)]

    def append(self, source: str, pool: str, samples: list[tuple[_Sample, datetime | None]]) -> None:
        run_id = f"sample-{source}"
        started = samples[0][0].at
        completed = samples[-1][0].at
        envelopes = []
        observations = []
        for sequence, (sample, observed_at) in enumerate(samples):
            context = CollectionContext(run_id, self.config, FixedClock(sample.at), FixtureTransport(()), FixtureRunner(()))
            envelope = context.envelope(source_id=f"source/{source}", collector=source, entity_id=pool,
                                        sequence=sequence, payload="{}", parse_status=ParseStatus.PARSED)
            envelopes.append(envelope)
            observations.append(Observation(
                raw_record_id=envelope.record_id, run_id=run_id, source_id=envelope.source_id, collector=source,
                entity_id=pool, collected_at=sample.at, observed_at=observed_at, kind="pool_status",
                values=(("canonical_pool_id", pool), ("used_bytes", sample.used), ("total_bytes", sample.capacity),
                        ("usage_percent", min(100, 100 * sample.used / sample.capacity)), ("health", "online")),
            ))
        with self.store.start_run(run_id, started_at=started, expected_collectors=(source,), record_details=True) as raw:
            raw.write_result(CollectionResult(
                run_id=run_id, source_id=f"source/{source}", collector=source, started_at=started,
                completed_at=completed, expected_entities=(pool,), received_entities=(pool,),
                outcome=CollectionOutcome.SUCCESS, envelopes=tuple(envelopes), observations=tuple(observations),
            ))
            raw.finish(completed)

    def query(self, sql: str) -> list[tuple]:
        path = self.config.runtime.data_dir / "analytics.duckdb"
        with duckdb.connect(str(path), read_only=True, config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC",
        }) as db:
            return db.execute(sql).fetchall()

    def test_sorted_snapshot_uses_only_valid_authoritative_samples(self) -> None:
        proxmox = [(sample, None) for sample in daily(list(range(100, 180, 10)))]
        proxmox += [(_Sample(NOW, 1001, 1000), None), (_Sample(NOW + 2 * DAY, 170, 1000), NOW)]
        self.append("proxmox", PROXMOX_POOL, proxmox)
        self.append("zfs", ZFS_POOL, [(sample, None) for sample in daily(list(range(600, 560, -5)))])
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(["--config", str(self.config_path), "forecast"], clock=FixedClock(NOW)), 0)
        lines = output.getvalue().splitlines()
        self.assertIn("unchanged capacity and workload", lines[0])
        self.assertEqual([line.split("\t")[0] for line in lines[1:]], [PROXMOX_POOL, ZFS_POOL])
        self.assertIn("coverage=100.0%", lines[1])
        self.assertIn("reason=not_growing", lines[2])
        self.assertEqual(self.query("SELECT * FROM forecasts ORDER BY pool_id"), [
            (PROXMOX_POOL, NOW, NOW - 30 * DAY, 10.0, NOW + 83 * DAY, "medium", 1.0, 0.0, 8, None),
            (ZFS_POOL, NOW, NOW - 30 * DAY, -5.0, None, "medium", 1.0, 0.0, 8, "not_growing"),
        ])
        quality = self.query("SELECT entity_id, rule FROM quality_results")
        self.assertIn((PROXMOX_POOL, "usage_above_capacity"), quality)
        self.assertIn((PROXMOX_POOL, "future_timestamp"), quality)
        again = io.StringIO()
        with redirect_stdout(again):
            self.assertEqual(main(self.args, clock=FixedClock(NOW)), 0)
        self.assertEqual(again.getvalue(), output.getvalue())
        refreshed = run(self.config, clock=FixedClock(NOW + 2 * DAY))
        self.assertEqual([summary.forecast.reason for summary in refreshed], ["stale", "stale"])
        self.assertEqual(self.query("SELECT DISTINCT as_of, reason, full_at FROM forecasts"), [
            (NOW + 2 * DAY, "stale", None),
        ])

    def test_empty_telemetry_and_disabled_pool(self) -> None:
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(self.args, clock=FixedClock(NOW)), 0)
        self.assertEqual(output.getvalue().count("reason=insufficient_data"), 2)
        config = replace(self.config, zfs=replace(self.config.zfs, enabled=False))
        run(config, clock=FixedClock(NOW))
        self.assertEqual(self.query("SELECT pool_id, sample_count, reason FROM forecasts"), [
            (PROXMOX_POOL, 0, "insufficient_data"),
        ])

    def test_cli_operational_and_configuration_errors(self) -> None:
        errors = io.StringIO()
        with self.store.write_lock(), redirect_stderr(errors):
            self.assertEqual(main(self.args, clock=FixedClock(NOW)), 1)
        self.assertIn("locked", errors.getvalue())

        (self.config.runtime.data_dir / "analytics.duckdb").write_text("invalid sample database", encoding="utf-8")
        errors = io.StringIO()
        with redirect_stderr(errors):
            self.assertEqual(main(self.args, clock=FixedClock(NOW)), 1)
        self.assertIn("could not forecast storage", errors.getvalue())

        self.config_path.write_text("invalid sample configuration", encoding="utf-8")
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
            main(self.args, clock=FixedClock(NOW))
        self.assertEqual(caught.exception.code, 2)
