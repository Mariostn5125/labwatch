"""Local ZFS collection tested exclusively with synthetic injected command I/O."""

from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from labwatch.config import SecretFile, load_config
from labwatch.collectors.base import (
    CollectionContext, Collector, Command, CommandExchange, CommandResult,
    FixedClock, FixtureRunner, FixtureTransport,
)
from labwatch.collectors.zfs import ZFSCollector, parse_zpool_output
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, Observation, ParseStatus


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "zfs"
POOLS = ("sample-pool", "sample-spare")
NOW = datetime(2030, 1, 8, 2, tzinfo=timezone.utc)


class ZFSCollectorTest(unittest.TestCase):
    def setUp(self) -> None:
        for target in ("socket.socket", "subprocess.run", "subprocess.Popen"):
            guard = patch(target, side_effect=AssertionError("live I/O is forbidden"))
            guard.start()
            self.addCleanup(guard.stop)
        guard = patch.object(SecretFile, "read", side_effect=AssertionError("ZFS must not read secrets"))
        guard.start()
        self.addCleanup(guard.stop)
        config = load_config(ROOT / "tests" / "fixtures" / "config.toml")
        config = replace(config, zfs=replace(config.zfs, pools=POOLS))
        self.context = CollectionContext("sample-zfs-run", config, FixedClock(NOW), FixtureTransport(()), FixtureRunner(()))
        self.envelope = self.context.envelope(source_id="source/zfs", collector="zfs", entity_id=None,
                                             sequence=0, payload="{}")

    def collect(self, stdout: str | bytes = "healthy.tsv", *, stderr: bytes = b"", returncode: int = 0,
                failure: ErrorCode | None = None, timeout: float = 10.0, pools: tuple[str, ...] = POOLS) -> CollectionResult:
        output = (FIXTURES / stdout).read_bytes() if isinstance(stdout, str) else stdout
        command = Command(("zpool", "list", "-Hp", "-o", "name,size,alloc,free,health", *pools), timeout)
        exchange = (CommandExchange(command, error=failure) if failure is not None else
                    CommandExchange(command, CommandResult(returncode, output, stderr, 2.5)))
        runner = FixtureRunner((exchange,))
        config = replace(self.context.config, zfs=replace(self.context.config.zfs, pools=pools))
        result = ZFSCollector(timeout).collect(replace(self.context, config=config, runner=runner))
        runner.assert_exhausted()
        self.context.http.assert_exhausted()
        return result

    def records(self, result: CollectionResult) -> dict[str, dict]:
        return {row.entity_id: dict(row.values) for row in result.observations}

    def test_numeric_pools_and_fixed_metadata(self) -> None:
        self.assertIsInstance(ZFSCollector(), Collector)
        result = self.collect()
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(result.expected_entities, ("zfs/sample-pool", "zfs/sample-spare"))
        self.assertEqual(result.received_entities, result.expected_entities)
        self.assertEqual(result.errors, ())
        self.assertIsNone(result.error_code)
        rows = self.records(result)
        self.assertEqual(rows["zfs/sample-pool"], {
            "pool_name": "sample-pool", "canonical_pool_id": "zfs/sample-pool", "total_bytes": 10485760,
            "used_bytes": 4194304, "available_bytes": 6291456, "usage_percent": 40.0, "health": "ONLINE",
        })
        self.assertEqual(rows["zfs/sample-spare"]["used_bytes"], 0)
        envelope = result.envelopes[0]
        self.assertEqual(envelope.parse_status, ParseStatus.PARSED)
        raw = json.loads(envelope.payload)
        self.assertEqual(raw["stdout"], (FIXTURES / "healthy.tsv").read_text())
        self.assertEqual(raw["stderr"], "")
        self.assertEqual(raw["returncode"], 0)
        self.assertEqual(raw["elapsed_ms"], 2.5)
        for row in result.observations:
            self.assertIsInstance(row, Observation)
            self.assertEqual(row.kind, "pool_status")
            self.assertEqual(row.source_id, "source/zfs")
            self.assertEqual(row.raw_record_id, envelope.record_id)
            self.assertEqual(row.collected_at, NOW)
            self.assertIsNone(row.observed_at)
            for field in ("total_bytes", "used_bytes", "available_bytes"):
                self.assertIs(type(dict(row.values)[field]), int)
        self.assertEqual(result.started_at, NOW)
        self.assertEqual(result.completed_at, NOW)
        self.assertEqual(result, self.collect())

    def test_pure_parser_and_large_integer_precision(self) -> None:
        output = "sample-pool\t9007199254740993\t9007199254740992\t1\tONLINE\n"
        parsed = parse_zpool_output(output, pools=("sample-pool",), envelope=self.envelope)
        self.assertEqual(parsed.errors, ())
        values = dict(parsed.observations[0].values)
        self.assertEqual(values["total_bytes"], 9007199254740993)
        self.assertEqual(values["used_bytes"], 9007199254740992)
        self.assertEqual(values["available_bytes"], 1)
        self.assertEqual(parsed, parse_zpool_output(output.encode(), pools=("sample-pool",), envelope=self.envelope))

    def test_degraded_and_faulted_are_valid_readings(self) -> None:
        result = self.collect("unhealthy.tsv")
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertFalse(result.errors)
        rows = self.records(result)
        self.assertEqual(rows["zfs/sample-pool"]["health"], "DEGRADED")
        self.assertEqual(rows["zfs/sample-spare"]["health"], "FAULTED")
        self.assertEqual(rows["zfs/sample-spare"]["available_bytes"], 0)
        self.assertEqual(rows["zfs/sample-spare"]["usage_percent"], 100.0)

    def test_missing_pool_is_incomplete_not_stopped_or_empty(self) -> None:
        result = self.collect("missing.tsv")
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(result.received_entities, ("zfs/sample-pool",))
        self.assertEqual([(error.entity_id, error.code) for error in result.errors], [("zfs/sample-spare", ErrorCode.INCOMPLETE)])
        self.assertNotIn("zfs/sample-spare", self.records(result))

    def test_bad_pool_preserves_other_pool_and_raw_evidence(self) -> None:
        result = self.collect("partial.tsv")
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(result.received_entities, ("zfs/sample-pool",))
        self.assertEqual([(error.entity_id, error.code) for error in result.errors], [("zfs/sample-spare", ErrorCode.INVALID_RESPONSE)])
        self.assertEqual(result.envelopes[0].parse_status, ParseStatus.INVALID)
        self.assertIn("unknown", json.loads(result.envelopes[0].payload)["stdout"])
        self.assertEqual(result.observations[0].raw_record_id, result.errors[0].raw_record_id)

    def test_malformed_and_impossible_fixtures_fail_without_observations(self) -> None:
        for fixture in ("malformed.tsv", "impossible.tsv"):
            with self.subTest(fixture=fixture):
                result = self.collect(fixture)
                self.assertEqual(result.outcome, CollectionOutcome.FAILED)
                self.assertEqual(result.observations, ())
                self.assertEqual({error.entity_id for error in result.errors}, {"zfs/sample-pool", "zfs/sample-spare"})
                self.assertEqual({error.code for error in result.errors}, {ErrorCode.INVALID_RESPONSE})

    def test_invalid_byte_fields_are_never_coerced_or_rounded(self) -> None:
        for field in range(1, 4):
            for bad in ("-1", "+1", "1.5", "1K", "NaN", "inf", "", " 1", "١", str(2**64)):
                with self.subTest(field=field, bad=bad):
                    row = ["sample-pool", "1000", "400", "600", "ONLINE"]
                    row[field] = bad
                    result = self.collect(("\t".join(row) + "\n").encode(), pools=("sample-pool",))
                    self.assertEqual(result.outcome, CollectionOutcome.FAILED)
                    self.assertEqual(result.error_code, ErrorCode.INVALID_RESPONSE)
        for size, allocated, free in ((0, 0, 0), (1000, 1001, 0), (1000, 0, 1001), (1000, 400, 601)):
            row = f"sample-pool\t{size}\t{allocated}\t{free}\tONLINE\n".encode()
            self.assertEqual(self.collect(row, pools=("sample-pool",)).error_code, ErrorCode.INVALID_RESPONSE)

    def test_capacity_can_exceed_allocated_plus_free(self) -> None:
        result = self.collect(b"sample-pool\t1000\t400\t599\tONLINE\n", pools=("sample-pool",))
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        values = self.records(result)["zfs/sample-pool"]
        self.assertEqual(values["total_bytes"], 1000)
        self.assertEqual(values["used_bytes"], 400)
        self.assertEqual(values["available_bytes"], 599)
        self.assertEqual(values["usage_percent"], 40.0)

    def test_empty_output_is_failed_coverage(self) -> None:
        result = self.collect(b"\n\n")
        self.assertEqual(result.outcome, CollectionOutcome.FAILED)
        self.assertEqual(result.error_code, ErrorCode.INCOMPLETE)
        self.assertEqual(len(result.errors), 2)
        self.assertFalse(result.observations)

    def test_duplicate_rows_invalidate_only_that_pool(self) -> None:
        good = (FIXTURES / "healthy.tsv").read_bytes()
        for extra in (good.splitlines()[0], b"sample-pool\t10485760\t0\t10485760\tONLINE", b"sample-pool\tbroken"):
            for output in (good + extra + b"\n", extra + b"\n" + good):
                result = self.collect(output)
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertEqual(result.received_entities, ("zfs/sample-spare",))
                self.assertEqual(result.error_code, ErrorCode.INVALID_RESPONSE)

    def test_unexpected_rows_and_unknown_health_fail_validation(self) -> None:
        good = (FIXTURES / "healthy.tsv").read_bytes()
        result = self.collect(good + b"sample-other\t1000\t400\t600\tONLINE\n")
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(result.received_entities, result.expected_entities)
        self.assertEqual(result.errors[0].code, ErrorCode.INVALID_RESPONSE)
        self.assertIsNone(result.errors[0].entity_id)
        for row in (b"sample-pool\t1000\t400\t600\tSAMPLE-UNKNOWN\n", b"sample-pool 1000 400 600 ONLINE\n"):
            result = self.collect(row, pools=("sample-pool",))
            self.assertEqual(result.outcome, CollectionOutcome.FAILED)
            self.assertEqual(result.error_code, ErrorCode.INVALID_RESPONSE)

    def test_unavailable_binary_and_timeout_are_distinct(self) -> None:
        for code in (ErrorCode.COMMAND_NOT_FOUND, ErrorCode.TIMEOUT):
            with self.subTest(code=code):
                result = self.collect(failure=code)
                self.assertEqual(result.outcome, CollectionOutcome.FAILED)
                self.assertEqual(result.error_code, code)
                self.assertEqual(len(result.errors), 1)
                self.assertEqual(result.errors[0].retryable, code == ErrorCode.TIMEOUT)
                self.assertIsNone(result.envelopes[0].payload)
                self.assertEqual(result.envelopes[0].parse_status, ParseStatus.ERROR)
                self.assertEqual(result.observations, ())

    def test_nonzero_exit_retains_stderr_and_salvages_valid_rows(self) -> None:
        stderr = (FIXTURES / "command.stderr.txt").read_bytes()
        for stdout, outcome in ((b"", CollectionOutcome.FAILED), ((FIXTURES / "missing.tsv").read_bytes(), CollectionOutcome.PARTIAL)):
            result = self.collect(stdout, stderr=stderr, returncode=1)
            self.assertEqual(result.outcome, outcome)
            self.assertEqual(result.error_code, ErrorCode.COMMAND_FAILED)
            self.assertEqual(result.envelopes[0].parse_status, ParseStatus.ERROR)
            raw = json.loads(result.envelopes[0].payload)
            self.assertEqual(raw["returncode"], 1)
            self.assertEqual(raw["stderr"], stderr.decode())
            self.assertEqual(raw["stdout"], stdout.decode())
        result = self.collect(returncode=-9)
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(result.error_code, ErrorCode.COMMAND_FAILED)

    def test_disabled_and_empty_configuration_never_invoke_runner(self) -> None:
        for enabled, expected in ((False, CollectionOutcome.SUCCESS), (True, CollectionOutcome.FAILED)):
            config = replace(self.context.config, zfs=replace(self.context.config.zfs, enabled=enabled, pools=()))
            result = ZFSCollector().collect(replace(self.context, config=config))
            self.assertEqual(result.outcome, expected)
            self.assertEqual(result.expected_entities, ())
            self.assertEqual(result.observations, ())
            self.assertEqual(result.error_code, ErrorCode.INCOMPLETE if enabled else None)
        config = replace(self.context.config, zfs=replace(self.context.config.zfs, enabled=False))
        result = ZFSCollector().collect(replace(self.context, config=config))
        self.assertEqual(result.expected_entities, ())
        self.assertTrue(json.loads(result.envelopes[0].payload)["skipped"])
        self.context.runner.assert_exhausted()

    def test_timeout_override_and_bounds(self) -> None:
        self.assertEqual(self.collect(timeout=3.5).outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(self.collect(timeout=300).outcome, CollectionOutcome.SUCCESS)
        for duration in (0, -1, True, 301, float("nan"), float("inf"), "10"):
            with self.assertRaises(ValueError):
                ZFSCollector(duration)

    def test_invalid_encoding_is_not_a_valid_pool(self) -> None:
        output = b"sample-pool\t1000\t400\t600\t\xff\n" + (FIXTURES / "healthy.tsv").read_bytes().splitlines()[1] + b"\n"
        result = self.collect(output)
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(result.received_entities, ("zfs/sample-spare",))
        self.assertEqual(result.error_code, ErrorCode.INVALID_RESPONSE)
        parsed = parse_zpool_output(output, pools=POOLS, envelope=self.envelope)
        self.assertEqual(len(parsed.observations), 1)
        self.assertEqual(parsed.errors[0].code, ErrorCode.INVALID_RESPONSE)


if __name__ == "__main__":
    unittest.main()
