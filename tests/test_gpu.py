"""Local GPU telemetry tested with synthetic CSV and strict injected command I/O."""

from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from labwatch.collectors.base import (
    CollectionContext, Collector, Command, CommandExchange, CommandResult,
    FixedClock, FixtureRunner, FixtureTransport,
)
from labwatch.collectors.gpu import GPUCollector, parse_nvidia_smi_output
from labwatch.config import SecretFile, load_config
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, ParseStatus


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "gpu"
NOW = datetime(2030, 1, 8, 2, tzinfo=timezone.utc)
GPU_A = "GPU-00000000-0000-4000-8000-000000000001"
GPU_B = "GPU-00000000-0000-4000-8000-000000000002"
ENTITY_A = f"gpu/{GPU_A}"
ENTITY_B = f"gpu/{GPU_B}"


class GPUCollectorTest(unittest.TestCase):
    def setUp(self) -> None:
        for target in ("socket.socket", "subprocess.run", "subprocess.Popen"):
            guard = patch(target, side_effect=AssertionError("live I/O is forbidden"))
            guard.start()
            self.addCleanup(guard.stop)
        guard = patch.object(SecretFile, "read", side_effect=AssertionError("GPU must not read secrets"))
        guard.start()
        self.addCleanup(guard.stop)
        config = load_config(ROOT / "tests" / "fixtures" / "config.toml")
        config = replace(config, gpu=replace(config.gpu, enabled=True))
        self.context = CollectionContext("sample-gpu-run", config, FixedClock(NOW), FixtureTransport(()), FixtureRunner(()))
        self.envelope = self.context.envelope(source_id="source/gpu", collector="gpu", entity_id=None,
                                             sequence=0, payload="{}")

    def collect(self, stdout: str | bytes = "multi.csv", *, stderr: bytes = b"", returncode: int = 0,
                failure: ErrorCode | None = None, timeout: float = 10.0) -> CollectionResult:
        output = (FIXTURES / stdout).read_bytes() if isinstance(stdout, str) else stdout
        command = Command((
            "nvidia-smi",
            "--query-gpu=index,uuid,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw",
            "--format=csv,noheader,nounits",
        ), timeout)
        exchange = (CommandExchange(command, error=failure) if failure is not None else
                    CommandExchange(command, CommandResult(returncode, output, stderr, 2.5)))
        runner = FixtureRunner((exchange,))
        result = GPUCollector(timeout).collect(replace(self.context, runner=runner))
        runner.assert_exhausted()
        self.context.http.assert_exhausted()
        return result

    def test_multi_gpu_samples_keep_zero_and_unavailable_distinct(self) -> None:
        self.assertIsInstance(GPUCollector(), Collector)
        result = self.collect()
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(result.expected_entities, ())
        self.assertEqual(result.received_entities, (ENTITY_A, ENTITY_B))
        self.assertFalse(result.errors)
        first, second = (dict(row.values) for row in result.observations)
        self.assertEqual(first, {
            "gpu_id": GPU_A, "gpu_index": 0, "gpu_index_reason": None,
            "gpu_name": "Sample Accelerator, Alpha", "gpu_name_reason": None,
            "utilization_percent": 0.0, "utilization_percent_reason": None,
            "memory_used_bytes": 0, "memory_used_bytes_reason": None,
            "memory_total_bytes": 4096 * 2**20, "memory_total_bytes_reason": None,
            "temperature_c": 32.0, "temperature_c_reason": None,
            "power_w": 18.25, "power_w_reason": None,
        })
        self.assertEqual(second["memory_used_bytes"], 384 * 2**20)
        self.assertEqual(second["memory_total_bytes"], 2048 * 2**20)
        for field in ("memory_used_bytes", "memory_total_bytes"):
            self.assertIs(type(first[field]), int)
            self.assertIs(type(second[field]), int)
        for field, reason in (("utilization_percent", "not_available"), ("temperature_c", "not_supported"),
                              ("power_w", "not_available")):
            self.assertIsNone(second[field])
            self.assertEqual(second[f"{field}_reason"], reason)
        envelope, = result.envelopes
        self.assertEqual(result.source_id, "source/gpu")
        self.assertEqual(envelope.parse_status, ParseStatus.PARSED)
        self.assertEqual(json.loads(envelope.payload), {
            "stdout": (FIXTURES / "multi.csv").read_text(), "stderr": "", "returncode": 0, "elapsed_ms": 2.5,
        })
        for row in result.observations:
            self.assertEqual(row.kind, "gpu_samples")
            self.assertEqual(row.source_id, "source/gpu")
            self.assertEqual(row.raw_record_id, envelope.record_id)
            self.assertEqual(row.collected_at, NOW)
        self.assertEqual(result.started_at, NOW)
        self.assertEqual(result.completed_at, NOW)
        self.assertEqual(result, self.collect())

    def test_pure_parser_and_uuid_identity_survive_renumbering(self) -> None:
        output = (FIXTURES / "multi.csv").read_bytes()
        parsed = parse_nvidia_smi_output(output, envelope=self.envelope)
        self.assertEqual(parsed, parse_nvidia_smi_output(output.decode(), envelope=self.envelope))
        first, second = output.decode().splitlines()
        switched = f"9{second[1:]}\r\n8{first[1:]}\r\n"
        reordered = parse_nvidia_smi_output(switched, envelope=self.envelope)
        self.assertEqual(reordered.errors, ())
        self.assertEqual(tuple(row.entity_id for row in reordered.observations), (ENTITY_A, ENTITY_B))
        self.assertEqual([dict(row.values)["gpu_index"] for row in reordered.observations], [8, 9])

    def test_unavailable_memory_is_nullable_independently(self) -> None:
        output = f"0, {GPU_A}, Sample Accelerator, 100, [Not Supported], 128, 40, 0\n"
        output += f"1, {GPU_B}, Sample Accelerator, 50, 16, [N/A], 42, 0\n"
        result = self.collect(output.encode())
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        first, second = (dict(row.values) for row in result.observations)
        self.assertIsNone(first["memory_used_bytes"])
        self.assertEqual(first["memory_used_bytes_reason"], "not_supported")
        self.assertEqual(first["memory_total_bytes"], 128 * 2**20)
        self.assertIsNone(second["memory_total_bytes"])
        self.assertEqual(second["memory_total_bytes_reason"], "not_available")
        self.assertEqual(second["memory_used_bytes"], 16 * 2**20)

    def test_malformed_rows_and_bad_utilization_keep_valid_gpus(self) -> None:
        result = self.collect("partial.csv")
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(result.received_entities, (ENTITY_A,))
        self.assertEqual([error.entity_id for error in result.errors], [
            ENTITY_B, "gpu/GPU-00000000-0000-4000-8000-000000000003", None,
        ])
        self.assertEqual({error.code for error in result.errors}, {ErrorCode.INVALID_RESPONSE})
        envelope, = result.envelopes
        self.assertEqual(envelope.parse_status, ParseStatus.INVALID)
        self.assertEqual(json.loads(envelope.payload)["stdout"], (FIXTURES / "partial.csv").read_text())
        self.assertEqual({error.raw_record_id for error in result.errors}, {envelope.record_id})

    def test_impossible_and_malformed_values_are_rejected(self) -> None:
        for index, value in ((0, "-1"), (1, "[N/A]"), (2, ""), (3, "100.5"), (3, "-1"),
                             (3, "100.000000000000001"), (3, "NaN"), (3, ""), (4, "129"), (4, "-1"), (4, "8.5"),
                             (5, "-1"), (5, "0"), (6, "-1"), (7, "-0.1"), (7, "inf")):
            with self.subTest(index=index, value=value):
                row = ["0", GPU_A, "Sample Accelerator", "10", "8", "128", "38", "6.5"]
                row[index] = value
                result = self.collect(", ".join(row).encode())
                self.assertEqual(result.outcome, CollectionOutcome.FAILED)
                self.assertEqual(result.error_code, ErrorCode.INVALID_RESPONSE)
                self.assertFalse(result.observations)

    def test_duplicate_uuid_discards_both_rows(self) -> None:
        fixture = (FIXTURES / "multi.csv").read_bytes()
        duplicate = f"9, {GPU_A}, Sample Accelerator, 15, 3, 4096, 33, 18.5\n".encode()
        for output in (fixture + duplicate, duplicate + fixture):
            result = self.collect(output)
            self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
            self.assertEqual(result.received_entities, (ENTITY_B,))
            self.assertEqual(result.errors[0].entity_id, ENTITY_A)

    def test_invalid_utf8_in_name_is_rejected(self) -> None:
        fixture = (FIXTURES / "multi.csv").read_bytes()
        result = self.collect(fixture.replace(b"Alpha", b"\xff"))
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(result.received_entities, (ENTITY_B,))
        self.assertEqual(result.errors[0].entity_id, ENTITY_A)

    def test_no_devices_is_an_explicit_empty_inventory(self) -> None:
        output = (FIXTURES / "no-devices.txt").read_bytes()
        for stdout, stderr, returncode in ((output, b"", 0), (output, b"", 6),
                                           (b"", b"No devices were found.\n", 6)):
            with self.subTest(stdout=stdout, stderr=stderr, returncode=returncode):
                result = self.collect(stdout, stderr=stderr, returncode=returncode)
                self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
                self.assertFalse(result.observations)
                self.assertFalse(result.received_entities)
                self.assertFalse(result.errors)
                envelope, = result.envelopes
                self.assertEqual(envelope.parse_status, ParseStatus.PARSED)
                self.assertEqual(json.loads(envelope.payload)["returncode"], returncode)
        self.assertTrue(parse_nvidia_smi_output(output, envelope=self.envelope).no_devices)

    def test_blank_output_is_incomplete(self) -> None:
        result = self.collect(b"\n \n")
        self.assertEqual(result.outcome, CollectionOutcome.FAILED)
        self.assertEqual(result.error_code, ErrorCode.INCOMPLETE)
        self.assertEqual(result.envelopes[0].parse_status, ParseStatus.INVALID)
        self.assertFalse(result.observations)

    def test_missing_binary_and_timeout_keep_distinct_error_codes(self) -> None:
        for code in (ErrorCode.COMMAND_NOT_FOUND, ErrorCode.TIMEOUT):
            with self.subTest(code=code):
                result = self.collect(failure=code)
                self.assertEqual(result.outcome, CollectionOutcome.FAILED)
                self.assertEqual(result.error_code, code)
                error, = result.errors
                envelope, = result.envelopes
                self.assertEqual(error.code, code)
                self.assertEqual(error.raw_record_id, envelope.record_id)
                self.assertEqual(error.retryable, code == ErrorCode.TIMEOUT)
                self.assertEqual(envelope.parse_status, ParseStatus.ERROR)
                self.assertIsNone(envelope.payload)
                self.assertFalse(result.observations)

    def test_nonzero_exit_keeps_raw_evidence_and_salvages_valid_rows(self) -> None:
        stderr = b"Sample query failed\n"
        fixture = (FIXTURES / "multi.csv").read_bytes()
        for stdout, outcome in ((b"", CollectionOutcome.FAILED), (fixture, CollectionOutcome.PARTIAL)):
            with self.subTest(outcome=outcome):
                result = self.collect(stdout, stderr=stderr, returncode=1)
                self.assertEqual(result.outcome, outcome)
                self.assertEqual(result.error_code, ErrorCode.COMMAND_FAILED)
                self.assertEqual(result.received_entities, (ENTITY_A, ENTITY_B) if stdout else ())
                self.assertEqual([error.code for error in result.errors], [ErrorCode.COMMAND_FAILED])
                envelope, = result.envelopes
                self.assertEqual(envelope.parse_status, ParseStatus.ERROR)
                self.assertEqual(json.loads(envelope.payload), {
                    "stdout": stdout.decode(), "stderr": stderr.decode(), "returncode": 1, "elapsed_ms": 2.5,
                })

    def test_disabled_gpu_skips_command(self) -> None:
        config = replace(self.context.config, gpu=replace(self.context.config.gpu, enabled=False))
        result = GPUCollector().collect(replace(self.context, config=config))
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertFalse(result.observations)
        self.assertFalse(result.errors)
        self.assertEqual(json.loads(result.envelopes[0].payload), {"enabled": False, "skipped": True})
        self.context.runner.assert_exhausted()

    def test_timeout_override_and_bounds(self) -> None:
        for duration in (2.5, 300):
            self.assertEqual(self.collect(timeout=duration).outcome, CollectionOutcome.SUCCESS)
        for duration in (0, -1, True, 301, float("nan"), float("inf"), "10"):
            with self.subTest(duration=duration), self.assertRaises(ValueError):
                GPUCollector(duration)


if __name__ == "__main__":
    unittest.main()
