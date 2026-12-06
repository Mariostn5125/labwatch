"""Synthetic, offline acceptance checks for the shared collector contracts."""

from dataclasses import asdict, FrozenInstanceError, replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from labwatch.config import load_config
from labwatch.collectors.base import (
    Clock, CollectionContext, Collector, Command, CommandExchange, CommandResult,
    FixedClock, FixtureRunner, FixtureTransport, HTTPExchange, HTTPRequest,
    HTTPResponse, HTTPTransport, IOFailure, SubprocessRunner,
)
from labwatch.models import (
    CollectionError, CollectionOutcome, CollectionResult, ErrorCode, Observation,
    ParseStatus, RawEnvelope,
)


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
MANIFEST = FIXTURES / "collector_manifest.json"


class CollectorContractTest(unittest.TestCase):
    def setUp(self) -> None:
        # Any accidental live adapter use fails even if the machine has network/tool access.
        for target in ("socket.socket", "subprocess.run", "subprocess.Popen"):
            guard = patch(target, side_effect=AssertionError("live I/O is forbidden"))
            guard.start()
            self.addCleanup(guard.stop)
        self.manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
        self.instant = datetime.fromisoformat(self.manifest["collected_at"])
        self.observed = datetime.fromisoformat(self.manifest["observed_at"])
        self.http = FixtureTransport.from_manifest(MANIFEST)
        self.runner = FixtureRunner.from_manifest(MANIFEST)
        self.context = CollectionContext(
            run_id=self.manifest["run_id"], config=load_config(FIXTURES / "config.toml"),
            clock=FixedClock(self.instant), http=self.http, runner=self.runner,
        )
        self.request = HTTPRequest(
            "GET", "https://example.com/telemetry/sample",
            headers=(("Accept", "application/json"), ("Authorization", "Bearer synthetic-auth-sample")),
        )
        self.command = Command(("sample-probe", "--status"), timeout_seconds=5)

    def envelope(self, payload: str | None = '{"value":42}') -> RawEnvelope:
        return self.context.envelope(
            source_id="source/sample", collector="sample", entity_id="sample-entity",
            sequence=0, payload=payload, observed_at=self.observed,
            parse_status=ParseStatus.PARSED, request=self.request,
        )

    def observation(self, envelope: RawEnvelope) -> Observation:
        expected = self.manifest["expected_record"]
        return Observation(
            raw_record_id=envelope.record_id, run_id=envelope.run_id,
            source_id=envelope.source_id, collector=envelope.collector,
            entity_id=expected["entity_id"], collected_at=envelope.collected_at,
            observed_at=envelope.observed_at, kind=expected["kind"],
            values=tuple(expected["values"].items()),
        )

    def result(self) -> CollectionResult:
        envelope = self.envelope()
        return CollectionResult(
            run_id=self.context.run_id, source_id="source/sample", collector="sample",
            started_at=self.instant, completed_at=self.instant,
            expected_entities=("sample-entity",), received_entities=("sample-entity",),
            outcome=CollectionOutcome.SUCCESS, envelopes=(envelope,),
            observations=(self.observation(envelope),),
        )

    def test_injected_contracts_and_fixed_metadata(self) -> None:
        self.assertIsInstance(self.context.clock, Clock)
        self.assertIsInstance(self.context.http, HTTPTransport)
        self.assertIsInstance(self.context.runner, SubprocessRunner)
        self.assertEqual(self.context.config.runtime.http_timeout_seconds, 10)
        response = self.http.request(self.request)
        envelope = self.envelope(response.body.decode("utf-8"))
        self.assertEqual(envelope, self.envelope(response.body.decode("utf-8")))
        self.assertEqual(envelope.collected_at, self.instant)
        self.assertEqual(envelope.observed_at, self.observed)
        self.assertEqual(envelope.schema_version, 1)
        expected = self.manifest["expected_record"]
        self.assertEqual(envelope.entity_id, expected["entity_id"])
        self.assertEqual(envelope.source_id, expected["source_id"])
        self.assertEqual(envelope.collector, expected["collector"])
        self.assertEqual(dict(self.observation(envelope).values), expected["values"])
        self.assertEqual(json.loads(envelope.payload)["data"]["value"], 42)
        self.assertEqual(self.runner.run(self.command).stdout, b"sample-entity ready\n")
        result = self.result()

        class StubCollector:
            def collect(self, context: CollectionContext) -> CollectionResult:
                # Test double verifies the protocol without adding a concrete collector.
                if context.run_id != result.run_id:
                    raise AssertionError("unexpected run")
                return result

        collector = StubCollector()
        self.assertIsInstance(collector, Collector)
        self.assertEqual(collector.collect(self.context), result)
        for record in (self.context, self.context.clock, envelope, result.observations[0], result):
            with self.subTest(record=type(record).__name__):
                field = next(iter(record.__dataclass_fields__))
                with self.assertRaises(FrozenInstanceError):
                    setattr(record, field, None)

    def test_record_ids_are_stable_but_distinguish_retries_runs_and_sources(self) -> None:
        def capture(context: CollectionContext, source: str, sequence: int) -> RawEnvelope:
            return context.envelope(source_id=source, collector="sample", entity_id=None,
                                    sequence=sequence, payload="sample")
        first = capture(self.context, "source/sample", 0)
        self.assertEqual(first, capture(self.context, "source/sample", 0))
        others = (
            capture(self.context, "source/sample", 1),
            capture(replace(self.context, run_id="another-sample-run"), "source/sample", 0),
            capture(self.context, "source/another-sample", 0),
        )
        self.assertEqual(len({first.record_id, *(item.record_id for item in others)}), 4)
        for sequence in (-1, True):
            with self.subTest(sequence=sequence), self.assertRaises(ValueError):
                capture(self.context, "source/sample", sequence)

    def test_manifest_replays_status_output_and_typed_failures(self) -> None:
        self.assertEqual(self.http.request(self.request).status_code, 200)
        down = self.http.request(HTTPRequest("GET", "http://192.0.2.10/health", timeout_seconds=5))
        self.assertEqual(down.status_code, 503)
        self.assertEqual(down.body, b'{"status": "down"}')
        self.assertEqual(down.elapsed_ms, 2)
        with self.assertRaises(IOFailure) as caught:
            self.http.request(HTTPRequest("GET", "https://example.com/telemetry/slow", timeout_seconds=5))
        self.assertEqual(caught.exception.code, ErrorCode.TIMEOUT)
        self.assertEqual(str(caught.exception), "timeout")
        self.http.assert_exhausted()
        self.assertEqual(self.runner.run(self.command).returncode, 0)
        failed = self.runner.run(Command(("sample-probe", "--unavailable"), 5))
        self.assertEqual(failed.returncode, 2)
        self.assertEqual(failed.stderr, b"synthetic probe unavailable\n")
        with self.assertRaises(IOFailure) as caught:
            self.runner.run(Command(("sample-probe", "--slow"), 5))
        self.assertEqual(caught.exception.code, ErrorCode.TIMEOUT)
        self.runner.assert_exhausted()
        with self.assertRaises(AssertionError):
            self.http.request(self.request)
        with self.assertRaises(AssertionError):
            self.runner.run(self.command)
        with self.assertRaisesRegex(AssertionError, "unexpected HTTP fixture"):
            self.http.assert_exhausted()
        with self.assertRaisesRegex(AssertionError, "unexpected command fixture"):
            self.runner.assert_exhausted()

    def test_unexpected_http_fields_fail_immediately_without_echoing_secrets(self) -> None:
        changed = (
            replace(self.request, method="POST"),
            replace(self.request, url="https://example.com/unexpected?value=synthetic-private-marker"),
            replace(self.request, headers=(("Authorization", "synthetic-private-marker"),)),
            replace(self.request, headers=(("Accept", "application/json"),)),
            replace(self.request, headers=self.request.headers + (("Extra", "synthetic-private-marker"),)),
            replace(self.request, timeout_seconds=1),
            replace(self.request, max_response_bytes=5),
            replace(self.request, body=b"synthetic-private-marker"),
        )
        for request in changed:
            with self.subTest(request=request):
                http = FixtureTransport.from_manifest(MANIFEST)
                with self.assertRaises(AssertionError) as caught:
                    http.request(request)
                self.assertNotIn("synthetic-private-marker", str(caught.exception))
                # Mismatched I/O does not consume the expected exchange.
                self.assertEqual(http.request(self.request).status_code, 200)
        with self.assertRaises(AssertionError):
            self.http.assert_exhausted()

    def test_unexpected_commands_fail_immediately_without_echoing_arguments(self) -> None:
        for command in (
            Command(("sample-probe", "synthetic-private-marker"), 5),
            Command(("--status", "sample-probe"), 5),
            Command(("sample-probe", "--status", "extra"), 5),
            replace(self.command, timeout_seconds=1),
        ):
            with self.subTest(command=command):
                runner = FixtureRunner.from_manifest(MANIFEST)
                with self.assertRaises(AssertionError) as caught:
                    runner.run(command)
                self.assertNotIn("synthetic-private-marker", str(caught.exception))
                self.assertEqual(runner.run(self.command).returncode, 0)
        with self.assertRaises(AssertionError):
            self.runner.assert_exhausted()
        for argv in ((), "sample-probe --status"):
            with self.subTest(argv=argv), self.assertRaises(ValueError):
                Command(argv)

    def test_envelopes_exclude_headers_and_redact_echoed_tokens(self) -> None:
        secret = 'synthetic-opaque-"quoted"-sample'  # privacy-gate: allow
        request = replace(self.request, headers=(("Authorization", f"Bearer {secret}"),))
        body = json.dumps({
            "value": 42, "echo": secret,
            "nested": [{"AUTHORIZATION": "synthetic other value", "access_token": secret, "ok": True}],
            "message": "Authorization: synthetic other value",
        })
        envelope = self.context.envelope(
            source_id="source/sample", collector="sample", entity_id=None, sequence=0,
            payload=body, request=request,
        )
        serialized = json.dumps(asdict(envelope), default=str)
        self.assertNotIn("authorization", serialized.lower())
        self.assertNotIn("access_token", serialized)
        self.assertNotIn("synthetic-opaque", serialized)
        self.assertNotIn("synthetic other value", serialized)
        self.assertNotIn("headers", asdict(envelope))
        self.assertNotIn("secrets", asdict(envelope))
        self.assertNotIn("request", asdict(envelope))
        cleaned = json.loads(envelope.payload)
        self.assertEqual(cleaned["value"], 42)
        self.assertEqual(cleaned["nested"], [{"ok": True}])
        self.assertEqual(cleaned["echo"], "[redacted]")
        self.assertNotIn(secret, repr(request))

    def test_raw_capture_preserves_safe_text_and_withholds_sensitive_invalid_text(self) -> None:
        safe = ' { "value": 42 }\n'
        self.assertEqual(self.envelope(safe).payload, safe)
        self.assertEqual(self.envelope("malformed { sample").payload, "malformed { sample")
        self.assertIsNone(self.envelope(None).payload)
        for payload in (
            "Authorization: synthetic-auth-sample\nbody",
            '{"token": "synthetic-auth-sample", broken',  # privacy-gate: allow
            "api_key=synthetic-auth-sample",
            '{"headers":{"Proxy-Authorization":"synthetic-auth-sample","Cookie":"sample-session"}}',
        ):
            with self.subTest(payload=payload):
                captured = self.envelope(payload)
                self.assertNotIn("synthetic-auth-sample", repr(captured))
                self.assertNotIn("sample-session", repr(captured))
                self.assertNotIn("authorization", captured.payload.lower())
        plain = self.envelope("echo synthetic-auth-sample")
        self.assertEqual(plain.payload, "echo [redacted]")
        explicit = replace(self.envelope(), payload="stdout synthetic-command-sample", secrets=("synthetic-command-sample",))
        self.assertEqual(explicit.payload, "stdout [redacted]")
        proxmox_request = replace(self.request, headers=(("Authorization", "PVEAPIToken=synthetic-id=synthetic-value"),))
        self.assertIn("synthetic-value", proxmox_request.secret_values())

    def test_partial_and_failed_source_outcomes_preserve_evidence(self) -> None:
        success = self.result()
        error_envelope = self.context.envelope(
            source_id="source/sample", collector="sample", entity_id="missing-entity",
            sequence=1, payload=None, parse_status=ParseStatus.ERROR, error_code=ErrorCode.TIMEOUT,
        )
        error = CollectionError(
            source_id="source/sample", collector="sample", entity_id="missing-entity",
            occurred_at=self.instant, code=ErrorCode.TIMEOUT,
            raw_record_id=error_envelope.record_id, retryable=True,
        )
        partial = replace(
            success, expected_entities=("sample-entity", "missing-entity"),
            outcome=CollectionOutcome.PARTIAL, envelopes=success.envelopes + (error_envelope,),
            errors=(error,), error_code=ErrorCode.TIMEOUT,
        )
        self.assertEqual(partial.observations, success.observations)
        self.assertEqual(partial.errors[0].code, ErrorCode.TIMEOUT)
        failed = replace(
            partial, expected_entities=("missing-entity",), received_entities=(),
            outcome=CollectionOutcome.FAILED, envelopes=(error_envelope,), observations=(),
        )
        self.assertEqual(failed.outcome, CollectionOutcome.FAILED)
        self.assertIsNone(failed.envelopes[0].payload)
        for bad in (partial, failed):
            with self.subTest(outcome=bad.outcome), self.assertRaises(ValueError):
                replace(bad, outcome=CollectionOutcome.SUCCESS)
        with self.assertRaises(FrozenInstanceError):
            error.code = ErrorCode.CONNECTION
        with self.assertRaises(ValueError) as caught:
            replace(error, code="synthetic-private-marker")
        self.assertNotIn("synthetic-private-marker", str(caught.exception))

    def test_incomplete_coverage_parse_failures_and_valid_unhealthy_observations(self) -> None:
        success = self.result()
        with self.assertRaises(ValueError):
            replace(success, expected_entities=("sample-entity", "absent-entity"))
        incomplete = replace(success, expected_entities=("sample-entity", "absent-entity"),
                             outcome=CollectionOutcome.PARTIAL, error_code=ErrorCode.INCOMPLETE)
        self.assertEqual(incomplete.received_entities, ("sample-entity",))
        invalid = replace(success.envelopes[0], payload="invalid {", parse_status=ParseStatus.INVALID,
                          error_code=ErrorCode.INVALID_RESPONSE)
        failure = replace(success, envelopes=(invalid,), observations=(), received_entities=(),
                          outcome=CollectionOutcome.FAILED, error_code=ErrorCode.INVALID_RESPONSE)
        self.assertEqual(failure.envelopes[0].payload, "invalid {")
        unhealthy = replace(success.observations[0], values=(("healthy", False),))
        self.assertEqual(replace(success, observations=(unhealthy,)).outcome, CollectionOutcome.SUCCESS)
        empty_inventory = replace(success, expected_entities=(), received_entities=(), observations=(),
                                  envelopes=(replace(success.envelopes[0], payload="[]"),))
        self.assertEqual(empty_inventory.outcome, CollectionOutcome.SUCCESS)
        with self.assertRaises(ValueError):
            replace(empty_inventory, envelopes=())

    def test_provenance_and_utc_boundaries(self) -> None:
        success = self.result()
        for item in (
            replace(success.observations[0], source_id="source/other"),
            replace(success.observations[0], collector="other"),
            replace(success.observations[0], run_id="another-run"),
            replace(success.observations[0], raw_record_id="missing-record"),
        ):
            with self.subTest(item=item), self.assertRaises(ValueError):
                replace(success, observations=(item,))
        with self.assertRaises(ValueError):
            replace(success, envelopes=success.envelopes * 2)
        with self.assertRaises(ValueError):
            replace(success, completed_at=self.instant - timedelta(seconds=1))
        for instant in (self.instant.replace(tzinfo=None), self.instant.astimezone(timezone(timedelta(hours=1)))):
            with self.subTest(instant=instant):
                with self.assertRaises(ValueError):
                    FixedClock(instant)
                with self.assertRaises(ValueError):
                    replace(success.envelopes[0], collected_at=instant)
                with self.assertRaises(ValueError):
                    replace(success.observations[0], observed_at=instant)
                with self.assertRaises(ValueError):
                    replace(success, started_at=instant)
        with self.assertRaises(ValueError):
            replace(success.observations[0], values=(("authorization", "synthetic-value"),))
        with self.assertRaises(TypeError):
            replace(success.observations[0], values=(("nested", {}),))

    def test_fixture_schema_response_limits_and_contract_validation(self) -> None:
        request = HTTPRequest("GET", "https://example.com/sample", max_response_bytes=2)
        response = HTTPResponse(200, b"sample", elapsed_ms=0)
        http = FixtureTransport((HTTPExchange(request, response),))
        with self.assertRaises(IOFailure) as caught:
            http.request(request)
        self.assertEqual(caught.exception.code, ErrorCode.RESPONSE_TOO_LARGE)
        http.assert_exhausted()
        with self.assertRaises(ValueError):
            HTTPExchange(self.request, response)
        with self.assertRaises(ValueError):
            HTTPExchange(request, response, ErrorCode.TIMEOUT)
        with self.assertRaises(ValueError):
            CommandExchange(self.command)
        with self.assertRaises(ValueError):
            CommandExchange(self.command, CommandResult(0, b"", b"", 0), ErrorCode.TIMEOUT)
        for duration in (0, -1, True, float("nan"), float("inf")):
            with self.subTest(duration=duration):
                with self.assertRaises(ValueError):
                    replace(request, timeout_seconds=duration)
                with self.assertRaises(ValueError):
                    replace(self.command, timeout_seconds=duration)
        with TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "manifest.json"
            path.write_text('{"schema_version":2}', encoding="utf-8")
            with self.assertRaises(ValueError):
                FixtureTransport.from_manifest(path)
            with self.assertRaises(ValueError):
                FixtureRunner.from_manifest(path)
            invalid_command = {"schema_version": 1, "commands": [{
                "argv": "sample-probe --status", "timeout_seconds": 5, "error": "timeout",
            }]}
            path.write_text(json.dumps(invalid_command), encoding="utf-8")
            with self.assertRaises(ValueError):
                FixtureRunner.from_manifest(path)
