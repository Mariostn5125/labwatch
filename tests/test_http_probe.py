"""Service probe tests with synthetic replies and no live I/O."""

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from labwatch.collectors.base import (
    CollectionContext, Collector, FixtureRunner, FixtureTransport, HTTPExchange,
    HTTPRequest, HTTPResponse, HTTPTransport, IOFailure,
)
from labwatch.collectors.http import HTTPCollector, ProbeRequest
from labwatch.config import SecretFile, ServiceConfig, load_config
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, ParseStatus


FIXTURES = Path(__file__).resolve().parent / "fixtures"
NOW = datetime(2030, 1, 8, 2, tzinfo=timezone.utc)
PRIMARY = ServiceConfig("sample-web", "https://example.com/health", 200)
SECONDARY = ServiceConfig("sample-index", "http://192.0.2.10/ready", 204)


@dataclass
class ProbeClock:
    instant: datetime = NOW

    def now(self) -> datetime:
        return self.instant


class HTTPCollectorTest(unittest.TestCase):
    def setUp(self) -> None:
        for target in ("socket.socket", "socket.getaddrinfo", "subprocess.Popen"):
            self.enterContext(patch(target, side_effect=AssertionError("live I/O is forbidden")))
        self.enterContext(patch.object(
            SecretFile, "read", side_effect=AssertionError("service probes must not read secrets"),
        ))
        config = load_config(FIXTURES / "config.toml")
        runtime = replace(config.runtime, http_timeout_seconds=7, max_attempts=3)
        self.config = replace(config, runtime=runtime)
        self.clock = ProbeClock()

    def collect_with(
        self, transport: HTTPTransport, services: tuple[ServiceConfig, ...],
    ) -> CollectionResult:
        context = CollectionContext(
            "sample-http-run", replace(self.config, services=services),
            self.clock, transport, FixtureRunner(()),
        )
        return HTTPCollector().collect(context)

    def collect(
        self, *replies: HTTPResponse | ErrorCode, services: tuple[ServiceConfig, ...] = (PRIMARY,),
    ) -> CollectionResult:
        script = iter(zip(services, replies, strict=True))

        def request(probe: ProbeRequest) -> HTTPResponse:
            service, reply = next(script)
            self.assertEqual(probe.method, "GET")
            self.assertEqual(probe.url, service.url)
            self.assertEqual(probe.headers, ())
            self.assertIsNone(probe.body)
            self.assertEqual(probe.timeout_seconds, 7)
            self.assertEqual(probe.max_response_bytes, 16384)
            self.assertEqual(probe.ca_file, service.ca_file)
            self.assertIs(probe.follow_redirects, False)
            if isinstance(reply, ErrorCode):
                self.clock.instant += timedelta(milliseconds=12.5)
                raise IOFailure(reply)
            return reply

        transport = Mock(spec=HTTPTransport)
        transport.request.side_effect = request
        result = self.collect_with(transport, services)
        self.assertEqual(transport.request.call_count, len(services))
        self.assertEqual(list(script), [])
        return result

    def test_https_probe_passes_its_ca_file_to_the_transport(self) -> None:
        service = replace(PRIMARY, ca_file=FIXTURES / "probe-ca.pem")
        result = self.collect(HTTPResponse(200, b"", 1), services=(service,))
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)

    def test_healthy_probe_keeps_only_metadata_and_links_raw_evidence(self) -> None:
        self.assertIsInstance(HTTPCollector(), Collector)
        body = b"synthetic response text"
        response = HTTPResponse(200, body, 1.75, (("X-Sample", "synthetic header value"),))
        result = self.collect(response)
        self.assertEqual(result, self.collect(response))
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(result.expected_entities, (PRIMARY.id,))
        self.assertEqual(result.received_entities, (PRIMARY.id,))
        self.assertFalse(result.errors)
        self.assertIsNone(result.error_code)
        envelope, = result.envelopes
        sample, = result.observations
        self.assertEqual(sample.kind, "service_samples")
        self.assertEqual(sample.source_id, "source/http")
        self.assertEqual(sample.entity_id, PRIMARY.id)
        self.assertEqual(sample.raw_record_id, envelope.record_id)
        self.assertEqual(sample.collected_at, NOW)
        self.assertEqual(envelope.parse_status, ParseStatus.PARSED)
        values = {
            "expected_status": 200, "status_code": 200, "latency_ms": 1.75,
            "healthy": True, "error_code": None,
        }
        self.assertEqual(dict(sample.values), values)
        self.assertEqual(json.loads(envelope.payload), {**values, "response_size_bytes": len(body)})
        for text in (body.decode(), "synthetic header value", PRIMARY.url):
            self.assertNotIn(text, repr(result))

    def test_wrong_status_is_down_and_other_service_is_retained(self) -> None:
        result = self.collect(
            HTTPResponse(503, b"", 3.25), HTTPResponse(204, b"", 0.0),
            services=(PRIMARY, SECONDARY),
        )
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(result.received_entities, (PRIMARY.id, SECONDARY.id))
        self.assertFalse(result.errors)
        first, second = (dict(row.values) for row in result.observations)
        self.assertEqual(first, {
            "expected_status": 200, "status_code": 503, "latency_ms": 3.25,
            "healthy": False, "error_code": "http_status",
        })
        self.assertEqual(second, {
            "expected_status": 204, "status_code": 204, "latency_ms": 0.0,
            "healthy": True, "error_code": None,
        })

    def test_redirect_is_recorded_and_compared_with_expected_status(self) -> None:
        redirect = HTTPResponse(302, b"", 2.5, (("Location", "https://example.com/redirected"),))
        for expected_status, healthy in ((200, False), (302, True)):
            with self.subTest(expected_status=expected_status):
                result = self.collect(redirect, services=(replace(PRIMARY, expected_status=expected_status),))
                sample, = result.observations
                self.assertEqual(dict(sample.values), {
                    "expected_status": expected_status, "status_code": 302, "latency_ms": 2.5,
                    "healthy": healthy, "error_code": None if healthy else "http_status",
                })
                self.assertNotIn("redirected", repr(result))

    def test_transport_failures_are_measured_down_observations(self) -> None:
        for code, error in (
            (ErrorCode.TIMEOUT, "timeout"), (ErrorCode.TLS, "tls_error"),
            (ErrorCode.CONNECTION_REFUSED, "connection_refused"), (ErrorCode.DNS, "dns_error"),
            (ErrorCode.CONNECTION, "connection_error"),
        ):
            with self.subTest(code=code):
                result = self.collect(code)
                self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
                self.assertEqual(result.received_entities, (PRIMARY.id,))
                self.assertFalse(result.errors)
                sample, = result.observations
                envelope, = result.envelopes
                self.assertEqual(dict(sample.values), {
                    "expected_status": 200, "status_code": None, "latency_ms": 12.5,
                    "healthy": False, "error_code": error,
                })
                self.assertEqual(envelope.parse_status, ParseStatus.PARSED)
                self.assertIsNone(envelope.error_code)
                self.assertIsNone(json.loads(envelope.payload)["response_size_bytes"])

    def test_response_at_limit_is_healthy_and_oversized_is_down(self) -> None:
        for size, healthy in ((16384, True), (16385, False)):
            with self.subTest(size=size):
                result = self.collect(HTTPResponse(200, b"x" * size, 4.5))
                self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
                self.assertFalse(result.errors)
                sample, = result.observations
                values = {
                    "expected_status": 200, "status_code": 200, "latency_ms": 4.5,
                    "healthy": healthy, "error_code": None if healthy else "response_too_large",
                }
                self.assertEqual(dict(sample.values), values)
                envelope, = result.envelopes
                self.assertEqual(json.loads(envelope.payload), {**values, "response_size_bytes": size})

    def test_transport_can_enforce_limit_without_returning_a_body(self) -> None:
        fixture = FixtureTransport((HTTPExchange(
            HTTPRequest("GET", PRIMARY.url, timeout_seconds=7, max_response_bytes=16384),
            HTTPResponse(200, b"x" * 16385, 4.5),
        ),))

        def request(probe: HTTPRequest) -> HTTPResponse:
            self.clock.instant += timedelta(milliseconds=4.5)
            return fixture.request(probe)

        transport = Mock(spec=HTTPTransport)
        transport.request.side_effect = request
        result = self.collect_with(transport, (PRIMARY,))
        fixture.assert_exhausted()
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertFalse(result.errors)
        sample, = result.observations
        self.assertEqual(dict(sample.values), {
            "expected_status": 200, "status_code": None, "latency_ms": 4.5,
            "healthy": False, "error_code": "response_too_large",
        })

    def test_unevaluable_probe_preserves_other_service_and_reports_partial(self) -> None:
        result = self.collect(
            ErrorCode.INVALID_RESPONSE, HTTPResponse(204, b"", 1.0), services=(PRIMARY, SECONDARY),
        )
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(result.expected_entities, (PRIMARY.id, SECONDARY.id))
        self.assertEqual(result.received_entities, (SECONDARY.id,))
        self.assertEqual(result.error_code, ErrorCode.INVALID_RESPONSE)
        error, = result.errors
        envelope = result.envelopes[0]
        self.assertEqual(error.entity_id, PRIMARY.id)
        self.assertEqual(error.code, ErrorCode.INVALID_RESPONSE)
        self.assertEqual(error.raw_record_id, envelope.record_id)
        self.assertEqual(envelope.parse_status, ParseStatus.ERROR)
        self.assertIsNone(json.loads(envelope.payload)["healthy"])

    def test_unevaluable_only_probe_reports_failed_collection(self) -> None:
        result = self.collect(ErrorCode.INTERRUPTED)
        self.assertEqual(result.outcome, CollectionOutcome.FAILED)
        self.assertFalse(result.observations)
        self.assertFalse(result.received_entities)
        self.assertEqual(result.error_code, ErrorCode.INTERRUPTED)

    def test_no_services_is_explicitly_skipped(self) -> None:
        result = self.collect(services=())
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertFalse(result.expected_entities)
        self.assertFalse(result.received_entities)
        self.assertFalse(result.observations)
        self.assertFalse(result.errors)
        envelope, = result.envelopes
        self.assertIsNone(envelope.entity_id)
        self.assertEqual(envelope.parse_status, ParseStatus.PARSED)
        self.assertEqual(json.loads(envelope.payload), {
            "skipped": True, "reason": "no_services_configured",
        })
