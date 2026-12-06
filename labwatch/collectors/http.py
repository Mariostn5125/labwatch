"""HTTP service health samples from bounded, unauthenticated GET requests."""

from dataclasses import dataclass, field
import json

from labwatch.collectors.base import CollectionContext, HTTPRequest, IOFailure
from labwatch.models import (
    CollectionError, CollectionOutcome, CollectionResult, ErrorCode, Observation,
    ParseStatus, RawEnvelope, Scalar,
)


SOURCE_ID = "source/http"
COLLECTOR = "http"
MAX_RESPONSE_BYTES = 16 * 1024
_PROBE_FAILURES = {
    ErrorCode.TIMEOUT, ErrorCode.TLS, ErrorCode.CONNECTION, ErrorCode.CONNECTION_REFUSED,
    ErrorCode.DNS, ErrorCode.RESPONSE_TOO_LARGE,
}


@dataclass(frozen=True)
class ProbeRequest(HTTPRequest):
    """The transport returns the initial response and enforces the byte limit."""

    follow_redirects: bool = field(default=False, init=False)


class HTTPCollector:
    def collect(self, context: CollectionContext) -> CollectionResult:
        started_at = context.clock.now()
        services = context.config.services
        envelopes: list[RawEnvelope] = []
        observations: list[Observation] = []
        errors: list[CollectionError] = []

        if not services:
            envelopes.append(context.envelope(
                source_id=SOURCE_ID, collector=COLLECTOR, entity_id=None, sequence=0,
                payload=json.dumps({"skipped": True, "reason": "no_services_configured"}),
                parse_status=ParseStatus.PARSED,
            ))

        for sequence, service in enumerate(services):
            request = ProbeRequest(
                "GET", service.url, timeout_seconds=context.config.runtime.http_timeout_seconds,
                max_response_bytes=MAX_RESPONSE_BYTES, ca_file=service.ca_file,
            )
            status_code: int | None = None
            response_size_bytes: int | None = None
            error_code: ErrorCode | None = None
            evaluated = True
            probe_started_at = context.clock.now()
            try:
                response = context.http.request(request)
            except IOFailure as failure:
                latency_ms = max(0.0, (context.clock.now() - probe_started_at).total_seconds() * 1000)
                error_code = failure.code
                evaluated = error_code in _PROBE_FAILURES
            else:
                status_code = response.status_code
                response_size_bytes = len(response.body)
                latency_ms = response.elapsed_ms
                if response_size_bytes > request.max_response_bytes:
                    error_code = ErrorCode.RESPONSE_TOO_LARGE
                elif status_code != service.expected_status:
                    error_code = ErrorCode.HTTP_STATUS

            values: dict[str, Scalar] = {
                "expected_status": service.expected_status,
                "status_code": status_code,
                "latency_ms": latency_ms,
                "healthy": error_code is None if evaluated else None,
                "error_code": error_code.value if error_code is not None else None,
            }
            envelope = context.envelope(
                source_id=SOURCE_ID, collector=COLLECTOR, entity_id=service.id, sequence=sequence,
                payload=json.dumps({**values, "response_size_bytes": response_size_bytes}),
                parse_status=ParseStatus.PARSED if evaluated else ParseStatus.ERROR,
                error_code=None if evaluated else error_code,
            )
            envelopes.append(envelope)
            if not evaluated:
                assert error_code is not None
                errors.append(CollectionError(
                    source_id=SOURCE_ID, collector=COLLECTOR, entity_id=service.id,
                    occurred_at=envelope.collected_at, code=error_code, raw_record_id=envelope.record_id,
                ))
                continue
            observations.append(Observation(
                raw_record_id=envelope.record_id, run_id=context.run_id, source_id=SOURCE_ID,
                collector=COLLECTOR, entity_id=service.id, collected_at=envelope.collected_at,
                kind="service_samples", values=tuple(values.items()),
            ))

        if errors:
            outcome = CollectionOutcome.PARTIAL if observations else CollectionOutcome.FAILED
        else:
            outcome = CollectionOutcome.SUCCESS
        return CollectionResult(
            run_id=context.run_id, source_id=SOURCE_ID, collector=COLLECTOR, started_at=started_at,
            completed_at=context.clock.now(), expected_entities=tuple(service.id for service in services),
            received_entities=tuple(row.entity_id for row in observations), outcome=outcome,
            envelopes=tuple(envelopes), observations=tuple(observations), errors=tuple(errors),
            error_code=errors[0].code if errors else None,
        )
