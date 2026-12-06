"""Hand-written synthetic Proxmox responses; all I/O stays injected and offline."""

from dataclasses import asdict, replace
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from labwatch.config import SecretFile, load_config
from labwatch.collectors.base import (
    CollectionContext, Collector, FixedClock, FixtureRunner, FixtureTransport,
    HTTPExchange, HTTPRequest, HTTPResponse,
)
from labwatch.collectors.proxmox import (
    ParseError, ProxmoxCollector, parse_guests, parse_node_status, parse_storage,
)
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, Observation, ParseStatus, RawEnvelope


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "proxmox"
TOKEN = "PVEAPIToken=sample-reader@sample-realm!sample-token=synthetic-credential"  # privacy-gate: allow
ENDPOINT_FILES = (("status", "node_status.json"), ("qemu", "qemu.json"),
                  ("lxc", "lxc.json"), ("storage", "storage.json"))


class ProxmoxTest(unittest.TestCase):
    def setUp(self) -> None:
        for target in ("socket.socket", "subprocess.run", "subprocess.Popen"):
            guard = patch(target, side_effect=AssertionError("live I/O is forbidden"))
            guard.start()
            self.addCleanup(guard.stop)
        directory = TemporaryDirectory(dir=ROOT)
        self.addCleanup(directory.cleanup)
        self.secret_path = Path(directory.name) / "sample-token.txt"
        self.secret_path.write_text(TOKEN + "\n", encoding="utf-8")  # privacy-gate: allow
        config = load_config(ROOT / "tests" / "fixtures" / "config.toml")
        self.config = replace(config, proxmox=replace(config.proxmox, token_file=SecretFile(self.secret_path)))
        self.clock = FixedClock(datetime(2030, 1, 8, 12, tzinfo=timezone.utc))
        self.collector = ProxmoxCollector()

    def response(self, filename: str) -> HTTPResponse:
        return HTTPResponse(200, (FIXTURES / filename).read_bytes(), elapsed_ms=2)

    def exchanges(self, nodes: tuple[str, ...] = ("sample-node",)) -> tuple[HTTPExchange, ...]:
        return tuple(HTTPExchange(
            request=HTTPRequest("GET", f"https://example.com:8006/api2/json/nodes/{node}/{endpoint}",
                                headers=(("Accept", "application/json"),)),
            response=self.response(filename), sensitive_headers=("Authorization",),
        ) for node in nodes for endpoint, filename in ENDPOINT_FILES)

    def context(self, transport: FixtureTransport, *, nodes: tuple[str, ...] = ("sample-node",)) -> CollectionContext:
        config = replace(self.config, proxmox=replace(self.config.proxmox, nodes=nodes))
        return CollectionContext("sample-run", config, self.clock, transport, FixtureRunner(()))

    def collect(self, exchanges: tuple[HTTPExchange, ...], *, nodes: tuple[str, ...] = ("sample-node",)) -> CollectionResult:
        transport = FixtureTransport(exchanges)
        result = self.collector.collect(self.context(transport, nodes=nodes))
        transport.assert_exhausted()
        return result

    def envelope(self) -> RawEnvelope:
        return self.context(FixtureTransport(())).envelope(
            source_id="source/proxmox", collector="proxmox", entity_id="sample-node",
            sequence=0, payload="{}",
        )

    def parse(self, endpoint: str, payload: str | bytes) -> tuple[Observation, ...]:
        envelope = self.envelope()
        if endpoint == "status":
            return parse_node_status(payload, node="sample-node", envelope=envelope)
        if endpoint == "storage":
            return parse_storage(payload, node="sample-node", envelope=envelope)
        if endpoint == "qemu":
            return parse_guests(payload, node="sample-node", guest_kind="qemu", envelope=envelope)
        return parse_guests(payload, node="sample-node", guest_kind="lxc", envelope=envelope)

    def test_complete_run_has_four_requests_and_expected_typed_records(self) -> None:
        result = self.collect(self.exchanges())
        self.assertIsInstance(self.collector, Collector)
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(result.source_id, "source/proxmox")
        self.assertEqual(len(result.envelopes), 4)
        self.assertEqual(result.errors, ())
        self.assertEqual(result.started_at, self.clock.now())
        self.assertEqual(result.completed_at, self.clock.now())
        records = {record.entity_id: record for record in result.observations}
        self.assertEqual(len(records), 7)
        self.assertTrue(all(isinstance(record, Observation) for record in records.values()))
        node = records["sample-node"]
        self.assertEqual(node.kind, "node_status")
        self.assertEqual(dict(node.values), {
            "node_id": "sample-node", "cpu_percent": 25.0, "memory_used_bytes": 4294967296,
            "memory_total_bytes": 17179869184, "uptime_seconds": 86400,
        })
        vm = dict(records["sample-node/qemu/101"].values)
        self.assertEqual(vm["guest_kind"], "qemu")
        self.assertEqual(vm["guest_id"], 101)
        self.assertEqual(vm["state"], "running")
        self.assertEqual(vm["cpu_percent"], 50.0)
        self.assertEqual(vm["memory_total_bytes"], 4294967296)
        stopped = dict(records["sample-node/qemu/102"].values)
        self.assertEqual(stopped["state"], "stopped")
        self.assertIsNone(stopped["cpu_percent"])
        self.assertIsNone(stopped["memory_used_bytes"])
        self.assertEqual(dict(records["sample-node/lxc/201"].values)["cpu_percent"], 12.5)
        self.assertEqual(dict(records["sample-node/lxc/202"].values)["state"], "stopped")
        pool = dict(records["sample-node/storage/sample-pool"].values)
        self.assertEqual((pool["used_bytes"], pool["total_bytes"], pool["available_bytes"]), (870, 1000, 130))
        self.assertEqual(pool["usage_percent"], 87.0)
        self.assertTrue(pool["active"])
        disabled = dict(records["sample-node/storage/sample-reserve"].values)
        self.assertEqual(disabled["health"], "disabled")
        self.assertIsNone(disabled["usage_percent"])
        self.assertIn("sample-node/qemu", result.expected_entities)
        self.assertNotIn("sample-backup", result.expected_entities)
        self.assertTrue(set(result.expected_entities) <= set(result.received_entities))
        raw_ids = {envelope.record_id for envelope in result.envelopes}
        self.assertEqual(len(raw_ids), 4)
        for record in records.values():
            self.assertIn(record.raw_record_id, raw_ids)
            self.assertEqual(record.collected_at, self.clock.now())
            self.assertIsNone(record.observed_at)
        self.assertTrue(all(envelope.parse_status == ParseStatus.PARSED for envelope in result.envelopes))
        self.assertEqual(result, self.collect(self.exchanges()))

    def test_proxmox_passes_its_ca_file_to_each_request(self) -> None:
        ca_file = FIXTURES / "proxmox-ca.pem"
        self.config = replace(self.config, proxmox=replace(self.config.proxmox, ca_file=ca_file))
        exchanges = tuple(replace(exchange, request=replace(exchange.request, ca_file=ca_file))
                          for exchange in self.exchanges())
        self.assertEqual(self.collect(exchanges).outcome, CollectionOutcome.SUCCESS)

    def test_token_is_read_lazily_once_per_run_and_header_has_full_value(self) -> None:
        transport = FixtureTransport(self.exchanges())
        requests: list[HTTPRequest] = []
        original_request = transport.request

        def capture(request: HTTPRequest) -> HTTPResponse:
            requests.append(request)
            return original_request(request)

        original_read = SecretFile.read
        with patch.object(SecretFile, "read", autospec=True, side_effect=original_read) as read:
            collector = ProxmoxCollector()
            context = self.context(transport)
            read.assert_not_called()
            with patch.object(transport, "request", side_effect=capture):
                result = collector.collect(context)
            read.assert_called_once()
        transport.assert_exhausted()
        self.assertEqual(len(requests), 4)
        for request in requests:
            self.assertEqual(dict(request.headers)["authorization"], TOKEN)  # privacy-gate: allow
            self.assertEqual(request.method, "GET")
            self.assertEqual(request.timeout_seconds, self.config.runtime.http_timeout_seconds)
            self.assertNotIn(TOKEN, repr(request))  # privacy-gate: allow
        self.assertNotIn(TOKEN, repr((collector, result)))  # privacy-gate: allow
        # A second call reads the current file rather than retaining the previous value.
        replacement = TOKEN.replace("synthetic-credential", "synthetic-replacement")  # privacy-gate: allow
        self.secret_path.write_text(replacement, encoding="utf-8")  # privacy-gate: allow
        transport = FixtureTransport(self.exchanges())
        original_request = transport.request
        requests.clear()
        with patch.object(transport, "request", side_effect=capture):
            self.collector.collect(self.context(transport))
        self.assertEqual(dict(requests[0].headers)["authorization"], replacement)  # privacy-gate: allow

    def test_auth_failures_and_other_http_errors_keep_other_endpoints(self) -> None:
        for status, expected_code in ((401, ErrorCode.AUTHENTICATION), (403, ErrorCode.AUTHENTICATION),
                                      (500, ErrorCode.HTTP_STATUS), (302, ErrorCode.HTTP_STATUS)):
            with self.subTest(status=status):
                exchanges = list(self.exchanges())
                exchanges[0] = replace(exchanges[0], response=replace(self.response("auth_error.json"), status_code=status))
                result = self.collect(tuple(exchanges))
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertEqual(result.errors[0].code, expected_code)
                self.assertEqual(result.envelopes[0].parse_status, ParseStatus.ERROR)
                self.assertEqual(len(result.observations), 6)
                self.assertNotIn("sample-node", result.received_entities)
        denied = tuple(replace(exchange, response=replace(self.response("auth_error.json"), status_code=403))
                       for exchange in self.exchanges())
        result = self.collect(denied)
        self.assertEqual(result.outcome, CollectionOutcome.FAILED)
        self.assertEqual(result.observations, ())
        self.assertEqual(len(result.errors), 4)

    def test_bad_payloads_produce_invalid_response_and_retain_evidence(self) -> None:
        payloads = [(FIXTURES / name).read_bytes() for name in (
            "malformed.json", "missing_fields.json", "out_of_range.json",
        )] + [b'{"data":"bad"}', b'{"data":null}', b'[]', b'{}', b'\xff',
             b'{"data":{"cpu":NaN}}', b'{"data":{},"data":{}}']
        for payload in payloads:
            with self.subTest(payload=payload):
                exchanges = list(self.exchanges())
                exchanges[0] = replace(exchanges[0], response=HTTPResponse(200, payload, 0))
                result = self.collect(tuple(exchanges))
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertEqual(result.errors[0].code, ErrorCode.INVALID_RESPONSE)
                self.assertEqual(result.envelopes[0].parse_status, ParseStatus.INVALID)
                self.assertEqual(result.envelopes[0].payload, payload.decode("utf-8", errors="replace"))
                self.assertEqual(len(result.observations), 6)

    def test_each_endpoint_failure_and_failing_node_are_isolated(self) -> None:
        for index in range(4):
            with self.subTest(endpoint=index):
                exchanges = list(self.exchanges())
                exchanges[index] = replace(exchanges[index], response=None, error=ErrorCode.TIMEOUT)
                result = self.collect(tuple(exchanges))
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertEqual(len(result.errors), 1)
                self.assertEqual(result.errors[0].code, ErrorCode.TIMEOUT)
                self.assertTrue(result.errors[0].retryable)
                self.assertIsNone(result.envelopes[index].payload)
        nodes = ("sample-node", "sample-away")
        exchanges = self.exchanges(nodes)
        healthy = self.collect(exchanges, nodes=nodes)
        self.assertEqual(healthy.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(len(healthy.observations), 14)
        self.assertIn("sample-away/qemu/101", healthy.received_entities)
        self.assertIn("sample-away/storage/sample-pool", healthy.received_entities)
        failures = tuple(replace(exchange, response=None, error=ErrorCode.CONNECTION) for exchange in exchanges[4:])
        result = self.collect(exchanges[:4] + failures, nodes=nodes)
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(len(result.envelopes), 8)
        self.assertEqual(len(result.observations), 7)
        self.assertEqual(len(result.errors), 4)
        self.assertTrue(all(dict(record.values)["node_id"] == "sample-node" for record in result.observations))
        result = self.collect(tuple(replace(exchange, response=None, error=ErrorCode.CONNECTION)
                                    for exchange in exchanges), nodes=nodes)
        self.assertEqual(result.outcome, CollectionOutcome.FAILED)
        self.assertEqual(result.observations, ())

    def test_invalid_inventory_row_does_not_claim_complete_endpoint_coverage(self) -> None:
        document = json.loads((FIXTURES / "qemu.json").read_text(encoding="utf-8"))
        document["data"].append({"vmid": 103, "status": "running"})
        exchanges = list(self.exchanges())
        exchanges[1] = replace(exchanges[1], response=HTTPResponse(200, json.dumps(document).encode(), 0))
        result = self.collect(tuple(exchanges))
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(len(result.errors), 1)
        self.assertEqual(result.errors[0].code, ErrorCode.INVALID_RESPONSE)
        self.assertNotIn("sample-node/qemu", result.received_entities)
        self.assertFalse(any(record.entity_id.startswith("sample-node/qemu/") for record in result.observations))
        self.assertIn("sample-node/lxc/201", result.received_entities)

    def test_pure_parsers_reject_missing_fields_wrong_types_and_ranges(self) -> None:
        cases = (
            ("status", ("cpu",), 1.1), ("status", ("cpu",), -0.1),
            ("status", ("cpu",), True), ("status", ("cpu",), float("inf")),
            ("status", ("memory", "total"), 0), ("status", ("memory", "used"), 17179869185),
            ("status", ("uptime",), -1), ("status", ("memory", "used"), "4"),
            ("qemu", (0, "vmid"), True), ("qemu", (0, "status"), "unknown"),
            ("qemu", (0, "cpu"), 2), ("qemu", (0, "mem"), 4294967297),
            ("qemu", (0, "maxmem"), 0), ("qemu", (0, "uptime"), -1),
            ("lxc", (0, "cpu"), -1), ("lxc", (0, "mem"), 1073741825),
            ("storage", (0, "total"), 0), ("storage", (0, "used"), 1001),
            ("storage", (0, "used_fraction"), 1.1), ("storage", (0, "avail"), -1),
            ("storage", (0, "active"), 2), ("storage", (0, "storage"), "bad/id"),
        )
        files = dict(ENDPOINT_FILES)
        for endpoint, keys, value in cases:
            with self.subTest(endpoint=endpoint, keys=keys, value=value):
                document = json.loads((FIXTURES / files[endpoint]).read_text(encoding="utf-8"))
                row = document["data"]
                for key in keys[:-1]:
                    row = row[key]
                row[keys[-1]] = value
                payload = json.dumps(document)
                with self.assertRaises(ParseError):
                    self.parse(endpoint, payload)
                exchanges = list(self.exchanges())
                index = [item[0] for item in ENDPOINT_FILES].index(endpoint)
                exchanges[index] = replace(exchanges[index], response=HTTPResponse(200, payload.encode(), 0))
                result = self.collect(tuple(exchanges))
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertEqual(result.errors[0].code, ErrorCode.INVALID_RESPONSE)
        required = {"status": ("cpu", "memory", "uptime"), "qemu": ("vmid", "status", "cpu", "mem", "maxmem"),
                    "lxc": ("vmid", "status", "cpu", "mem", "maxmem"), "storage": ("storage", "active", "enabled", "total", "used")}
        for endpoint, keys in required.items():
            for key in keys:
                with self.subTest(endpoint=endpoint, missing=key):
                    document = json.loads((FIXTURES / files[endpoint]).read_text(encoding="utf-8"))
                    row = document["data"] if endpoint == "status" else document["data"][0]
                    del row[key]
                    with self.assertRaises(ParseError):
                        self.parse(endpoint, json.dumps(document))

    def test_empty_inventories_missing_configured_entities_and_duplicates(self) -> None:
        for endpoint in ("qemu", "lxc", "storage"):
            self.assertEqual(self.parse(endpoint, b'{"data":[]}'), ())
            filename = dict(ENDPOINT_FILES)[endpoint]
            document = json.loads((FIXTURES / filename).read_text(encoding="utf-8"))
            document["data"].append(document["data"][0])
            with self.assertRaises(ParseError):
                self.parse(endpoint, json.dumps(document))
        exchanges = list(self.exchanges())
        for index in (1, 2, 3):
            exchanges[index] = replace(exchanges[index], response=HTTPResponse(200, b'{"data":[]}', 0))
        result = self.collect(tuple(exchanges))
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual({error.entity_id for error in result.errors},
                         {"sample-node/qemu/101", "sample-node/storage/sample-pool"})
        self.assertTrue(all(error.code == ErrorCode.INCOMPLETE for error in result.errors))
        self.assertEqual(len(result.observations), 1)
        transport = FixtureTransport(tuple(exchanges))
        context = self.context(transport)
        context = replace(context, config=replace(context.config, proxmox=replace(
            context.config.proxmox, expected_running_guests=(), storage_pools=(),
        )))
        self.assertEqual(self.collector.collect(context).outcome, CollectionOutcome.SUCCESS)
        transport.assert_exhausted()

    def test_token_never_leaks_from_echoed_bodies_errors_or_repr(self) -> None:
        opaque = TOKEN.rsplit("=", 1)[1]  # privacy-gate: allow
        for status in (200, 401, 403, 500):
            with self.subTest(status=status):
                document = json.loads((FIXTURES / "qemu.json").read_text(encoding="utf-8"))
                document["data"][0]["name"] = opaque  # privacy-gate: allow
                document["authorization"] = TOKEN  # privacy-gate: allow
                document["echo"] = opaque  # privacy-gate: allow
                exchanges = list(self.exchanges())
                exchanges[1] = replace(exchanges[1], response=HTTPResponse(status, json.dumps(document).encode(), 0))
                result = self.collect(tuple(exchanges))
                serialized = json.dumps(asdict(result), default=str)
                for representation in (serialized, repr(result), repr(result.errors), repr(result.envelopes), repr(self.collector)):
                    self.assertNotIn(TOKEN, representation)  # privacy-gate: allow
                    self.assertNotIn(opaque, representation)  # privacy-gate: allow
                if status == 200:
                    vm = next(record for record in result.observations if record.entity_id == "sample-node/qemu/101")
                    self.assertEqual(dict(vm.values)["name"], "[redacted]")
        exchanges = list(self.exchanges())
        bad_body = ('{"token": "' + opaque + '", malformed').encode()  # privacy-gate: allow
        exchanges[0] = replace(exchanges[0], response=HTTPResponse(200, bad_body, 0))
        result = self.collect(tuple(exchanges))
        self.assertNotIn(opaque, repr(result))  # privacy-gate: allow
        self.assertEqual(result.errors[0].code, ErrorCode.INVALID_RESPONSE)

    def test_missing_unreadable_or_wrong_token_file_fails_without_requests(self) -> None:
        self.secret_path.unlink()
        transport = FixtureTransport(())
        result = self.collector.collect(self.context(transport))
        self.assertEqual(result.outcome, CollectionOutcome.FAILED)
        self.assertEqual(result.errors[0].code, ErrorCode.AUTHENTICATION)
        with patch.object(Path, "read_text", side_effect=PermissionError("synthetic file cannot be read")):
            result = self.collector.collect(self.context(FixtureTransport(())))
        self.assertEqual(result.error_code, ErrorCode.AUTHENTICATION)
        for value in ("", "synthetic wrong format", "PVEAPIToken=sample!id=synthetic", TOKEN + "\ninjected"):  # privacy-gate: allow
            with self.subTest(value=value):  # privacy-gate: allow
                self.secret_path.write_text(value, encoding="utf-8")  # privacy-gate: allow
                result = self.collector.collect(self.context(FixtureTransport(())))
                self.assertEqual(result.outcome, CollectionOutcome.FAILED)
                self.assertEqual(result.errors[0].code, ErrorCode.AUTHENTICATION)
                self.assertNotIn("synthetic wrong format", repr(result))

    def test_unexpected_io_is_not_swallowed_and_api_root_is_supported(self) -> None:
        with self.assertRaises(AssertionError):
            self.collector.collect(self.context(FixtureTransport(())))
        transport = FixtureTransport(self.exchanges())
        context = self.context(transport)
        context = replace(context, config=replace(context.config, proxmox=replace(
            context.config.proxmox, base_url="https://example.com:8006/api2/json/",
        )))
        self.assertEqual(self.collector.collect(context).outcome, CollectionOutcome.SUCCESS)
        transport.assert_exhausted()
