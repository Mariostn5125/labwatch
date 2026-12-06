"""Synthetic report validation, raw replay, alerts, and weekly output."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
import unittest
from unittest.mock import Mock, patch

import duckdb

from labwatch import alerts, notify, pipeline, report
from labwatch.collectors.base import CollectionContext, FixedClock, FixtureRunner, FixtureTransport, HTTPExchange, HTTPResponse
from labwatch.collectors.http import ProbeRequest
from labwatch.collectors.reports import ReportsCollector
from labwatch.config import AlertConfig, AlertKind, BackupReportConfig, Config, ConfigError, load_config
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, ParseStatus
from labwatch.rebuild import rebuild
from labwatch.store import RawStore
from tests.test_pipeline import inventory


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/config.toml"
NOW = datetime(2030, 2, 1, 18, tzinfo=UTC)
FINISHED = NOW - timedelta(days=1)
RESTORE = BackupReportConfig("sample-restore", "http://192.0.2.20:8790/restore-test.json", 48)
OFFSITE = BackupReportConfig("sample-offsite", "https://example.com/offsite.json", ca_file=ROOT / "sample-ca.pem")
FAILED = AlertConfig("failed-restore", AlertKind.RESTORE_TEST_FAILED, RESTORE.id, 600)
STALE = AlertConfig("stale-restore", AlertKind.RESTORE_TEST_STALE, RESTORE.id, 1200)


def timestamp(at: datetime) -> str:
    return at.isoformat().replace("+00:00", "Z")


def guest(name: str = "101", result: str = "ok", error: str | None = None) -> dict[str, Any]:
    return {"guest": name, "archive_id": "sample-archive", "archive_age_hours": 3.5,
            "restore_seconds": None, "result": result, "error": error}


def payload(finished: datetime = FINISHED, **fields: Any) -> dict[str, Any]:
    return {
        "schema": "homelab.backup.report/1", "job": "restore-test", "host": "sample-producer",
        "started_at": timestamp(finished - timedelta(minutes=5)), "finished_at": timestamp(finished),
        "ok": True, "results": [guest()], **fields,
    }


def response(data: dict[str, Any]) -> HTTPResponse:
    return HTTPResponse(200, json.dumps(data).encode(), 1)


class BackupReportsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.database = self.directory / "analytics.duckdb"
        self.sequence = 0
        config = load_config(FIXTURE)
        self.config = replace(
            config, runtime=replace(config.runtime, data_dir=self.directory), services=(),
            zfs=replace(config.zfs, enabled=False), alerts=(FAILED, STALE), backup_reports=(RESTORE,),
        )
        self.enterContext(patch("socket.socket.connect", side_effect=AssertionError("unexpected network I/O")))
        self.enterContext(patch("labwatch.collectors.proxmox._authorization", return_value="sample-authorization"))

    def collect(
        self, *replies: HTTPResponse | ErrorCode, at: datetime = NOW, direct: bool = False,
    ) -> tuple[CollectionResult, ...]:
        self.sequence += 1
        exchanges = [
            HTTPExchange(
                ProbeRequest("GET", item.url, max_response_bytes=64 * 1024, ca_file=item.ca_file),
                response=reply if isinstance(reply, HTTPResponse) else None,
                error=reply if isinstance(reply, ErrorCode) else None,
            )
            for item, reply in zip(self.config.backup_reports, replies, strict=True)
        ]
        transport = FixtureTransport(tuple(exchanges) if direct else (*inventory(), *exchanges))
        context = CollectionContext(f"sample-report-{self.sequence}", self.config, FixedClock(at),
                                    transport, FixtureRunner(()))
        results = (ReportsCollector().collect(context),) if direct else pipeline.collect(context)
        transport.assert_exhausted()
        return results

    def query(self, query: str, *, database: Path | None = None) -> list[tuple]:
        with duckdb.connect(str(database or self.database), read_only=True, config={
            "TimeZone": "UTC", "autoinstall_known_extensions": "false",
        }) as db:
            return db.execute(query).fetchall()

    def load_config(self, extra: str) -> Config:
        path = self.directory / "sample-config.toml"
        path.write_text(FIXTURE.read_text(encoding="utf-8") + extra, encoding="utf-8")
        return load_config(path)

    def test_config_uses_service_url_validation_and_checks_alert_references(self) -> None:
        valid = f'''
[[backup_reports]]
id = "{RESTORE.id}"
url = "{RESTORE.url}"

[[backup_reports]]
id = "{OFFSITE.id}"
url = "{OFFSITE.url}"
ca_file = "sample-ca.pem"
max_age_hours = 24
'''
        for rule in (FAILED, STALE,
                     AlertConfig("source-stale", AlertKind.DATA_STALE, "source/reports", 60, max_age_seconds=60),
                     AlertConfig("report-data-stale", AlertKind.DATA_STALE, RESTORE.id, 60, max_age_seconds=60),
                     AlertConfig("source-failure", AlertKind.COLLECTION_FAILED, "source/reports", 60,
                                 consecutive_failures=1)):
            parameter = {
                AlertKind.DATA_STALE: "max_age_seconds = 60",
                AlertKind.COLLECTION_FAILED: "consecutive_failures = 1",
            }.get(rule.kind, "")
            valid += f'''
[[alerts]]
id = "{rule.id}"
kind = "{rule.kind}"
entity = "{rule.entity}"
cooldown_seconds = {rule.cooldown_seconds}
{parameter}
'''
        config = self.load_config(valid)
        self.assertEqual(config.backup_reports, (
            replace(RESTORE, max_age_hours=192),
            replace(OFFSITE, max_age_hours=24, ca_file=self.directory / "sample-ca.pem"),
        ))
        for invalid in (
            valid.replace(RESTORE.url, "ftp://example.com/report"),
            valid.replace(RESTORE.url, "http://example.com/report#fragment"),
            valid.replace(OFFSITE.url, "http://example.com/offsite.json"),
            valid.replace(f'id = "{OFFSITE.id}"', f'id = "{RESTORE.id}"'),
            valid.replace("max_age_hours = 24", "max_age_hours = true"),
            valid.replace("max_age_hours = 24", "max_age_hours = 0"),
            valid.replace(f'entity = "{RESTORE.id}"', 'entity = "sample-unconfigured"'),
            valid[valid.index("[[alerts]]"):],
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ConfigError):
                self.load_config(invalid)

    def test_valid_report_persists_and_rebuilds_without_expectations_for_offsite(self) -> None:
        incoming = response(payload())
        _, collected = self.collect(incoming)
        self.assertEqual(collected.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(collected.expected_entities, (RESTORE.id,))
        self.assertEqual(collected.received_entities, (RESTORE.id,))
        envelope, = collected.envelopes
        self.assertEqual((envelope.source_id, envelope.collector, envelope.parse_status),
                         ("source/reports", "reports", ParseStatus.PARSED))
        self.assertEqual(envelope.payload, incoming.body.decode())
        self.assertEqual(RawStore(self.directory).read_manifest(collected.run_id)["expected_collectors"],
                         ["proxmox", "reports"])
        self.assertEqual(self.query("""
            SELECT entity_id FROM monitoring_expectations WHERE source_id = 'source/reports' ORDER BY entity_id
        """), [(RESTORE.id,), ("source/reports",)])
        evaluation = alerts.run(self.config, clock=FixedClock(NOW))
        self.assertEqual((evaluation.incidents, evaluation.diagnostics), ((), ()))
        query = """
            SELECT report_id, job, host, started_at, finished_at, ok, ok_count, failed_count, stale_count, collected_at
            FROM backup_report_runs
        """
        expected = [(RESTORE.id, "restore-test", "sample-producer", FINISHED - timedelta(minutes=5),
                     FINISHED, True, 1, 0, 0, NOW)]
        self.assertEqual(self.query(query), expected)
        self.assertEqual(rebuild(self.directory), self.database)
        self.assertEqual(self.query(query), expected)
        self.assertEqual(self.query("""
            SELECT record_id, guest, archive_id, archive_age_hours, restore_seconds, result, error
            FROM backup_report_results
        """), [(envelope.record_id, "101", "sample-archive", 3.5, None, "ok", None)])

    def test_no_configured_reports_disables_collection_and_rendering(self) -> None:
        self.config = replace(self.config, backup_reports=(), alerts=())
        self.assertEqual([result.collector for result in self.collect()], ["proxmox"])
        self.assertFalse(any("report" in item.entity_id for item in
                             alerts.run(self.config, clock=FixedClock(NOW)).quality_results))
        markdown = report.run(self.config, clock=FixedClock(NOW))
        self.assertNotIn("Restore tests", markdown)
        self.assertNotIn("source/reports", markdown)

    def test_latest_failure_and_age_group_with_safe_ntfy_message_and_cooldown(self) -> None:
        old = NOW - timedelta(days=3)
        data = payload(old, results=[
            guest("sample-a\x00", "failed", "checksum \x1b mismatch\u202e"),
            guest("sample-b", "stale", "archive too old"),
            *(guest(f"sample-extra-{index}", "failed", "é" * 200) for index in range(12)),
        ])
        self.collect(response(data))
        # A report that completed earlier cannot override a newer execution.
        self.collect(response(payload(old - timedelta(minutes=1))), at=NOW + timedelta(seconds=1))
        at = NOW + timedelta(seconds=2)
        incident, = alerts.run(self.config, clock=FixedClock(at)).incidents
        self.assertEqual(incident.key, f"restore_test/{RESTORE.id}")
        self.assertEqual(incident.rule_ids, (FAILED.id, STALE.id))
        self.assertEqual(incident.cooldown_seconds, 1200)
        transport = Mock()
        transport.request.return_value = HTTPResponse(202, b"", 1)
        self.assertEqual(notify.run(self.config, http=transport, clock=FixedClock(at)).sent, 1)
        request = transport.request.call_args.args[0]
        self.assertLessEqual(len(request.body), 4096)
        body = request.body.decode()
        self.assertIn("sample-a (failed): checksum  mismatch", body)
        self.assertIn("sample-b (stale): archive too old", body)
        self.assertIn("restore_test_stale", body)
        self.assertIn("…", body)
        for char in "\x00\x1b\u202e":
            self.assertNotIn(char, body)
        self.assertEqual(self.query(
            "SELECT incident_key, sent_at FROM alert_outbox", database=self.directory / "state.duckdb",
        ), [(incident.key, at)])
        later = at + timedelta(seconds=1199)
        self.assertEqual(notify.run(self.config, http=transport, clock=FixedClock(later)).suppressed, 1)
        transport.request.assert_called_once()

    def test_false_ok_with_no_failed_guests_alerts_and_newer_success_clears(self) -> None:
        self.collect(response(payload(ok=False, results=[])))
        incident, = alerts.run(self.config, clock=FixedClock(NOW)).incidents
        self.assertEqual(incident.rule_ids, (FAILED.id,))
        later = NOW + timedelta(seconds=1)
        self.collect(response(payload(FINISHED + timedelta(minutes=1))), at=later)
        self.assertFalse(alerts.run(self.config, clock=FixedClock(later)).incidents)

    def test_age_uses_finished_at_and_valid_report_at_boundary_is_fresh(self) -> None:
        self.collect(response(payload(NOW - timedelta(hours=RESTORE.max_age_hours))))
        self.assertFalse(alerts.run(self.config, clock=FixedClock(NOW)).incidents)
        at = NOW + timedelta(microseconds=1)
        incident, = alerts.run(self.config, clock=FixedClock(at)).incidents
        self.assertEqual(incident.rule_ids, (STALE.id,))
        self.assertEqual(dict(incident.reasons[0].observed)["last_finished_at"],
                         (NOW - timedelta(hours=RESTORE.max_age_hours)).isoformat())

    def test_unavailable_reports_become_stale_after_persisted_startup_grace(self) -> None:
        _, first = self.collect(HTTPResponse(404, b"synthetic missing report", 1))
        self.assertEqual((first.outcome, first.envelopes[0].parse_status, first.error_code),
                         (CollectionOutcome.FAILED, ParseStatus.ERROR, ErrorCode.HTTP_STATUS))
        self.assertEqual(first.received_entities, ())
        self.assertFalse(alerts.run(self.config, clock=FixedClock(NOW)).incidents)
        self.database.unlink()
        boundary = NOW + timedelta(hours=RESTORE.max_age_hours)
        self.assertFalse(alerts.run(self.config, clock=FixedClock(boundary)).incidents)
        at = boundary + timedelta(seconds=1)
        self.collect(response(payload(schema="homelab.backup.report/2")), at=at)
        evaluation = alerts.run(self.config, clock=FixedClock(at))
        incident, = evaluation.incidents
        self.assertEqual(incident.rule_ids, (STALE.id,))
        self.assertEqual(incident.reasons[0].evidence_times, (NOW,))
        self.assertIsNone(dict(incident.reasons[0].observed)["last_finished_at"])
        self.assertEqual(evaluation.diagnostics[0].code, "no_valid_report")
        self.assertEqual(self.query("SELECT * FROM backup_report_runs"), [])
        self.assertEqual(self.query("SELECT * FROM backup_report_results"), [])

    def test_never_collected_report_gets_startup_grace(self) -> None:
        self.assertFalse(alerts.run(self.config, clock=FixedClock(NOW)).incidents)
        at = NOW + timedelta(hours=RESTORE.max_age_hours, seconds=1)
        incident, = alerts.run(self.config, clock=FixedClock(at)).incidents
        self.assertEqual(incident.rule_ids, (STALE.id,))
        self.assertEqual(incident.reasons[0].evidence_times, (NOW,))

    def test_two_configured_reports_preserve_valid_sibling_and_monitor_collection(self) -> None:
        self.config = replace(self.config, backup_reports=(RESTORE, OFFSITE), alerts=(
            AlertConfig("failed-report-fetch", AlertKind.COLLECTION_FAILED, "source/reports", 60,
                        consecutive_failures=1),
        ))
        _, partial = self.collect(response(payload()), ErrorCode.TIMEOUT)
        self.assertEqual((partial.expected_entities, partial.received_entities, partial.outcome),
                         ((RESTORE.id, OFFSITE.id), (RESTORE.id,), CollectionOutcome.PARTIAL))
        self.assertEqual(partial.errors[0].code, ErrorCode.TIMEOUT)
        incident, = alerts.run(self.config, clock=FixedClock(NOW)).incidents
        self.assertEqual(incident.key, "monitoring/source/reports")
        at = NOW + timedelta(minutes=1)
        self.collect(response(payload()), response(payload(job="offsite", results=[guest("sample-repo")])), at=at)
        self.assertFalse(alerts.run(self.config, clock=FixedClock(at)).incidents)
        self.assertEqual(self.query("SELECT DISTINCT report_id, job FROM backup_report_runs ORDER BY report_id"),
                         [(OFFSITE.id, "offsite"), (RESTORE.id, "restore-test")])

    def test_weekly_report_uses_last_finished_run_in_window_per_configured_endpoint(self) -> None:
        self.config = replace(self.config, backup_reports=(RESTORE, OFFSITE))
        self.collect(response(payload(results=[guest("sample-weekly", "failed", "bad\x00 checksum")])),
                     response(payload(NOW - timedelta(days=9), job="offsite")))
        at = NOW + timedelta(minutes=1)
        self.collect(response(payload(NOW, results=[guest("sample-current-day")])),
                     ErrorCode.CONNECTION_REFUSED, at=at)
        markdown = report.run(self.config, clock=FixedClock(at))
        section = markdown.split("## Restore tests\n", 1)[1].split("## Guest and service availability", 1)[0]
        self.assertIn(f"### {RESTORE.id}", section)
        self.assertIn(f"| {timestamp(FINISHED)} | true | restore-test | sample-producer |", section)
        self.assertIn("| sample-weekly | failed | sample-archive | 3.50 | Unknown | bad checksum |", section)
        self.assertNotIn("sample-current-day", section)
        self.assertIn(f"### {OFFSITE.id}\n\nno valid report in window", section)

    def test_invalid_payloads_are_typed_and_never_partially_accepted(self) -> None:
        missing_finished = payload()
        del missing_finished["finished_at"]
        missing_result_field = guest()
        del missing_result_field["archive_id"]
        malformed = (
            missing_finished, payload(finished_at=None), payload(schema="homelab.backup.report/2"),
            payload(started_at="2030-01-31T12:00:00+02:00"), payload(finished_at="2030-01-31"),
            payload(finished_at="2030-01-31T18:00:00+00:00"), payload(finished_at="2030-02-31T18:00:00Z"),
            payload(finished_at="2030-01-30T18:00:00Z"), payload(ok=1), payload(host=12),
            payload(job="other"), payload(results={}), payload(results=[guest(), guest(result="maybe")]),
            payload(results=[missing_result_field]), payload(results=[{**guest(), "guest": 101}]),
            payload(results=[{**guest(), "archive_id": False}]), payload(results=[{**guest(), "error": 1}]),
            payload(results=[{**guest(), "archive_age_hours": True}]),
            payload(results=[{**guest(), "restore_seconds": float("inf")}]),
            payload(results=[guest(error="é" * 201)]), payload(results=[guest(error="first\nsecond")]),
            payload(results=[guest(error="first\u2028second")]),
        )
        bad_json = (b"{", b'{"ok":false,' + response(payload()).body[1:], b'{"host":"\xff"}')
        for incoming in (*map(response, malformed), *(HTTPResponse(200, body, 1) for body in bad_json)):
            with self.subTest(body=incoming.body):
                collected, = self.collect(incoming, direct=True)
                self.assertEqual(
                    (collected.outcome, collected.envelopes[0].parse_status, collected.error_code),
                    (CollectionOutcome.FAILED, ParseStatus.INVALID, ErrorCode.INVALID_RESPONSE),
                )
                self.assertEqual(collected.received_entities, ())

    def test_body_limit_and_transport_errors_retained(self) -> None:
        data = response(payload()).body
        max_bytes = 64 * 1024
        self.assertEqual(self.collect(HTTPResponse(200, data.ljust(max_bytes), 1), direct=True)[0].outcome,
                         CollectionOutcome.SUCCESS)
        for reply, code in (
            (HTTPResponse(200, data.ljust(max_bytes + 1), 1), ErrorCode.RESPONSE_TOO_LARGE),
            (ErrorCode.CONNECTION_REFUSED, ErrorCode.CONNECTION_REFUSED),
            (ErrorCode.TIMEOUT, ErrorCode.TIMEOUT),
        ):
            with self.subTest(code=code):
                collected, = self.collect(reply, direct=True)
                self.assertEqual(collected.errors[0].code, code)
                self.assertEqual(collected.envelopes[0].parse_status, ParseStatus.ERROR)
