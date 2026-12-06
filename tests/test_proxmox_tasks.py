"""Offline task-history and job-inventory tests using hand-written synthetic data."""

from dataclasses import asdict, replace
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from labwatch.config import SecretFile, load_config
from labwatch.collectors.base import (
    CollectionContext, FixedClock, FixtureRunner, FixtureTransport,
    HTTPExchange, HTTPRequest, HTTPResponse,
)
from labwatch.collectors.proxmox import (
    ParseError, ProxmoxCollector, TaskCursor, TaskHistory, TaskJobBinding,
    parse_backup_jobs, parse_tasks,
)
from labwatch.models import CollectionOutcome, CollectionResult, ErrorCode, Observation


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "proxmox"
TOKEN = "PVEAPIToken=sample-reader@sample-realm!sample-token=synthetic-history-value"  # privacy-gate: allow


def instant(seconds: int) -> datetime:
    return datetime.fromtimestamp(seconds, timezone.utc)


class ProxmoxTasksTest(unittest.TestCase):
    def setUp(self) -> None:
        for target in ("socket.socket", "subprocess.run", "subprocess.Popen"):
            guard = patch(target, side_effect=AssertionError("live I/O is forbidden"))
            guard.start()
            self.addCleanup(guard.stop)
        directory = TemporaryDirectory(dir=ROOT)
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "sample-token.txt"
        path.write_text(TOKEN, encoding="utf-8")  # privacy-gate: allow
        config = load_config(ROOT / "tests" / "fixtures" / "config.toml")
        self.config = replace(config, proxmox=replace(config.proxmox, token_file=SecretFile(path)))
        self.history = TaskHistory(start=instant(1000), page_size=2)

    def response(self, filename: str) -> HTTPResponse:
        return HTTPResponse(200, (FIXTURES / filename).read_bytes(), 1)

    def exchange(self, path: str, response: HTTPResponse | str | ErrorCode) -> HTTPExchange:
        request = HTTPRequest("GET", "https://example.com:8006/api2/json/" + path,
                              headers=(("Accept", "application/json"),))
        if isinstance(response, ErrorCode):
            return HTTPExchange(request, error=response, sensitive_headers=("Authorization",))
        return HTTPExchange(request, self.response(response) if isinstance(response, str) else response,
                            sensitive_headers=("Authorization",))

    def inventory(self, nodes: tuple[str, ...] = ("sample-node",)) -> tuple[HTTPExchange, ...]:
        return tuple(self.exchange(f"nodes/{node}/{endpoint}", filename) for node in nodes for endpoint, filename in (
            ("status", "node_status.json"), ("qemu", "qemu.json"), ("lxc", "lxc.json"), ("storage", "storage.json"),
        ))

    def task_exchanges(
        self, pages: tuple[str | HTTPResponse | ErrorCode, ...], *, since: int = 1000,
        boundary: str | HTTPResponse | ErrorCode | None = "tasks_boundary.json", node: str = "sample-node",
    ) -> tuple[HTTPExchange, ...]:
        result = [self.exchange(
            f"nodes/{node}/tasks?start={page * 2}&limit=2&since={since}&until=10000&source=all", response,
        ) for page, response in enumerate(pages)]
        if boundary is not None:
            result.append(self.exchange(f"nodes/{node}/tasks?start=0&limit=1&until={since}&source=archive", boundary))
        return tuple(result)

    def context(self, transport: FixtureTransport, *, nodes: tuple[str, ...] = ("sample-node",)) -> CollectionContext:
        config = replace(self.config, proxmox=replace(self.config.proxmox, nodes=nodes))
        return CollectionContext("sample-history-run", config, FixedClock(instant(10000)), transport, FixtureRunner(()))

    def collect(
        self, pages: tuple[str | HTTPResponse | ErrorCode, ...] = ("tasks_page1.json", "tasks_page2.json", "tasks_page3.json"),
        *, history: TaskHistory | None = None, since: int = 1000,
        jobs: str | HTTPResponse | ErrorCode = "backup_jobs.json",
        boundary: str | HTTPResponse | ErrorCode | None = "tasks_boundary.json",
    ) -> CollectionResult:
        exchanges = self.inventory() + (self.exchange("cluster/backup", jobs),) + self.task_exchanges(pages, since=since, boundary=boundary)
        transport = FixtureTransport(exchanges)
        result = ProxmoxCollector(history=history or self.history).collect(self.context(transport))
        transport.assert_exhausted()
        return result

    def records(self, result: CollectionResult, kind: str) -> dict[str, dict]:
        return {record.entity_id: dict(record.values) for record in result.observations if record.kind == kind}

    def encoded(self, rows: list[dict]) -> HTTPResponse:
        return HTTPResponse(200, json.dumps({"data": rows}).encode("utf-8"), 1)

    def rows(self, filename: str) -> list[dict]:
        return json.loads((FIXTURES / filename).read_text(encoding="utf-8"))["data"]

    def scheduled_result(
        self, at: str, schedule: str, *, changes: dict | None = None,
        extra_jobs: tuple[dict, ...] = (),
    ) -> CollectionResult:
        started = int(datetime.fromisoformat(at).timestamp())
        since, until = started - 3600, started + 3600
        row = {"upid": "UPID:sample-node:00000001:00000002:00000003:vzdump::root@pam:",
               "type": "vzdump", "id": "", "user": "root@pam", "starttime": started,
               "endtime": started + 60, "status": "OK"}
        row.update(changes or {})
        job = {"id": "sample-backup", "node": "sample-node", "enabled": 1, "all": 1, "schedule": schedule}
        exchanges = self.inventory() + (
            self.exchange("cluster/backup", self.encoded([job, *extra_jobs])),
            self.exchange(f"nodes/sample-node/tasks?start=0&limit=100&since={since}&until={until}&source=all",
                          self.encoded([row])),
            self.exchange(f"nodes/sample-node/tasks?start=0&limit=1&until={since}&source=archive",
                          self.encoded([dict(row, starttime=since - 60, endtime=since)])),
        )
        transport = FixtureTransport(exchanges)
        context = replace(self.context(transport), clock=FixedClock(instant(until)))
        result = ProxmoxCollector(history=TaskHistory(start=instant(since))).collect(context)
        transport.assert_exhausted()
        return result

    def assert_mapping(self, result: CollectionResult, mapping: str) -> None:
        task, = self.records(result, "task_event").values()
        self.assertEqual(task["job_mapping"], mapping)
        self.assertEqual(task["job_id"], "sample-backup" if mapping == "schedule" else None)

    def test_token_identities_preserve_distinct_upids_and_complete_coverage(self) -> None:
        identities = (TOKEN.removeprefix("PVEAPIToken=").split("=")[0],
                      "auditor@pve!other-token", "invented@pve!token", "invented@pve!secret")
        rows = [{"upid": f"UPID:sample-node:0024152A:1A12A675:6B151564:vzcreate:151:{identity}:",
                 "user": identity, "type": "vzcreate", "id": "151", "starttime": 1500 + index,
                 "endtime": 1600 + index, "status": "OK"} for index, identity in enumerate(identities)]
        result = self.collect((self.encoded(rows[:2]), self.encoded(rows[2:]), self.encoded([])))
        tasks = self.records(result, "task_event")
        self.assertEqual(set(tasks), {row["upid"] for row in rows})
        self.assertTrue(all(not task["conflicting_copies"] for task in tasks.values()))
        captured = [row for envelope in result.envelopes if envelope.entity_id == "sample-node/tasks"
                    for row in json.loads(envelope.payload)["data"] if row.get("user")]
        self.assertEqual(captured, rows)
        self.assertTrue(self.records(result, "task_coverage")["sample-node/tasks"]["complete"])
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)

    def test_weekly_schedule_maps_across_bucharest_dst_with_complete_coverage(self) -> None:
        self.config = replace(self.config, proxmox=replace(self.config.proxmox, timezone="Europe/Bucharest"))
        for at in ("2030-03-24T02:10:00+00:00", "2030-03-31T01:10:00+00:00",
                   "2030-10-20T01:10:00+00:00", "2030-10-27T02:10:00+00:00"):
            with self.subTest(at=at):
                result = self.scheduled_result(at, "sun 04:00")
                self.assert_mapping(result, "schedule")
                job = self.records(result, "backup_job")["sample-backup"]
                self.assertTrue(job["coverage_complete"])
                self.assertTrue(job["mapping_known"])
                self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)

    def test_daily_schedule_window_is_inclusive_and_configurable(self) -> None:
        for at, expected in (("01:00:00", "schedule"), ("01:30:00", "schedule"),
                             ("01:30:01", "unknown"), ("00:59:59", "unknown")):
            with self.subTest(at=at):
                self.assert_mapping(self.scheduled_result(f"2030-01-08T{at}+00:00", "01:00"), expected)
        self.config = replace(self.config, proxmox=replace(self.config.proxmox, schedule_tolerance_minutes=5))
        self.assert_mapping(self.scheduled_result("2030-01-08T01:06:00+00:00", "01:00"), "unknown")

    def test_manual_runs_and_unsupported_calendars_stay_unknown(self) -> None:
        for changes in ({"user": "auditor@pve!other-token", "id": "151"},
                        {"user": "auditor@pve!other-token"}, {"id": "151"}, {"id": "sample-group"},
                        {"id": None}, {"user": None}):
            with self.subTest(changes=changes):
                self.assert_mapping(self.scheduled_result("2030-01-08T01:10:00+00:00", "01:00", changes=changes), "unknown")
        result = self.scheduled_result("2030-01-08T01:10:00+00:00", "mon *-*-1 01:00")
        self.assert_mapping(result, "unknown")
        self.assertFalse(self.records(result, "backup_job")["sample-backup"]["coverage_complete"])

    def test_schedule_candidates_respect_enabled_node_and_ambiguity(self) -> None:
        other = {"id": "sample-overlap", "enabled": 1, "all": 1, "schedule": "01:00"}
        at = "2030-01-08T01:10:00+00:00"
        result = self.scheduled_result(at, "01:00", extra_jobs=(other,))
        self.assert_mapping(result, "ambiguous")
        self.assertFalse(self.records(result, "backup_job")["sample-backup"]["coverage_complete"])
        for changes in ({"enabled": 0}, {"node": "sample-other"}, {"schedule": "02:00"}):
            with self.subTest(changes=changes):
                self.assert_mapping(self.scheduled_result(at, "01:00", extra_jobs=(dict(other, **changes),)), "schedule")
        self.assert_mapping(self.scheduled_result(at, "01:00", extra_jobs=(dict(other, schedule="unsupported"),)), "unknown")

    def test_explicit_job_identity_takes_precedence_over_schedule(self) -> None:
        result = self.scheduled_result("2030-01-08T01:10:00+00:00", "01:00", changes={"jobid": "sample-backup"})
        task, = self.records(result, "task_event").values()
        self.assertEqual(task["job_mapping"], "explicit")
        self.assertEqual(task["job_id"], "sample-backup")
        result = self.scheduled_result("2030-01-08T01:10:00+00:00", "01:00", changes={"jobid": "sample-missing"})
        self.assert_mapping(result, "unknown")

    def test_paginated_history_deduplicates_and_preserves_task_states(self) -> None:
        result = self.collect()
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(len(result.envelopes), 9)  # Four inventory + jobs + three pages + boundary.
        tasks = self.records(result, "task_event")
        self.assertEqual(len(tasks), 4)
        self.assertEqual(tasks["sample-task-pending"]["result"], "pending")
        self.assertIsNone(tasks["sample-task-pending"]["ended_at"])
        self.assertEqual(tasks["sample-task-success"]["result"], "success")
        self.assertEqual(tasks["sample-task-failure"]["result"], "failure")
        self.assertEqual(tasks["sample-task-start"]["job_mapping"], "not_backup")
        self.assertNotIn("sample-task-boundary", tasks)
        self.assertEqual(tasks["sample-task-success"]["job_id"], "sample-backup")
        coverage = self.records(result, "task_coverage")["sample-node/tasks"]
        self.assertTrue(coverage["complete"])
        self.assertEqual(coverage["coverage_start"], instant(1000).isoformat())
        self.assertIsNone(coverage["next_cursor"])  # Pending work must be revisited.
        job = self.records(result, "backup_job")["sample-backup"]
        self.assertTrue(job["coverage_complete"])
        self.assertEqual(job["schedule"], "sun 02:00")
        self.assertEqual(json.loads(job["target_ids"]), [101, 102])
        raw_ids = {envelope.record_id for envelope in result.envelopes}
        self.assertEqual(len(raw_ids), len(result.envelopes))
        self.assertTrue(all(isinstance(record, Observation) and record.raw_record_id in raw_ids for record in result.observations))
        self.assertEqual(result, self.collect())

    def test_repeated_full_pages_are_deduplicated_and_bounded(self) -> None:
        pages = ("tasks_page1.json", "tasks_page1.json", "tasks_page2.json", "tasks_page3.json")
        result = self.collect(pages)
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(len(self.records(result, "task_event")), 4)
        result = self.collect(pages[:2], history=replace(self.history, max_pages=2), boundary=None)
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(len(self.records(result, "task_event")), 2)
        coverage = self.records(result, "task_coverage")["sample-node/tasks"]
        self.assertEqual(coverage["reason"], "page_limit")
        self.assertFalse(coverage["complete"])
        self.assertIsNone(coverage["next_cursor"])

    def test_completed_copy_wins_over_pending_in_either_page_order(self) -> None:
        first = self.rows("tasks_page1.json")
        completed = dict(first[0], endtime=1700, status="OK")
        for pages in ((self.encoded(first), self.encoded([completed])),
                      (self.encoded([completed, first[1]]), self.encoded([first[0]]))):
            with self.subTest(pages=pages):
                result = self.collect(pages)
                task = self.records(result, "task_event")["sample-task-pending"]
                self.assertEqual(task["result"], "success")
                self.assertEqual(task["ended_at"], instant(1700).isoformat())
                self.assertEqual(len(self.records(result, "task_event")), 2)
                coverage = self.records(result, "task_coverage")["sample-node/tasks"]
                self.assertEqual(coverage["next_cursor"], instant(10000).isoformat())

    def test_cursor_overlap_is_bounded_and_only_completed_scans_advance(self) -> None:
        history = replace(self.history, cursors=(TaskCursor("sample-node", instant(9000)),))
        result = self.collect(("tasks_cursor.json",), history=history, since=8700)
        coverage = self.records(result, "task_coverage")["sample-node/tasks"]
        self.assertEqual(coverage["requested_start"], instant(8700).isoformat())
        self.assertEqual(coverage["coverage_start"], instant(8700).isoformat())
        self.assertEqual(coverage["next_cursor"], instant(10000).isoformat())
        history = replace(history, cursors=(TaskCursor("sample-node", instant(1100)),))
        result = self.collect(("tasks_complete.json",), history=history)
        self.assertEqual(self.records(result, "task_coverage")["sample-node/tasks"]["requested_start"], instant(1000).isoformat())
        result = self.collect(("tasks_page1.json", ErrorCode.TIMEOUT), boundary=None)
        self.assertIsNone(self.records(result, "task_coverage")["sample-node/tasks"]["next_cursor"])

    def test_retention_and_empty_history_never_fabricate_missing_backups(self) -> None:
        for pages in (("tasks_complete.json",), ("tasks_empty.json",)):
            with self.subTest(pages=pages):
                result = self.collect(pages, boundary="tasks_empty.json")
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                coverage = self.records(result, "task_coverage")["sample-node/tasks"]
                self.assertEqual(coverage["reason"], "retention_unverified")
                self.assertFalse(coverage["complete"])
                self.assertIsNone(coverage["next_cursor"])
                self.assertFalse(self.records(result, "backup_job")["sample-backup"]["coverage_complete"])
                self.assertTrue(any(error.code == ErrorCode.INCOMPLETE for error in result.errors))
                self.assertFalse(any(record.kind == "backup_missing" for record in result.observations))
                expected_start = instant(1500).isoformat() if pages[0] == "tasks_complete.json" else None
                self.assertEqual(coverage["coverage_start"], expected_start)
        # With independent boundary evidence, an empty query can establish coverage,
        # but the collector still makes no missing-backup decision.
        result = self.collect(("tasks_empty.json",))
        self.assertTrue(self.records(result, "backup_job")["sample-backup"]["coverage_complete"])
        self.assertEqual(self.records(result, "task_event"), {})

    def test_failing_or_malformed_pages_keep_previous_tasks(self) -> None:
        failures = (
            ErrorCode.TIMEOUT, ErrorCode.CONNECTION,
            HTTPResponse(401, b'{"data":null}', 1), HTTPResponse(403, b'{"data":null}', 1),
            HTTPResponse(200, b'{bad', 1), self.encoded([{"upid": "sample-incomplete"}]),
        )
        for failure in failures:
            with self.subTest(failure=failure):
                result = self.collect(("tasks_page1.json", failure), boundary=None)
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertEqual(len(self.records(result, "task_event")), 2)
                self.assertEqual(self.records(result, "task_coverage")["sample-node/tasks"]["reason"], "page_failed")
                self.assertFalse(self.records(result, "backup_job")["sample-backup"]["coverage_complete"])
        result = self.collect((ErrorCode.TIMEOUT,), boundary=None)
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertEqual(self.records(result, "task_event"), {})
        self.assertFalse(self.records(result, "backup_job")["sample-backup"]["coverage_complete"])

    def test_out_of_window_pages_and_invalid_boundary_evidence_are_rejected(self) -> None:
        task = self.rows("tasks_complete.json")[0]
        for start in (999, 10001):
            with self.subTest(start=start):
                row = dict(task, starttime=start, endtime=start + 1)
                result = self.collect((self.encoded([row]),), boundary=None)
                self.assertEqual(self.records(result, "task_event"), {})
                self.assertEqual(result.errors[0].code, ErrorCode.INVALID_RESPONSE)
                self.assertFalse(self.records(result, "backup_job")["sample-backup"]["coverage_complete"])
        for boundary in ("tasks_complete.json", ErrorCode.TIMEOUT,
                         self.encoded([dict(task, starttime=800, endtime=None)])):
            with self.subTest(boundary=boundary):
                result = self.collect(("tasks_complete.json",), boundary=boundary)
                coverage = self.records(result, "task_coverage")["sample-node/tasks"]
                self.assertFalse(coverage["complete"])
                self.assertEqual(coverage["reason"], "boundary_failed")
                self.assertIsNone(coverage["next_cursor"])

    def test_ambiguous_and_unverified_mappings_stay_unknown(self) -> None:
        result = self.collect(("tasks_unmapped.json",), jobs="backup_jobs_ambiguous.json")
        task = self.records(result, "task_event")["sample-task-unmapped"]
        self.assertEqual(task["result"], "success")
        self.assertIsNone(task["job_id"])
        self.assertEqual(task["job_mapping"], "ambiguous")
        self.assertFalse(self.records(result, "backup_job")["sample-backup"]["mapping_known"])
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        # Even a single matching guest does not prove that a scheduled job ran.
        result = self.collect(("tasks_unmapped.json",))
        self.assertIsNone(self.records(result, "task_event")["sample-task-unmapped"]["job_id"])
        self.assertEqual(self.records(result, "task_event")["sample-task-unmapped"]["job_mapping"], "unknown")

    def test_explicit_bindings_resolve_identity_but_conflicts_do_not(self) -> None:
        history = replace(self.history, bindings=(TaskJobBinding("sample-task-unmapped", "sample-backup"),))
        result = self.collect(("tasks_unmapped.json",), jobs="backup_jobs_ambiguous.json", history=history)
        self.assertEqual(self.records(result, "task_event")["sample-task-unmapped"]["job_id"], "sample-backup")
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        history = replace(history, bindings=history.bindings + (TaskJobBinding("sample-task-unmapped", "sample-overlap"),))
        result = self.collect(("tasks_unmapped.json",), jobs="backup_jobs_ambiguous.json", history=history)
        self.assertIsNone(self.records(result, "task_event")["sample-task-unmapped"]["job_id"])
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        history = replace(history, bindings=(TaskJobBinding("sample-task-success", "sample-overlap"),))
        result = self.collect(("tasks_complete.json",), jobs="backup_jobs_ambiguous.json", history=history)
        self.assertEqual(self.records(result, "task_event")["sample-task-success"]["job_mapping"], "ambiguous")

    def test_conflicting_task_copies_cannot_claim_success(self) -> None:
        first = self.rows("tasks_page1.json")
        conflict = dict(first[1], status="synthetic conflicting failure")
        result = self.collect((self.encoded(first), self.encoded([conflict])))
        task = self.records(result, "task_event")["sample-task-success"]
        self.assertEqual(task["result"], "unknown")
        self.assertTrue(task["conflicting_copies"])
        self.assertFalse(self.records(result, "task_coverage")["sample-node/tasks"]["complete"])
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)

    def test_source_task_identity_deduplicates_across_nodes_without_hiding_conflicts(self) -> None:
        nodes = ("sample-node", "sample-other")
        exchanges = self.inventory(nodes) + (self.exchange("cluster/backup", "backup_jobs.json"),)
        for node in nodes:
            exchanges += self.task_exchanges(("tasks_complete.json",), node=node)
        transport = FixtureTransport(exchanges)
        result = ProxmoxCollector(history=self.history).collect(self.context(transport, nodes=nodes))
        transport.assert_exhausted()
        tasks = self.records(result, "task_event")
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks["sample-task-success"]["result"], "unknown")
        for coverage in self.records(result, "task_coverage").values():
            self.assertFalse(coverage["complete"])
            self.assertIsNone(coverage["next_cursor"])

    def test_configured_job_inventory_disabled_missing_and_unavailable(self) -> None:
        self.config = replace(self.config, proxmox=replace(self.config.proxmox, backup_jobs=("sample-backup", "sample-disabled")))
        result = self.collect(("tasks_complete.json",))
        self.assertFalse(self.records(result, "backup_job")["sample-disabled"]["enabled"])
        self.assertEqual(len(self.records(result, "backup_job")), 2)
        for jobs in ("tasks_empty.json", ErrorCode.CONNECTION, HTTPResponse(200, b'{"data":[{}]}', 1)):
            with self.subTest(jobs=jobs):
                result = self.collect(("tasks_complete.json",), jobs=jobs)
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertEqual(self.records(result, "backup_job"), {})
                self.assertIsNone(self.records(result, "task_event")["sample-task-success"]["job_id"])

    def test_job_coverage_intersects_different_node_cursor_windows(self) -> None:
        nodes = ("sample-node", "sample-other")
        jobs = self.rows("backup_jobs.json")[:1]
        del jobs[0]["node"]
        history = replace(self.history, cursors=(TaskCursor("sample-other", instant(9000)),))
        exchanges = self.inventory(nodes) + (self.exchange("cluster/backup", self.encoded(jobs)),)
        exchanges += self.task_exchanges(("tasks_complete.json",))
        exchanges += self.task_exchanges(("tasks_cursor.json",), node="sample-other", since=8700)
        transport = FixtureTransport(exchanges)
        result = ProxmoxCollector(history=history).collect(self.context(transport, nodes=nodes))
        transport.assert_exhausted()
        coverage = self.records(result, "backup_job")["sample-backup"]
        self.assertTrue(coverage["coverage_complete"])
        self.assertEqual(coverage["coverage_start"], instant(8700).isoformat())

    def test_job_inventory_without_node_coverage_remains_unknown(self) -> None:
        jobs = self.rows("backup_jobs.json")[:1]
        del jobs[0]["node"]
        transport = FixtureTransport((self.exchange("cluster/backup", self.encoded(jobs)),))
        context = self.context(transport, nodes=())
        context = replace(context, config=replace(context.config, proxmox=replace(
            context.config.proxmox, expected_running_guests=(), storage_pools=(),
        )))
        result = ProxmoxCollector(history=self.history).collect(context)
        transport.assert_exhausted()
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertFalse(self.records(result, "backup_job")["sample-backup"]["coverage_complete"])
        self.assertEqual(result.errors[0].code, ErrorCode.INCOMPLETE)

    def test_parsers_require_terminal_evidence_and_validate_inventory(self) -> None:
        context = self.context(FixtureTransport(()))
        envelope = context.envelope(source_id="source/proxmox", collector="proxmox", entity_id="sample-node/tasks", sequence=0, payload="{}")
        base = self.rows("tasks_complete.json")[0]
        for changes, expected in (
            ({"endtime": None, "status": "OK"}, "pending"),
            ({"endtime": 0, "status": "OK"}, "pending"),
            ({"status": None}, "unknown"),
            ({"status": "stopped", "exitstatus": "OK"}, "success"),
            ({"status": "running", "exitstatus": "OK"}, "unknown"),
            ({"status": "synthetic failure"}, "failure"),
        ):
            with self.subTest(changes=changes):
                task = parse_tasks(json.dumps({"data": [dict(base, **changes)]}), node="sample-node", envelope=envelope)[0]
                self.assertEqual(task.result, expected)
        for changes in ({"starttime": True}, {"endtime": 100}, {"node": "wrong-node"}, {"starttime": -1}):
            with self.subTest(changes=changes), self.assertRaises(ParseError):
                parse_tasks(json.dumps({"data": [dict(base, **changes)]}), node="sample-node", envelope=envelope)
        for key in ("upid", "type", "starttime"):
            row = dict(base)
            del row[key]
            with self.assertRaises(ParseError):
                parse_tasks(json.dumps({"data": [row]}), node="sample-node", envelope=envelope)
        job = self.rows("backup_jobs.json")[0]
        for changes in ({"enabled": 2}, {"vmid": "not-a-guest"}, {"vmid": [True]}, {"vmid": "101,101"}):
            with self.subTest(changes=changes), self.assertRaises(ParseError):
                parse_backup_jobs(json.dumps({"data": [dict(job, **changes)]}), envelope=envelope)

    def test_tokens_are_read_once_and_never_appear_in_results_or_repr(self) -> None:
        task = self.rows("tasks_complete.json")[0]
        task["note"] = TOKEN  # privacy-gate: allow
        task["status"] = TOKEN.rsplit("=", 1)[1]  # privacy-gate: allow
        exchanges = self.inventory() + (self.exchange("cluster/backup", "backup_jobs.json"),)
        exchanges += self.task_exchanges((self.encoded([task]),))
        transport = FixtureTransport(exchanges)
        original_read = SecretFile.read
        collector = ProxmoxCollector(history=self.history)
        with patch.object(SecretFile, "read", autospec=True, side_effect=original_read) as read:
            result = collector.collect(self.context(transport))
            read.assert_called_once()
        transport.assert_exhausted()
        for text in (repr(result), repr(result.errors), repr(result.envelopes), repr(collector), json.dumps(asdict(result), default=str)):
            self.assertNotIn(TOKEN, text)  # privacy-gate: allow
            self.assertNotIn(TOKEN.rsplit("=", 1)[1], text)  # privacy-gate: allow
        body = json.dumps({"error": TOKEN}).encode()  # privacy-gate: allow
        result = self.collect((HTTPResponse(403, body, 1),), boundary=None)
        self.assertNotIn(TOKEN.rsplit("=", 1)[1], repr(result))  # privacy-gate: allow

    def test_history_bounds_fail_before_io_and_unexpected_calls_are_not_swallowed(self) -> None:
        for changes in ({"page_size": 0}, {"page_size": 501}, {"max_pages": 0}, {"overlap_seconds": True},
                        {"overlap_seconds": 86401}, {"start": datetime(2030, 1, 1)}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                replace(self.history, **changes)
        for history in (
            replace(self.history, start=instant(10000)),
            replace(self.history, cursors=(TaskCursor("sample-node", instant(10001)),)),
            replace(self.history, cursors=(TaskCursor("wrong-node", instant(9000)),)),
        ):
            with self.subTest(history=history), self.assertRaises(ValueError):
                ProxmoxCollector(history=history).collect(self.context(FixtureTransport(())))
        transport = FixtureTransport(self.inventory())
        with self.assertRaises(AssertionError):
            ProxmoxCollector(history=self.history).collect(self.context(transport))
