"""Synthetic, offline backup attribution; every I/O request is explicitly replayed."""

from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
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
from labwatch.collectors.proxmox import ParseError, ProxmoxCollector, TaskHistory
from labwatch.collectors.proxmox_backups import (
    BackupEnrichment, enrich_artifacts, parse_backup_metadata, parse_guest_backups, parse_log_page,
)
from labwatch.models import CollectionOutcome, ErrorCode, Observation, ParseStatus


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "proxmox"
TOKEN = "PVEAPIToken=sample-reader@sample-realm!sample-token=synthetic-artifact-value"  # privacy-gate: allow


def instant(seconds: int) -> datetime:
    return datetime.fromtimestamp(seconds, timezone.utc)


class ProxmoxBackupsTest(unittest.TestCase):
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
        self.context = CollectionContext("sample-artifact-run", self.config, FixedClock(instant(10000)),
                                         FixtureTransport(()), FixtureRunner(()))
        self.envelope = self.context.envelope(source_id="source/proxmox", collector="proxmox", entity_id="sample-task-group",
                                             sequence=0, payload="{}", parse_status=ParseStatus.PARSED)
        self.task = Observation(raw_record_id=self.envelope.record_id, run_id=self.envelope.run_id,
                                source_id="source/proxmox", collector="proxmox", entity_id="sample-task-group",
                                collected_at=instant(10000), kind="task_event", values=(
                                    ("node_id", "sample-node"), ("job_id", "sample-backup"),
                                    ("started_at", instant(2000).isoformat()), ("ended_at", instant(2700).isoformat()),
                                    ("result", "success"), ("task_kind", "vzdump"),
                                ))

    def response(self, filename: str) -> HTTPResponse:
        return HTTPResponse(200, (FIXTURES / filename).read_bytes(), 1)

    def rows(self, filename: str) -> list[dict]:
        return json.loads((FIXTURES / filename).read_text(encoding="utf-8"))["data"]

    def encoded(self, rows: list[dict]) -> HTTPResponse:
        return HTTPResponse(200, json.dumps({"data": rows}).encode(), 1)

    def exchange(self, path: str, response: str | HTTPResponse | ErrorCode) -> HTTPExchange:
        request = HTTPRequest("GET", "https://example.com:8006/api2/json/" + path,
                              headers=(("Accept", "application/json"),))
        if isinstance(response, ErrorCode):
            return HTTPExchange(request, error=response, sensitive_headers=("Authorization",))
        return HTTPExchange(request, self.response(response) if isinstance(response, str) else response,
                            sensitive_headers=("Authorization",))

    def collect(
        self, *, content: str | HTTPResponse | ErrorCode = "artifact_content.json",
        group_pages: tuple[str | HTTPResponse | ErrorCode, ...] = ("artifact_group_log.json",),
        partial_pages: tuple[str | HTTPResponse | ErrorCode, ...] = ("artifact_partial_log.json",),
        options: BackupEnrichment = BackupEnrichment(),
    ):
        exchanges = [self.exchange(f"nodes/sample-node/{endpoint}", filename) for endpoint, filename in (
            ("status", "node_status.json"), ("qemu", "qemu.json"), ("lxc", "lxc.json"), ("storage", "storage.json"),
        )]
        exchanges.extend((
            self.exchange("cluster/backup", "artifact_jobs.json"),
            self.exchange("nodes/sample-node/tasks?start=0&limit=100&since=1000&until=10000&source=all", "artifact_tasks.json"),
            self.exchange("nodes/sample-node/tasks?start=0&limit=1&until=1000&source=archive", "tasks_boundary.json"),
            self.exchange("nodes/sample-node/storage/sample-pool/content?content=backup", content),
        ))
        for task, pages in (("sample-task-group", group_pages), ("sample-task-partial", partial_pages)):
            exchanges.extend(self.exchange(f"nodes/sample-node/tasks/{task}/log?start={page * options.log_page_size}"
                                           f"&limit={options.log_page_size}", response) for page, response in enumerate(pages))
        transport = FixtureTransport(tuple(exchanges))
        collector = ProxmoxCollector(history=TaskHistory(instant(1000)), backups=options)
        with patch.object(SecretFile, "read", autospec=True, return_value=TOKEN) as secret:
            result = collector.collect(replace(self.context, http=transport))
        self.assertEqual(secret.call_count, 1)
        transport.assert_exhausted()
        encoded = repr(collector) + repr(result) + repr(asdict(result))
        for value in (TOKEN, TOKEN.split("=", 2)[-1]):
            self.assertNotIn(value, encoded)
        return result

    def artifacts(self, result) -> dict[int, dict]:
        return {dict(row.values)["guest_id"]: dict(row.values) for row in result.observations if row.kind == "backup_artifact"}

    def guests(self, rows: list[dict] | None = None):
        payload = self.encoded(rows if rows is not None else self.rows("artifact_group_log.json")).body
        return parse_guest_backups(parse_log_page(payload, self.envelope))

    def enrich(self, *, rows=None, metadata=None, history=(), task=None, max_age=1800, logs_complete=True):
        content = self.rows("artifact_content.json") if metadata is None else metadata
        meta = parse_backup_metadata(self.encoded(content).body, "sample-node", self.envelope)
        records = enrich_artifacts(task or self.task, self.guests(rows), meta, history, max_age, logs_complete=logs_complete)
        return {dict(row.values)["guest_id"]: dict(row.values) for row in records}

    def history(self, at: int, state: str, *, guest: int = 101, kind: str = "qemu", collected: int | None = None,
                source: str = "source/proxmox", node: str = "sample-node", record_id: str = "sample-history") -> Observation:
        return Observation(raw_record_id=record_id, run_id="sample-prior-run", source_id=source, collector="proxmox",
                           entity_id=f"{node}/{kind}/{guest}", collected_at=instant(at if collected is None else collected),
                           observed_at=instant(at), kind="guest_status", values=(
                               ("node_id", node), ("guest_id", guest), ("guest_kind", kind), ("state", state),
                           ))

    def no_preflight(self) -> list[dict]:
        # Removing the preflight entry preserves the original guest start and backup mode.
        rows = [row for row in self.rows("artifact_group_log.json") if row["n"] != 3]
        return [dict(row, n=index) for index, row in enumerate(rows, 1)]

    def test_recorded_multi_guest_results_sizes_state_and_provenance(self) -> None:
        options = BackupEnrichment(guest_history=(self.history(2400, "stopped", guest=201, kind="lxc"),))
        result = self.collect(options=options)
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        records = self.artifacts(result)
        self.assertEqual(set(records), {101, 102, 201})
        self.assertEqual(records[101]["backup_size_bytes"], 2097168)  # Exact metadata beats rounded log size.
        self.assertEqual(records[102]["backup_size_bytes"], 0)
        self.assertEqual(records[201]["backup_size_bytes"], 1536)
        self.assertEqual(records[101]["guest_state_at_backup"], "running")  # Temporarily stopped by stop-mode.
        self.assertEqual(records[102]["guest_state_at_backup"], "stopped")
        self.assertEqual(records[201]["guest_state_at_backup"], "stopped")
        self.assertEqual(records[201]["state_evidence_record_id"], "sample-history")
        self.assertEqual(records[101]["ended_at"], instant(2100).isoformat())
        self.assertEqual(records[201]["volume_category"], "partial")
        self.assertEqual(records[201]["result"], "failure")
        self.assertEqual(sum(row["backup_size_bytes"] for row in records.values() if row["volume_category"] == "successful"), 2097168)
        self.assertEqual(sum(row["backup_size_bytes"] for row in records.values() if row["volume_category"] == "partial"), 1536)
        raw_ids = {row.record_id for row in result.envelopes}
        for row in records.values():
            self.assertIs(type(row["backup_size_bytes"]), int)
            self.assertEqual(row["size_basis"], "archive")
            self.assertIsNone(row["size_reason"])
            self.assertIn(row["size_evidence_record_id"], raw_ids)
            self.assertIn(row["task_evidence_record_id"], raw_ids)
        self.assertEqual(result, self.collect(options=options))  # Fixed clock and stable artifact identity.

    def test_zero_missing_and_parent_totals_are_distinct(self) -> None:
        records = self.enrich(metadata=[])
        self.assertEqual(len(records), 2)
        self.assertEqual(records[101]["backup_size_bytes"], 2 * 1024**2)
        self.assertIsNone(records[102]["backup_size_bytes"])
        self.assertEqual(records[102]["size_reason"], "unavailable")
        self.assertEqual(self.enrich()[102]["backup_size_bytes"], 0)
        self.assertNotIn(64 * 1024**2, [row["backup_size_bytes"] for row in records.values()])

    def test_pbs_logical_bytes_do_not_use_transferred_bytes(self) -> None:
        rows = self.rows("artifact_pbs_log.json")
        record = self.enrich(rows=rows, metadata=self.rows("artifact_pbs_content.json"))[101]
        self.assertEqual(record["backup_size_bytes"], 8388608)
        self.assertEqual(record["size_basis"], "logical")
        unknown = self.enrich(rows=rows, metadata=[])[101]
        self.assertIsNone(unknown["backup_size_bytes"])
        self.assertEqual(unknown["size_basis"], "unknown")
        self.assertEqual(unknown["size_reason"], "transfer_only")

    def test_only_exact_archive_identity_matches_metadata(self) -> None:
        content = self.rows("artifact_content.json")
        wrong_archive = [content[2]]  # Same guest and ctime, unrelated archive.
        self.assertEqual(self.enrich(metadata=wrong_archive)[101]["backup_size_bytes"], 2 * 1024**2)
        wrong_guest = [dict(content[0], vmid=102)]
        self.assertEqual(self.enrich(metadata=wrong_guest)[101]["backup_size_bytes"], 2 * 1024**2)
        duplicates = content + content
        self.assertEqual(self.enrich(metadata=duplicates), self.enrich(metadata=content))
        ambiguous = self.enrich(metadata=content + [dict(content[0], size=123)])[101]
        self.assertIsNone(ambiguous["backup_size_bytes"])
        self.assertEqual(ambiguous["size_reason"], "ambiguous_metadata")
        ambiguous = self.enrich(metadata=content + [dict(content[0], volid="sample-other:backup/sample-101.vma.zst")])[101]
        self.assertEqual(ambiguous["size_reason"], "ambiguous_metadata")

    def test_units_are_exact_and_unknown_units_not_guessed(self) -> None:
        for text, expected, reason in (("1.5 KiB", 1536, None), ("0 bytes", 0, None), ("0.1 B", None, "non_integer_bytes"),
                                       ("12 MB", 12000000, None), ("12 PB", None, "unsupported_size_unit"),
                                       ("-1 bytes", None, "unsupported_size_unit")):
            with self.subTest(text=text):
                rows = [dict(row, t="INFO: archive file size: " + text) if row["n"] == 8 else row
                        for row in self.rows("artifact_group_log.json")]
                record = self.enrich(rows=rows, metadata=[])[101]
                self.assertEqual(record["backup_size_bytes"], expected)
                self.assertEqual(record["size_reason"], reason)

    def test_historical_state_latest_valid_age_boundary_and_preflight_priority(self) -> None:
        history = (self.history(1990, "stopped"), self.history(1980, "running"))
        self.assertEqual(self.enrich(history=history)[101]["guest_state_at_backup"], "running")
        record = self.enrich(rows=self.no_preflight(), history=history)[101]
        self.assertEqual(record["guest_state_at_backup"], "stopped")
        self.assertEqual(record["state_observed_at"], instant(1990).isoformat())
        record = self.enrich(rows=self.no_preflight(), history=(self.history(200, "running"),))[101]
        self.assertEqual(record["guest_state_at_backup"], "running")  # Inclusive max age, 1800 seconds.

    def test_stale_later_future_ambiguous_and_unknown_state_remain_unknown(self) -> None:
        cases = (
            ((self.history(199, "stopped"),), "stale_state"),
            ((self.history(2001, "stopped"),), "later_state"),
            ((self.history(1990, "stopped", collected=2001),), "later_state"),
            ((self.history(1990, "stopped", collected=1980),), "future_state"),
            ((self.history(1990, "stopped"), self.history(1990, "running")), "ambiguous_state"),
            ((self.history(1990, "unknown"),), "ambiguous_state"),
            ((), "backup_transition"),
        )
        for history, reason in cases:
            with self.subTest(reason=reason, history=history):
                row = self.enrich(rows=self.no_preflight(), history=history)[101]
                self.assertEqual(row["guest_state_at_backup"], "unknown")
                self.assertEqual(row["state_reason"], reason)
                self.assertIsNone(row["state_observed_at"])
                self.assertIsNone(row["state_evidence_record_id"])

    def test_state_evidence_must_match_source_node_guest_and_kind(self) -> None:
        for changes in ({"source": "source/http"}, {"node": "sample-other"}, {"guest": 102}, {"kind": "lxc"}):
            with self.subTest(changes=changes):
                row = self.enrich(rows=self.no_preflight(), history=(self.history(1990, "stopped", **changes),))[101]
                self.assertEqual(row["guest_state_at_backup"], "unknown")

    def test_stop_mode_at_start_snapshot_is_not_proof_of_already_stopped(self) -> None:
        row = self.enrich(rows=self.no_preflight(), history=(self.history(2000, "stopped"),))[101]
        self.assertEqual(row["state_reason"], "backup_transition")
        row = self.enrich(rows=self.no_preflight(), history=(self.history(2000, "running"),))[101]
        self.assertEqual(row["guest_state_at_backup"], "running")

    def test_conflicting_preflight_and_unknown_start_do_not_use_inventory(self) -> None:
        rows = self.rows("artifact_group_log.json")
        conflicting = rows[:3] + [{"n": 100, "t": "INFO: status = stopped"}] + rows[3:]
        row = self.enrich(rows=conflicting, history=(self.history(1990, "running"),))[101]
        self.assertEqual(row["state_reason"], "ambiguous_state")
        for start in ("not a date", instant(9000).isoformat(), instant(1000).isoformat()):
            modified = [dict(row, t="INFO: Backup started at " + start) if row["n"] == 2 else row for row in rows]
            row = self.enrich(rows=modified, history=(self.history(1990, "running"),))[101]
            self.assertEqual(row["guest_state_at_backup"], "unknown")
            self.assertIn(row["state_reason"], ("unknown_backup_start", "invalid_backup_start"))

    def test_failed_pending_and_unknown_parent_never_produce_successful_volume(self) -> None:
        for result, category in (("failure", "partial"), ("pending", "partial"), ("unknown", "unknown")):
            values = dict(self.task.values, result=result)
            task = replace(self.task, values=tuple(values.items()))
            row = self.enrich(task=task)[101]
            self.assertEqual(row["volume_category"], category)
            self.assertEqual(row["result"], result)
            self.assertEqual(row["backup_size_bytes"], 2097168)

    def test_repeated_guest_sections_and_different_archives_are_ambiguous(self) -> None:
        rows = self.rows("artifact_group_log.json")
        repeated = self.enrich(rows=rows + rows)
        self.assertEqual(len(repeated), 2)
        self.assertTrue(all(row["size_reason"] == "ambiguous_guest_section" for row in repeated.values()))
        conflicting = rows[:7] + [{"n": 100, "t": "INFO: creating vzdump archive '/sample-backups/sample-other.vma.zst'"}] + rows[7:]
        row = self.enrich(rows=conflicting)[101]
        self.assertIsNone(row["backup_size_bytes"])
        self.assertEqual(row["guest_state_at_backup"], "unknown")
        self.assertEqual(row["volume_category"], "unknown")

    def test_paginated_repeated_logs_deduplicate_and_preserve_size_provenance(self) -> None:
        group = self.rows("artifact_group_log.json")
        result = self.collect(group_pages=(self.encoded(group[:10]), self.encoded(group[:10]), self.encoded(group[10:])),
                              options=BackupEnrichment(log_page_size=10))
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        self.assertEqual(len(self.artifacts(result)), 3)
        def measurements(result):
            return {guest: {key: value for key, value in row.items() if not key.endswith("record_id")}
                    for guest, row in self.artifacts(result).items()}
        self.assertEqual(measurements(result), measurements(self.collect()))

    def test_failing_log_page_retains_partial_evidence_and_other_task(self) -> None:
        group = self.rows("artifact_group_log.json")
        result = self.collect(group_pages=(self.encoded(group[:10]), ErrorCode.TIMEOUT),
                              options=BackupEnrichment(log_page_size=10))
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        records = self.artifacts(result)
        self.assertEqual(set(records), {101, 201})
        self.assertEqual(records[101]["volume_category"], "unknown")
        self.assertFalse(records[101]["logs_complete"])
        self.assertEqual(records[101]["guest_state_at_backup"], "unknown")
        self.assertEqual(records[201]["volume_category"], "partial")
        self.assertIn(ErrorCode.TIMEOUT, [error.code for error in result.errors])

    def test_log_page_limit_empty_log_gaps_and_conflicts_are_incomplete(self) -> None:
        group = self.rows("artifact_group_log.json")
        result = self.collect(group_pages=(self.encoded(group[:10]),), options=BackupEnrichment(log_page_size=10, max_log_pages=1))
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
        self.assertIn(ErrorCode.INCOMPLETE, [error.code for error in result.errors])
        for rows, code in (([], ErrorCode.INCOMPLETE), (group[1:], ErrorCode.INCOMPLETE),
                           (group + [dict(group[0], t="INFO: conflicting line")], ErrorCode.INVALID_RESPONSE)):
            with self.subTest(rows=rows):
                result = self.collect(group_pages=(self.encoded(rows),))
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertIn(code, [error.code for error in result.errors])

    def test_bad_metadata_and_http_failures_keep_other_evidence(self) -> None:
        content = self.rows("artifact_content.json")
        for size in (-1, True, 1.5, "100"):
            with self.subTest(size=size):
                result = self.collect(content=self.encoded([dict(content[0], size=size)]))
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertEqual(self.artifacts(result)[101]["backup_size_bytes"], 2 * 1024**2)
                self.assertIn(ErrorCode.INVALID_RESPONSE, [error.code for error in result.errors])
        for response, code in ((HTTPResponse(401, b"{}", 1), ErrorCode.AUTHENTICATION),
                               (HTTPResponse(403, b"{}", 1), ErrorCode.AUTHENTICATION),
                               (HTTPResponse(200, b"{", 1), ErrorCode.INVALID_RESPONSE),
                               (ErrorCode.CONNECTION, ErrorCode.CONNECTION)):
            result = self.collect(group_pages=(response,))
            self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
            self.assertEqual(set(self.artifacts(result)), {201})
            self.assertIn(code, [error.code for error in result.errors])

    def test_echoed_credentials_are_absent_from_all_results(self) -> None:
        content = self.rows("artifact_content.json")
        echoed = [dict(row, note=TOKEN, secret=TOKEN.split("=", 2)[-1]) for row in content]  # privacy-gate: allow
        rows = self.rows("artifact_group_log.json") + [{"n": 20, "t": "INFO: " + TOKEN}]  # privacy-gate: allow
        result = self.collect(content=self.encoded(echoed), group_pages=(self.encoded(rows),))
        self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
        result = self.collect(group_pages=(HTTPResponse(403, TOKEN.encode(), 1),))  # privacy-gate: allow
        self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)

    def test_options_require_history_and_bounded_pagination_before_io(self) -> None:
        with self.assertRaisesRegex(ValueError, "requires task history"):
            ProxmoxCollector(backups=BackupEnrichment()).collect(self.context)
        for kwargs in ({"log_page_size": 0}, {"log_page_size": True}, {"log_page_size": 501},
                       {"max_log_pages": 1001}, {"max_log_pages": -1}):
            with self.assertRaises(ValueError):
                BackupEnrichment(**kwargs)

    def test_missing_fields_and_invalid_log_guest_are_safe_partial_errors(self) -> None:
        for rows in ([{"n": 1}], [{"n": True, "t": "INFO: sample"}],
                     [{"n": 1, "t": "INFO: Starting Backup of VM 0 (qemu)"}]):
            with self.subTest(rows=rows):
                result = self.collect(group_pages=(self.encoded(rows),))
                self.assertEqual(result.outcome, CollectionOutcome.PARTIAL)
                self.assertIn(ErrorCode.INVALID_RESPONSE, [error.code for error in result.errors])
                self.assertEqual(set(self.artifacts(result)), {201})
        incomplete = self.collect(group_pages=(self.encoded([{"n": 10**12, "t": "INFO: sample"}]),))
        self.assertIn(ErrorCode.INCOMPLETE, [error.code for error in incomplete.errors])
        with self.assertRaises(ParseError):
            parse_backup_metadata(self.encoded([{"content": "backup"}]).body, "sample-node", self.envelope)

    def test_metadata_unknown_basis_and_size_remain_explicit(self) -> None:
        rows = self.rows("artifact_pbs_log.json")
        content = self.rows("artifact_pbs_content.json")
        unknown = self.enrich(rows=rows, metadata=[dict(content[0], format="sample-unknown")])[101]
        self.assertIsNone(unknown["backup_size_bytes"])
        self.assertEqual(unknown["size_basis"], "unknown")
        self.assertEqual(unknown["size_reason"], "unknown_size_basis")
        unknown = self.enrich(rows=rows, metadata=[dict(content[0], size=None)])[101]
        self.assertIsNone(unknown["backup_size_bytes"])
        self.assertIsNotNone(unknown["size_reason"])

    def test_cross_page_size_evidence_and_unfinished_guest(self) -> None:
        group = self.rows("artifact_group_log.json")
        partial = self.rows("artifact_partial_log.json")
        result = self.collect(content=self.encoded([]),
                              group_pages=tuple(self.encoded(group[index:index + 5]) for index in range(0, len(group), 5)),
                              partial_pages=(self.encoded(partial[:5]), self.encoded(partial[5:])),
                              options=BackupEnrichment(log_page_size=5))
        record = self.artifacts(result)[101]
        size_envelope = next(row for row in result.envelopes if row.record_id == record["size_evidence_record_id"])
        self.assertIn("archive file size: 2 MiB", size_envelope.payload)
        # A parent OK cannot turn an incomplete guest section into a completed artifact.
        row = self.enrich(rows=group[:8])[101]
        self.assertEqual(row["result"], "pending")
        self.assertEqual(row["volume_category"], "partial")

    def test_recorded_local_and_offset_styles_through_injected_transport(self) -> None:
        for filename, sizes, units, offset in (
            ("artifact_local_style_log.json", (1230000000, 512000000), ("GB", "MB"), 120),
            ("artifact_offset_style_log.json", (2147483648, 536870912), ("GiB", "MiB"), None),
        ):
            with self.subTest(filename=filename):
                result = self.collect(content=self.encoded([]), group_pages=(filename,))
                self.assertEqual(result.outcome, CollectionOutcome.SUCCESS)
                rows = self.artifacts(result)
                for guest, start, end, size, unit, state in (
                    (101, 2000, 2100, sizes[0], units[0], "stopped"),
                    (102, 2200, 2300, sizes[1], units[1], "running"),
                ):
                    row = rows[guest]
                    self.assertEqual(row["started_at"], instant(start).isoformat())
                    self.assertEqual(row["ended_at"], instant(end).isoformat())
                    self.assertEqual(row["state_observed_at"], instant(start).isoformat())
                    self.assertEqual(row["guest_state_at_backup"], state)
                    self.assertEqual(row["backup_size_bytes"], size)
                    self.assertEqual(row["size_source_unit"], unit)
                    self.assertEqual(row["log_time_offset_minutes"], offset)
                    self.assertIsNone(row["start_time_reason"])
                    self.assertIsNone(row["end_time_reason"])
                exact = self.artifacts(self.collect(group_pages=(filename,)))
                self.assertEqual(exact[101]["backup_size_bytes"], 2097168)
                self.assertEqual(exact[102]["backup_size_bytes"], 0)
                self.assertEqual(exact[101]["size_source_unit"], "bytes")

    def test_every_size_spelling_spacing_and_decimal_form(self) -> None:
        factors = {"B": 1, "KB": 1000, "MB": 1000000, "GB": 1000000000, "TB": 1000000000000,
                   "KiB": 1024, "MiB": 1048576, "GiB": 1073741824, "TiB": 1099511627776}
        for unit, factor in factors.items():
            for space in ("", " "):
                for number, expected in (("2", 2 * factor), ("2.00", 2 * factor), ("0", 0)):
                    with self.subTest(unit=unit, space=space, number=number):
                        rows = [dict(row, t=f"INFO: archive file size: {number}{space}{unit}") if row["n"] == 6 else row
                                for row in self.rows("artifact_local_style_log.json")]
                        record = self.enrich(rows=rows, metadata=[])[101]
                        self.assertEqual(record["backup_size_bytes"], expected)
                        self.assertIs(type(record["backup_size_bytes"]), int)
                        self.assertEqual(record["size_source_unit"], unit)
                        self.assertEqual(record["size_basis"], "archive")
                        self.assertIsNone(record["size_reason"])
        for unit, factor in factors.items():
            if unit == "B":
                continue  # Noninteger bytes remain unknown, tested separately.
            rows = [dict(row, t=f"INFO: archive file size: 1.5{unit}") if row["n"] == 6 else row
                    for row in self.rows("artifact_local_style_log.json")]
            self.assertEqual(self.enrich(rows=rows, metadata=[])[101]["backup_size_bytes"], factor * 3 // 2)

    def local_times(self, minutes: int) -> list[dict]:
        rows = self.rows("artifact_local_style_log.json")
        for row, epoch, prefix in ((1, 2000, "started"), (7, 2100, "finished"),
                                   (9, 2200, "started"), (15, 2300, "finished")):
            local = (instant(epoch) + timedelta(minutes=minutes)).replace(tzinfo=None)
            rows[row] = dict(rows[row], t=f"INFO: Backup {prefix} at {local.isoformat(sep=' ')}")
        return rows

    def task_window(self, start: int | None, end: int | None) -> Observation:
        values = dict(self.task.values, started_at=instant(start).isoformat() if start is not None else None,
                      ended_at=instant(end).isoformat() if end is not None else None)
        return replace(self.task, values=tuple(values.items()))

    def test_all_permitted_offsets_anchor_without_local_timezone_lookup(self) -> None:
        # Negative offsets cross the date boundary in these synthetic logs.
        with patch("time.localtime", side_effect=AssertionError("no local timezone lookup")), \
                patch("time.mktime", side_effect=AssertionError("no local timezone lookup")):
            for minutes in range(-840, 841, 30):
                with self.subTest(minutes=minutes):
                    rows = self.enrich(rows=self.local_times(minutes), task=self.task_window(2000, 2300))
                    self.assertEqual(rows[101]["started_at"], instant(2000).isoformat())
                    self.assertEqual(rows[102]["ended_at"], instant(2300).isoformat())
                    self.assertEqual(rows[101]["log_time_offset_minutes"], minutes)
                    self.assertEqual(rows[101]["guest_state_at_backup"], "stopped")

    def test_ambiguous_offsets_keep_times_and_state_unknown(self) -> None:
        rows = self.enrich(rows=self.local_times(120), task=self.task_window(1000, 5000))
        for row in rows.values():
            self.assertIsNone(row["started_at"])
            self.assertIsNone(row["ended_at"])
            self.assertIsNone(row["log_time_offset_minutes"])
            self.assertEqual(row["guest_state_at_backup"], "unknown")
            self.assertEqual(row["state_reason"], "ambiguous_log_time_offset")
            self.assertEqual(row["start_time_reason"], "ambiguous_log_time_offset")
            self.assertEqual(row["end_time_reason"], "ambiguous_log_time_offset")

    def test_task_wide_offset_uses_all_guests_instead_of_individual_guesses(self) -> None:
        rows = self.local_times(120)
        rows[9] = dict(rows[9], t="INFO: Backup started at 1970-01-01 03:10:00")
        rows[15] = dict(rows[15], t="INFO: Backup finished at 1970-01-01 03:11:40")
        task = self.task_window(2000, 4400)
        for section in (rows[:8], rows[8:]):
            single = next(iter(self.enrich(rows=section, task=task).values()))
            self.assertEqual(single["state_reason"], "ambiguous_log_time_offset")
        together = self.enrich(rows=rows, task=task)
        self.assertEqual(together[101]["started_at"], instant(2000).isoformat())
        self.assertEqual(together[102]["started_at"], instant(4200).isoformat())
        self.assertTrue(all(row["log_time_offset_minutes"] == 120 for row in together.values()))
        # Each guest fits separately but requires a different offset: reject both.
        conflicting = self.local_times(120)[:8] + self.local_times(150)[8:]
        for row in self.enrich(rows=conflicting).values():
            self.assertEqual(row["state_reason"], "inconsistent_log_time_offset")

    def test_unsupported_offsets_missing_windows_and_inconsistent_times(self) -> None:
        for minutes in (-900, -855, -15, 15, 855, 900):
            with self.subTest(minutes=minutes):
                row = self.enrich(rows=self.local_times(minutes))[101]
                self.assertIsNone(row["started_at"])
                self.assertEqual(row["state_reason"], "inconsistent_log_time_offset")
        for start, end, reason in ((None, 2700, "missing_task_time_window"), (2000, None, "missing_task_time_window"),
                                   (2700, 2000, "invalid_task_time_window"), (2000, 11000, "invalid_task_time_window")):
            row = self.enrich(rows=self.local_times(120), task=self.task_window(start, end))[101]
            self.assertEqual(row["state_reason"], reason)
        rows = self.local_times(120)
        rows[7] = dict(rows[7], t="INFO: Backup finished at 1970-01-01 02:38:00")
        rows[1] = dict(rows[1], t="INFO: Backup started at 1970-01-01 02:39:00")
        self.assertEqual(self.enrich(rows=rows)[101]["state_reason"], "inconsistent_log_time_offset")

    def test_aware_times_remain_usable_when_local_anchoring_would_be_ambiguous(self) -> None:
        rows = self.enrich(rows=self.rows("artifact_offset_style_log.json"), task=self.task_window(1000, 5000))
        self.assertEqual(rows[101]["started_at"], instant(2000).isoformat())
        self.assertEqual(rows[101]["guest_state_at_backup"], "stopped")
        self.assertIsNone(rows[101]["log_time_offset_minutes"])

    def test_anchored_start_preserves_historical_freshness_and_stop_mode_rules(self) -> None:
        rows = [dict(row, t="INFO: stopping virtual guest") if row["n"] == 11 else row
                for row in self.local_times(120)]
        rows.insert(12, {"n": 100, "t": "INFO: status = stopped"})
        row = self.enrich(rows=rows)[102]
        self.assertEqual(row["state_reason"], "backup_transition")
        for at, reason in ((399, "stale_state"), (2201, "later_state")):
            row = self.enrich(rows=rows, history=(self.history(at, "stopped", guest=102),))[102]
            self.assertEqual(row["state_reason"], reason)
        row = self.enrich(rows=rows, history=(self.history(2199, "running", guest=102),))[102]
        self.assertEqual(row["guest_state_at_backup"], "running")


if __name__ == "__main__":
    unittest.main()
