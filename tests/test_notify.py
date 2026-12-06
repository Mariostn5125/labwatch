"""Offline tests for alert delivery, persistence, and cooldowns."""

from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb

from labwatch.cli import main
from labwatch.collectors.base import CollectionContext, FixedClock, FixtureRunner, HTTPRequest, HTTPResponse, IOFailure
from labwatch.collectors.http import HTTPCollector
from labwatch.config import AlertConfig, AlertKind, SecretFile, load_config
from labwatch.models import ErrorCode
from labwatch.notify import DeliveryResult, run
from labwatch.store import DataDirectoryLockedError, RawStore


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/config.toml"
NOW = datetime(2030, 2, 1, 18, tzinfo=UTC)
TICK = timedelta(microseconds=1)
COOLDOWN = timedelta(seconds=60)
SERVICE = "sample-service"
KEY = f"service_availability/{SERVICE}"


type Reply = int | BaseException | Callable[[HTTPRequest], HTTPResponse]


class FakeTransport:
    def __init__(self, *replies: Reply) -> None:
        self.replies = iter(replies)
        self.requests: list[HTTPRequest] = []

    def request(self, request: HTTPRequest) -> HTTPResponse:
        self.requests.append(request)
        reply = next(self.replies)
        if isinstance(reply, BaseException):
            raise reply
        if isinstance(reply, int):
            return HTTPResponse(reply, b"", 3.0)
        return reply(request)


class NotifyTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.store = RawStore(self.directory)
        config = load_config(FIXTURE)
        rule = AlertConfig("service-state", AlertKind.SERVICE_DOWN, SERVICE, int(COOLDOWN.total_seconds()))
        self.config = replace(config, runtime=replace(config.runtime, data_dir=self.directory), alerts=(rule,),
                              ntfy=replace(config.ntfy, base_url="https://example.com/notify/"))
        self.delays: list[float] = []
        self.sequence = 0
        self.enterContext(patch("socket.socket.connect", side_effect=AssertionError("unexpected network I/O")))

    def probe(self, at: datetime, status: int) -> None:
        self.sequence += 1
        run_id = f"sample-delivery-run-{self.sequence}"
        context = CollectionContext(run_id, self.config, FixedClock(at), FakeTransport(status), FixtureRunner(()))
        with self.store.start_run(run_id, started_at=at, expected_collectors=("http",), record_details=True) as raw:
            raw.write_result(HTTPCollector().collect(context))
            raw.finish(at)

    def deliver(self, http: FakeTransport | None = None, at: datetime = NOW) -> DeliveryResult:
        return run(self.config, http=http, clock=FixedClock(at), sleep=self.delays.append)

    def rows(self, query: str) -> list[tuple]:
        with duckdb.connect(str(self.directory / "state.duckdb"), config={
            "autoinstall_known_extensions": "false", "TimeZone": "UTC",
        }) as db:
            return db.execute(query).fetchall()

    def test_commits_pending_before_post_and_records_only_accepted_delivery(self) -> None:
        self.probe(NOW, 503)
        pending = []

        def accept(request: HTTPRequest) -> HTTPResponse:
            pending.extend(self.rows("""
                SELECT incident_key, payload_hash, delivery_id, sent_at FROM alert_outbox
            """))
            return HTTPResponse(202, b"", 3.0)

        http = FakeTransport(accept)
        self.assertEqual(self.deliver(http), DeliveryResult(1, 0, ()))
        (request,) = http.requests
        self.assertEqual((request.method, request.url, request.timeout_seconds),
                         ("POST", "https://example.com/notify/sample-topic", 10))
        headers = dict(request.headers)
        self.assertEqual(headers, {
            "content-type": "text/plain; charset=utf-8",
            "title": f"Labwatch: Service availability - {SERVICE}",
            "priority": "4",
        })
        (key, payload_hash, delivery_id, sent_at), = pending
        self.assertEqual((key, sent_at), (KEY, None))
        assert request.body is not None
        body = request.body.decode()
        self.assertIn(f"service-state (service_down) on {SERVICE}", body)
        self.assertIn("status_code=503", body)
        self.assertIn(NOW.isoformat(), body)
        content, delivery = body.split("\n\n")
        self.assertEqual(delivery, f"Delivery ID: {delivery_id}\n")
        self.assertEqual(
            payload_hash, sha256(json.dumps([headers["title"], 4, content]).encode("utf-8")).hexdigest(),
        )
        self.assertEqual(self.rows("SELECT delivery_id, sent_at, last_error FROM alert_outbox"),
                         [(delivery_id, NOW, None)])
        self.assertEqual(self.rows("SELECT * FROM alert_state"), [(KEY, True, NOW, NOW)])

    def test_transient_failures_retry_with_the_same_message(self) -> None:
        self.probe(NOW, 503)
        self.config = replace(self.config, runtime=replace(self.config.runtime, max_attempts=6))
        http = FakeTransport(IOFailure(ErrorCode.TIMEOUT), TimeoutError(), ConnectionResetError(), 429, 503, 204)
        self.assertEqual(self.deliver(http), DeliveryResult(1, 0, ()))
        self.assertEqual(self.delays, [1, 2, 4, 8, 16])
        self.assertEqual(http.requests, [http.requests[0]] * 6)
        self.assertEqual(self.rows("SELECT sent_at, last_error FROM alert_outbox"), [(NOW, None)])

    def test_attempt_limit_and_backoff_cap_leave_pending_for_the_next_run(self) -> None:
        self.probe(NOW, 503)
        self.config = replace(self.config, runtime=replace(self.config.runtime, max_attempts=9))
        http = FakeTransport(*([503] * 9))
        result = self.deliver(http)
        self.assertEqual((result.sent, result.suppressed), (0, 0))
        (failure,) = result.failures
        self.assertEqual(failure.code, "http_503")
        self.assertEqual(len(http.requests), 9)
        self.assertEqual(self.delays, [1, 2, 4, 8, 16, 30, 30, 30])
        self.assertEqual(self.rows("SELECT delivery_id, sent_at, last_error FROM alert_outbox"),
                         [(failure.delivery_id, None, "http_503")])
        later = NOW + TICK
        # A newer evaluation can contain different evidence while the committed message is pending.
        self.probe(later, 500)
        retry = FakeTransport(201)
        self.assertEqual(self.deliver(retry, later), DeliveryResult(1, 0, ()))
        self.assertEqual(retry.requests, [http.requests[0]])
        self.assertEqual(self.rows("SELECT delivery_id, sent_at, last_error FROM alert_outbox"),
                         [(failure.delivery_id, later, None)])

    def test_permanent_failures_take_one_attempt_each_and_keep_pending(self) -> None:
        self.probe(NOW, 503)
        for status in (401, 403, 404, 307):
            with self.subTest(status=status):
                http = FakeTransport(status)
                result = self.deliver(http)
                (failure,) = result.failures
                self.assertEqual(failure.code, f"http_{status}")
                self.assertEqual(len(http.requests), 1)
                self.assertEqual(self.delays, [])
                self.assertEqual(self.rows("SELECT last_sent_at FROM alert_state"), [(None,)])
                self.assertEqual(self.rows("SELECT delivery_id, sent_at, last_error FROM alert_outbox"),
                                 [(failure.delivery_id, None, f"http_{status}")])

    def test_direct_private_http_sends_token_without_following_redirects_or_logging_it(self) -> None:
        token = "synthetic-ntfy-opaque-value"  # privacy-gate: allow
        token_path = self.directory / "sample-ntfy-credential.txt"
        token_path.write_text(token, encoding="utf-8")
        self.config = replace(self.config, ntfy=replace(
            self.config.ntfy, base_url="http://10.0.0.5/notify/", allow_private_http=True,  # privacy-gate: allow
            token_file=SecretFile(token_path),
        ))
        self.probe(NOW, 503)
        output, errors = StringIO(), StringIO()
        with (patch("labwatch.notify.HTTPConnection") as connect,
              patch("labwatch.notify.HTTPSConnection") as tls_connect,
              redirect_stdout(output), redirect_stderr(errors), self.assertNoLogs()):
            connection = connect.return_value
            response = connection.getresponse.return_value.__enter__.return_value
            response.status = 307
            redirected = self.deliver()
            connect.assert_called_once_with("10.0.0.5", port=80, timeout=self.config.runtime.http_timeout_seconds)  # privacy-gate: allow
            connection.request.assert_called_once()
            self.assertEqual(connection.request.call_args.args, ("POST", "/notify/sample-topic"))
            self.assertEqual(connection.request.call_args.kwargs["headers"]["authorization"], f"Bearer {token}")
            connection.close.assert_called_once_with()
            response.read.assert_not_called()
            response.getheader.assert_not_called()

            connection.request.side_effect = ValueError(token)
            failed = self.deliver()
            self.assertEqual(self.rows("SELECT last_error FROM alert_outbox"), [("invalid_response",)])
            connection.request.side_effect = None
            response.status = 204
            self.assertEqual(self.deliver(), DeliveryResult(1, 0, ()))
            tls_connect.assert_not_called()
        self.assertEqual(redirected.failures[0].code, "http_307")
        self.assertEqual(failed.failures[0].code, "invalid_response")
        self.assertEqual(self.delays, [])
        self.assertNotIn(token, repr((redirected, failed)) + output.getvalue() + errors.getvalue())

    def test_restart_after_acceptance_replays_the_same_delivery_id(self) -> None:
        self.probe(NOW, 503)
        first = FakeTransport(200)
        with patch("labwatch.notify._record_sent", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            self.deliver(first)
        (delivery_id, sent_at), = self.rows("SELECT delivery_id, sent_at FROM alert_outbox")
        self.assertIsNone(sent_at)

        restarted = FakeTransport(200)
        later = NOW + TICK
        self.assertEqual(self.deliver(restarted, later), DeliveryResult(1, 0, ()))
        self.assertEqual(restarted.requests, first.requests)
        self.assertEqual(self.rows("SELECT delivery_id, sent_at FROM alert_outbox"), [(delivery_id, later)])

    def test_cooldown_starts_on_success_and_survives_changed_rule_and_analytics_replacement(self) -> None:
        self.probe(NOW, 503)
        accepted_at = NOW + timedelta(seconds=5)

        class SendClock:
            def __init__(self) -> None:
                self.instant = NOW

            def now(self) -> datetime:
                return self.instant

        clock = SendClock()

        def accept(request: HTTPRequest) -> HTTPResponse:
            clock.instant = accepted_at
            return HTTPResponse(200, b"", 3.0)

        first = FakeTransport(accept)
        self.assertEqual(run(self.config, http=first, clock=clock), DeliveryResult(1, 0, ()))
        original_id, = self.rows("SELECT delivery_id FROM alert_outbox")[0]
        self.assertEqual(self.rows("SELECT last_sent_at FROM alert_state"), [(accepted_at,)])
        (self.directory / "analytics.duckdb").unlink()
        self.config = replace(self.config, alerts=(replace(self.config.alerts[0], id="renamed-rule"),))
        self.probe(accepted_at + TICK, 500)

        not_due = FakeTransport()
        self.assertEqual(self.deliver(not_due, accepted_at + COOLDOWN - TICK), DeliveryResult(0, 1, ()))
        self.assertEqual(not_due.requests, [])
        due = FakeTransport(200)
        later = accepted_at + COOLDOWN + TICK
        self.assertEqual(self.deliver(due, later), DeliveryResult(1, 0, ()))
        self.assertIn(b"renamed-rule", due.requests[0].body)
        self.assertIn(b"status_code=500", due.requests[0].body)
        rows = self.rows("SELECT delivery_id, sent_at FROM alert_outbox ORDER BY sent_at")
        self.assertEqual([at for _, at in rows], [accepted_at, later])
        self.assertNotEqual(rows[1][0], original_id)

    def test_resolve_and_reopen_still_suppresses_until_exact_boundary(self) -> None:
        self.probe(NOW, 503)
        self.assertEqual(self.deliver(FakeTransport(200)), DeliveryResult(1, 0, ()))
        self.probe(NOW + TICK, 200)
        http = FakeTransport()
        self.assertEqual(self.deliver(http, NOW + TICK), DeliveryResult(0, 0, ()))
        self.assertEqual(self.rows("SELECT active, last_seen_at, last_sent_at FROM alert_state"),
                         [(False, NOW, NOW)])
        self.probe(NOW + 2 * TICK, 503)
        self.assertEqual(self.deliver(http, NOW + 2 * TICK), DeliveryResult(0, 1, ()))
        self.assertEqual(http.requests, [])
        self.assertEqual(self.rows("SELECT active, last_seen_at, last_sent_at FROM alert_state"),
                         [(True, NOW + 2 * TICK, NOW)])
        self.assertEqual(self.deliver(FakeTransport(200), NOW + COOLDOWN), DeliveryResult(1, 0, ()))

    def test_pending_delivery_can_retry_after_the_incident_resolves(self) -> None:
        self.probe(NOW, 503)
        denied = FakeTransport(401)
        self.assertEqual(len(self.deliver(denied).failures), 1)
        self.probe(NOW + TICK, 200)
        accepted = FakeTransport(200)
        self.assertEqual(self.deliver(accepted, NOW + TICK), DeliveryResult(1, 0, ()))
        self.assertEqual(accepted.requests, denied.requests)
        self.assertEqual(self.rows("SELECT active, last_sent_at FROM alert_state"), [(False, NOW + TICK)])

    def test_monitoring_incident_uses_same_outbox_and_cooldown(self) -> None:
        self.config = replace(self.config, alerts=(
            AlertConfig("source-stale", AlertKind.DATA_STALE, "source/http", 45, max_age_seconds=10),
            AlertConfig("service-stale", AlertKind.DATA_STALE, SERVICE, 60, max_age_seconds=10),
        ))
        self.assertEqual(self.deliver(FakeTransport()), DeliveryResult(0, 0, ()))
        later = NOW + timedelta(seconds=11)
        http = FakeTransport(403)
        self.assertEqual(len(self.deliver(http, later).failures), 1)
        self.assertEqual(self.rows("SELECT last_sent_at FROM alert_state"), [(None,)])
        body = http.requests[0].body
        self.assertIn(b"source-stale (data_stale) on source/http", body)
        self.assertIn(b"service-stale (data_stale) on sample-service", body)
        self.assertIn(NOW.isoformat().encode(), body)
        self.assertEqual(self.deliver(FakeTransport(200), later + TICK), DeliveryResult(1, 0, ()))
        silent = FakeTransport()
        self.assertEqual(self.deliver(silent, later + timedelta(seconds=46)), DeliveryResult(0, 1, ()))
        self.assertEqual(silent.requests, [])
        self.assertEqual(self.rows("SELECT incident_key FROM alert_outbox"), [("monitoring/source/http",)])

    def test_one_failed_incident_does_not_block_an_independent_delivery(self) -> None:
        self.config = replace(self.config, alerts=(
            *self.config.alerts,
            AlertConfig("source-stale", AlertKind.DATA_STALE, "source/zfs", 60, max_age_seconds=10),
        ))
        self.assertEqual(self.deliver(FakeTransport()), DeliveryResult(0, 0, ()))
        later = NOW + timedelta(seconds=11)
        self.probe(later, 503)
        http = FakeTransport(403, 200)
        result = self.deliver(http, later)
        self.assertEqual((result.sent, result.suppressed), (1, 0))
        self.assertEqual([failure.code for failure in result.failures], ["http_403"])
        self.assertIn(b"source-stale", http.requests[0].body)
        self.assertIn(b"service-state", http.requests[1].body)
        self.assertEqual(self.rows("SELECT last_sent_at FROM alert_state ORDER BY incident_key"), [(None,), (later,)])

    def test_lock_blocks_refresh_and_remains_held_during_delivery(self) -> None:
        self.probe(NOW, 503)
        blocked = FakeTransport()
        with self.store.write_lock(), self.assertRaises(DataDirectoryLockedError):
            self.deliver(blocked)
        self.assertFalse((self.directory / "analytics.duckdb").exists())
        self.assertFalse((self.directory / "state.duckdb").exists())

        def accept(request: HTTPRequest) -> HTTPResponse:
            with self.assertRaises(DataDirectoryLockedError):
                self.deliver(blocked)
            return HTTPResponse(200, b"", 3.0)

        self.assertEqual(self.deliver(FakeTransport(accept)), DeliveryResult(1, 0, ()))
        self.assertEqual(blocked.requests, [])

    def test_token_is_lazy_and_echoed_credentials_are_excluded(self) -> None:
        config_path = self.directory / "config.toml"
        token_path = self.directory / "sample-ntfy-credential.txt"
        config_path.write_text(FIXTURE.read_text(encoding="utf-8").replace(
            'data_dir = "sample-data"', 'data_dir = "."',
        ).replace("[ntfy]", f'[ntfy]\ntoken_file = "{token_path.name}"'), encoding="utf-8")
        self.config = replace(self.config, ntfy=replace(self.config.ntfy, token_file=SecretFile(token_path)))
        with patch.object(SecretFile, "read", side_effect=AssertionError("unexpected credential read")) as read:
            self.assertEqual(self.deliver(FakeTransport()), DeliveryResult(0, 0, ()))
        read.assert_not_called()
        self.probe(NOW, 503)

        output, errors = StringIO(), StringIO()
        args = ["alert", "--config", str(config_path)]
        with redirect_stdout(output), redirect_stderr(errors), self.assertRaises(SystemExit) as caught:
            main(args, clock=FixedClock(NOW), http=FakeTransport())
        self.assertEqual(caught.exception.code, 2)
        self.assertEqual(self.rows("SELECT sent_at FROM alert_outbox"), [(None,)])

        secret = "synthetic-ntfy-opaque-value"  # privacy-gate: allow
        token_path.write_text(secret + "\n", encoding="utf-8")
        authorization = f"Bearer {secret}"

        def reject(request: HTTPRequest) -> HTTPResponse:
            raise RuntimeError(dict(request.headers)["authorization"])

        echoed = FakeTransport(lambda request: HTTPResponse(403, dict(request.headers)["authorization"].encode(), 3.0))
        http = FakeTransport(reject)
        with redirect_stdout(output), redirect_stderr(errors):
            self.assertEqual(main(args, clock=FixedClock(NOW), http=echoed), 1)
            self.assertEqual(main(args, clock=FixedClock(NOW), http=http), 1)
        (request,) = http.requests
        self.assertEqual(dict(request.headers)["authorization"], authorization)
        self.assertIn("http_403", errors.getvalue())
        self.assertIn("transport_error", errors.getvalue())

        with redirect_stdout(output), redirect_stderr(errors):
            self.assertEqual(main(args, clock=FixedClock(NOW), http=FakeTransport(200)), 0)
        self.assertIn("1 sent, 0 suppressed, 0 failed", output.getvalue())
        for value in (secret, authorization):
            self.assertNotIn(value, errors.getvalue() + output.getvalue() + repr(request))
            for path in self.directory.glob("state.duckdb*"):
                self.assertNotIn(value.encode(), path.read_bytes())

        with patch.object(SecretFile, "read", side_effect=AssertionError("unexpected credential read")) as read:
            self.assertEqual(self.deliver(FakeTransport(), NOW + TICK), DeliveryResult(0, 1, ()))
        read.assert_not_called()
