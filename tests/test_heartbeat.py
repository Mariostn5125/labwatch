"""Offline heartbeat delivery and external checker tests."""

from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from io import StringIO
import json
from pathlib import Path
import socket
import ssl
from tempfile import TemporaryDirectory
import traceback
import unittest
from unittest.mock import patch

from labwatch.cli import main
from labwatch.collectors.base import HTTPRequest, HTTPResponse, IOFailure
from labwatch.config import HeartbeatConfig, SecretFile, load_config
from labwatch.heartbeat import DeliveryResult, DeliveryStatus, RunResult, _HeartbeatTransport, deliver
from labwatch.models import ErrorCode
from labwatch.store import DataDirectoryLockedError, RawStore


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/config.toml"
NOW = datetime(2030, 2, 1, 18, tzinfo=UTC)
PATH_SEGMENT = "sample-opaque-path"
URL = f"https://example.com/heartbeat/{PATH_SEGMENT}"
TOKEN = "synthetic-heartbeat-opaque-value"  # privacy-gate: allow


type Reply = int | Exception | Callable[[HTTPRequest], HTTPResponse]


class FakeTransport:
    def __init__(self, *replies: Reply) -> None:
        self.replies = iter(replies)
        self.requests: list[HTTPRequest] = []

    def request(self, request: HTTPRequest) -> HTTPResponse:
        self.requests.append(request)
        reply = next(self.replies)
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, int):
            return HTTPResponse(reply, b"", 1.0)
        return reply(request)


@dataclass
class FakeClock:
    instant: datetime

    def now(self) -> datetime:
        return self.instant


@dataclass
class OutsideChecker:
    clock: FakeClock
    timeout: timedelta
    last_ping_at: datetime

    def receive(self, request: HTTPRequest) -> HTTPResponse:
        self.last_ping_at = self.clock.now()
        return HTTPResponse(204, b"", 1.0)

    def overdue(self) -> bool:
        return self.clock.now() - self.last_ping_at >= self.timeout


class HeartbeatTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.data_dir = self.directory / "sample-data"
        self.token_path = self.directory / PATH_SEGMENT
        self.config_path = self.directory / "config.toml"
        self.config_path.write_text(FIXTURE.read_text(encoding="utf-8").replace(
            'url = "https://example.com/heartbeat"', f'url = "{URL}"\ntoken_file = "{self.token_path.name}"',
        ), encoding="utf-8")
        self.config = load_config(self.config_path)
        self.run_result = RunResult("sample-run", NOW, True, True, True, True)
        self.delays: list[float] = []
        for operation in ("socket.socket.connect", "socket.getaddrinfo"):
            blocked = self.enterContext(patch(operation, side_effect=AssertionError("unexpected network I/O")))
            self.addCleanup(blocked.assert_not_called)

    def send(self, http: FakeTransport, result: RunResult | None = None) -> DeliveryResult:
        return deliver(self.config, result if result is not None else self.run_result,
                       http=http, sleep=self.delays.append)

    def test_sends_one_json_post_with_lazy_authorization(self) -> None:
        self.token_path.write_text(TOKEN + "\n", encoding="utf-8")
        http = FakeTransport(202)
        self.assertEqual(self.send(http), DeliveryResult(DeliveryStatus.SENT))
        (request,) = http.requests
        self.assertEqual((request.method, request.url, request.timeout_seconds), (
            "POST", URL, self.config.runtime.http_timeout_seconds,
        ))
        self.assertEqual(dict(request.headers), {
            "content-type": "application/json", "authorization": f"Bearer {TOKEN}",
        })
        assert request.body is not None
        self.assertEqual(json.loads(request.body), {"run_id": "sample-run", "completed_at": NOW.isoformat()})
        self.assertEqual(self.delays, [])
        for secret in (URL, PATH_SEGMENT, TOKEN):
            self.assertNotIn(secret, repr((self.config, request)))
        self.assertEqual([path.name for path in self.data_dir.iterdir()], [".write.lock"])
        self.assertEqual((self.data_dir / ".write.lock").read_bytes(), b"")

    def test_incomplete_or_disabled_runs_do_not_attempt_io(self) -> None:
        http = FakeTransport()
        with patch.object(SecretFile, "read", side_effect=AssertionError("unexpected credential read")) as read:
            for stage in ("collect", "check", "forecast", "alert", "report"):
                with self.subTest(stage=stage):
                    result = replace(self.run_result, **{f"{stage}_succeeded": False})
                    self.assertEqual(self.send(http, result), DeliveryResult(DeliveryStatus.SKIPPED_PARTIAL))
            failed = RunResult("sample-failed-run", NOW, False, False, False, False)
            self.assertEqual(self.send(http, failed), DeliveryResult(DeliveryStatus.SKIPPED_PARTIAL))
            for heartbeat in (HeartbeatConfig(), replace(self.config.heartbeat, enabled=False)):
                with self.subTest(config=heartbeat):
                    config = replace(self.config, heartbeat=heartbeat)
                    self.assertEqual(deliver(config, self.run_result, http=http),
                                     DeliveryResult(DeliveryStatus.DISABLED))
            read.assert_not_called()
        self.assertEqual(http.requests, [])
        self.assertFalse(self.data_dir.exists())

    def test_cli_help_report_check_and_demo_paths_never_ping(self) -> None:
        option = ["--config", str(self.config_path)]
        http = FakeTransport()
        with patch.object(SecretFile, "read", side_effect=AssertionError("unexpected credential read")) as read:
            for args, code in (([*option, "--help"], 0), ([*option, "demo"], 2)):
                with self.subTest(args=args), redirect_stdout(StringIO()), redirect_stderr(StringIO()):
                    with self.assertRaises(SystemExit) as caught:
                        main(args, clock=FakeClock(NOW), http=http)
                    self.assertEqual(caught.exception.code, code)
            with redirect_stdout(StringIO()), redirect_stderr(StringIO()):
                self.assertEqual(main(["report", *option], clock=FakeClock(NOW), http=http), 0)
                main(["check", *option], clock=FakeClock(NOW), http=http)
            read.assert_not_called()
        self.assertEqual(http.requests, [])

    def test_missing_and_unreadable_token_fail_safely(self) -> None:
        http = FakeTransport()
        output, errors = StringIO(), StringIO()
        with redirect_stdout(output), redirect_stderr(errors), self.assertNoLogs():
            missing = self.send(http)
            self.token_path.mkdir()  # A directory is unreadable as a token file even when running as root.
            unreadable = self.send(http)
        for result in (missing, unreadable):
            self.assertEqual(result, DeliveryResult(DeliveryStatus.FAILED, "token_unavailable"))
            self.assertNotIn(PATH_SEGMENT, repr(result))
        self.assertEqual(output.getvalue() + errors.getvalue(), "")
        self.assertEqual(http.requests, [])
        self.assertEqual(self.delays, [])

    def test_redirects_and_permanent_failures_take_one_attempt(self) -> None:
        self.token_path.write_text(TOKEN, encoding="utf-8")
        for reply, code in ((302, "http_302"), (307, "http_307"), (400, "http_400"), (401, "http_401"),
                            (404, "http_404"), (408, "http_408"), (ssl.SSLError(), "tls_error")):
            with self.subTest(code=code):
                http = FakeTransport(reply, 204)
                self.assertEqual(self.send(http), DeliveryResult(DeliveryStatus.FAILED, code))
                self.assertEqual(len(http.requests), 1)
                self.assertEqual(self.delays, [])

    def test_transient_failures_retry_with_the_same_post_and_token(self) -> None:
        self.token_path.write_text(TOKEN, encoding="utf-8")
        self.config = replace(self.config, runtime=replace(self.config.runtime, max_attempts=6))
        http = FakeTransport(TimeoutError(), ConnectionResetError(), socket.gaierror(), 429, 503, 204)

        def wait(delay: float) -> None:
            self.delays.append(delay)
            self.token_path.unlink(missing_ok=True)
            with self.assertRaises(DataDirectoryLockedError), RawStore(self.data_dir).write_lock():
                self.fail("delivery released the writer lock during retries")

        self.assertEqual(deliver(self.config, self.run_result, http=http, sleep=wait),
                         DeliveryResult(DeliveryStatus.SENT))
        self.assertEqual(self.delays, [1, 2, 4, 8, 16])
        self.assertEqual(http.requests, [http.requests[0]] * 6)
        with RawStore(self.data_dir).write_lock():
            self.assertFalse(self.token_path.exists())

    def test_retry_limit_and_backoff_cap(self) -> None:
        self.config = replace(self.config, heartbeat=replace(self.config.heartbeat, token_file=None),
                              runtime=replace(self.config.runtime, max_attempts=8))
        for reply, code in ((503, "http_503"), (429, "http_429"), (TimeoutError(), "timeout")):
            with self.subTest(code=code):
                self.delays.clear()
                http = FakeTransport(*([reply] * 8), 204)
                self.assertEqual(self.send(http), DeliveryResult(DeliveryStatus.FAILED, code))
                self.assertEqual(len(http.requests), 8)
                self.assertEqual(self.delays, [1, 2, 4, 8, 16, 30, 30])

    def test_lock_contention_is_an_operational_failure_before_reading_token(self) -> None:
        http = FakeTransport()
        with RawStore(self.data_dir).write_lock(), patch.object(SecretFile, "read") as read:
            result = self.send(http)
            read.assert_not_called()
        self.assertEqual(result, DeliveryResult(DeliveryStatus.FAILED, "data_directory_locked"))
        self.assertEqual(http.requests, [])

    def test_transport_exception_redirect_and_response_body_do_not_leak_secrets(self) -> None:
        self.token_path.write_text(TOKEN, encoding="utf-8")
        query = "sample-opaque-query"
        echo = f"{URL}?{query} {TOKEN}"
        output, errors = StringIO(), StringIO()
        response = HTTPResponse(307, echo.encode(), 1.0, (("Location", f"{URL}?{query}"),))
        with redirect_stdout(output), redirect_stderr(errors), self.assertNoLogs():
            rejected = self.send(FakeTransport(ValueError(echo), 204))
            redirected = self.send(FakeTransport(lambda request: response, 204))
        self.assertEqual(rejected, DeliveryResult(DeliveryStatus.FAILED, "invalid_response"))
        self.assertEqual(redirected, DeliveryResult(DeliveryStatus.FAILED, "http_307"))
        for secret in (URL, PATH_SEGMENT, query, TOKEN):
            self.assertNotIn(secret, repr((rejected, redirected)) + output.getvalue() + errors.getvalue())

    def test_direct_https_uses_only_status_and_closes_without_following_redirect(self) -> None:
        self.token_path.write_text(TOKEN, encoding="utf-8")
        with patch("labwatch.heartbeat.HTTPSConnection") as connect:
            connection = connect.return_value
            response = connection.getresponse.return_value.__enter__.return_value
            response.status = 308
            result = deliver(self.config, self.run_result, sleep=self.delays.append)
            connect.assert_called_once_with("example.com", timeout=self.config.runtime.http_timeout_seconds)
            connection.request.assert_called_once()
            self.assertEqual(connection.request.call_args.args, ("POST", f"/heartbeat/{PATH_SEGMENT}"))
            connection.close.assert_called_once_with()
            response.read.assert_not_called()
            response.getheader.assert_not_called()
        self.assertEqual(result, DeliveryResult(DeliveryStatus.FAILED, "http_308"))
        self.assertEqual(self.delays, [])

    def test_direct_private_http_skips_partial_run_and_sends_completed_run_safely(self) -> None:
        self.config = replace(self.config, heartbeat=replace(
            self.config.heartbeat, url=f"http://[fd00::5]:8080/heartbeat/{PATH_SEGMENT}", allow_private_http=True,
        ))
        self.token_path.write_text(TOKEN, encoding="utf-8")
        output, errors = StringIO(), StringIO()
        with (patch("labwatch.heartbeat.HTTPConnection") as connect,
              patch("labwatch.heartbeat.HTTPSConnection") as tls_connect,
              redirect_stdout(output), redirect_stderr(errors), self.assertNoLogs()):
            partial = replace(self.run_result, check_succeeded=False)
            with patch.object(SecretFile, "read") as read:
                self.assertEqual(deliver(self.config, partial), DeliveryResult(DeliveryStatus.SKIPPED_PARTIAL))
                read.assert_not_called()
            connect.assert_not_called()

            connection = connect.return_value
            response = connection.getresponse.return_value.__enter__.return_value
            response.status = 204
            sent = deliver(self.config, self.run_result, sleep=self.delays.append)
            connect.assert_called_once_with("fd00::5", port=8080, timeout=self.config.runtime.http_timeout_seconds)
            connection.request.assert_called_once()
            self.assertEqual(connection.request.call_args.args, ("POST", f"/heartbeat/{PATH_SEGMENT}"))
            self.assertEqual(connection.request.call_args.kwargs["headers"]["authorization"], f"Bearer {TOKEN}")
            connection.close.assert_called_once_with()
            response.read.assert_not_called()

            connection.request.side_effect = ValueError(TOKEN)
            failed = deliver(self.config, self.run_result, sleep=self.delays.append)
            tls_connect.assert_not_called()
        self.assertEqual(sent, DeliveryResult(DeliveryStatus.SENT))
        self.assertEqual(failed, DeliveryResult(DeliveryStatus.FAILED, "invalid_response"))
        self.assertEqual(self.delays, [])
        self.assertNotIn(TOKEN, repr((sent, failed)) + output.getvalue() + errors.getvalue())

    def test_direct_transport_exception_text_and_chain_are_safe(self) -> None:
        request = HTTPRequest("POST", URL, (("Authorization", f"Bearer {TOKEN}"),))
        query = "sample-opaque-query"
        with patch("labwatch.heartbeat.HTTPSConnection") as connect, self.assertRaises(IOFailure) as caught:
            connect.return_value.request.side_effect = TimeoutError(f"{URL}?{query} {TOKEN}")
            _HeartbeatTransport().request(request)
        self.assertEqual(caught.exception.code, ErrorCode.TIMEOUT)
        self.assertIsNone(caught.exception.__context__)
        text = "".join(traceback.format_exception(caught.exception))
        for secret in (URL, PATH_SEGMENT, query, TOKEN):
            self.assertNotIn(secret, text)

    def test_outside_checker_detects_absence_after_scheduler_stops(self) -> None:
        self.config = replace(self.config, heartbeat=replace(self.config.heartbeat, token_file=None))
        cadence = timedelta(seconds=self.config.runtime.collection_interval_seconds)
        grace = timedelta(minutes=5)  # The external checker example in the design.
        clock = FakeClock(NOW)
        checker = OutsideChecker(clock, cadence + grace, NOW)
        http = FakeTransport(checker.receive, checker.receive, checker.receive)
        for number in range(3):
            clock.instant = NOW + number * cadence
            self.assertFalse(checker.overdue())
            run = replace(self.run_result, run_id=f"sample-run-{number}", completed_at=clock.now())
            self.assertEqual(self.send(http, run), DeliveryResult(DeliveryStatus.SENT))
            self.assertNotIn("authorization", dict(http.requests[-1].headers))
        self.assertEqual(len(http.requests), 3)
        clock.instant += cadence
        self.assertFalse(checker.overdue())
        clock.instant += grace - timedelta(seconds=1)
        self.assertFalse(checker.overdue())
        clock.instant += timedelta(seconds=1)
        self.assertTrue(checker.overdue())
        clock.instant += cadence
        self.assertTrue(checker.overdue())
