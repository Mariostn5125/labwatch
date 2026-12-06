"""Exercise live adapter contracts without a network or local telemetry tools."""

import errno
from dataclasses import replace
from http.client import BadStatusLine
from pathlib import Path
import os
import socket
import ssl
import sys
from tempfile import TemporaryDirectory
import traceback
import unittest
from unittest.mock import patch

from labwatch.collectors.base import Command, HTTPRequest, IOFailure
from labwatch.collectors.production import DirectHTTPTransport, LocalSubprocessRunner
from labwatch.models import ErrorCode


ROOT = Path(__file__).resolve().parents[1]
AUTHORIZATION = "PVEAPIToken=sample-reader@sample-realm!sample-token=synthetic-fixture"  # privacy-gate: allow


class HTTPTransportTest(unittest.TestCase):
    def setUp(self) -> None:
        for operation in ("socket.socket", "socket.getaddrinfo"):
            blocked = self.enterContext(patch(operation, side_effect=AssertionError("unexpected network I/O")))
            self.addCleanup(blocked.assert_not_called)
        self.connect = self.enterContext(patch("labwatch.collectors.production.HTTPSConnection"))
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.context_factory = self.enterContext(patch(
            "labwatch.collectors.production.ssl.create_default_context", return_value=self.context,
        ))
        self.connection = self.connect.return_value
        self.response = self.connection.getresponse.return_value.__enter__.return_value
        self.response.length = 0
        self.response.status = 302
        self.response.read.return_value = b"sample"
        self.request = HTTPRequest(
            "GET", "https://example.com:8006/sample path?limit=1", (("Authorization", AUTHORIZATION),),
            timeout_seconds=2.5, max_response_bytes=6,
        )

    def test_direct_https_uses_default_verification_and_keeps_initial_status(self) -> None:
        response = DirectHTTPTransport().request(self.request)
        self.context_factory.assert_called_once_with()
        self.connect.assert_called_once_with("example.com:8006", timeout=2.5, context=self.context)
        self.assertTrue(self.context.check_hostname)
        self.assertEqual(self.context.verify_mode, ssl.CERT_REQUIRED)
        self.connection.request.assert_called_once_with(
            "GET", "/sample%20path?limit=1", body=None, headers={"authorization": AUTHORIZATION},
        )
        self.response.read.assert_called_once_with(7)
        self.connection.close.assert_called_once()
        self.assertEqual((response.status_code, response.body), (302, b"sample"))
        self.assertGreaterEqual(response.elapsed_ms, 0)

    def test_custom_ca_is_passed_to_the_verifying_context_factory(self) -> None:
        ca_file = ROOT / "tests/fixtures/sample-ca.pem"
        response = DirectHTTPTransport().request(replace(self.request, ca_file=ca_file))
        self.context_factory.assert_called_once_with(cafile=ca_file)
        self.connect.assert_called_once_with("example.com:8006", timeout=2.5, context=self.context)
        self.assertTrue(self.context.check_hostname)
        self.assertEqual(self.context.verify_mode, ssl.CERT_REQUIRED)
        self.assertEqual(response.status_code, 302)

    def test_unavailable_ca_fails_before_connecting(self) -> None:
        self.context_factory.side_effect = FileNotFoundError("synthetic private path")
        with self.assertRaises(IOFailure) as caught:
            DirectHTTPTransport().request(replace(self.request, ca_file=ROOT / "sample-ca.pem"))
        self.assertEqual(caught.exception.code, ErrorCode.TLS)
        self.assertIsNone(caught.exception.__context__)
        self.connect.assert_not_called()

    def test_oversized_and_truncated_bodies_fail_safely(self) -> None:
        for body, remaining, code in ((b"sample+", 0, ErrorCode.RESPONSE_TOO_LARGE),
                                      (b"short", 1, ErrorCode.INVALID_RESPONSE)):
            with self.subTest(code=code):
                self.response.read.return_value = body
                self.response.length = remaining
                with self.assertRaises(IOFailure) as caught:
                    DirectHTTPTransport().request(self.request)
                self.assertEqual(caught.exception.code, code)
        self.assertEqual(self.connection.close.call_count, 2)

    def test_exception_codes_and_tracebacks_are_safe(self) -> None:
        for error, code in (
            (ssl.SSLCertVerificationError(AUTHORIZATION), ErrorCode.TLS),
            (socket.gaierror(AUTHORIZATION), ErrorCode.DNS),
            (ConnectionRefusedError(AUTHORIZATION), ErrorCode.CONNECTION_REFUSED),
            (OSError(errno.ENETUNREACH, AUTHORIZATION), ErrorCode.CONNECTION),
            (TimeoutError(AUTHORIZATION), ErrorCode.TIMEOUT),
            (BadStatusLine(AUTHORIZATION), ErrorCode.INVALID_RESPONSE),
            (ValueError(AUTHORIZATION), ErrorCode.INVALID_RESPONSE),
        ):
            with self.subTest(code=code), self.assertRaises(IOFailure) as caught:
                self.connection.request.side_effect = error
                DirectHTTPTransport().request(self.request)
            self.assertEqual(caught.exception.code, code)
            self.assertNotIn(AUTHORIZATION, "".join(traceback.format_exception(caught.exception)))
            self.assertIsNone(caught.exception.__context__)

    def test_only_unauthenticated_requests_use_plain_http(self) -> None:
        with patch("labwatch.collectors.production.HTTPConnection", return_value=self.connection) as connect:
            response = DirectHTTPTransport().request(HTTPRequest("GET", "http://192.0.2.10/health"))
            with self.assertRaises(IOFailure) as caught:
                DirectHTTPTransport().request(HTTPRequest("GET", "http://example.com/", self.request.headers))
        self.assertEqual(response.status_code, 302)
        self.assertEqual(caught.exception.code, ErrorCode.INVALID_RESPONSE)
        connect.assert_called_once_with("192.0.2.10", timeout=10.0)
        self.connect.assert_not_called()


class SubprocessRunnerTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.script = directory / "sample_command.py"
        self.script.write_text("""
import os
import sys
import time

mode = sys.argv[1]
if mode == "wait":
    time.sleep(20)
elif mode == "oversize":
    while True:
        os.write(2, b"x" * 1024)
elif mode == "combined":
    os.write(1, b"aaa")
    os.write(2, b"bbb")
else:
    print(os.environ["LC_ALL"], os.environ.get("LABWATCH_TEST_PARENT", "missing"), sys.argv[2])
    print("sample stderr", file=sys.stderr)
    sys.exit(7 if mode == "fail" else 0)
""", encoding="utf-8")

    def command(self, mode: str, *, timeout: float = 2) -> Command:
        return Command((sys.executable, str(self.script), mode, "literal $argument;"), timeout_seconds=timeout)

    def test_argv_environment_and_nonzero_exit(self) -> None:
        with patch.dict(os.environ, {"LABWATCH_TEST_PARENT": "sample"}):
            runner = LocalSubprocessRunner()
            success = runner.run(self.command("success"))
            failed = runner.run(self.command("fail"))
        self.assertEqual((success.returncode, failed.returncode), (0, 7))
        self.assertEqual(success.stdout, b"C missing literal $argument;\n")
        self.assertEqual(failed.stderr, b"sample stderr\n")
        self.assertGreater(success.elapsed_ms, 0)

    def test_timeout_missing_binary_and_both_stream_limits(self) -> None:
        runner = LocalSubprocessRunner(max_output_bytes=5)
        for command, code in (
            (self.command("wait", timeout=0.1), ErrorCode.TIMEOUT),
            (Command((str(self.script.with_name("absent-binary")),)), ErrorCode.COMMAND_NOT_FOUND),
            (self.command("combined"), ErrorCode.RESPONSE_TOO_LARGE),
            (self.command("oversize"), ErrorCode.RESPONSE_TOO_LARGE),
        ):
            with self.subTest(code=code), self.assertRaises(IOFailure) as caught:
                runner.run(command)
            self.assertEqual(caught.exception.code, code)
        result = LocalSubprocessRunner(max_output_bytes=6).run(self.command("combined"))
        self.assertEqual((result.stdout, result.stderr), (b"aaa", b"bbb"))
