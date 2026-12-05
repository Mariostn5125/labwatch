"""Smoke coverage for the public command-line interface."""

import subprocess
import sys
import unittest


class CLISmokeTest(unittest.TestCase):
    def test_cli_entry_point(self) -> None:
        commands = ("collect", "check", "forecast", "alert", "report")
        help_result = subprocess.run(
            [sys.executable, "-m", "labwatch", "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(help_result.returncode, 0, help_result.stderr)
        self.assertIn("usage: labwatch", help_result.stdout)
        for command in commands:
            with self.subTest(command=command):
                self.assertIn(command, help_result.stdout)
                result = subprocess.run(
                    [sys.executable, "-m", "labwatch", command],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(result.returncode, 2)
                if command in ("check", "forecast"):
                    message = f"{command} requires --config"
                else:
                    message = f"{command} is not implemented yet"
                self.assertIn(message, result.stderr)
