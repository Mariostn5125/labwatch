"""Offline config, secret-file and CLI acceptance tests with synthetic input."""

from dataclasses import FrozenInstanceError, fields, is_dataclass
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from labwatch.config import AlertKind, Config, ConfigError, SecretFile, load_config


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"


class ConfigTest(unittest.TestCase):
    def setUp(self) -> None:
        self.source = (FIXTURES / "config.toml").read_text(encoding="utf-8")
        self.directory = TemporaryDirectory(dir=ROOT)
        self.addCleanup(self.directory.cleanup)
        self.config_path = Path(self.directory.name) / "config.toml"

    def load_text(self, text: str) -> Config:
        self.config_path.write_text(text, encoding="utf-8")
        return load_config(self.config_path)

    def changed(self, old: str, new: str) -> str:
        self.assertIn(old, self.source)
        return self.source.replace(old, new, 1)

    def assert_rejected(self, text: str, message: str) -> None:
        with self.assertRaisesRegex(ConfigError, message):
            self.load_text(text)

    def test_example_and_fixture_are_deeply_frozen(self) -> None:
        def verify_frozen(value: object) -> None:
            if is_dataclass(value):
                first = fields(value)[0].name
                with self.assertRaises(FrozenInstanceError):
                    setattr(value, first, None)
                for field in fields(value):
                    verify_frozen(getattr(value, field.name))
            elif isinstance(value, tuple):
                for item in value:
                    verify_frozen(item)
            else:
                self.assertNotIsInstance(value, (dict, list, set))

        for path in (ROOT / "config.example.toml", FIXTURES / "config.toml"):
            with self.subTest(path=path):
                config = load_config(path)
                self.assertIsInstance(config, Config)
                self.assertEqual(config.runtime.collection_interval_seconds, 900)
                self.assertEqual(config.proxmox.nodes, ("sample-node",))
                self.assertEqual(config.services[0].expected_status, 200)
                self.assertEqual({rule.kind for rule in config.alerts}, set(AlertKind))
                self.assertEqual(config.alerts[0].threshold_percent, 85.0)
                self.assertEqual(config.alerts[1].within_days, 14)
                self.assertEqual(config.alerts[3].missing_days, 2)
                verify_frozen(config)

    def test_paths_and_optional_ntfy_secret(self) -> None:
        config = load_config(FIXTURES / "config.toml")
        self.assertEqual(config.runtime.data_dir, FIXTURES / "sample-data")
        self.assertEqual(config.proxmox.token_file.path, FIXTURES / "sample-secret.txt")
        self.assertIsNone(config.ntfy.token_file)
        example = load_config(ROOT / "config.example.toml")
        self.assertEqual(example.proxmox.token_file.path, Path("/etc/labwatch/proxmox-token"))
        self.assertIsNotNone(example.ntfy.token_file)
        self.assertEqual(example.runtime.data_dir, Path("/var/lib/labwatch"))

    def test_loading_never_reads_or_checks_secret_files(self) -> None:
        with patch.object(Path, "read_text", side_effect=AssertionError("unexpected secret read")), \
                patch.object(Path, "stat", side_effect=AssertionError("unexpected stat")):
            config = load_config(ROOT / "config.example.toml")
        self.assertIsInstance(config.proxmox.token_file, SecretFile)
        self.assertIsInstance(config.ntfy.token_file, SecretFile)

    def test_secret_success_is_lazy_and_not_cached(self) -> None:
        config = load_config(FIXTURES / "config.toml")
        self.assertEqual(config.proxmox.token_file.read(), "synthetic sample only")
        secret_path = Path(self.directory.name) / "sample-secret.txt"
        secret = SecretFile(secret_path)
        secret_path.write_text("synthetic first value\n", encoding="utf-8")
        self.assertEqual(secret.read(), "synthetic first value")
        secret_path.write_text("synthetic replacement\n", encoding="utf-8")
        self.assertEqual(secret.read(), "synthetic replacement")
        self.assertNotIn("synthetic replacement", repr(secret))

    def test_missing_and_unreadable_secrets_show_path_without_contents(self) -> None:
        secret = SecretFile(Path(self.directory.name) / "missing-secret.txt")
        with self.assertRaises(ConfigError) as caught:
            secret.read()
        self.assertIn(str(secret.path), str(caught.exception))
        # A mocked permission failure is reliable even when tests run as root.
        with patch.object(Path, "read_text", side_effect=PermissionError("synthetic private marker")):
            with self.assertRaises(ConfigError) as caught:
                secret.read()
        self.assertIn(str(secret.path), str(caught.exception))
        self.assertNotIn("synthetic private marker", str(caught.exception))
        self.assertTrue(caught.exception.__suppress_context__)
        with self.assertRaises(ConfigError) as caught:
            SecretFile(Path(self.directory.name)).read()
        self.assertIn(self.directory.name, str(caught.exception))

    def test_invalid_secret_contents_are_never_reported(self) -> None:
        secret = SecretFile(Path(self.directory.name) / "sample-secret.txt")
        for content in (b"", b" \n", b"synthetic private marker\nsecond line",
                        b"synthetic private marker\x00", b"synthetic private marker\xff"):
            with self.subTest(content=content):
                secret.path.write_bytes(content)
                with self.assertRaises(ConfigError) as caught:
                    secret.read()
                self.assertIn(str(secret.path), str(caught.exception))
                self.assertNotIn("synthetic private marker", str(caught.exception))

    def test_unknown_alert_kind_and_duplicate_ids(self) -> None:
        cases = (
            ('kind = "pool_usage"', 'kind = "unknown_kind"', "unknown alert kind"),
            ('kind = "pool_usage"', 'kind = []', "unknown alert kind"),
            ('id = "pool-exhaustion"', 'id = "pool-pressure"', "alerts: duplicate IDs"),
        )
        for old, new, message in cases:
            with self.subTest(old=old, new=new):
                self.assert_rejected(self.changed(old, new), message)
        extra_service = '\n[[services]]\nid = "sample-service"\nurl = "https://example.com/health"\nexpected_status = 200\n'
        self.assert_rejected(self.source + extra_service, "services: duplicate IDs")

    def test_unknown_keys_in_every_table(self) -> None:
        self.assert_rejected('unexpected = "synthetic private marker"\n' + self.source, "config: unknown keys")
        for header in re.findall(r"^\[.+\]$", self.source, flags=re.MULTILINE):
            with self.subTest(header=header):
                self.assert_rejected(self.changed(header, header + '\nunexpected = "synthetic private marker"'), "unknown keys")
        self.assert_rejected(self.source + '\n[extra]\nvalue = 1\n', "config: unknown keys")
        self.assert_rejected(self.source + '\nwithin_days = 3\n', "unknown keys")

    def test_every_required_field_is_checked(self) -> None:
        lines = self.source.splitlines(keepends=True)
        for index, line in enumerate(lines):
            if "=" not in line or line.startswith("#"):
                continue
            with self.subTest(line=index):
                text = "".join(lines[:index] + lines[index + 1:])
                self.assert_rejected(text, "missing required")
        self.assert_rejected("", "missing required fields")
        self.assert_rejected(re.sub(r"\[runtime\]\n.*?(?=\n\[)", "", self.source, flags=re.DOTALL), "missing required fields: runtime")

    def test_nonpositive_and_wrong_type_intervals(self) -> None:
        fields_to_check = (
            "collection_interval_seconds", "http_timeout_seconds", "max_attempts",
            "max_age_seconds", "max_gap_seconds", "window_days", "minimum_days",
            "minimum_samples", "cooldown_seconds", "within_days", "missing_days",
        )
        for key in fields_to_check:
            for value in ("0", "-1", "true", '"3"', "1.5", "nan", "inf"):
                with self.subTest(key=key, value=value):
                    text = re.sub(rf"^{key} = .+$", f"{key} = {value}", self.source, count=1, flags=re.MULTILINE)
                    self.assert_rejected(text, rf"{key}: expected a positive integer")

    def test_percentages_and_boundaries(self) -> None:
        for value in ("-0.1", "100.1", "nan", "inf", "-inf", "true", '"85"', "[]"):
            with self.subTest(value=value):
                self.assert_rejected(self.changed("threshold_percent = 85.0", f"threshold_percent = {value}"), "threshold_percent")
        for value in (0, 100):
            with self.subTest(value=value):
                config = self.load_text(self.changed("threshold_percent = 85.0", f"threshold_percent = {value}"))
                self.assertEqual(config.alerts[0].threshold_percent, float(value))

    def test_malformed_urls_and_https_requirements(self) -> None:
        valid_urls = ('"https://example.com:8006"', '"https://example.com"', '"http://192.0.2.10/health"')
        invalid_urls = (
            "", "example.com", "https:///health", "https://", "ftp://example.com",
            "https://example.com:bad", "https://example.com:70000", "https://example.com:0",
            "https://example.com:", "https://example.com/a b", "https://example.com/\\path",
            "https://example.com/%zz", "https://example.com#fragment", "https://example.com%20",
            "https://example.com:8006:9000", "https://example.com?\n", "https://[example.com]",
            "https://synthetic-user:synthetic-value@example.com",  # privacy-gate: allow
        )
        for original in valid_urls:
            for value in invalid_urls:
                with self.subTest(original=original, value=value):
                    self.assert_rejected(self.changed(original, json.dumps(value)), "URL|controls|nonempty")
        for original in valid_urls[:2]:
            with self.subTest(original=original):
                self.assert_rejected(self.changed(original, '"http://example.com"'), "HTTPS URL")
        config = self.load_text(self.changed(valid_urls[2], '"https://example.com/health?detail=1"'))
        self.assertEqual(config.services[0].url, "https://example.com/health?detail=1")

    def test_each_alert_requires_an_entity_of_the_correct_kind(self) -> None:
        matches = list(re.finditer(r'^entity = ".+"$', self.source, flags=re.MULTILINE))
        for index, match in enumerate(matches):
            with self.subTest(index=index):
                text = self.source[:match.start()] + 'entity = "unconfigured-sample"' + self.source[match.end():]
                self.assert_rejected(text, rf"alerts\[{index}\].entity: no configured entity")
        self.assert_rejected(self.changed('entity = "sample-node/storage/sample-pool"', 'entity = "sample-service"'), "no configured entity")
        config = self.load_text(self.changed('entity = "sample-node/storage/sample-pool"', 'entity = "zfs/sample-pool"'))
        self.assertEqual(config.alerts[0].entity, "zfs/sample-pool")
        self.assert_rejected(self.changed('nodes = ["sample-node"]', 'nodes = ["other-node"]'), "configured-node")
        self.assert_rejected(self.changed('expected_running_guests = ["sample-node/qemu/101"]', 'expected_running_guests = ["sample-node/invalid/101"]'), "configured-node")

    def test_shapes_types_and_related_constraints(self) -> None:
        for old, new, message in (
            ("[runtime]", "[[runtime]]", "expected a table"),
            ("[[services]]", "[services]", "array of tables"),
            ('nodes = ["sample-node"]', 'nodes = "sample-node"', "array of strings"),
            ('nodes = ["sample-node"]', 'nodes = [1]', "array of strings"),
            ('nodes = ["sample-node"]', 'nodes = ["sample-node", "sample-node"]', "duplicate identifiers"),
            ('pools = ["sample-pool"]', 'pools = [""]', "invalid identifier"),
            ("enabled = true", "enabled = 1", "expected a boolean"),
            ('data_dir = "sample-data"', 'data_dir = 1', "nonempty string"),
            ('token_file = "sample-secret.txt"', 'token_file = ""', "nonempty string"),
            ('token_file = "sample-secret.txt"', 'token_file = "bad\\u0000path"', "controls"),
            ('topic = "sample-topic"', 'topic = "sample/topic"', "invalid identifier"),
            ("expected_status = 200", "expected_status = 600", "HTTP status"),
            ("expected_status = 200", "expected_status = 99", "HTTP status"),
            ("minimum_days = 7", "minimum_days = 31", "must not exceed"),
            ("minimum_samples = 7", "minimum_samples = 31", "must not exceed"),
        ):
            with self.subTest(old=old, new=new):
                self.assert_rejected(self.changed(old, new), message)

    def test_explicit_empty_lists_are_valid_without_references(self) -> None:
        text = self.source.split("[[alerts]]", 1)[0]
        text = re.sub(r"\[\[services\]\]\n.*?(?=\n\[)", "", text, flags=re.DOTALL)
        text = "services = []\nalerts = []\n" + text
        for key in ("nodes", "expected_running_guests", "storage_pools", "backup_jobs", "pools"):
            text = re.sub(rf"^{key} = .+$", f"{key} = []", text, flags=re.MULTILINE)
        config = self.load_text(text)
        self.assertEqual(config.services, ())
        self.assertEqual(config.alerts, ())
        self.assertEqual(config.proxmox.nodes, ())

    def test_config_io_and_parser_errors_are_safe(self) -> None:
        for path in (FIXTURES / "invalid-config.toml", self.config_path, Path(self.directory.name)):
            with self.subTest(path=path):
                with self.assertRaises(ConfigError) as caught:
                    load_config(path)
                self.assertIn(str(path), str(caught.exception))
                self.assertNotIn("synthetic private marker", str(caught.exception))
        with patch.object(Path, "open", side_effect=PermissionError("synthetic private marker")):
            with self.assertRaises(ConfigError) as caught:
                load_config(FIXTURES / "config.toml")
        self.assertNotIn("synthetic private marker", str(caught.exception))
        self.config_path.write_bytes(b"synthetic private marker\xff")
        with self.assertRaises(ConfigError):
            load_config(self.config_path)

    def test_cli_loads_config_before_stub_and_returns_two_on_errors(self) -> None:
        for command in ("collect", "check", "forecast", "alert", "report"):
            for before in (True, False):
                with self.subTest(command=command, before=before):
                    option = ["--config", str(ROOT / "config.example.toml")]
                    arguments = option + [command] if before else [command] + option
                    result = subprocess.run([sys.executable, "-m", "labwatch", *arguments],
                                            capture_output=True, text=True, check=False, cwd=ROOT)
                    self.assertEqual(result.returncode, 2)
                    self.assertIn(f"{command} is not implemented yet", result.stderr)
        for path in (FIXTURES / "invalid-config.toml", self.config_path):
            with self.subTest(path=path):
                result = subprocess.run([sys.executable, "-m", "labwatch", "collect", "--config", str(path)],
                                        capture_output=True, text=True, check=False, cwd=ROOT)
                self.assertEqual(result.returncode, 2)
                self.assertIn(str(path), result.stderr)
                self.assertNotIn("not implemented", result.stderr)
                self.assertNotIn("Traceback", result.stderr)
                self.assertNotIn("synthetic private marker", result.stderr)
        self.config_path.write_text(self.changed("threshold_percent = 85.0", "threshold_percent = 101"), encoding="utf-8")
        result = subprocess.run([sys.executable, "-m", "labwatch", "--config", str(self.config_path), "collect"],
                                capture_output=True, text=True, check=False, cwd=ROOT)
        self.assertEqual(result.returncode, 2)
        self.assertIn("threshold_percent", result.stderr)
        self.assertNotIn("not implemented", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
