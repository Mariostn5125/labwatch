"""Check systemd deployment defaults against the documented configuration."""

from configparser import ConfigParser
from pathlib import Path
import re
import shlex
import unittest

from labwatch.config import load_config


ROOT = Path(__file__).resolve().parents[1]


def unit(name: str) -> ConfigParser:
    parser = ConfigParser(interpolation=None)
    with (ROOT / "deploy" / name).open(encoding="utf-8") as source:
        parser.read_file(source)
    return parser


class DeploymentTest(unittest.TestCase):
    def test_service_paths_users_hardening_and_timer_schedule(self) -> None:
        example = ROOT / "config.example.toml"
        config = load_config(example)
        design = (ROOT / "docs/DESIGN.md").read_text(encoding="utf-8")
        config_path = "/etc/labwatch/config.toml"
        data_dir = config.runtime.data_dir
        self.assertIn(config_path, example.read_text(encoding="utf-8"))
        self.assertIn(f"`{config_path}`", design)
        self.assertIn(f"`{data_dir}`", design)

        for command in ("run", "report"):
            with self.subTest(command=command):
                name = f"labwatch-{command}.service"
                service = unit(name)["Service"]
                timer = unit(f"labwatch-{command}.timer")
                self.assertEqual(service["Type"], "oneshot")
                self.assertEqual((service["User"], service["Group"]), ("labwatch", "labwatch"))
                self.assertTrue(service.getboolean("NoNewPrivileges"))
                self.assertTrue(service.getboolean("PrivateTmp"))
                self.assertEqual(service["ProtectSystem"], "strict")
                self.assertEqual(shlex.split(service["ReadWritePaths"]), [str(data_dir)])
                self.assertEqual(Path("/var/lib") / service["StateDirectory"], data_dir)
                args = ["/opt/labwatch/venv/bin/labwatch", command, "--config", config_path]
                if command == "report":
                    args += ["--output", str(data_dir / "weekly.md")]
                    self.assertIn(f"`{args[-1]}`", design)
                self.assertEqual(shlex.split(service["ExecStart"]), args)
                self.assertEqual(timer["Timer"]["Unit"], name)
                self.assertTrue(timer["Timer"].getboolean("Persistent"))
                self.assertEqual(timer["Install"]["WantedBy"], "timers.target")

        frequent = unit("labwatch-run.timer")["Timer"]["OnCalendar"]
        match = re.fullmatch(r"\*-\*-\* \*:00/(\d+):00 UTC", frequent)
        self.assertIsNotNone(match)
        assert match is not None
        minutes = int(match[1])
        self.assertEqual(minutes * 60, config.runtime.collection_interval_seconds)
        self.assertIn(f"every {minutes} minutes ({minutes * 60} seconds)", design)
        weekly = unit("labwatch-report.timer")["Timer"]["OnCalendar"]
        self.assertEqual(weekly, "Mon *-*-* 00:07:00 UTC")
        self.assertIn("every Monday at 00:07 UTC", design)
