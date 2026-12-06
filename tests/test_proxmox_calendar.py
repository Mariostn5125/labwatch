"""Synthetic calendar examples; no host clock or local timezone assumptions."""

from datetime import datetime
import unittest
from zoneinfo import ZoneInfo

from labwatch.collectors.proxmox_calendar import parse_calendar


class ProxmoxCalendarTest(unittest.TestCase):
    def matches(self, expression: str, at: str, zone: str = "UTC", tolerance: int = 30) -> bool:
        calendar = parse_calendar(expression)
        self.assertIsNotNone(calendar)
        return calendar.matches(int(datetime.fromisoformat(at).timestamp()), ZoneInfo(zone), tolerance)

    def test_supported_calendar_forms(self) -> None:
        for expression, at, expected in (
            ("mon,wed,fri 01:00", "2030-01-07T01:10:00+00:00", True),
            ("mon,wed,fri 01:00", "2030-01-08T01:10:00+00:00", False),
            ("mon..fri 01:00", "2030-01-08T01:10:00+00:00", True),
            ("mon..fri 01:00", "2030-01-06T01:10:00+00:00", False),
            ("fri..mon 01:00", "2030-01-06T01:10:00+00:00", True),
            ("daily", "2030-01-08T00:10:00+00:00", True),
            ("weekly", "2030-01-07T00:10:00+00:00", True),
            ("weekly", "2030-01-08T00:10:00+00:00", False),
            ("23:50", "2030-01-08T00:10:00+00:00", True),
            ("*/15", "2030-01-08T01:30:59+00:00", True),
        ):
            with self.subTest(expression=expression, at=at):
                self.assertEqual(self.matches(expression, at), expected)
        self.assertFalse(self.matches("*/15", "2030-01-08T01:36:00+00:00", tolerance=5))

    def test_dst_nonexistent_time_is_skipped_and_both_folds_are_valid(self) -> None:
        zone = "Europe/Bucharest"
        self.assertFalse(self.matches("sun 03:00", "2030-03-31T01:10:00+00:00", zone))
        for at in ("2030-10-27T00:10:00+00:00", "2030-10-27T01:10:00+00:00"):
            self.assertTrue(self.matches("sun 03:00", at, zone))
        # A window may cross the clock rollback; elapsed time remains UTC time.
        self.assertTrue(self.matches("sun 03:50", "2030-10-27T01:10:00+00:00", zone))

    def test_unsupported_or_invalid_syntax_is_explicitly_unknown(self) -> None:
        for expression in (None, "", "hourly", "monthly", "2030-01-01 01:00", "25:00", "00:60", "1:00",
                           "mon-fri 01:00", "mon..bad 01:00", "mon,,wed 01:00", "*/0", "*/60",
                           "*/99999999999999999999", "01:*/5", "mon */5", "sun 01:00 extra"):
            with self.subTest(expression=expression):
                self.assertIsNone(parse_calendar(expression))
