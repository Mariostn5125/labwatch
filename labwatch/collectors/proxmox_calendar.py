"""Conservative subset of PVE backup calendar events, evaluated in node time."""

from dataclasses import dataclass
from datetime import datetime
import re
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class CalendarEvent:
    weekdays: frozenset[int]
    hours: frozenset[int]
    minutes: frozenset[int]

    def matches(self, started_at: int, zone: ZoneInfo, tolerance_minutes: int) -> bool:
        # Walk actual UTC minutes, then inspect local calendar components. This
        # skips nonexistent spring times and visits both folds in autumn, without
        # assuming that a local day is 24 hours. Include the exact lower bound.
        lower = started_at - tolerance_minutes * 60
        for epoch in range(started_at - started_at % 60, lower - 1, -60):
            local = datetime.fromtimestamp(epoch, zone)
            if local.weekday() in self.weekdays and local.hour in self.hours and local.minute in self.minutes:
                return True
        return False


def parse_calendar(expression: str | None) -> CalendarEvent | None:
    """Unknown syntax stays unknown; no approximation of calendar expressions."""
    if expression is None:
        return None
    expression = {"daily": "00:00", "weekly": "mon 00:00"}.get(expression, expression)
    weekdays = frozenset(range(7))
    if step := re.fullmatch(r"\*/([0-9]{1,2})", expression):
        interval = int(step[1])
        if 1 <= interval <= 59:
            return CalendarEvent(weekdays, frozenset(range(24)), frozenset(range(0, 60, interval)))
        return None
    match = re.fullmatch(r"(?:(\S+) )?([0-9]{2}):([0-9]{2})", expression)
    if match is None or int(match[2]) > 23 or int(match[3]) > 59:
        return None
    if match[1] is not None:
        days = {day: index for index, day in enumerate(("mon", "tue", "wed", "thu", "fri", "sat", "sun"))}
        spec = match[1]
        if re.fullmatch(r"[a-z]{3}\.\.[a-z]{3}", spec):
            first, last = spec.split("..")
            if first not in days or last not in days:
                return None
            weekdays = frozenset((days[first] + offset) % 7 for offset in range((days[last] - days[first]) % 7 + 1))
        else:
            parts = spec.split(",")
            if any(day not in days for day in parts):
                return None
            weekdays = frozenset(days[day] for day in parts)
    return CalendarEvent(weekdays, frozenset((int(match[2]),)), frozenset((int(match[3]),)))
