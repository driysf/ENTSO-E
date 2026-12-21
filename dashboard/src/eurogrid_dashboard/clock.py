"""The time the dashboard thinks it is: now, or DASHBOARD_NOW for tests and screenshots."""

import os
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

ROME = ZoneInfo("Europe/Rome")


def now() -> datetime:
    """The current time in UTC. DASHBOARD_NOW (ISO, UTC if it has no offset) replaces it."""
    if text := os.environ.get("DASHBOARD_NOW"):
        moment = datetime.fromisoformat(text)
        return moment.astimezone(UTC) if moment.tzinfo else moment.replace(tzinfo=UTC)
    return datetime.now(UTC)


def today() -> date:
    """Today in Rome."""
    return now().astimezone(ROME).date()


def day_start(day: date) -> datetime:
    """When a Rome day starts, in UTC."""
    return datetime.combine(day, time(), ROME).astimezone(UTC)


def day_end(day: date) -> datetime:
    """When a Rome day ends, in UTC: 23, 24 or 25 hours after it started."""
    return day_start(day + timedelta(days=1))


def rome(moment: datetime) -> str:
    """For example `22 Dec 2026 23:00 Rome time (22:00 UTC)`."""
    local, utc = moment.astimezone(ROME), moment.astimezone(UTC)
    return f"{local:%d %b %Y %H:%M} Rome time ({utc:%H:%M} UTC)"


def ago(moment: datetime, reference: datetime) -> str:
    """How long before the reference, roughly: `5 d 18 h`, `3 h`, `40 min`."""
    seconds = max(0, int((reference - moment).total_seconds()))
    days, hours, minutes = seconds // 86_400, seconds % 86_400 // 3600, seconds % 3600 // 60
    if days:
        return f"{days} d {hours} h"
    return f"{hours} h" if hours else f"{minutes} min"
