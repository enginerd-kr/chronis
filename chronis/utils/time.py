"""Time utilities for Chronis.

Chronis stores every timestamp as a *canonical UTC string*: an ISO-8601 value in UTC
with an explicit ``+00:00`` offset and microsecond precision, e.g.
``2026-07-12T09:30:00.123456+00:00``.

This matters because storage adapters compare timestamps lexicographically (a Redis
sorted set, a JSON string column, a dict comparison). Two values that mean the same
instant but are written differently — ``Z`` instead of ``+00:00``, a non-UTC offset, a
dropped microsecond field — sort wrongly against each other, so a due job silently stops
being due. Route every timestamp Chronis writes through :func:`canonical_utc`.
"""

from datetime import datetime
from zoneinfo import ZoneInfo

UTC = ZoneInfo("UTC")


def utc_now() -> datetime:
    """Get current UTC time (timezone-aware)."""
    return datetime.now(UTC)


def canonical_utc(value: datetime) -> str:
    """Encode a datetime as Chronis's canonical UTC string.

    Converts to UTC and always emits microseconds and a ``+00:00`` offset, so that any
    two canonical strings compare lexicographically in the same order as the instants
    they represent.

    Args:
        value: Timezone-aware datetime. A naive value is rejected rather than guessed at,
            since the guess would depend on the host machine's local timezone.

    Raises:
        ValueError: If value is naive (no tzinfo).
    """
    if value.tzinfo is None:
        raise ValueError(
            "Cannot encode a naive datetime as a canonical UTC timestamp: its instant is "
            "ambiguous. Attach a timezone first (e.g. value.replace(tzinfo=ZoneInfo('UTC')))."
        )

    # timespec pins the microsecond field, which isoformat() otherwise omits when zero —
    # a dropped field shortens the string and breaks lexicographic ordering.
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def canonical_utc_now() -> str:
    """Current time as a canonical UTC string."""
    return canonical_utc(utc_now())


def parse_iso_datetime(value: str) -> datetime:
    """Parse ISO 8601 datetime string to timezone-aware datetime.

    Handles both 'Z' suffix and '+00:00' offset formats.
    """
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def get_timezone(tz_name: str) -> ZoneInfo:
    """
    Get timezone object from IANA timezone name.

    Args:
        tz_name: IANA timezone name (e.g., "Asia/Seoul", "America/New_York")

    Returns:
        Timezone object

    Raises:
        ValueError: Invalid timezone name
    """
    try:
        return ZoneInfo(tz_name)
    except Exception as e:
        raise ValueError(f"Invalid timezone '{tz_name}': {e}") from e
