"""Argument types shared by adapters.

Dates and timestamps accept exactly one ISO 8601 form each, and a moment in
an episode is written ``h:mm:ss`` or ``m:ss``; a value in any other form is
refused with an error that names the form expected.
"""

from datetime import UTC, date, datetime, time
import re
from typing import Annotated, Any

from pydantic import BeforeValidator, WithJsonSchema
from pydantic_core import PydanticCustomError

_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _parse_iso_date(value: Any) -> date:
    """Parse ``YYYY-MM-DD`` into a date, refusing every other form."""
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, str) and _DATE_PATTERN.match(value):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    raise PydanticCustomError("iso_date", "expected an ISO 8601 date")


def _parse_iso_date_or_date_time(value: Any) -> datetime:
    """Parse a date (as midnight UTC) or a date-time with a UTC offset."""
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value
    if isinstance(value, str):
        if _DATE_PATTERN.match(value):
            try:
                return datetime.combine(date.fromisoformat(value), time.min, tzinfo=UTC)
            except ValueError:
                pass
        else:
            try:
                parsed = datetime.fromisoformat(value)
            except ValueError:
                pass
            else:
                if parsed.tzinfo is not None:
                    return parsed
    raise PydanticCustomError(
        "iso_date_or_date_time", "expected an ISO 8601 date or date-time"
    )


IsoDate = Annotated[
    date,
    BeforeValidator(_parse_iso_date),
    WithJsonSchema({"type": "string", "format": "date"}),
]
"""A date written as ``YYYY-MM-DD``."""

IsoDateOrDateTime = Annotated[
    datetime,
    BeforeValidator(_parse_iso_date_or_date_time),
    WithJsonSchema(
        {
            "anyOf": [
                {"type": "string", "format": "date"},
                {"type": "string", "format": "date-time"},
            ]
        }
    ),
]
"""A date (meaning midnight UTC) or a date-time with a UTC offset."""


def _parse_iso_date_end_or_date_time(value: Any) -> datetime:
    """Parse a date (as its last instant, UTC) or a date-time with a UTC offset."""
    if isinstance(value, str) and _DATE_PATTERN.match(value):
        try:
            day = date.fromisoformat(value)
        except ValueError:
            pass
        else:
            return datetime.combine(day, time.max, tzinfo=UTC)
    return _parse_iso_date_or_date_time(value)


IsoDateOrDateTimeEnd = Annotated[
    datetime,
    BeforeValidator(_parse_iso_date_end_or_date_time),
    WithJsonSchema(
        {
            "anyOf": [
                {"type": "string", "format": "date"},
                {"type": "string", "format": "date-time"},
            ]
        }
    ),
]
"""The end of a range: a date (meaning its last instant, UTC) or a date-time."""


_TIME_PATTERN = re.compile(r"^(\d+)(?::([0-5]\d))?:([0-5]\d)(?:\.(\d))?$")


def _parse_episode_time(value: Any) -> float:
    """Parse ``h:mm:ss`` or ``m:ss``, with optional tenths, into seconds."""
    if isinstance(value, str) and (match := _TIME_PATTERN.match(value)):
        first, middle, seconds, tenths = match.groups()
        hours, minutes = (int(first), int(middle)) if middle else (0, int(first))
        return hours * 3600 + minutes * 60 + int(seconds) + int(tenths or 0) / 10
    raise PydanticCustomError("episode_time", "expected a time such as 1:13:30")


EpisodeTime = Annotated[
    float,
    BeforeValidator(_parse_episode_time),
    WithJsonSchema({"type": "string"}),
]
"""A moment in an episode, written ``h:mm:ss`` or ``m:ss``, in seconds."""
