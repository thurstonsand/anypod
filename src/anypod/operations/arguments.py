"""Argument types shared by adapters, and the sentences that refuse bad arguments.

Dates and timestamps accept exactly one ISO 8601 form each, and a value in
any other form is refused with an error that names the form expected.
Validation errors from pydantic are rewritten into Anypod's own sentences,
such as ``limit is 500; the maximum is 100.``, before any caller sees them.
"""

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, time
import json
import re
from typing import Annotated, Any

from pydantic import BeforeValidator, WithJsonSchema
from pydantic_core import PydanticCustomError

_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DATE_EXAMPLE = "2026-11-05"
_DATE_TIME_EXAMPLE = "2026-11-05T14:00:00Z"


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

_LOCATION_SOURCES = frozenset({"body", "query", "path", "header", "cookie"})


def _argument_name(location: Sequence[int | str]) -> str:
    """Name the argument a validation error points at, such as ``download_ids[2]``."""
    name = ""
    for part in location:
        if isinstance(part, int):
            name += f"[{part}]"
        elif part in _LOCATION_SOURCES and not name:
            continue
        else:
            name = f"{name}.{part}" if name else part
    return name


def _shown(value: Any) -> str:
    """Show a value the caller sent, quoting strings and shortening long ones."""
    text = json.dumps(value, default=str)
    return text if len(text) <= 80 else text[:77] + "..."


def _shown_number(value: Any) -> str:
    """Show a number the caller sent, unquoted even when it arrived as query text."""
    return value if isinstance(value, str) else _shown(value)


def _choices(expected: str) -> str:
    """Rewrite pydantic's list of expected values without its quotes."""
    return expected.replace("'", "")


def describe_invalid_argument(
    error: Mapping[str, Any], parameters: Sequence[str]
) -> str:
    """Describe one validation error as a sentence that names the fix.

    Args:
        error: One error from a pydantic ValidationError's ``errors()``.
        parameters: The parameters the call accepts, named when one is unknown.

    Returns:
        One sentence, such as ``limit is 500; the maximum is 100.``
    """
    name = _argument_name(error["loc"]) or "The request body"
    ctx: Mapping[str, Any] = error.get("ctx") or {}
    value = _shown(error.get("input"))
    match error["type"]:
        case "missing":
            return f"{name} is required."
        case "less_than_equal":
            return f"{name} is {_shown_number(error.get('input'))}; the maximum is {ctx['le']}."
        case "greater_than_equal":
            return f"{name} is {_shown_number(error.get('input'))}; the minimum is {ctx['ge']}."
        case "too_short":
            return f"{name} has {ctx['actual_length']} items; the minimum is {ctx['min_length']}."
        case "too_long":
            return f"{name} has {ctx['actual_length']} items; the maximum is {ctx['max_length']}."
        case "string_too_short":
            return f"{name} is empty."
        case "int_parsing" | "int_type" | "int_from_float":
            return f"{name} is {value}; expected an integer."
        case "bool_parsing" | "bool_type":
            return f"{name} is {value}; expected true or false."
        case "string_type":
            return f"{name} is {value}; expected a string."
        case "list_type":
            return f"{name} is {value}; expected a list."
        case "model_type" | "model_attributes_type" | "dict_type":
            return f"{name} is {value}; expected an object."
        case "enum" | "literal_error":
            return f"{name} is {value}; expected one of {_choices(ctx['expected'])}."
        case "iso_date":
            return f"{name} is {value}; expected a date such as {_DATE_EXAMPLE}."
        case "iso_date_or_date_time":
            return (
                f"{name} is {value}; expected a date such as {_DATE_EXAMPLE} "
                f"or a date-time such as {_DATE_TIME_EXAMPLE}."
            )
        case "extra_forbidden":
            accepted = (
                f" Parameters: {', '.join(parameters)}."
                if parameters
                else " It takes no parameters."
            )
            return f"{name} is not a parameter of this call.{accepted}"
        case "json_invalid":
            return "The request body is not valid JSON."
        case _:
            return f"{name} is {value}, which this call does not accept."


def describe_invalid_arguments(
    errors: Sequence[Mapping[str, Any]], parameters: Sequence[str]
) -> str:
    """Describe every validation error of one request, one sentence each.

    Args:
        errors: The errors from a pydantic ValidationError's ``errors()``.
        parameters: The parameters the call accepts, named when one is unknown.

    Returns:
        The sentences, without repeats, joined by spaces.
    """
    sentences = [describe_invalid_argument(error, parameters) for error in errors]
    return " ".join(dict.fromkeys(sentences))
