"""Call operations: record a call an adapter received, and list recorded calls."""

from collections import defaultdict
from datetime import datetime
from typing import Any, cast

from pydantic import BaseModel

from ..db import CallDatabase
from ..db.types import Call, CallInterface, CallOutcome

MAX_ARGUMENT_STRING_LENGTH = 2000
_TOP_ERRORS = 3


def _cut_long_strings(value: Any) -> Any:
    """Return a JSON value with every string longer than the limit cut to it."""
    if isinstance(value, str):
        return value[:MAX_ARGUMENT_STRING_LENGTH]
    if isinstance(value, dict):
        items = cast(dict[str, Any], value).items()
        return {key: _cut_long_strings(item) for key, item in items}
    if isinstance(value, list):
        return [_cut_long_strings(item) for item in cast(list[Any], value)]
    return value


class RecordCall:
    """Record one call an adapter received.

    Attributes:
        _call_db: Call database.
    """

    def __init__(self, call_db: CallDatabase) -> None:
        self._call_db = call_db

    async def __call__(
        self,
        at: datetime,
        interface: CallInterface,
        name: str,
        client: str | None,
        arguments: dict[str, Any],
        outcome: CallOutcome,
        error: str | None,
        duration_ms: int,
        run_id: str | None,
    ) -> None:
        """Store the call, with every argument string over 2,000 characters cut.

        Args:
            at: When the call arrived.
            interface: Which adapter received it.
            name: The tool name, or the route's method and path template.
            client: The MCP client's name and version, or the User-Agent.
            arguments: The arguments as sent.
            outcome: How the call ended.
            error: The sentence the caller got back, if the call did not succeed.
            duration_ms: How long the call took.
            run_id: The run the call returned, if any.

        Raises:
            DatabaseOperationError: If storing the call fails.
        """
        await self._call_db.record_call(
            Call(
                at=at,
                interface=interface,
                name=name,
                client=client,
                arguments=_cut_long_strings(arguments),
                outcome=outcome,
                error=error,
                duration_ms=duration_ms,
                run_id=run_id,
            )
        )


class CallResult(BaseModel):
    """One recorded call.

    Attributes:
        at: When the call arrived.
        interface: Which adapter received it.
        name: The tool name, or the route's method and path template.
        client: The MCP client's name and version, or the User-Agent.
        arguments: The arguments as sent, with long strings cut.
        outcome: How the call ended.
        error: The sentence the caller got back, if the call did not succeed.
        duration_ms: How long the call took.
        run_id: The run the call returned, if any.
    """

    at: datetime
    interface: CallInterface
    name: str
    client: str | None
    arguments: dict[str, Any]
    outcome: CallOutcome
    error: str | None
    duration_ms: int
    run_id: str | None


class ErrorCount(BaseModel):
    """How often one error sentence came back.

    Attributes:
        error: The sentence.
        count: How many matching calls got it.
    """

    error: str
    count: int


class CallSummary(BaseModel):
    """Every matching call to one tool or route, counted.

    Attributes:
        name: The tool name, or the route's method and path template.
        calls: How many calls matched.
        by_outcome: How many of them ended each way.
        top_errors: The most frequent error sentences, most frequent first.
    """

    name: str
    calls: int
    by_outcome: dict[CallOutcome, int]
    top_errors: list[ErrorCount]


class CallList(BaseModel):
    """Recorded calls matching a query, newest first, and a summary of all of them.

    Attributes:
        calls: The newest matching calls.
        truncated: When more calls match than are shown, how to see them.
        summary: Every matching call counted by name, most called first.
        recorded_since: When the oldest call held was made, whatever the
            filters; None when none is held. Nothing before it is recorded.
    """

    calls: list[CallResult]
    truncated: str | None
    summary: list[CallSummary]
    recorded_since: datetime | None


class ListCalls:
    """List recorded calls, newest first, with a summary of every match.

    Attributes:
        _call_db: Call database.
    """

    def __init__(self, call_db: CallDatabase) -> None:
        self._call_db = call_db

    async def __call__(
        self,
        interface: CallInterface | None,
        name: str | None,
        outcome: CallOutcome | None,
        since: datetime | None,
        limit: int,
    ) -> CallList:
        """Return the newest matching calls and a count of all of them.

        Args:
            interface: Only calls to this adapter; None for both.
            name: Only calls to this tool or route; None for every one.
            outcome: Only calls that ended this way; None for every outcome.
            since: Only calls at or after this time; None for all time.
            limit: Maximum number of calls to return.

        Returns:
            The calls, how to see the rest, and the summary.

        Raises:
            DatabaseOperationError: If a database query fails.
        """
        calls = await self._call_db.list_calls(
            interface=interface, name=name, outcome=outcome, since=since, limit=limit
        )
        counts = await self._call_db.count_calls(
            interface=interface, name=name, outcome=outcome, since=since
        )
        errors = await self._call_db.count_errors(
            interface=interface, name=name, outcome=outcome, since=since
        )

        by_outcome: defaultdict[str, dict[CallOutcome, int]] = defaultdict(dict)
        for call_name, call_outcome, count in counts:
            by_outcome[call_name][call_outcome] = count
        top_errors: defaultdict[str, list[ErrorCount]] = defaultdict(list)
        for call_name, error, count in errors:
            if len(top_errors[call_name]) < _TOP_ERRORS:
                top_errors[call_name].append(ErrorCount(error=error, count=count))

        summary = sorted(
            (
                CallSummary(
                    name=call_name,
                    calls=sum(outcomes.values()),
                    by_outcome={o: outcomes[o] for o in CallOutcome if o in outcomes},
                    top_errors=top_errors[call_name],
                )
                for call_name, outcomes in by_outcome.items()
            ),
            key=lambda entry: (-entry.calls, entry.name),
        )
        total = sum(entry.calls for entry in summary)
        truncated = (
            f"{total} calls match and {len(calls)} are shown. Narrow by name, "
            "outcome or since to see the others."
            if len(calls) == limit and len(calls) < total
            else None
        )
        return CallList(
            calls=[
                CallResult(
                    at=call.at,
                    interface=call.interface,
                    name=call.name,
                    client=call.client,
                    arguments=call.arguments,
                    outcome=call.outcome,
                    error=call.error,
                    duration_ms=call.duration_ms,
                    run_id=call.run_id,
                )
                for call in calls
            ],
            truncated=truncated,
            summary=summary,
            recorded_since=await self._call_db.oldest_at(),
        )
