"""Cron expression data type for Anypod configuration.

This module provides the CronExpression dataclass for representing
cron schedules with validation.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime, tzinfo
from typing import Any

from apscheduler.triggers.cron import CronTrigger  # type: ignore
from croniter import croniter

_FIELD_NAMES = {
    "minute": "minute",
    "hour": "hour",
    "day": "day-of-month",
    "month": "month",
    "day_of_week": "day-of-week",
    "second": "second",
}
_CRON_HELP = (
    'Use five fields (minute hour day month weekday), such as "0 3 * * *", or '
    'a shortcut such as "@daily".'
)


def _trigger_accepts(name: str, value: int | str | None) -> bool:
    """Return whether APScheduler's cron trigger accepts ``value`` for one field."""
    try:
        CronTrigger(**{name: value})  # type: ignore
    except ValueError:
        return False
    return True


@dataclass(frozen=True)
class CronExpression:
    """Data representation of a cron expression.

    Takes the cron expression string as input. The expression
    can be either 5 or 6 fields long, with the sixth field being
    an optional "second" field.

    Each position is:
        * * * * * *
        | | | | | |
        | | | | | second (0-59)
        | | | | day of the week (0-6) (Sunday to Saturday; 7 is also Sunday)
        | | | month (1-12)
        | | day of the month (1-31)
        | hour (0-23)
        minute (0-59)

    Also possible to use aliases:
        - @midnight: 0 0 * * *
        - @hourly: 0 * * * *
        - @daily: 0 0 * * *
        - @weekly: 0 0 * * 0
        - @monthly: 0 0 1 * *
        - @yearly: 0 0 1 1 *
        - @annually: 0 0 1 1 *

    Attributes:
        cron_str: Cron expression string
        minute: Minute (0-59)
        hour: Hour (0-23)
        day: Day of month (1-31)
        month: Month (1-12)
        day_of_week: Day of week (0-6, Sunday=0)
        second: Second (0-59)
    """

    cron_str: str = field(repr=False, hash=False, compare=False)
    _itr: croniter = field(init=False, repr=False, hash=False, compare=False)

    minute: int | str | None = field(init=False)
    hour: int | str | None = field(init=False)
    day: int | str | None = field(init=False)
    month: int | str | None = field(init=False)
    day_of_week: int | str | None = field(init=False)
    second: int | str | None = field(init=False)

    def __post_init__(self):
        # Use object.__setattr__ to bypass frozen restriction during init
        _set = object.__setattr__
        try:
            _set(self, "_itr", croniter(self.cron_str))
        except ValueError as e:
            raise ValueError(
                f'"{self.cron_str}" is not a cron expression anypod understands. '
                f"{_CRON_HELP}"
            ) from e
        match self._itr.expressions:
            case (minute, hour, day, month, day_of_week):
                _set(self, "minute", minute)
                _set(self, "hour", hour)
                _set(self, "day", day)
                _set(self, "month", month)
                _set(self, "day_of_week", day_of_week)
                _set(self, "second", None)
            case (minute, hour, day, month, day_of_week, second):
                _set(self, "minute", minute)
                _set(self, "hour", hour)
                _set(self, "day", day)
                _set(self, "month", month)
                _set(self, "day_of_week", day_of_week)
                _set(self, "second", second)
            case (_, _, _, _, _, _, year):
                raise ValueError(
                    f"Invalid cron expression: year value not allowed (but used {year})"
                )
            case _:
                raise ValueError(f"Invalid cron expression: {self.cron_str}")
        self._require_schedulable()

    def _require_schedulable(self) -> None:
        """Refuse an expression croniter reads but anypod's scheduler cannot run.

        croniter accepts extensions such as ``L`` and ``W`` in the day of the
        month that APScheduler's trigger rejects, and keeps the ``#`` of a
        weekday such as ``1#2`` aside, where the conversion to APScheduler's
        weekday numbering would drop it.

        Raises:
            ValueError: Naming the field the scheduler cannot run.
        """
        fields = {
            "minute": self.minute,
            "hour": self.hour,
            "day": self.day,
            "month": self.month,
            "day_of_week": self.apscheduler_day_of_week,
            "second": self.second,
        }
        unrunnable = "day_of_week" if "#" in str(self.day_of_week) else None
        if unrunnable is None:
            try:
                self.trigger(UTC, jitter=0)
            except ValueError:
                unrunnable = next(
                    name
                    for name, value in fields.items()
                    if not _trigger_accepts(name, value)
                )
        if unrunnable is not None:
            written = self.cron_str.split()[list(fields).index(unrunnable)]
            raise ValueError(
                f'"{self.cron_str}" has "{written}" in its {_FIELD_NAMES[unrunnable]} '
                "field, which anypod's scheduler cannot run. Use numbers, ranges "
                "such as 1-5, lists such as 1,15, and steps such as */2."
            )

    def trigger(self, timezone: tzinfo | str, jitter: int) -> Any:
        """Build the APScheduler trigger that runs on this schedule.

        Args:
            timezone: The timezone the schedule is read in.
            jitter: Seconds of random delay to add to each run.

        Returns:
            The trigger.
        """
        return CronTrigger(  # type: ignore
            minute=self.minute,
            hour=self.hour,
            day=self.day,
            month=self.month,
            day_of_week=self.apscheduler_day_of_week,
            second=self.second,
            jitter=jitter,
            timezone=timezone,
        )

    def next(self, start_time: datetime) -> datetime:
        """Get the next datetime that matches the cron expression.

        Args:
            start_time: The datetime to start from

        Returns:
            The next datetime that matches the cron expression
        """
        return self._itr.get_next(datetime, start_time=start_time)  # type: ignore[return-value]

    def prev(self, start_time: datetime) -> datetime:
        """Get the previous datetime that matches the cron expression.

        Args:
            start_time: The datetime to start from

        Returns:
            The previous datetime that matches the cron expression
        """
        return self._itr.get_prev(datetime, start_time=start_time)  # type: ignore[return-value]

    @property
    def apscheduler_day_of_week(self) -> str | None:
        """Convert POSIX day-of-week field to APScheduler 3.x numbering.

        POSIX cron (and croniter) treats Sunday as 0 or 7 and Monday as 1,
        whereas APScheduler 3.x treats Monday as 0 and Sunday as 6.

        Returns:
            APScheduler-compatible day-of-week string, or None if unset.
        """
        if self.day_of_week is None:
            return None
        if str(self.day_of_week) == "*":
            return "*"

        expanded_dow = self._itr.expanded[4]
        if expanded_dow == ["*"]:
            return "*"

        # Convert POSIX ints (0=Sun..6=Sat, 7=Sun) -> APScheduler ints (0=Mon..6=Sun)
        if expanded_dow and all(isinstance(d, int) for d in expanded_dow):
            ap_days = sorted({(d - 1) % 7 for d in expanded_dow if isinstance(d, int)})
            return ",".join(str(d) for d in ap_days)

        return str(self.day_of_week)

    def __str__(self) -> str:
        """Return the cron expression string."""
        return self.cron_str
