"""Database access for recorded calls.

Calls are only ever appended, read, and deleted once older than the
retention period.
"""

from collections.abc import Sequence
from datetime import datetime
import logging
from typing import cast

from sqlalchemy import ColumnElement, delete, func
from sqlmodel import col, select

from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types import Call, CallInterface, CallOutcome

logger = logging.getLogger(__name__)


def _filters(
    interface: CallInterface | None,
    name: str | None,
    outcome: CallOutcome | None,
    since: datetime | None,
) -> list[ColumnElement[bool]]:
    """Build the WHERE clauses for every given filter."""
    clauses: list[ColumnElement[bool]] = []
    if interface is not None:
        clauses.append(col(Call.interface) == interface)
    if name is not None:
        clauses.append(col(Call.name) == name)
    if outcome is not None:
        clauses.append(col(Call.outcome) == outcome)
    if since is not None:
        clauses.append(col(Call.at) >= since)
    return clauses


class CallDatabase:
    """Manage persistence of recorded calls.

    Attributes:
        _db: Core SQLAlchemy database manager.
    """

    def __init__(self, db_core: SqlalchemyCore):
        self._db = db_core

    @handle_db_errors("record call")
    async def record_call(self, call: Call) -> None:
        """Append one call.

        Args:
            call: The call to store.

        Raises:
            DatabaseOperationError: If the insert fails.
        """
        async with self._db.session() as session:
            session.add(call)
            await session.commit()

    @handle_db_errors("list calls")
    async def list_calls(
        self,
        *,
        interface: CallInterface | None,
        name: str | None,
        outcome: CallOutcome | None,
        since: datetime | None,
        limit: int,
    ) -> list[Call]:
        """Return the calls matching every given filter, newest first.

        Args:
            interface: Only calls to this adapter; None for both.
            name: Only calls to this tool or route; None for every one.
            outcome: Only calls that ended this way; None for every outcome.
            since: Only calls at or after this time; None for all time.
            limit: Maximum number of calls to return.

        Returns:
            The matching calls, most recent first.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        stmt = (
            select(Call)
            .where(*_filters(interface, name, outcome, since))
            .order_by(col(Call.at).desc(), col(Call.id).desc())
            .limit(limit)
        )
        async with self._db.session() as session:
            result = await session.execute(stmt)
            return list(result.scalars().all())

    @handle_db_errors("count calls")
    async def count_calls(
        self,
        *,
        interface: CallInterface | None,
        name: str | None,
        outcome: CallOutcome | None,
        since: datetime | None,
    ) -> Sequence[tuple[str, CallOutcome, int]]:
        """Count the calls matching every given filter, by name and outcome.

        Args:
            interface: Only calls to this adapter; None for both.
            name: Only calls to this tool or route; None for every one.
            outcome: Only calls that ended this way; None for every outcome.
            since: Only calls at or after this time; None for all time.

        Returns:
            One ``(name, outcome, count)`` row per name and outcome that occurs.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        stmt = (
            select(col(Call.name), col(Call.outcome), func.count())
            .where(*_filters(interface, name, outcome, since))
            .group_by(col(Call.name), col(Call.outcome))
        )
        async with self._db.session() as session:
            result = await session.execute(stmt)
            return [(row[0], row[1], row[2]) for row in result.all()]

    @handle_db_errors("count call errors")
    async def count_errors(
        self,
        *,
        interface: CallInterface | None,
        name: str | None,
        outcome: CallOutcome | None,
        since: datetime | None,
    ) -> Sequence[tuple[str, str, int]]:
        """Count each error sentence of the calls matching every given filter.

        Args:
            interface: Only calls to this adapter; None for both.
            name: Only calls to this tool or route; None for every one.
            outcome: Only calls that ended this way; None for every outcome.
            since: Only calls at or after this time; None for all time.

        Returns:
            One ``(name, error, count)`` row per name and error, most frequent first.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        count = func.count().label("count")
        stmt = (
            select(col(Call.name), col(Call.error), count)
            .where(
                col(Call.error).is_not(None),
                *_filters(interface, name, outcome, since),
            )
            .group_by(col(Call.name), col(Call.error))
            .order_by(count.desc(), col(Call.error))
        )
        async with self._db.session() as session:
            result = await session.execute(stmt)
            # The WHERE clause keeps only rows whose error is set.
            return [(row[0], cast(str, row[1]), row[2]) for row in result.all()]

    @handle_db_errors("read the oldest call's time")
    async def oldest_at(self) -> datetime | None:
        """Return when the oldest call held was made, or None when none is held.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        async with self._db.session() as session:
            return (await session.execute(select(func.min(col(Call.at))))).scalar_one()

    @handle_db_errors("delete old calls")
    async def delete_calls_before(self, cutoff: datetime) -> int:
        """Delete every call recorded before ``cutoff``.

        Args:
            cutoff: Calls at an earlier time are deleted.

        Returns:
            Number of calls deleted.

        Raises:
            DatabaseOperationError: If the delete fails.
        """
        async with self._db.session() as session:
            result = await session.execute(delete(Call).where(col(Call.at) < cutoff))
            await session.commit()
            deleted = self._db.as_cursor_result(result).rowcount
        logger.debug("Old calls deleted.", extra={"deleted": deleted})
        return deleted
