"""Database access for the versions of ``feeds.yaml`` that took effect.

Rows are only ever added: each records one version of the file, in the
order the versions took effect.
"""

import logging

from sqlmodel import col, select

from ..exceptions import ConfigRevisionNotFoundError
from .decorators import handle_db_errors
from .sqlalchemy_core import SqlalchemyCore
from .types import ConfigRevision

logger = logging.getLogger(__name__)


class ConfigRevisionDatabase:
    """Manage persistence of config revisions.

    Attributes:
        _db: Core SQLAlchemy database manager.
    """

    def __init__(self, db_core: SqlalchemyCore):
        self._db = db_core

    @handle_db_errors("add config revision")
    async def add_revision(self, revision: ConfigRevision) -> None:
        """Record a version of the file that took effect.

        Args:
            revision: The version to record.

        Raises:
            DatabaseOperationError: If the insert fails.
        """
        async with self._db.session() as session:
            session.add(revision)
            await session.commit()
        logger.debug(
            "Config revision recorded.",
            extra={"revision": revision.revision, "source": revision.source},
        )

    @handle_db_errors("list config revisions")
    async def list_revisions(self, limit: int) -> list[ConfigRevision]:
        """Return the versions that took effect most recently, newest first.

        Args:
            limit: Maximum number of versions to return.

        Returns:
            The versions, newest first.

        Raises:
            DatabaseOperationError: If the query fails.
        """
        stmt = (
            select(ConfigRevision)
            .order_by(col(ConfigRevision.at).desc(), col(ConfigRevision.id).desc())
            .limit(limit)
        )
        async with self._db.session() as session:
            result = await session.execute(stmt)
            return list(result.scalars().all())

    @handle_db_errors("get config revision")
    async def get_revision(self, revision: str) -> ConfigRevision:
        """Return the latest time a revision took effect.

        Args:
            revision: The revision to read.

        Returns:
            The most recent row for the revision.

        Raises:
            ConfigRevisionNotFoundError: If the revision was never recorded.
            DatabaseOperationError: If the query fails.
        """
        stmt = (
            select(ConfigRevision)
            .where(col(ConfigRevision.revision) == revision)
            .order_by(col(ConfigRevision.at).desc(), col(ConfigRevision.id).desc())
            .limit(1)
        )
        async with self._db.session() as session:
            row = (await session.execute(stmt)).scalars().first()
        if row is None:
            raise ConfigRevisionNotFoundError(
                "Config revision not found.", revision=revision
            )
        return row
