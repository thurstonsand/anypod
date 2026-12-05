"""add each episode's chapters and their place in the chapters queue.

A new episode held out of the RSS when this ships goes on through its
chapters: one already transcribed is queued for them here, and one still
waiting to be transcribed is queued when its transcript is stored. Episodes
already in the RSS get chapters only when asked for them.

Revision ID: c7d1e5a9f3b2
Revises: ad4348f73c4f
Create Date: 2026-12-05 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "c7d1e5a9f3b2"
down_revision: str | Sequence[str] | None = "ad4348f73c4f"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column("download", sa.Column("chapters", sa.JSON(), nullable=True))
    for column in ("chapters_queued_at", "chapters_written_at", "chapters_failed_at"):
        op.add_column(
            "download", sa.Column(column, TimezoneAwareDatetime(), nullable=True)
        )
    op.create_index(
        "idx_download_chapters_queued_at", "download", ["chapters_queued_at"]
    )
    # Written as SQLAlchemy writes a datetime, so the queue's equality check
    # on it matches.
    op.execute(
        "UPDATE download SET chapters_queued_at = "
        "strftime('%Y-%m-%d %H:%M:%S.000000', 'now') "
        "WHERE status = 'DOWNLOADED' AND released_at IS NULL "
        "AND transcribed_at IS NOT NULL"
    )


def downgrade() -> None:
    """Downgrade schema."""
    # rc.5 cannot read a history page that holds an event type it does not know.
    op.execute(
        "DELETE FROM event WHERE type IN ('chapters_written', 'chapters_failed')"
    )
    op.drop_index("idx_download_chapters_queued_at", table_name="download")
    for column in (
        "chapters_failed_at",
        "chapters_written_at",
        "chapters_queued_at",
        "chapters",
    ):
        op.drop_column("download", column)
