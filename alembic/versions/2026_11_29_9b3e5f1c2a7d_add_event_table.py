"""add event table.

Revision ID: 9b3e5f1c2a7d
Revises: b7e1c2d9a4f3
Create Date: 2026-11-29 18:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "9b3e5f1c2a7d"
down_revision: str | Sequence[str] | None = "b7e1c2d9a4f3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "event",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("at", TimezoneAwareDatetime(), nullable=False),
        sa.Column("type", sa.String(), nullable=False),
        sa.Column("feed_id", sa.String(), nullable=False),
        sa.Column("download_id", sa.String(), nullable=True),
        sa.Column("run_id", sa.String(), nullable=True),
        sa.Column("title", sa.String(), nullable=True),
        sa.Column("source_url", sa.String(), nullable=True),
        sa.Column("summary", sa.String(), nullable=False),
        sa.Column("detail", sa.JSON(), nullable=False),
    )
    op.create_index("idx_event_feed_at", "event", ["feed_id", "at"])
    op.create_index("idx_event_download_at", "event", ["download_id", "at"])
    op.create_index("idx_event_run_at", "event", ["run_id", "at"])
    op.create_index("idx_event_at", "event", ["at"])


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_event_at", table_name="event")
    op.drop_index("idx_event_run_at", table_name="event")
    op.drop_index("idx_event_download_at", table_name="event")
    op.drop_index("idx_event_feed_at", table_name="event")
    op.drop_table("event")
