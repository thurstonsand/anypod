"""add run table.

Revision ID: 4dc8949d5e98
Revises: fd790245b92e
Create Date: 2026-11-29 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "4dc8949d5e98"
down_revision: str | Sequence[str] | None = "fd790245b92e"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "run",
        sa.Column("id", sa.String(), primary_key=True, nullable=False),
        sa.Column("feed_id", sa.String(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("trigger", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("phase", sa.String(), nullable=True),
        sa.Column("current_download_id", sa.String(), nullable=True),
        sa.Column("current_title", sa.String(), nullable=True),
        sa.Column("current_started_at", TimezoneAwareDatetime(), nullable=True),
        sa.Column("seen_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("queued_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("downloaded_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("archived_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("errors", sa.JSON(), nullable=False),
        sa.Column("config_revision", sa.String(), nullable=True),
        sa.Column("sync_cursor_before", TimezoneAwareDatetime(), nullable=True),
        sa.Column("sync_cursor_after", TimezoneAwareDatetime(), nullable=True),
        sa.Column("queued_at", TimezoneAwareDatetime(), nullable=False),
        sa.Column("started_at", TimezoneAwareDatetime(), nullable=True),
        sa.Column("finished_at", TimezoneAwareDatetime(), nullable=True),
    )
    op.create_index("idx_run_feed_queued_at", "run", ["feed_id", "queued_at"])
    op.create_index("idx_run_status", "run", ["status"])


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_run_status", table_name="run")
    op.drop_index("idx_run_feed_queued_at", table_name="run")
    op.drop_table("run")
