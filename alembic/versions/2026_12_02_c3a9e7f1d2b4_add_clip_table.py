"""add clip table.

Revision ID: c3a9e7f1d2b4
Revises: 9b3e5f1c2a7d
Create Date: 2026-12-02 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "c3a9e7f1d2b4"
down_revision: str | Sequence[str] | None = "9b3e5f1c2a7d"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "clip",
        sa.Column("id", sa.String(), primary_key=True, nullable=False),
        sa.Column("feed_id", sa.String(), nullable=False),
        sa.Column("download_id", sa.String(), nullable=False),
        sa.Column("start", sa.Float(), nullable=False),
        sa.Column("end", sa.Float(), nullable=False),
        sa.Column("title", sa.String(), nullable=False),
        sa.Column("audio_only", sa.Boolean(), nullable=False),
        sa.Column("video", sa.Boolean(), nullable=False),
        sa.Column("ext", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("created_at", TimezoneAwareDatetime(), nullable=False),
        sa.Column("last_opened_at", TimezoneAwareDatetime(), nullable=False),
    )
    op.create_index(
        "idx_clip_arguments",
        "clip",
        ["feed_id", "download_id", "start", "end", "audio_only", "title"],
        unique=True,
    )
    op.create_index("idx_clip_created_at", "clip", ["created_at"])


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_clip_created_at", table_name="clip")
    op.drop_index("idx_clip_arguments", table_name="clip")
    op.drop_table("clip")
