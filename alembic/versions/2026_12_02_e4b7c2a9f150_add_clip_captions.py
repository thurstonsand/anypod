"""add clip captions.

Revision ID: e4b7c2a9f150
Revises: 5c8a1e7d3b20
Create Date: 2026-12-02 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "e4b7c2a9f150"
down_revision: str | Sequence[str] | None = "5c8a1e7d3b20"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_ARGUMENTS = ["feed_id", "download_id", "start", "end", "audio_only", "title"]


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "clip",
        sa.Column("captions", sa.String(), nullable=False, server_default="none"),
    )
    op.drop_index("idx_clip_arguments", table_name="clip")
    op.create_index(
        "idx_clip_arguments", "clip", [*_ARGUMENTS, "captions"], unique=True
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_clip_arguments", table_name="clip")
    op.create_index("idx_clip_arguments", "clip", _ARGUMENTS, unique=True)
    op.drop_column("clip", "captions")
