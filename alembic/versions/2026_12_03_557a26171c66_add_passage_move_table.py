"""add passage move table.

Revision ID: 557a26171c66
Revises: 4f7c1b9e2d58
Create Date: 2026-12-03 20:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "557a26171c66"
down_revision: str | Sequence[str] | None = "4f7c1b9e2d58"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "passage_move",
        sa.Column("id", sa.Integer(), primary_key=True, nullable=False),
        sa.Column("feed_id", sa.String(), nullable=False),
        sa.Column("download_id", sa.String(), nullable=False),
        sa.Column("first_word", sa.Integer(), nullable=False),
        sa.Column("last_word", sa.Integer(), nullable=False),
        sa.Column("label", sa.String(), nullable=False),
        sa.Column("transcript", sa.String(), nullable=False),
    )
    op.create_index(
        "idx_passage_move_download", "passage_move", ["feed_id", "download_id"]
    )


def downgrade() -> None:
    """Downgrade schema; every passage moved is given back to the label the diarizer chose."""
    op.drop_index("idx_passage_move_download", table_name="passage_move")
    op.drop_table("passage_move")
