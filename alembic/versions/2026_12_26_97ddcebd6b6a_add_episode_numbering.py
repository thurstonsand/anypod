"""add each episode's type, season and number, as a podcast feed gives them.

Rows already stored are full episodes with no numbers. A podcast feed's
downloaded episodes take theirs from the show's feed when refresh_metadata
re-fetches their metadata; a sync leaves a downloaded episode as it is.

Revision ID: 97ddcebd6b6a
Revises: 5d2b8e1f4a7c
Create Date: 2026-12-26 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "97ddcebd6b6a"
down_revision: str | Sequence[str] | None = "5d2b8e1f4a7c"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "download",
        sa.Column("episode_type", sa.String(), nullable=False, server_default="full"),
    )
    op.add_column("download", sa.Column("season", sa.Integer(), nullable=True))
    op.add_column("download", sa.Column("episode_number", sa.Integer(), nullable=True))


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("download", "episode_number")
    op.drop_column("download", "season")
    op.drop_column("download", "episode_type")
