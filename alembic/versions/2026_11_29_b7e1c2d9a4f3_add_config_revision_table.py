"""add config_revision table.

Revision ID: b7e1c2d9a4f3
Revises: b7e2c41f9a30
Create Date: 2026-11-29 18:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "b7e1c2d9a4f3"
down_revision: str | Sequence[str] | None = "b7e2c41f9a30"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "config_revision",
        sa.Column("id", sa.Integer(), primary_key=True, nullable=False),
        sa.Column("revision", sa.String(), nullable=False),
        sa.Column("at", TimezoneAwareDatetime(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("reason", sa.String(), nullable=True),
        sa.Column("text", sa.Text(), nullable=False),
    )
    op.create_index("idx_config_revision_revision", "config_revision", ["revision"])
    op.create_index("idx_config_revision_at", "config_revision", ["at"])


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_config_revision_at", table_name="config_revision")
    op.drop_index("idx_config_revision_revision", table_name="config_revision")
    op.drop_table("config_revision")
