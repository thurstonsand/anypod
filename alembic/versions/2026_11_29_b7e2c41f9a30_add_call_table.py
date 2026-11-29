"""add call table.

Revision ID: b7e2c41f9a30
Revises: 4dc8949d5e98
Create Date: 2026-11-29 18:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "b7e2c41f9a30"
down_revision: str | Sequence[str] | None = "4dc8949d5e98"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "call",
        sa.Column("id", sa.Integer(), primary_key=True, nullable=False),
        sa.Column("at", TimezoneAwareDatetime(), nullable=False),
        sa.Column("interface", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("client", sa.String(), nullable=True),
        sa.Column("arguments", sa.JSON(), nullable=False),
        sa.Column("outcome", sa.String(), nullable=False),
        sa.Column("error", sa.String(), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=False),
        sa.Column("run_id", sa.String(), nullable=True),
    )
    op.create_index("idx_call_at", "call", ["at"])
    op.create_index("idx_call_name_at", "call", ["name", "at"])


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_call_name_at", table_name="call")
    op.drop_index("idx_call_at", table_name="call")
    op.drop_table("call")
