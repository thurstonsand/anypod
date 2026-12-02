"""add edited_at.

Revision ID: b6d2f8e4a1c7
Revises: 8e4b2d6f1a93
Create Date: 2026-12-02 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "b6d2f8e4a1c7"
down_revision: str | Sequence[str] | None = "8e4b2d6f1a93"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "download", sa.Column("edited_at", TimezoneAwareDatetime(), nullable=True)
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("download", "edited_at")
