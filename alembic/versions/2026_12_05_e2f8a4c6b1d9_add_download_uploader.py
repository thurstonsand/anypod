"""add each episode's uploader, as its source names it.

Rows already stored keep none until a sync or a metadata refresh fetches it.

Revision ID: e2f8a4c6b1d9
Revises: c7d1e5a9f3b2
Create Date: 2026-12-05 18:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlmodel.sql.sqltypes import AutoString

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "e2f8a4c6b1d9"
down_revision: str | Sequence[str] | None = "c7d1e5a9f3b2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column("download", sa.Column("uploader", AutoString(), nullable=True))


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("download", "uploader")
