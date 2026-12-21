"""add each feed's link, the show's page its RSS publishes.

A feed's RSS published its source_url as its link. For a podcast feed that is
the feed's address, which on a paid feed is a secret, so the page is now its
own column. Every other feed keeps what its RSS published: its source_url. A
podcast feed's page is the upstream channel's link, which only a fetch of the
feed can tell, so it starts empty and the next apply of the feed, at boot or
on a config change, fills it in.

Revision ID: 5d2b8e1f4a7c
Revises: b773cea95448
Create Date: 2026-12-21 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlmodel.sql.sqltypes import AutoString

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "5d2b8e1f4a7c"
down_revision: str | Sequence[str] | None = "b773cea95448"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column("feed", sa.Column("link", AutoString(), nullable=True))
    op.execute("UPDATE feed SET link = source_url WHERE source_type != 'PODCAST'")


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("feed", "link")
