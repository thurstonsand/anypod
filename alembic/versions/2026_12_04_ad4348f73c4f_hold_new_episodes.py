"""hold new episodes out of the RSS until their processing is done.

Every download that was ever downloaded entered its feed's RSS before this
revision, so each is marked released and is never held.

Revision ID: ad4348f73c4f
Revises: 557a26171c66
Create Date: 2026-12-04 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "ad4348f73c4f"
down_revision: str | Sequence[str] | None = "557a26171c66"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "download", sa.Column("released_at", TimezoneAwareDatetime(), nullable=True)
    )
    op.add_column(
        "download", sa.Column("edit_failed_at", TimezoneAwareDatetime(), nullable=True)
    )
    op.execute(
        "UPDATE download SET released_at = COALESCE(downloaded_at, updated_at) "
        "WHERE status = 'DOWNLOADED' OR downloaded_at IS NOT NULL"
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("download", "edit_failed_at")
    op.drop_column("download", "released_at")
