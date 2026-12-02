"""add transcription state.

Revision ID: 5c8a1e7d3b20
Revises: c3a9e7f1d2b4
Create Date: 2026-12-02 01:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "5c8a1e7d3b20"
down_revision: str | Sequence[str] | None = "c3a9e7f1d2b4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "feed",
        sa.Column("transcribe", sa.Boolean(), nullable=False, server_default="0"),
    )
    op.add_column(
        "download",
        sa.Column("transcription_queued_at", TimezoneAwareDatetime(), nullable=True),
    )
    op.add_column(
        "download", sa.Column("transcribed_at", TimezoneAwareDatetime(), nullable=True)
    )
    op.create_index(
        "idx_download_transcription_queued_at", "download", ["transcription_queued_at"]
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_download_transcription_queued_at", table_name="download")
    op.drop_column("download", "transcribed_at")
    op.drop_column("download", "transcription_queued_at")
    op.drop_column("feed", "transcribe")
