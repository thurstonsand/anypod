"""add speakers, voices and spellings.

Revision ID: 8e4b2d6f1a93
Revises: 9d3f6a0b8e21
Create Date: 2026-12-02 06:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# revision identifiers, used by Alembic.
revision: str = "8e4b2d6f1a93"
down_revision: str | Sequence[str] | None = "9d3f6a0b8e21"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "speaker",
        sa.Column("id", sa.Integer(), primary_key=True, nullable=False),
        sa.Column("name", sa.String(collation="NOCASE"), nullable=True),
        sa.Column("created_at", TimezoneAwareDatetime(), nullable=False),
    )
    op.create_index("idx_speaker_name", "speaker", ["name"], unique=True)
    op.create_table(
        "voice",
        sa.Column("feed_id", sa.String(), primary_key=True, nullable=False),
        sa.Column("download_id", sa.String(), primary_key=True, nullable=False),
        sa.Column("label", sa.String(), primary_key=True, nullable=False),
        sa.Column(
            "speaker_id", sa.Integer(), sa.ForeignKey("speaker.id"), nullable=False
        ),
        sa.Column("voiceprint", sa.LargeBinary(), nullable=True),
        sa.Column("similarity", sa.Float(), nullable=True),
    )
    op.create_index("idx_voice_speaker", "voice", ["speaker_id"])
    op.create_table(
        "remembered_spelling",
        sa.Column("id", sa.Integer(), primary_key=True, nullable=False),
        sa.Column("feed_id", sa.String(), nullable=False),
        sa.Column("wrong", sa.String(collation="NOCASE"), nullable=False),
        sa.Column("right", sa.String(), nullable=False),
        sa.Column("download_id", sa.String(), nullable=False),
        sa.Column("batch", sa.Integer(), nullable=True),
        sa.Column("created_at", TimezoneAwareDatetime(), nullable=False),
    )
    op.create_index(
        "idx_remembered_spelling_wrong",
        "remembered_spelling",
        ["feed_id", "wrong"],
        unique=True,
    )
    op.create_table(
        "episode_fix",
        sa.Column("id", sa.Integer(), primary_key=True, nullable=False),
        sa.Column("feed_id", sa.String(), nullable=False),
        sa.Column("download_id", sa.String(), nullable=False),
        sa.Column("batch", sa.Integer(), nullable=False),
        sa.Column("wrong", sa.String(), nullable=False),
        sa.Column("right", sa.String(), nullable=False),
    )
    op.create_index(
        "idx_episode_fix_download", "episode_fix", ["feed_id", "download_id"]
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_episode_fix_download", table_name="episode_fix")
    op.drop_table("episode_fix")
    op.drop_index("idx_remembered_spelling_wrong", table_name="remembered_spelling")
    op.drop_table("remembered_spelling")
    op.drop_index("idx_voice_speaker", table_name="voice")
    op.drop_table("voice")
    op.drop_index("idx_speaker_name", table_name="speaker")
    op.drop_table("speaker")
