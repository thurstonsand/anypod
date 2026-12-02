"""identify clips by what was asked.

Revision ID: 9d3f6a0b8e21
Revises: e4b7c2a9f150
Create Date: 2026-12-02 14:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "9d3f6a0b8e21"
down_revision: str | Sequence[str] | None = "e4b7c2a9f150"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema.

    A clip stored before this was asked for where it was cut; one with no
    captions was asked without them, as every clip was before captions.
    """
    op.drop_index("idx_clip_arguments", table_name="clip")
    with op.batch_alter_table("clip") as batch:
        batch.add_column(sa.Column("asked_start", sa.Float(), nullable=True))
        batch.add_column(sa.Column("asked_end", sa.Float(), nullable=True))
        batch.add_column(sa.Column("asked_captions", sa.String(), nullable=True))
    op.execute(
        "UPDATE clip SET asked_start = start, asked_end = \"end\", "
        "asked_captions = NULLIF(captions, 'none')"
    )
    with op.batch_alter_table("clip") as batch:
        batch.alter_column("asked_start", existing_type=sa.Float(), nullable=False)
        batch.alter_column("asked_end", existing_type=sa.Float(), nullable=False)
    op.create_index(
        "idx_clip_arguments",
        "clip",
        [
            "feed_id",
            "download_id",
            "asked_start",
            "asked_end",
            "audio_only",
            "title",
            "asked_captions",
        ],
        unique=True,
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_clip_arguments", table_name="clip")
    with op.batch_alter_table("clip") as batch:
        batch.drop_column("asked_captions")
        batch.drop_column("asked_end")
        batch.drop_column("asked_start")
    op.create_index(
        "idx_clip_arguments",
        "clip",
        ["feed_id", "download_id", "start", "end", "audio_only", "title", "captions"],
        unique=True,
    )
