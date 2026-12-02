"""add clip captions.

Revision ID: e4b7c2a9f150
Revises: 5c8a1e7d3b20
Create Date: 2026-12-02 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "e4b7c2a9f150"
down_revision: str | Sequence[str] | None = "5c8a1e7d3b20"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_ARGUMENTS = ["feed_id", "download_id", "start", "end", "audio_only", "title"]


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "clip",
        sa.Column("captions", sa.String(), nullable=False, server_default="none"),
    )
    op.drop_index("idx_clip_arguments", table_name="clip")
    op.create_index(
        "idx_clip_arguments", "clip", [*_ARGUMENTS, "captions"], unique=True
    )


def downgrade() -> None:
    """Downgrade schema.

    Raises:
        RuntimeError: If one cut has clips in more than one caption style;
            the older index holds one of them. Nothing is changed.
    """
    groups = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT group_concat(id, ', ') FROM clip GROUP BY feed_id, "
                'download_id, start, "end", audio_only, title HAVING count(*) > 1'
            )
        )
        .scalars()
        .all()
    )
    if groups:
        raise RuntimeError(
            "Cannot downgrade below e4b7c2a9f150: these clips are one cut in "
            "different caption styles, and before it a clip has no captions, "
            f"so only one of each group can stay: {'; '.join(groups)}. Remove "
            "the others with remove_clip and downgrade again."
        )
    op.drop_index("idx_clip_arguments", table_name="clip")
    op.create_index("idx_clip_arguments", "clip", _ARGUMENTS, unique=True)
    op.drop_column("clip", "captions")
