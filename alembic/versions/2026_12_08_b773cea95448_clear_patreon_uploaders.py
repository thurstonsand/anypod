"""clear the uploader of every Patreon episode.

Before this revision a Patreon episode's uploader was the person who
published the post, not the campaign. Which campaign a stored post came from
is not recorded, so each is cleared rather than corrected; a later fetch that
names the campaign fills it in.

Revision ID: b773cea95448
Revises: e2f8a4c6b1d9
Create Date: 2026-12-08 12:00:00.000000
"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "b773cea95448"
down_revision: str | Sequence[str] | None = "e2f8a4c6b1d9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.execute(
        "UPDATE download SET uploader = NULL "
        "WHERE uploader IS NOT NULL "
        "AND (source_url LIKE '%://patreon.com/%' "
        "OR source_url LIKE '%://%.patreon.com/%')"
    )


def downgrade() -> None:
    """Downgrade schema."""
