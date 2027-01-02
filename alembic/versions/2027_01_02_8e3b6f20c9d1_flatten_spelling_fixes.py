"""let every spelling match only what was heard, and record the reviews of a podcast's spellings.

An episode's fixes no longer apply in batches, each over what the last one
wrote, so neither table says which batch a spelling was made in. A fix
stored over another fix's words must be converted before this runs, or it
matches nothing after it.

Revision ID: 8e3b6f20c9d1
Revises: c41f7a90d2be
Create Date: 2027-01-02 06:30:00.000000
"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "8e3b6f20c9d1"
down_revision: str | Sequence[str] | None = "c41f7a90d2be"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    # Altered in place: recreating a table would drop the triggers that keep
    # its full-text index in step.
    op.execute("ALTER TABLE episode_fix DROP COLUMN batch")
    op.execute("ALTER TABLE remembered_spelling DROP COLUMN batch")
    op.execute("ALTER TABLE remembered_spelling ADD COLUMN review_queued_at DATETIME")
    op.execute("ALTER TABLE remembered_spelling ADD COLUMN overruled_at_review INTEGER")


def downgrade() -> None:
    """Downgrade schema."""
    op.execute("ALTER TABLE remembered_spelling DROP COLUMN overruled_at_review")
    op.execute("ALTER TABLE remembered_spelling DROP COLUMN review_queued_at")
    op.execute("ALTER TABLE remembered_spelling ADD COLUMN batch INTEGER")
    op.execute("ALTER TABLE episode_fix ADD COLUMN batch INTEGER NOT NULL DEFAULT 0")
