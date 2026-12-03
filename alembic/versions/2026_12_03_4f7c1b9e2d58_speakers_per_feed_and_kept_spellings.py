"""give each speaker one feed, and keep removed spellings.

Revision ID: 4f7c1b9e2d58
Revises: b6d2f8e4a1c7
Create Date: 2026-12-03 12:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op
from anypod.db.types.timezone_aware_datetime import TimezoneAwareDatetime

# Batch mode rebuilds a table from its reflection, which loses a column's
# collation in SQLite, so each rebuild states the NOCASE columns again.
_NOCASE = sa.String(collation="NOCASE")
# SQLite's NOCASE folds ASCII letters alone.
_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")

# revision identifiers, used by Alembic.
revision: str = "4f7c1b9e2d58"
down_revision: str | Sequence[str] | None = "b6d2f8e4a1c7"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema.

    A speaker whose voices are on several feeds is split into one speaker per
    feed, each with its name: it keeps its ID on the feed with most of its
    voices, the first feed by ID on a tie, and every other feed's voices move
    to a copy of it. A speaker with no voice is deleted.
    """
    bind = op.get_bind()
    op.drop_index("idx_speaker_name", table_name="speaker")
    with op.batch_alter_table("speaker") as batch:
        batch.add_column(sa.Column("feed_id", sa.String(), nullable=True))
        batch.alter_column("name", existing_type=sa.String(), type_=_NOCASE)
    op.execute("DELETE FROM speaker WHERE id NOT IN (SELECT speaker_id FROM voice)")
    rows = bind.execute(
        sa.text(
            "SELECT speaker_id, feed_id FROM voice GROUP BY speaker_id, feed_id "
            "ORDER BY speaker_id, count(*) DESC, feed_id"
        )
    ).all()
    kept: set[int] = set()
    for speaker_id, feed_id in rows:
        if speaker_id not in kept:
            kept.add(speaker_id)
            bind.execute(
                sa.text("UPDATE speaker SET feed_id = :feed WHERE id = :id"),
                {"feed": feed_id, "id": speaker_id},
            )
            continue
        copy = bind.execute(
            sa.text(
                "INSERT INTO speaker (feed_id, name, created_at) "
                "SELECT :feed, name, created_at FROM speaker WHERE id = :id"
            ),
            {"feed": feed_id, "id": speaker_id},
        ).lastrowid
        bind.execute(
            sa.text(
                "UPDATE voice SET speaker_id = :copy "
                "WHERE speaker_id = :id AND feed_id = :feed"
            ),
            {"copy": copy, "id": speaker_id, "feed": feed_id},
        )
    with op.batch_alter_table("speaker") as batch:
        batch.alter_column("feed_id", existing_type=sa.String(), nullable=False)
        batch.alter_column("name", existing_type=sa.String(), type_=_NOCASE)
    op.create_index("idx_speaker_name", "speaker", ["feed_id", "name"], unique=True)

    with op.batch_alter_table("remembered_spelling") as batch:
        batch.alter_column("download_id", existing_type=sa.String(), nullable=True)
        batch.alter_column("wrong", existing_type=sa.String(), type_=_NOCASE)
        batch.add_column(
            sa.Column("removed_at", TimezoneAwareDatetime(), nullable=True)
        )
    op.add_column(
        "feed",
        sa.Column(
            "remember_spellings", sa.Boolean(), nullable=False, server_default="1"
        ),
    )


def downgrade() -> None:
    """Downgrade schema.

    Speakers of different feeds with one name, ignoring case, become one, as
    before this revision a name was unique on the server: the one with the
    lowest ID keeps its ID and takes the others' voices. Removed spellings are
    deleted, so the editor may remember them again, and a spelling set by
    ``fix_spelling`` keeps applying with an empty episode ID.
    """
    bind = op.get_bind()
    op.drop_column("feed", "remember_spellings")
    op.execute("DELETE FROM remembered_spelling WHERE removed_at IS NOT NULL")
    op.execute(
        "UPDATE remembered_spelling SET download_id = '' WHERE download_id IS NULL"
    )
    with op.batch_alter_table("remembered_spelling") as batch:
        batch.drop_column("removed_at")
        batch.alter_column("download_id", existing_type=sa.String(), nullable=False)
        batch.alter_column("wrong", existing_type=sa.String(), type_=_NOCASE)

    op.drop_index("idx_speaker_name", table_name="speaker")
    named = bind.execute(
        sa.text("SELECT id, name FROM speaker WHERE name IS NOT NULL ORDER BY id")
    ).all()
    first: dict[str, int] = {}
    for speaker_id, name in named:
        into = first.setdefault(name.translate(_ASCII_LOWER), speaker_id)
        if into == speaker_id:
            continue
        bind.execute(
            sa.text("UPDATE voice SET speaker_id = :into WHERE speaker_id = :id"),
            {"into": into, "id": speaker_id},
        )
        bind.execute(sa.text("DELETE FROM speaker WHERE id = :id"), {"id": speaker_id})
    with op.batch_alter_table("speaker") as batch:
        batch.drop_column("feed_id")
        batch.alter_column("name", existing_type=sa.String(), type_=_NOCASE)
    op.create_index("idx_speaker_name", "speaker", ["name"], unique=True)
