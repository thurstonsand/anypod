"""index the words of every spelling, so a search can tell what a name was heard as.

One full-text index for each table of spellings, over the table itself.
Triggers keep each in step with its table, in the transaction of the write.

Revision ID: c41f7a90d2be
Revises: 97ddcebd6b6a
Create Date: 2027-01-01 12:00:00.000000
"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "c41f7a90d2be"
down_revision: str | Sequence[str] | None = "97ddcebd6b6a"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLES = ("remembered_spelling", "episode_fix")


def upgrade() -> None:
    """Upgrade schema."""
    for table in _TABLES:
        words = f"{table}_words"
        drop_old = (
            f"INSERT INTO {words} ({words}, rowid, wrong, right) "
            "VALUES ('delete', OLD.id, OLD.wrong, OLD.right);"
        )
        add_new = (
            f"INSERT INTO {words} (rowid, wrong, right) "
            "VALUES (NEW.id, NEW.wrong, NEW.right);"
        )
        op.execute(
            f"CREATE VIRTUAL TABLE {words} USING fts5("
            f"wrong, right, content='{table}', content_rowid='id', "
            "tokenize='unicode61 remove_diacritics 2')"
        )
        op.execute(f"INSERT INTO {words} ({words}) VALUES ('rebuild')")
        op.execute(
            f"CREATE TRIGGER {words}_insert AFTER INSERT ON {table} BEGIN {add_new} END"
        )
        op.execute(
            f"CREATE TRIGGER {words}_delete AFTER DELETE ON {table} "
            f"BEGIN {drop_old} END"
        )
        op.execute(
            f"CREATE TRIGGER {words}_update AFTER UPDATE OF id, wrong, right ON {table} "
            f"BEGIN {drop_old} {add_new} END"
        )


def downgrade() -> None:
    """Downgrade schema."""
    for table in _TABLES:
        for event in ("insert", "delete", "update"):
            op.execute(f"DROP TRIGGER {table}_words_{event}")
        op.execute(f"DROP TABLE {table}_words")
