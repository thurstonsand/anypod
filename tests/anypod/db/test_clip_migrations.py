"""Tests for the clip table's migrations: a downgrade refuses rather than lose a clip."""

from contextlib import closing
from pathlib import Path
import sqlite3

from helpers.alembic import downgrade_migrations, run_migrations
import pytest


def _clip(
    db: sqlite3.Connection, clip_id: str, asked: str | None, captions: str
) -> None:
    """Store a clip of one cut, asked with ``asked`` captions and cut with ``captions``."""
    db.execute(
        "INSERT INTO clip (id, feed_id, download_id, asked_start, asked_end, "
        'asked_captions, start, "end", title, audio_only, captions, video, ext, '
        "status, created_at, last_opened_at) VALUES (?, 'feed', 'episode', 10, 20, "
        "?, 9.9, 20.1, 'A clip', 0, ?, 1, 'mp4', 'ready', '2026-12-02 10:00:00', "
        "'2026-12-02 10:00:00')",
        (clip_id, asked, captions),
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("first", "second", "target"),
    [
        # Captions left out and asked as the style the default gave: one cut.
        ((None, "highlight"), ("highlight", "highlight"), "e4b7c2a9f150"),
        # One cut in two styles, below the revision that added styles.
        ((None, "highlight"), ("speakers", "speakers"), "5c8a1e7d3b20"),
    ],
    ids=["asked-differently", "two-styles"],
)
def test_a_downgrade_refuses_clips_the_older_index_cannot_hold(
    tmp_path: Path,
    first: tuple[str | None, str],
    second: tuple[str | None, str],
    target: str,
) -> None:
    """The downgrade raises before changing the table, and both clips stay."""
    db_path = tmp_path / "anypod.db"
    run_migrations(db_path)
    with closing(sqlite3.connect(db_path)) as db, db:
        _clip(db, "clip-one", *first)
        _clip(db, "clip-two", *second)

    with pytest.raises(RuntimeError):
        downgrade_migrations(db_path, target)

    with closing(sqlite3.connect(db_path)) as db:
        ids = [row[0] for row in db.execute("SELECT id FROM clip ORDER BY id")]
        indexes = [
            row[0]
            for row in db.execute(
                "SELECT name FROM sqlite_master WHERE tbl_name = 'clip' AND type = 'index'"
            )
        ]
    assert ids == ["clip-one", "clip-two"]
    assert "idx_clip_arguments" in indexes
