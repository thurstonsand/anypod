"""Tests for the migration that gives each speaker one feed and keeps removed spellings."""

from contextlib import closing
from pathlib import Path
import sqlite3

from helpers.alembic import downgrade_migrations, run_migrations
import pytest

BEFORE = "b6d2f8e4a1c7"


def _speaker(db: sqlite3.Connection, speaker_id: int, name: str | None) -> None:
    db.execute(
        "INSERT INTO speaker (id, name, created_at) VALUES (?, ?, '2026-12-02 10:00:00')",
        (speaker_id, name),
    )


def _voice(
    db: sqlite3.Connection, feed_id: str, download_id: str, label: str, speaker: int
) -> None:
    db.execute(
        "INSERT INTO voice (feed_id, download_id, label, speaker_id, voiceprint) "
        "VALUES (?, ?, ?, ?, x'00')",
        (feed_id, download_id, label, speaker),
    )


def _voices(db: sqlite3.Connection) -> list[tuple[str, str, str, str | None]]:
    """Each voice with its speaker's feed, if the table has one, and name."""
    feed = (
        "s.feed_id"
        if "feed_id" in {row[1] for row in db.execute("PRAGMA table_info(speaker)")}
        else "NULL"
    )
    return db.execute(
        f"SELECT v.feed_id, v.download_id, {feed}, s.name FROM voice v "
        "JOIN speaker s ON s.id = v.speaker_id ORDER BY v.feed_id, v.download_id, v.label"
    ).fetchall()


@pytest.mark.unit
def test_upgrade_splits_a_speaker_heard_on_two_feeds_and_downgrade_joins_names_again(
    tmp_path: Path,
) -> None:
    """Each feed gets the speaker with its name; going back, one name is one speaker again."""
    db_path = tmp_path / "anypod.db"
    run_migrations(db_path)
    downgrade_migrations(db_path, BEFORE)
    with closing(sqlite3.connect(db_path)) as db, db:
        _speaker(db, 1, "Nilay Patel")
        _voice(db, "decoder", "a", "v1", 1)
        _voice(db, "decoder", "b", "v1", 1)
        _voice(db, "vergecast", "c", "v2", 1)
        _speaker(db, 2, None)
        _voice(db, "vergecast", "c", "v1", 2)
        _speaker(db, 3, "Gone")
        db.execute(
            'INSERT INTO remembered_spelling (feed_id, wrong, "right", download_id, '
            "batch, created_at) VALUES ('decoder', 'Neil Ip Tell', 'Nilay Patel', "
            "'a', 0, '2026-12-02 10:00:00'), ('decoder', 'Éva', 'Eva', 'a', 0, "
            "'2026-12-02 10:00:00'), ('decoder', 'éva', 'Eve', 'b', 0, "
            "'2026-12-02 11:00:00')"
        )

    run_migrations(db_path)
    with closing(sqlite3.connect(db_path)) as db:
        upgraded = _voices(db)
        speakers = db.execute(
            "SELECT id, feed_id, name FROM speaker ORDER BY id"
        ).fetchall()
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(
                "INSERT INTO speaker (feed_id, name, created_at) "
                "VALUES ('decoder', 'nilay patel', '2026-12-03 10:00:00')"
            )
        keys = db.execute(
            'SELECT wrong, wrong_key, "right" FROM remembered_spelling ORDER BY id'
        ).fetchall()
    with closing(sqlite3.connect(db_path)) as db, db:
        db.execute(
            'INSERT INTO remembered_spelling (feed_id, wrong, wrong_key, "right", '
            "download_id, batch, created_at, removed_at) VALUES "
            "('decoder', 'Google search', 'google search', 'Google Search', 'a', "
            "NULL, '2026-12-02 10:00:00', '2026-12-03 10:00:00'), "
            "('decoder', 'Dicotter', 'dicotter', 'Decoder', NULL, NULL, "
            "'2026-12-03 10:00:00', NULL)"
        )
    downgrade_migrations(db_path, BEFORE)
    with closing(sqlite3.connect(db_path)) as db:
        downgraded = _voices(db)
        nilay = db.execute(
            "SELECT DISTINCT speaker_id FROM voice v JOIN speaker s "
            "ON s.id = v.speaker_id WHERE s.name = 'Nilay Patel'"
        ).fetchall()
        spellings = db.execute(
            'SELECT wrong, "right", download_id FROM remembered_spelling ORDER BY id'
        ).fetchall()

    assert upgraded == [
        ("decoder", "a", "decoder", "Nilay Patel"),
        ("decoder", "b", "decoder", "Nilay Patel"),
        ("vergecast", "c", "vergecast", None),
        ("vergecast", "c", "vergecast", "Nilay Patel"),
    ]
    assert speakers[:2] == [(1, "decoder", "Nilay Patel"), (2, "vergecast", None)]
    assert keys == [
        ("Neil Ip Tell", "neil ip tell", "Nilay Patel"),
        ("éva", "éva", "Eve"),
    ]
    assert [(feed, name) for _, feed, name in speakers[2:]] == [
        ("vergecast", "Nilay Patel")
    ]
    assert downgraded == [
        ("decoder", "a", None, "Nilay Patel"),
        ("decoder", "b", None, "Nilay Patel"),
        ("vergecast", "c", None, None),
        ("vergecast", "c", None, "Nilay Patel"),
    ]
    assert nilay == [(1,)]
    assert spellings == [
        ("Neil Ip Tell", "Nilay Patel", "a"),
        ("éva", "Eve", "b"),
        ("Dicotter", "Decoder", ""),
    ]


@pytest.mark.unit
def test_downgrade_joins_only_names_sqlite_holds_equal(tmp_path: Path) -> None:
    """The old index folds ASCII case alone, so Éva and éva stay two speakers."""
    db_path = tmp_path / "anypod.db"
    run_migrations(db_path)
    with closing(sqlite3.connect(db_path)) as db, db:
        for speaker_id, feed_id, name in (
            (1, "decoder", "Éva"),
            (2, "vergecast", "éva"),
            (3, "decoder", "Ben"),
            (4, "vergecast", "BEN"),
        ):
            db.execute(
                "INSERT INTO speaker (id, feed_id, name, created_at) "
                "VALUES (?, ?, ?, '2026-12-03 10:00:00')",
                (speaker_id, feed_id, name),
            )
            _voice(db, feed_id, "a", f"v{speaker_id}", speaker_id)

    downgrade_migrations(db_path, BEFORE)
    with closing(sqlite3.connect(db_path)) as db:
        speakers = db.execute(
            "SELECT v.label, s.id, s.name FROM voice v "
            "JOIN speaker s ON s.id = v.speaker_id ORDER BY v.label"
        ).fetchall()

    assert speakers == [
        ("v1", 1, "Éva"),
        ("v2", 2, "éva"),
        ("v3", 3, "Ben"),
        ("v4", 3, "Ben"),
    ]
