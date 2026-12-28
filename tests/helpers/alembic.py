"""Test helper for running Alembic migrations programmatically."""

from functools import cache
from pathlib import Path
from tempfile import TemporaryDirectory

from alembic.config import Config

from alembic import command


def _config(db_path: Path) -> Config:
    """Return an Alembic config pointing at a test database, with a synchronous driver."""
    project_root = Path(__file__).resolve().parent.parent.parent
    alembic_ini = project_root / "alembic.ini"
    if not alembic_ini.exists():
        raise FileNotFoundError(f"alembic.ini not found at {alembic_ini}")
    config = Config(str(alembic_ini))
    config.set_main_option("sqlalchemy.url", f"sqlite:///{db_path}")
    # As at startup: alembic's own logging config would disable anypod's loggers.
    config.attributes["configure_logger"] = False
    return config


@cache
def _migrated_database() -> bytes:
    """Return the file of an empty database at the newest revision, migrated once per process."""
    with TemporaryDirectory() as directory:
        db_path = Path(directory) / "anypod.db"
        command.upgrade(_config(db_path), "head")
        assert [path.name for path in db_path.parent.iterdir()] == [db_path.name]
        return db_path.read_bytes()


def run_migrations(db_path: Path) -> None:
    """Bring a test database to the newest revision, creating it if it does not exist."""
    if db_path.exists():
        command.upgrade(_config(db_path), "head")
    else:
        db_path.write_bytes(_migrated_database())


def downgrade_migrations(db_path: Path, revision: str) -> None:
    """Run Alembic's downgrades of a test database down to ``revision``."""
    command.downgrade(_config(db_path), revision)
