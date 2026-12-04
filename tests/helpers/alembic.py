"""Test helper for running Alembic migrations programmatically."""

from pathlib import Path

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


def run_migrations(db_path: Path) -> None:
    """Configures and runs Alembic migrations up to 'head' for a test database.

    This function is synchronous and intended for test setup.
    """
    command.upgrade(_config(db_path), "head")


def downgrade_migrations(db_path: Path, revision: str) -> None:
    """Run Alembic's downgrades of a test database down to ``revision``."""
    command.downgrade(_config(db_path), revision)
