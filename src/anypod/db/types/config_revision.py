# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false
# TODO: drop once SQLModel ships Field(Column[Any]) fix (fastapi/sqlmodel#797)

"""Config revision table mapped with SQLModel.

One row records each version of ``feeds.yaml`` that took effect, with its
full text, so any earlier version can be read back and written again.
"""

from datetime import datetime
from typing import Any

from sqlalchemy import Column, Enum, Index, Text
from sqlmodel import Field, SQLModel

from .config_source import ConfigSource
from .timezone_aware_datetime import TimezoneAwareDatetime


def _enum_values(enum: type[ConfigSource]) -> list[str]:
    """Return the enum's member values, which the column stores instead of names."""
    return [member.value for member in enum]


class ConfigRevision(SQLModel, table=True):
    """ORM model of one version of ``feeds.yaml`` that took effect.

    The same text can take effect more than once, such as when a change is
    undone by writing the earlier text back, so one revision can have
    several rows.

    Attributes:
        id: Row identifier, in the order rows were written.
        revision: The SHA-256 of the file's text.
        at: When the version took effect (UTC).
        source: Who made the change.
        reason: Why, as the caller gave it; None for hand edits and boot.
        text: The file's full text.
    """

    # SQLModel types __tablename__ as a declared_attr, though it documents
    # setting it to a string.
    __tablename__ = "config_revision"  # pyright: ignore[reportAssignmentType]

    id: int | None = Field(default=None, primary_key=True)
    revision: str
    at: datetime = Field(sa_column=Column(TimezoneAwareDatetime, nullable=False))
    source: ConfigSource = Field(
        sa_column=Column(
            Enum(ConfigSource, values_callable=_enum_values), nullable=False
        )
    )
    reason: str | None = None
    text: str = Field(sa_column=Column(Text, nullable=False))

    __table_args__: Any = (
        Index("idx_config_revision_revision", "revision"),
        Index("idx_config_revision_at", "at"),
    )
