"""Column type for StrEnum fields, stored by value."""

from enum import StrEnum
from typing import Any

from sqlalchemy import Column, Enum


def _enum_values(enum: type[StrEnum]) -> list[str]:
    """Return an enum's member values, which the column stores instead of names."""
    return [member.value for member in enum]


def str_enum_column(enum: type[StrEnum], nullable: bool) -> Column[Any]:
    """Build a column that stores a StrEnum by value, not by member name.

    Args:
        enum: The enum the column holds.
        nullable: Whether the column accepts NULL.

    Returns:
        The column, for a SQLModel field's ``sa_column``.
    """
    return Column(Enum(enum, values_callable=_enum_values), nullable=nullable)
