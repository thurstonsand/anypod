# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false
# TODO: drop once SQLModel ships Field(Column[Any]) fix (fastapi/sqlmodel#797)

"""Call table mapped with SQLModel.

A call is one MCP tool call or one admin API request, recorded by the
adapter that received it, so the calls agents repeatedly get wrong can be
found later.
"""

from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import JSON, Column, Index
from sqlmodel import Field, SQLModel

from .str_enum_column import str_enum_column
from .timezone_aware_datetime import TimezoneAwareDatetime


class CallInterface(StrEnum):
    """Which adapter received a call."""

    MCP = "mcp"
    API = "api"


class CallOutcome(StrEnum):
    """How a call ended.

    INVALID_ARGUMENTS calls were refused at validation: a wrong type, a value
    out of range, an unknown parameter, or a tool name that does not exist.
    REFUSED calls were valid, but anypod would not do them. ERROR calls
    failed inside anypod.
    """

    OK = "ok"
    INVALID_ARGUMENTS = "invalid_arguments"
    REFUSED = "refused"
    ERROR = "error"


class Call(SQLModel, table=True):
    """ORM model of one recorded call.

    Attributes:
        id: Row identifier, in recording order.
        at: When the call arrived (UTC).
        interface: Which adapter received the call.
        name: The tool name, or the admin route's method and path template.
        client: The MCP client's name and version, or the request's User-Agent.
        arguments: The arguments as sent, with long strings cut.
        outcome: How the call ended.
        error: The sentence the caller got back, for a call that did not succeed.
        duration_ms: How long the call took.
        run_id: The run the call returned, if any.
    """

    id: int | None = Field(default=None, primary_key=True)
    at: datetime = Field(sa_column=Column(TimezoneAwareDatetime, nullable=False))
    interface: CallInterface = Field(
        sa_column=str_enum_column(CallInterface, nullable=False)
    )
    name: str
    client: str | None
    arguments: dict[str, Any] = Field(sa_column=Column(JSON, nullable=False))
    outcome: CallOutcome = Field(sa_column=str_enum_column(CallOutcome, nullable=False))
    error: str | None
    duration_ms: int
    run_id: str | None

    __table_args__ = (
        Index("idx_call_at", "at"),
        Index("idx_call_name_at", "name", "at"),
    )
