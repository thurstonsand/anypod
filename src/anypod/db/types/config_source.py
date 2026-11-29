"""Enumeration of who made a config change."""

from enum import StrEnum


class ConfigSource(StrEnum):
    """Who made a config change.

    BOOT records the version of ``feeds.yaml`` the process loaded when it
    started; the others record a change made while it ran.
    """

    API = "api"
    MCP = "mcp"
    FILE = "file"
    BOOT = "boot"
