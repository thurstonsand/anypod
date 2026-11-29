"""The MCP adapter, served at ``/admin/mcp``."""

from .server import MCP_PATH, McpServer

__all__ = ["MCP_PATH", "McpServer"]
