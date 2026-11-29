"""Write the README's admin API and MCP tool lists from the code that serves them.

The admin endpoints come from the admin app's OpenAPI document, and the MCP
tools from ``surface.py``. Each list sits between a pair of markers in
``README.md``; everything outside the markers is written by hand.

    uv run scripts/generate_readme_reference.py          # rewrite README.md
    uv run scripts/generate_readme_reference.py --check  # exit 1 when stale

A test runs the same rendering over the running admin app and fails when the
committed README differs.
"""

import argparse
from collections.abc import Iterable, Mapping
from pathlib import Path
import re
import sys
from typing import Any, cast

from fastapi import FastAPI

from anypod.server.mcp.surface import TOOLS
from anypod.server.mcp.tool import Tool
from anypod.server.routers import admin

README = Path(__file__).resolve().parent.parent / "README.md"

ADMIN_API = "admin-api"
MCP_TOOLS = "mcp-tools"


def admin_openapi() -> dict[str, Any]:
    """Return the OpenAPI document of the admin API's routes.

    Returns:
        The document, as the admin app serves it at ``/openapi.json``.
    """
    app = FastAPI()
    app.include_router(admin.router)
    return app.openapi()


def _prose(text: str) -> str:
    """Join a docstring's lines into one paragraph of Markdown."""
    return " ".join(text.split()).replace("``", "`")


def _names(names: Iterable[str]) -> str:
    """List names as inline code, comma-separated."""
    return ", ".join(f"`{name}`" for name in names)


def _body_fields(content: Mapping[str, Any], schemas: Mapping[str, Any]) -> str | None:
    """Describe a request body by its media type, or by the fields of its JSON."""
    if "application/json" not in content:
        [media_type] = content
        return f"the whole file as `{media_type}`"
    schema = cast(dict[str, Any], content["application/json"]["schema"])
    refs = [
        cast(str, option["$ref"])
        for option in cast(list[dict[str, Any]], schema.get("anyOf", [schema]))
        if "$ref" in option
    ]
    fields = [
        name
        for ref in refs
        for name in schemas[ref.removeprefix("#/components/schemas/")]["properties"]
    ]
    return _names(dict.fromkeys(fields)) if fields else None


def render_admin_api(openapi: Mapping[str, Any]) -> str:
    """Render every admin endpoint as a Markdown list item.

    Args:
        openapi: The admin app's OpenAPI document.

    Returns:
        One item per endpoint, in the order the app declares them: the
        method and path, the endpoint's docstring, and the names of its query
        parameters and body fields.
    """
    schemas = cast(dict[str, Any], openapi.get("components", {}).get("schemas", {}))
    items: list[str] = []
    for path, operations in cast(dict[str, dict[str, Any]], openapi["paths"]).items():
        if not path.startswith("/admin/"):
            continue
        for method, operation in operations.items():
            item = f"- `{method.upper()} {path}` \N{EN DASH} {_prose(operation['description'])}"
            query = [
                parameter["name"]
                for parameter in cast(
                    list[dict[str, Any]], operation.get("parameters", [])
                )
                if parameter["in"] == "query"
            ]
            if query:
                item += f" Query: {_names(query)}."
            body = operation.get("requestBody")
            if body is not None:
                fields = _body_fields(body["content"], schemas)
                if fields is not None:
                    item += f" Body: {fields}."
            items.append(item)
    return "\n".join(items)


def render_mcp_tools(tools: Iterable[Tool[Any]]) -> str:
    """Render every MCP tool as a Markdown list item.

    Args:
        tools: The tools, in the order ``tools/list`` lists them.

    Returns:
        One item per tool: its name and its description.
    """
    return "\n".join(
        f"- `{tool.name}` \N{EN DASH} {tool.description}" for tool in tools
    )


def _markers(section: str) -> re.Pattern[str]:
    """Match a section's markers, with the text between them as group 2."""
    return re.compile(
        rf"(<!-- BEGIN GENERATED: {section} .*?-->\n)(.*?)"
        rf"(<!-- END GENERATED: {section} -->)",
        re.DOTALL,
    )


def write_sections(readme: str, sections: Mapping[str, str]) -> str:
    """Replace the text between each section's markers.

    Args:
        readme: The README's text.
        sections: Each section's new text, by marker name.

    Returns:
        The README with every section replaced.

    Raises:
        ValueError: If a section's markers are not in the README exactly once.
    """
    for section, text in sections.items():
        matches = list(_markers(section).finditer(readme))
        if len(matches) != 1:
            raise ValueError(f"README.md needs one pair of {section} markers.")
        body = matches[0].span(2)
        readme = f"{readme[: body[0]]}{text}\n{readme[body[1] :]}"
    return readme


def sections(openapi: Mapping[str, Any]) -> dict[str, str]:
    """Return every generated section of the README.

    Args:
        openapi: The admin app's OpenAPI document.

    Returns:
        Each section's text, by marker name.
    """
    return {
        ADMIN_API: render_admin_api(openapi),
        MCP_TOOLS: render_mcp_tools(TOOLS),
    }


def main() -> None:
    """Rewrite README.md, or with ``--check`` exit 1 when it is stale."""
    parser = argparse.ArgumentParser(
        description="Write the README's admin API and MCP tool lists."
    )
    parser.add_argument(
        "--check", action="store_true", help="exit 1 instead of writing"
    )
    check = parser.parse_args().check
    current = README.read_text()
    updated = write_sections(current, sections(admin_openapi()))
    if check:
        if updated != current:
            sys.exit("README.md is stale; run scripts/generate_readme_reference.py.")
        return
    README.write_text(updated)


if __name__ == "__main__":
    main()
