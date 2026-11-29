"""The README's generated sections match the admin app and the MCP tools it serves."""

from pathlib import Path

from fastapi import FastAPI
from generate_readme_reference import admin_openapi, sections, write_sections

README = Path(__file__).parents[3] / "README.md"


def test_readme_lists_every_admin_endpoint_and_mcp_tool_as_the_app_serves_them(
    admin_app: FastAPI,
) -> None:
    """Run scripts/generate_readme_reference.py when this fails."""
    readme = README.read_text()

    assert write_sections(readme, sections(admin_app.openapi())) == readme


def test_the_generator_reads_the_same_admin_api_the_app_serves(
    admin_app: FastAPI,
) -> None:
    """The script's document, built without the app's services, is the app's."""
    served = admin_app.openapi()

    assert sections(admin_openapi()) == sections(served)
