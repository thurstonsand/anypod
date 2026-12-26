"""Guide operations: the operating guide for anypod's tools, as Markdown.

The main guide and the written topics are Markdown files packaged with the
MCP server. The ``config`` topic is built from the field descriptions of the
feed config and the server settings each time it is read, so it says what
the code does.
"""

from datetime import timedelta
from enum import StrEnum
from importlib import resources
import json
from typing import Any

from pydantic import BaseModel
from pydantic.fields import FieldInfo
from pydantic_core import to_jsonable_python

from ..config import AppSettings, FeedConfig
from ..config.feed_config import BLOCKS

_GUIDE = resources.files("anypod").joinpath("server", "mcp", "guide")


class GuideTopic(StrEnum):
    """A topic of the operating guide, read apart from the main guide."""

    FILTERS = "filters"
    PATREON = "patreon"
    SOURCES = "sources"
    CONFIG = "config"
    CLIPS = "clips"


def _config_value(value: Any) -> str:
    """Write a default as JSON, with a duration in the form the config accepts."""
    if isinstance(value, timedelta):
        seconds = int(value.total_seconds())
        unit, size = next(
            (unit, size)
            for unit, size in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1))
            if seconds % size == 0
        )
        return json.dumps(f"{seconds // size}{unit}")
    return json.dumps(to_jsonable_python(value))


def _qualifiers(field: FieldInfo, *names: str) -> str:
    """Name a field's environment variable and its default, in parentheses.

    A field whose default is none or empty shows no default; its description
    says what leaving it out means.
    """
    if field.is_required():
        names = (*names, "required")
    else:
        default = field.get_default(call_default_factory=True)
        if default not in (None, []):
            names = (*names, f"default `{_config_value(default)}`")
    return f" ({', '.join(names)})" if names else ""


def _block_keys(name: str) -> list[str]:
    """List the keys of a block, such as ``metadata.title``, under its own line."""
    block = BLOCKS.get(name)
    if block is None:
        return []
    return [
        f"  - `{name}.{key}`{_qualifiers(field)}: {field.description}"
        for key, field in block.model_fields.items()
    ]


def _config_topic() -> str:
    """Build the config topic from the descriptions on the config models."""
    feed_keys: list[str] = []
    for name, field in FeedConfig.model_fields.items():
        feed_keys.append(f"- `{name}`{_qualifiers(field)}: {field.description}")
        feed_keys.extend(_block_keys(name))

    settings: list[str] = []
    for name, field in AppSettings.model_fields.items():
        if name == "feeds":
            continue
        alias = field.validation_alias
        names = (f"`{alias}`",) if isinstance(alias, str) else ()
        settings.append(f"- `{name}`{_qualifiers(field, *names)}: {field.description}")
        settings.extend(_block_keys(name))

    return "\n".join(
        [
            "# Config fields",
            "",
            "## Feed keys",
            "",
            "Keys of a feed's block in `feeds.yaml`. A key under `defaults` applies "
            "to every feed that does not set it; `url` cannot be a default.",
            "",
            *feed_keys,
            "",
            "## Server settings",
            "",
            "The environment variable named beside each setting overrides "
            "`feeds.yaml`. A change takes effect at the next restart.",
            "",
            *settings,
            "",
        ]
    )


class Guide(BaseModel):
    """The operating guide, or one of its topics.

    Attributes:
        guide: Its text, as Markdown.
    """

    guide: str


class ReadGuide:
    """Return the operating guide, or one of its topics, as Markdown."""

    async def __call__(self, topic: GuideTopic | None) -> Guide:
        """Return the main guide, or one topic.

        Args:
            topic: The topic to read, or None for the main guide.

        Returns:
            The guide's text as Markdown.
        """
        match topic:
            case None:
                text = _GUIDE.joinpath("main.md").read_text(encoding="utf-8")
            case GuideTopic.CONFIG:
                text = _config_topic()
            case _:
                text = _GUIDE.joinpath(f"{topic}.md").read_text(encoding="utf-8")
        return Guide(guide=text)
