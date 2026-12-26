"""The ``editor_model`` setting: which provider's model edits transcripts."""

from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Any

from pydantic import BeforeValidator, PlainSerializer


class EditorProvider(StrEnum):
    """A provider the editor can run on."""

    OPENAI = "openai"
    ANTHROPIC = "anthropic"
    GOOGLE = "google"
    OPENAI_COMPATIBLE = "openai-compatible"
    """Any host that speaks OpenAI's Chat Completions API."""


@dataclass(frozen=True, slots=True)
class EditorModel:
    """A model of one provider, written ``provider:model``.

    Attributes:
        provider: The provider.
        name: The provider's name for the model, such as ``gpt-6.2-sol``.
    """

    provider: EditorProvider
    name: str

    def __str__(self) -> str:
        return f"{self.provider}:{self.name}"


def parse_editor_model(value: Any) -> EditorModel | None:
    """Read ``editor_model`` as written in the config or the environment.

    Args:
        value: ``provider:model``, an ``EditorModel``, None, or the string
            ``null`` (how an environment variable says None).

    Returns:
        The model, or None for no editor.

    Raises:
        ValueError: If the value is not ``provider:model`` with one of the
            providers.
    """
    match value:
        case None | EditorModel():
            return value
        case str() as text if text.strip().lower() == "null":
            return None
        case str() as text:
            provider, _, name = text.strip().partition(":")
            if not provider or not name.strip() or any(c.isspace() for c in name):
                raise ValueError(
                    f"{text!r} is not provider:model, such as openai:gpt-6.2-sol."
                )
            if provider not in EditorProvider:
                raise ValueError(
                    "the provider is openai, anthropic, google or openai-compatible, "
                    f"not {provider}."
                )
            return EditorModel(EditorProvider(provider), name)
        case _:
            raise ValueError(
                f"{value!r} is not provider:model, such as openai:gpt-6.2-sol."
            )


type EditorModelSetting = Annotated[
    EditorModel | None,
    BeforeValidator(parse_editor_model),
    PlainSerializer(lambda model: None if model is None else str(model)),
]
"""``editor_model`` as a settings field: read from text, written back as text."""
