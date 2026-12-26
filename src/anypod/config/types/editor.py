"""The ``editor`` setting: which provider's model edits transcripts."""

from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, PlainSerializer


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


def parse_editor_model(value: Any) -> EditorModel:
    """Read ``editor.model`` as written in the config.

    Args:
        value: ``provider:model``, or an ``EditorModel``.

    Returns:
        The model.

    Raises:
        ValueError: If the value is not ``provider:model`` with one of the
            providers.
    """
    match value:
        case EditorModel():
            return value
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


type ReasoningEffort = Literal["minimal", "low", "medium", "high", "xhigh", "max"]
"""How hard the editor's model reasons, from least to most."""


class Editor(BaseModel):
    """The ``editor`` block: the model that edits transcripts and writes chapters.

    Attributes:
        model: The model.
        reasoning_effort: How hard it reasons; None leaves it to the provider.
    """

    model_config = ConfigDict(frozen=True)

    model: Annotated[
        EditorModel,
        BeforeValidator(parse_editor_model),
        PlainSerializer(str),
    ] = Field(
        description=(
            "Written as `provider:model`, such as `openai:gpt-6.2-sol`; the provider "
            "is `openai`, `anthropic`, `google` or `openai-compatible`."
        )
    )
    reasoning_effort: ReasoningEffort | None = Field(
        default=None,
        description=(
            "How hard the model reasons: `minimal`, `low`, `medium`, `high`, `xhigh` "
            "or `max`. Unset leaves it to the provider."
        ),
    )
