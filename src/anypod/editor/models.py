"""The providers the editor runs on: their keys, their models, and checking a model exists.

``editor.model`` names a provider and its model, and
``editor.reasoning_effort`` how hard it reasons. The provider's key comes
from the environment; the address of an ``openai-compatible`` host is the
server setting ``openai_compatible_base_url``. A model is checked with its provider only when the setting is written,
by asking the provider for the model, or an ``openai-compatible`` host for
its list of models, since such hosts do not all answer for one model; a
model retired later fails the runs that use it, and each failure is
recorded.
"""

import asyncio
from dataclasses import dataclass
import os
from typing import Any

from anthropic import AsyncAnthropic, NotFoundError as AnthropicNotFound
from google.genai.errors import ClientError as GoogleClientError
from openai import AsyncOpenAI, NotFoundError as OpenAINotFound
from pydantic_ai.exceptions import ModelNotFoundError
from pydantic_ai.models import Model
from pydantic_ai.models.anthropic import AnthropicModel
from pydantic_ai.models.google import GoogleModel
from pydantic_ai.models.openai import (
    OpenAIChatModel,
    OpenAIChatModelSettings,
    OpenAIResponsesModel,
)
from pydantic_ai.providers.anthropic import AnthropicProvider
from pydantic_ai.providers.google import GoogleProvider
from pydantic_ai.providers.openai import OpenAIProvider
from pydantic_ai.providers.openai_compatible import OpenAICompatibleProvider
from pydantic_ai.settings import ModelSettings

from ..config.types import Editor, EditorModel, EditorProvider
from ..exceptions import (
    EditorRefusedError,
    InvalidArgumentsError,
    OperationRefusedError,
    describe_error,
)

KEY_VARIABLES: dict[EditorProvider, str] = {
    EditorProvider.OPENAI: "OPENAI_API_KEY",
    EditorProvider.ANTHROPIC: "ANTHROPIC_API_KEY",
    EditorProvider.GOOGLE: "GEMINI_API_KEY",
    EditorProvider.OPENAI_COMPATIBLE: "OPENAI_COMPATIBLE_API_KEY",
}
"""The environment variable that holds each provider's key."""

SETTINGS = ModelSettings(max_tokens=32_000, thinking=True, cache=True)
"""What every request of a corrections or chapters run sends. Each request
sends the whole conversation so far again, so the provider is asked to
cache it; Anthropic caches only when asked."""

LOOKUP_SECONDS = 10.0
"""How long the provider has to answer whether it has the model, in total."""

_NOT_FOUND = 404


def _api_key(provider: EditorProvider, base_url: str | None) -> str | None:
    """Return the server's key for a provider, or None when it cannot use the provider.

    An ``openai-compatible`` key is of no use without the host's address,
    ``base_url``.
    """
    if provider is EditorProvider.OPENAI_COMPATIBLE and base_url is None:
        return None
    return os.environ.get(KEY_VARIABLES[provider]) or None


def _lacks(provider: EditorProvider) -> str:
    """Say what the server lacks to use a provider, as ``has …`` continues it."""
    if provider is EditorProvider.OPENAI_COMPATIBLE:
        return f"no address and key for {provider}"
    return f"no key for {provider}"


def missing_credentials(provider: EditorProvider) -> str:
    """Say why a run on a provider the server cannot use failed, as a clause ending in a full stop."""
    return f"this server has {_lacks(provider)}."


def _no_key(provider: EditorProvider, base_url: str | None) -> str:
    """Refuse a provider the server cannot use, naming the ones it can."""
    usable = [p.value for p in EditorProvider if _api_key(p, base_url) is not None]
    if not usable:
        return f"This server has {_lacks(provider)}, or for any other provider."
    can_use = (
        usable[0] if len(usable) == 1 else f"{', '.join(usable[:-1])} and {usable[-1]}"
    )
    return f"This server has {_lacks(provider)}. It can use {can_use}."


def _settings(editor: Editor) -> ModelSettings:
    """Return ``SETTINGS`` with the editor's reasoning effort, where its provider reads it.

    Pydantic AI's ``thinking`` reaches OpenAI, Anthropic and Google as each
    one's nearest level, but adds nothing to a Chat Completions request, so
    an ``openai-compatible`` host is sent ``reasoning_effort`` as written.
    """
    effort = editor.reasoning_effort
    if effort is None:
        return SETTINGS
    if editor.model.provider is EditorProvider.OPENAI_COMPATIBLE:
        compatible: OpenAIChatModelSettings = {
            **SETTINGS,
            "openai_reasoning_effort": effort,
        }
        return compatible
    return {**SETTINGS, "thinking": effort}


def chat_model(editor: Editor, base_url: str | None) -> Model | None:
    """Build the Pydantic AI model that runs the editor, with the settings its requests send.

    OpenAI's models take tools and reasoning together only through its
    Responses API, so an ``openai`` model runs there; an
    ``openai-compatible`` host is one that speaks its Chat Completions API.

    Args:
        editor: The editor, as ``editor`` sets it.
        base_url: The address of the ``openai-compatible`` host, as
            ``openai_compatible_base_url`` gives it.

    Returns:
        The model, ready to be given to an agent run; None when the server
        cannot use its provider.
    """
    model = editor.model
    key = _api_key(model.provider, base_url)
    if key is None:
        return None
    settings = _settings(editor)
    match model.provider:
        case EditorProvider.OPENAI:
            return OpenAIResponsesModel(
                model.name, provider=OpenAIProvider(api_key=key), settings=settings
            )
        case EditorProvider.ANTHROPIC:
            return AnthropicModel(
                model.name, provider=AnthropicProvider(api_key=key), settings=settings
            )
        case EditorProvider.GOOGLE:
            return GoogleModel(
                model.name, provider=GoogleProvider(api_key=key), settings=settings
            )
        case EditorProvider.OPENAI_COMPATIBLE:
            assert base_url is not None
            return OpenAIChatModel(
                model.name,
                provider=OpenAICompatibleProvider(
                    str(model.provider),
                    base_url=base_url,
                    api_key=key,
                ),
                settings=settings,
            )


async def _ask_for(model: EditorModel, key: str, base_url: str | None) -> bool:
    """Ask the provider for the model; raise its error when it cannot say.

    Returns:
        Whether the provider has the model.
    """
    match model.provider:
        case EditorProvider.OPENAI:
            async with AsyncOpenAI(api_key=key, max_retries=0) as openai:
                await openai.models.retrieve(model.name)
        case EditorProvider.ANTHROPIC:
            async with AsyncAnthropic(api_key=key, max_retries=0) as anthropic:
                await anthropic.models.retrieve(model.name)
        case EditorProvider.GOOGLE:
            await GoogleProvider(api_key=key).client.aio.models.get(model=model.name)
        case EditorProvider.OPENAI_COMPATIBLE:
            async with AsyncOpenAI(
                api_key=key, base_url=base_url, max_retries=0
            ) as host:
                return any([m async for m in host.models.list() if m.id == model.name])
    return True


async def check_model(model: EditorModel, base_url: str | None) -> None:
    """Check with the provider that it has the model, before the setting is written.

    Args:
        model: The model the setting names.
        base_url: The address of the ``openai-compatible`` host in the
            configuration being written.

    Raises:
        InvalidArgumentsError: If the server cannot use the provider, or the
            provider has no such model.
        OperationRefusedError: If the provider did not confirm the model
            for any other reason: an error it returned, which is passed on
            as it is, since hosts of one provider's API do not agree on what
            their codes mean, or no answer within ``LOOKUP_SECONDS``.
    """
    key = _api_key(model.provider, base_url)
    if key is None:
        raise InvalidArgumentsError(_no_key(model.provider, base_url))
    try:
        async with asyncio.timeout(LOOKUP_SECONDS):
            found = await _ask_for(model, key, base_url)
    except TimeoutError as e:
        raise _unreachable(
            model, TimeoutError(f"it did not answer within {LOOKUP_SECONDS:g} seconds")
        ) from e
    except (OpenAINotFound, AnthropicNotFound) as e:
        if model.provider is EditorProvider.OPENAI_COMPATIBLE:
            # The host has no list of models; that says nothing of the model.
            raise _unreachable(model, e) from e
        raise _no_model(model) from e
    except GoogleClientError as e:
        if e.code == _NOT_FOUND:
            raise _no_model(model) from e
        raise _unreachable(model, e) from e
    except Exception as e:
        raise _unreachable(model, e) from e
    if not found:
        raise _no_model(model)


def _no_model(model: EditorModel) -> InvalidArgumentsError:
    return InvalidArgumentsError(f"{model.provider} has no model named {model.name}.")


def _unreachable(model: EditorModel, error: Exception) -> OperationRefusedError:
    return OperationRefusedError(
        f"{model.provider} did not confirm the model, so nothing was changed: "
        f"{describe_error(error)}"
    )


@dataclass(frozen=True, slots=True)
class EditorFailure:
    """Why an editor run failed, as its event records it.

    Attributes:
        error: Why, as a clause ending in a full stop.
        response: The response the provider's content filter ended, without
            the model's encrypted reasoning; None for any other failure.
    """

    error: str
    response: list[Any] | None

    @classmethod
    def of(cls, model: EditorModel, error: Exception) -> EditorFailure:
        """Describe the error a run on ``model`` raised."""
        if isinstance(error, ModelNotFoundError):
            return cls(f"{model.provider} has no model named {model.name}.", None)
        if isinstance(error, EditorRefusedError):
            return cls(describe_error(error), error.response)
        return cls(describe_error(error), None)
