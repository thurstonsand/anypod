"""The providers the editor runs on: their keys, their models, and checking a model exists.

``editor_model`` names a provider and its model. The provider's key comes
from the environment. A model is checked with its provider only when the
setting is written, by asking the provider for the model; a model retired
later fails the runs that use it, and each failure is recorded.
"""

import asyncio
import os

from anthropic import AsyncAnthropic, NotFoundError as AnthropicNotFound
from google.genai.errors import ClientError as GoogleClientError
from openai import AsyncOpenAI, NotFoundError as OpenAINotFound
from pydantic_ai.exceptions import ModelNotFoundError
from pydantic_ai.models import Model
from pydantic_ai.models.anthropic import AnthropicModel
from pydantic_ai.models.google import GoogleModel
from pydantic_ai.models.openai import OpenAIResponsesModel
from pydantic_ai.providers.anthropic import AnthropicProvider
from pydantic_ai.providers.google import GoogleProvider
from pydantic_ai.providers.openai import OpenAIProvider

from ..config.types import EditorModel, EditorProvider
from ..exceptions import InvalidArgumentsError, OperationRefusedError, describe_error

KEY_VARIABLES: dict[EditorProvider, str] = {
    EditorProvider.OPENAI: "OPENAI_API_KEY",
    EditorProvider.ANTHROPIC: "ANTHROPIC_API_KEY",
    EditorProvider.GOOGLE: "GEMINI_API_KEY",
}
"""The environment variable that holds each provider's key."""

LOOKUP_SECONDS = 10.0
"""How long the provider has to answer whether it has the model, in total."""

_NOT_FOUND = 404


def _api_key(provider: EditorProvider) -> str | None:
    """Return the server's key for a provider, or None when it has none."""
    return os.environ.get(KEY_VARIABLES[provider]) or None


def _lacks(provider: EditorProvider) -> str:
    """Say what the server lacks to use a provider, as ``has …`` continues it."""
    return f"no key for {provider}"


def missing_credentials(provider: EditorProvider) -> str:
    """Say why a run on a provider the server cannot use failed, as a clause ending in a full stop."""
    return f"this server has {_lacks(provider)}."


def _no_key(provider: EditorProvider) -> str:
    """Refuse a provider the server cannot use, naming the ones it can."""
    usable = [p.value for p in EditorProvider if _api_key(p) is not None]
    if not usable:
        return f"This server has {_lacks(provider)}, or for any other provider."
    can_use = (
        usable[0] if len(usable) == 1 else f"{', '.join(usable[:-1])} and {usable[-1]}"
    )
    return f"This server has {_lacks(provider)}. It can use {can_use}."


def chat_model(model: EditorModel) -> Model | None:
    """Build the Pydantic AI model that runs the editor.

    OpenAI's models take tools and reasoning together only through its
    Responses API, so an ``openai`` model runs there.

    Args:
        model: The model, as ``editor_model`` names it.

    Returns:
        The model, ready to be given to an agent run; None when the server
        has no key for its provider.
    """
    key = _api_key(model.provider)
    if key is None:
        return None
    match model.provider:
        case EditorProvider.OPENAI:
            return OpenAIResponsesModel(
                model.name, provider=OpenAIProvider(api_key=key)
            )
        case EditorProvider.ANTHROPIC:
            return AnthropicModel(model.name, provider=AnthropicProvider(api_key=key))
        case EditorProvider.GOOGLE:
            return GoogleModel(model.name, provider=GoogleProvider(api_key=key))


async def _ask_for(model: EditorModel, key: str) -> None:
    """Ask the provider for the model; raise its error when it does not answer with it."""
    match model.provider:
        case EditorProvider.OPENAI:
            async with AsyncOpenAI(api_key=key, max_retries=0) as openai:
                await openai.models.retrieve(model.name)
        case EditorProvider.ANTHROPIC:
            async with AsyncAnthropic(api_key=key, max_retries=0) as anthropic:
                await anthropic.models.retrieve(model.name)
        case EditorProvider.GOOGLE:
            await GoogleProvider(api_key=key).client.aio.models.get(model=model.name)


async def check_model(model: EditorModel) -> None:
    """Check with the provider that it has the model, before the setting is written.

    Args:
        model: The model the setting names.

    Raises:
        InvalidArgumentsError: If the server has no key for the provider, or
            the provider has no such model.
        OperationRefusedError: If the provider did not confirm the model
            for any other reason: an error it returned, which is passed on
            as it is, since hosts of one provider's API do not agree on what
            their codes mean, or no answer within ``LOOKUP_SECONDS``.
    """
    key = _api_key(model.provider)
    if key is None:
        raise InvalidArgumentsError(_no_key(model.provider))
    try:
        async with asyncio.timeout(LOOKUP_SECONDS):
            await _ask_for(model, key)
    except TimeoutError as e:
        raise _unreachable(
            model, TimeoutError(f"it did not answer within {LOOKUP_SECONDS:g} seconds")
        ) from e
    except (OpenAINotFound, AnthropicNotFound) as e:
        raise InvalidArgumentsError(
            f"{model.provider} has no model named {model.name}."
        ) from e
    except GoogleClientError as e:
        if e.code == _NOT_FOUND:
            raise InvalidArgumentsError(
                f"{model.provider} has no model named {model.name}."
            ) from e
        raise _unreachable(model, e) from e
    except Exception as e:
        raise _unreachable(model, e) from e


def _unreachable(model: EditorModel, error: Exception) -> OperationRefusedError:
    return OperationRefusedError(
        f"{model.provider} did not confirm the model, so nothing was changed: "
        f"{describe_error(error)}"
    )


def failure_reason(model: EditorModel, error: Exception) -> str:
    """Say why an editor run failed, as a clause ending in a full stop."""
    if isinstance(error, ModelNotFoundError):
        return f"{model.provider} has no model named {model.name}."
    return describe_error(error)
