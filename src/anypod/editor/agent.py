"""One run of the editor on one episode: one conversation that reads the transcript part by part.

The first message sends the first part. Each time the model replies without
calling a tool, the next part is sent, as the transcript reads by then, and
after the last part a message that asks for the closing sentence. That
closing reply is the editor's note; one the provider cut off or filtered
fails the run. What the model says on ending a part is not used. Pydantic AI
runs each message's tool calls; a message still calling tools after
``PART_REQUEST_LIMIT`` requests stops the run, keeping what it did. Each
message extends the conversation before it, so the provider's cache serves
every earlier part again. The tools work on an ``EpisodeEdit`` held in
memory, which the caller commits.
"""

import asyncio
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
import json
import logging
from typing import Any

import pydantic_ai
from pydantic_ai import Agent, AgentRunResult, RunContext, Tool, UsageLimits
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import (
    ContentFilterError,
    ModelConnectionError,
    ModelServerError,
    ModelTimeoutError,
    ModelUnavailableError,
    RetryModelRequest,
    UsageLimitExceeded,
)
from pydantic_ai.messages import ModelResponse
from pydantic_ai.models import Model, ModelRequestContext
from pydantic_ai.tools import ToolDefinition, ToolPrepareFunc
from pydantic_ai.usage import RunUsage

from ..exceptions import EditorRefusedError, EditorReplyIncompleteError
from ..metrics import MetricEvent, ended_by, error_field
from ..transcripts.edit import EpisodeEdit, FixResult, Passage, SpellingFix, tokens
from ..transcripts.transcript import Transcript
from .limits import PART_REQUEST_LIMIT
from .prompt import (
    FIX_SPELLING,
    FIX_SPELLING_DESCRIPTION,
    FIX_SPELLING_PARAMETERS,
    FIX_SPELLING_PARAMETERS_WITHOUT_REMEMBER,
    MOVE_PASSAGE,
    MOVE_PASSAGE_DESCRIPTION,
    MOVE_PASSAGE_PARAMETERS,
    NAME_SPEAKER,
    NAME_SPEAKER_DESCRIPTION,
    NAME_SPEAKER_PARAMETERS,
    QUOTE_NOT_FOUND,
    TRANSCRIPT_ENDED,
    EpisodeHeader,
    first_message,
    fix_reply,
    move_reply,
    name_reply,
    part_message,
    part_starts,
    system_prompt,
    uploaded_by,
)
from .search import web_search

logger = logging.getLogger(__name__)

# anypod's logs are its own output; the banner Pydantic AI prints on a first run is not.
pydantic_ai.BANNER_ENABLED = False

TOOL_RETRIES = 3
"""How often a tool call with malformed arguments is sent back to be made again."""

RETRY_SECONDS = (10.0, 60.0, 300.0)
"""How long a request that failed for a passing reason waits before each time it is sent again.

The proxy in front of the provider is replaced nightly, and its name does
not resolve for about six seconds. An overloaded OpenAI has asked for 347
seconds, and the proxy refused the requests made meanwhile. The
OpenAI SDK's own two retries fall within the first two seconds, and it makes
none when the provider asks for more than two minutes.
"""

LONGEST_RETRY_SECONDS = 900.0
"""The longest wait a provider may ask for; the run fails at once when it asks for more."""


@dataclass
class RetryRequest(AbstractCapability[Any]):
    """Send a request again, up to ``len(RETRY_SECONDS)`` times, when its failure should pass.

    That is a provider that could not be reached, is overloaded or
    unavailable, or failed with a server error. Each wait is the next of
    ``RETRY_SECONDS``, or what the provider asked for when that is longer.
    Only the failed request is sent again, not the requests of the run
    that were answered. No other failure is retried: not a timeout, since
    the provider may have acted on a request it was slow to answer, and not
    a rate limit or an exhausted quota.

    Attributes:
        log_params: The episode and the editor model, for the log.
    """

    log_params: dict[str, str]

    async def on_model_request_error(
        self,
        ctx: RunContext[Any],
        *,
        request_context: ModelRequestContext,
        error: Exception,
    ) -> ModelResponse:
        """Send the request again after a failure that should pass; raise anything else."""
        if (
            not isinstance(
                error, ModelConnectionError | ModelUnavailableError | ModelServerError
            )
            or isinstance(error, ModelTimeoutError)
            or request_context.attempt > len(RETRY_SECONDS)
        ):
            raise error
        seconds = max(
            RETRY_SECONDS[request_context.attempt - 1], error.retry_after or 0.0
        )
        if seconds > LONGEST_RETRY_SECONDS:
            raise error
        logger.warning(
            "The model's provider did not answer; sending the request again shortly.",
            extra={
                **self.log_params,
                "error": error_field(error),
                "attempt": request_context.attempt,
                "retry_seconds": seconds,
            },
        )
        await asyncio.sleep(seconds)
        raise RetryModelRequest()


def refused(error: BaseException) -> BaseException:
    """Return ``error``, or for a response the provider's content filter ended, ``EditorRefusedError``.

    Pydantic AI's ``ContentFilterError`` carries the whole response in its
    text, with kilobytes of the model's encrypted reasoning; the run's
    failure is its one-line message, and the response is kept apart,
    without that reasoning.
    """
    if not isinstance(error, ContentFilterError):
        return error
    response: list[Any] = json.loads(error.body) if error.body else []
    for message in response:
        for part in message.get("parts", []):
            if part.get("part_kind") == "thinking":
                part.pop("signature", None)
    return EditorRefusedError(error.message, response)


@contextmanager
def refusals() -> Generator[None]:
    """Raise a response the provider's content filter ended as ``EditorRefusedError``.

    Around a whole agent run, since leaving the run raises the run's own error
    again, whatever its body raised.
    """
    try:
        yield
    except ContentFilterError as e:
        raise refused(e) from None


def _words(text: str) -> str:
    """Reduce text to its words in lower case, each between spaces, for finding a quote."""
    return f" {' '.join(tokens(text))} "


def _spoken(transcript: Transcript) -> str:
    return " ".join(sentence.text for sentence in transcript.sentences)


@dataclass(slots=True)
class _Run:
    """What one run's tools work on.

    Attributes:
        edit: The edit the tools make.
        labels: The episode's numbered labels, in order.
        given: The words of each source a quote may come from other than the
            transcript as fixed so far: the transcript as the run opened on it,
            each title and description, and the line saying who uploaded it, as
            ``_words`` gives them.
        log_params: The episode and the editor model, for the log.
        reading: The part the model was last sent, from the time its words
            start at to the time they stop.
    """

    edit: EpisodeEdit
    labels: tuple[str, ...]
    given: tuple[str, ...]
    log_params: dict[str, str]
    reading: tuple[float, float]


def _log_call(run: _Run, tool: str, arguments: object, reply: str) -> None:
    logger.info(
        "The editor called a tool.",
        extra={**run.log_params, "tool": tool, "arguments": arguments, "reply": reply},
    )


def fix_spelling(ctx: RunContext[_Run], fixes: list[SpellingFix]) -> str:
    """Fix one batch of misspellings; see ``FIX_SPELLING_DESCRIPTION``.

    Returns:
        One line per fix, as ``fix_reply`` writes it.
    """
    run = ctx.deps
    # A fix whose wrong side has no words matches nothing, and one whose right
    # side is empty would delete its matches; neither is applied.
    applies = [bool(fix.wrong.split() and fix.right.strip()) for fix in fixes]
    changed = iter(
        run.edit.fix_spelling(
            [fix for fix, ok in zip(fixes, applies, strict=True) if ok]
        )
    )
    reply = fix_reply(
        [
            next(changed) if ok else FixResult(fix, 0, None, owner_corrected=False)
            for fix, ok in zip(fixes, applies, strict=True)
        ]
    )
    _log_call(run, FIX_SPELLING, [asdict(fix) for fix in fixes], reply)
    return reply


def name_speaker(ctx: RunContext[_Run], label: str, name: str, quote: str) -> str:
    """Name one speaker label; see ``NAME_SPEAKER_DESCRIPTION``.

    Returns:
        One line, as ``name_reply`` writes it, or ``QUOTE_NOT_FOUND``.
    """
    run = ctx.deps
    quoted = _words(quote)
    if quoted.strip() and any(
        quoted in source
        for source in (*run.given, _words(_spoken(run.edit.view().transcript)))
    ):
        reply = name_reply(run.edit.name_speaker(label, name), run.labels)
    else:
        reply = QUOTE_NOT_FOUND
    _log_call(run, NAME_SPEAKER, {"label": label, "name": name, "quote": quote}, reply)
    return reply


def move_passage(ctx: RunContext[_Run], moves: list[Passage]) -> str:
    """Give passages to other labels; see ``MOVE_PASSAGE_DESCRIPTION``.

    Returns:
        One line per move, as ``move_reply`` writes it.
    """
    run = ctx.deps
    reply = move_reply(
        [run.edit.move_passage(passage, run.reading) for passage in moves]
    )
    _log_call(run, MOVE_PASSAGE, [asdict(passage) for passage in moves], reply)
    return reply


def _defined_as(
    description: str, parameters: Callable[[_Run], dict[str, Any]]
) -> ToolPrepareFunc[_Run]:
    """Send a tool's definition as the editor's text gives it, word for word.

    The arguments are still validated against the tool function's signature.
    """

    async def prepare(
        ctx: RunContext[_Run], definition: ToolDefinition
    ) -> ToolDefinition:
        return replace(
            definition,
            description=description,
            parameters_json_schema=parameters(ctx.deps),
        )

    return prepare


def _fix_spelling_parameters(run: _Run) -> dict[str, Any]:
    """Offer ``remember`` only on a podcast that remembers spellings."""
    if run.edit.remembers:
        return FIX_SPELLING_PARAMETERS
    return FIX_SPELLING_PARAMETERS_WITHOUT_REMEMBER


EDITOR: Agent[_Run, str] = Agent(
    deps_type=_Run,
    output_type=str,
    tools=[
        Tool(
            fix_spelling,
            name=FIX_SPELLING,
            max_retries=TOOL_RETRIES,
            sequential=True,
            prepare=_defined_as(FIX_SPELLING_DESCRIPTION, _fix_spelling_parameters),
        ),
        Tool(
            name_speaker,
            name=NAME_SPEAKER,
            max_retries=TOOL_RETRIES,
            sequential=True,
            prepare=_defined_as(
                NAME_SPEAKER_DESCRIPTION, lambda _: NAME_SPEAKER_PARAMETERS
            ),
        ),
        Tool(
            move_passage,
            name=MOVE_PASSAGE,
            max_retries=TOOL_RETRIES,
            sequential=True,
            prepare=_defined_as(
                MOVE_PASSAGE_DESCRIPTION, lambda _: MOVE_PASSAGE_PARAMETERS
            ),
        ),
    ],
)
"""The editor. Tests replace its model with ``EDITOR.override``."""


@dataclass(frozen=True, slots=True)
class EditorRun:
    """How one run of the editor went.

    Attributes:
        stopped: Whether it was stopped at ``PART_REQUEST_LIMIT`` on one message.
        note: Its closing sentence; None when it was stopped, or ended with
            no text.
        usage: The requests and tokens it used.
        searches: How many web searches it made.
    """

    stopped: bool
    note: str | None
    usage: RunUsage
    searches: int


def _usage_fields(usage: RunUsage) -> dict[str, int]:
    """Return what one message's requests used, as an ``editor_part`` metric event's fields."""
    return {
        "requests": usage.requests,
        "input_tokens": usage.input_tokens,
        "cache_read_tokens": usage.cache_read_tokens,
        "cache_write_tokens": usage.cache_write_tokens,
        "output_tokens": usage.output_tokens,
    }


async def run_editor(
    edit: EpisodeEdit,
    header: EpisodeHeader,
    model: Model,
    log_params: dict[str, str],
) -> EditorRun:
    """Run the editor on one episode, leaving what it did in ``edit``.

    Args:
        edit: The edit, freshly opened.
        header: The podcast and the episode, for the first message.
        model: The model to run on.
        log_params: The episode and the editor model, for the log.

    Returns:
        How the run went.

    Raises:
        EditorReplyIncompleteError: If the closing reply was cut off or filtered.
        EditorRefusedError: If the provider's content filter ended a response
            with nothing to use.
        Exception: Whatever the model's provider or Pydantic AI raised, other
            than reaching the request limit.
    """
    view = await asyncio.to_thread(edit.view)
    starts = part_starts(view.transcript)
    parts = len(starts) - 1
    descriptions: Sequence[str | None] = (
        header.podcast,
        header.podcast_description,
        header.episode,
        header.episode_description,
        # As the first message shows it, so a quote of the whole line is found.
        None if header.uploader is None else uploaded_by(header.uploader),
    )
    run = _Run(
        edit=edit,
        labels=tuple(label.label for label in view.labels),
        given=tuple(
            _words(source)
            for source in (_spoken(view.transcript), *descriptions)
            if source
        ),
        log_params=log_params,
        reading=(starts[0], starts[1]),
    )
    search = web_search(log_params)
    instructions = system_prompt(can_search=search is not None)
    usage = RunUsage()
    result: AgentRunResult[str] | None = None
    for part in range(1, parts + 2):
        if part == 1:
            message = first_message(header, view, starts)
        elif part <= parts:
            now = await asyncio.to_thread(edit.view)
            message = part_message(now.transcript, starts, part, ())
        else:
            message = TRANSCRIPT_ENDED
        # The closing message sends no part, so the last part is still the one read.
        run.reading = (starts[min(part, parts) - 1], starts[min(part, parts)])
        at = {"part": part, "parts": parts} if part <= parts else {}
        with refusals():
            async with EDITOR.iter(
                message,
                message_history=None if result is None else result.all_messages(),
                model=model,
                deps=run,
                instructions=instructions,
                toolsets=[] if search is None else [search.toolset()],
                usage_limits=UsageLimits(request_limit=PART_REQUEST_LIMIT),
                capabilities=[RetryRequest(log_params)],
            ) as agent_run:
                try:
                    async for _ in agent_run:
                        pass
                except UsageLimitExceeded:
                    logger.info(
                        "The editor was stopped on a part."
                        if part <= parts
                        else "The editor was stopped closing.",
                        extra={
                            **log_params,
                            **at,
                            **_usage_fields(agent_run.usage),
                            "event": MetricEvent.EDITOR_PART,
                            "outcome": "ok",
                            "stopped": True,
                        },
                    )
                    return EditorRun(
                        stopped=True,
                        note=None,
                        usage=usage + agent_run.usage,
                        searches=0 if search is None else search.made,
                    )
                except BaseException as e:
                    # The requests that were answered are spent all the same.
                    level, ended = ended_by(refused(e))
                    logger.log(
                        level,
                        "The editor did not finish a part."
                        if part <= parts
                        else "The editor did not close.",
                        extra={
                            **log_params,
                            **at,
                            **_usage_fields(agent_run.usage),
                            "event": MetricEvent.EDITOR_PART,
                            **ended,
                            "stopped": False,
                        },
                    )
                    raise
        usage = usage + agent_run.usage
        result = agent_run.result
        assert result is not None
        logger.info(
            "The editor read a part." if part <= parts else "The editor closed.",
            extra={
                **log_params,
                **at,
                **_usage_fields(agent_run.usage),
                "event": MetricEvent.EDITOR_PART,
                "outcome": "ok",
                "stopped": False,
            },
        )
    assert result is not None
    finish = result.response.finish_reason
    if finish == "length":
        raise EditorReplyIncompleteError(
            "the model's closing reply was cut off at its length limit"
        )
    if finish == "content_filter":
        raise EditorReplyIncompleteError(
            "the provider's content filter stopped the model's closing reply"
        )
    return EditorRun(
        stopped=False,
        note=result.output.strip() or None,
        usage=usage,
        searches=0 if search is None else search.made,
    )
