"""One chapters run on one episode, after its corrections: one conversation that reads the transcript part by part through ``next_part``.

The run reads the transcript as published, names and spellings in place.
The first message sends the first part; the model reads each next part by
calling ``next_part``, which shows where the chapters start as they stand,
and after the last part says the transcript has ended. A reply before then
is answered with ``NOT_ENDED``; the reply after it is the run's closing
sentence, and one the provider cut off or filtered fails the run. Two
limits stop a run, keeping what it did: a part still being worked on after
``PART_REQUEST_LIMIT`` requests, counted from one ``next_part`` to the next,
and ``EARLY_REPLY_LIMIT`` replies in a row before the end with no tool call
between them. Each request extends the conversation before it, so the
provider's cache serves every earlier part again. The tools change a
``ChapterDraft`` held in memory, which the caller stores.
"""

from dataclasses import asdict, dataclass, field, replace
import logging
from typing import Any

from pydantic_ai import Agent, AgentRunResult, RunContext, Tool, UsageLimits
from pydantic_ai.models import Model
from pydantic_ai.tools import ToolDefinition, ToolPrepareFunc
from pydantic_ai.usage import RunUsage

from ..chapters.description import CreatorChapter
from ..chapters.draft import ChapterDraft, Result
from ..exceptions import EditorReplyIncompleteError
from ..metrics import MetricEvent, ended_by
from ..transcripts.transcript import Transcript
from .agent import SETTINGS, TOOL_RETRIES, RetryConnection, refusals, refused
from .chapters_prompt import (
    ADD_CHAPTER,
    ADD_CHAPTER_DESCRIPTION,
    ADD_CHAPTER_PARAMETERS,
    MARK_AD,
    MARK_AD_DESCRIPTION,
    MARK_AD_PARAMETERS,
    NEXT_PART,
    NEXT_PART_DESCRIPTION,
    NEXT_PART_PARAMETERS,
    NOT_ENDED,
    ad_reply,
    chapter_reply,
    chapters_ended,
    chapters_first_message,
    chapters_part,
    system_prompt,
)
from .limits import EARLY_REPLY_LIMIT, PART_REQUEST_LIMIT, Stop
from .prompt import EpisodeHeader, part_starts

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ChapterStart:
    """A chapter to start, as the model gives it.

    Attributes:
        first_words: The words it starts with.
        title: Its title.
        replaces: The start of the chapter it replaces, or None.
    """

    first_words: str
    title: str
    replaces: str | None


@dataclass(frozen=True, slots=True)
class AdSpan:
    """An ad, as the model gives it.

    Attributes:
        first_words: Its first words.
        last_words: Its last words.
        sponsor: Whose ad it is.
        replaces: The start of the chapter it replaces, or None.
    """

    first_words: str
    last_words: str
    sponsor: str
    replaces: str | None


@dataclass(frozen=True, slots=True)
class ChaptersRun:
    """How one chapters run went.

    Attributes:
        stopped: Why it was stopped; None when it closed.
        note: Its closing sentence; None when it was stopped, or closed
            with no text.
        usage: The requests and tokens it used.
    """

    stopped: Stop | None
    note: str | None
    usage: RunUsage


def _usage_fields(usage: RunUsage, since: RunUsage) -> dict[str, int]:
    """Return what was used between two readings of a run's usage, as an ``editor_part`` metric event's fields."""
    return {
        "requests": usage.requests - since.requests,
        "input_tokens": usage.input_tokens - since.input_tokens,
        "cache_read_tokens": usage.cache_read_tokens - since.cache_read_tokens,
        "cache_write_tokens": usage.cache_write_tokens - since.cache_write_tokens,
        "output_tokens": usage.output_tokens - since.output_tokens,
    }


@dataclass(kw_only=True)
class _Run:
    """What one chapters run's tools work on, and where the run is in the transcript.

    Attributes:
        draft: The chapters the tools change.
        transcript: The episode's transcript.
        starts: When each part starts, as ``part_starts`` gives them.
        log_params: The episode, the editor model and the run, for the log.
        sent: How many parts the model has been sent; one more than there
            are once it was told the transcript has ended.
        written: The part the model had last been sent when it wrote the
            message whose tool calls run now, which its words are found in
            even after a ``next_part`` earlier in that message.
        requests: Requests sent since the last ``next_part``.
        early: Replies in a row before the transcript has ended, with no
            tool call between them.
        part_usage: The run's usage when the part being read was sent.
    """

    draft: ChapterDraft
    transcript: Transcript
    starts: list[float]
    log_params: dict[str, str]
    sent: int = 1
    written: tuple[float, float] = (0.0, 0.0)
    requests: int = 0
    early: int = 0
    part_usage: RunUsage = field(default_factory=RunUsage)

    @property
    def parts(self) -> int:
        """How many parts the transcript has."""
        return len(self.starts) - 1

    @property
    def ended(self) -> bool:
        """Whether the model has been told the transcript has ended."""
        return self.sent > self.parts

    @property
    def reading(self) -> tuple[float, float]:
        """The part last sent, from the time its words start at to the time they stop."""
        part = min(self.sent, self.parts)
        return (self.starts[part - 1], self.starts[part])

    def log_part(self, usage: RunUsage, ended: dict[str, Any], stopped: bool) -> None:
        """Log the ``editor_part`` metric event of the part being read, or of the closing."""
        at = {} if self.ended else {"part": self.sent, "parts": self.parts}
        failed = ended.get("outcome") not in ("ok", "interrupted")
        logger.log(
            logging.WARNING if failed else logging.INFO,
            "The editor read a part." if at else "The editor closed.",
            extra={
                **self.log_params,
                **at,
                **_usage_fields(usage, self.part_usage),
                "event": MetricEvent.EDITOR_PART,
                **ended,
                "stopped": stopped,
            },
        )
        self.part_usage = replace(usage)


def _log_call(run: _Run, tool: str, arguments: object, reply: str) -> None:
    logger.info(
        "The editor called a tool.",
        extra={**run.log_params, "tool": tool, "arguments": arguments, "reply": reply},
    )


def add_chapter(ctx: RunContext[_Run], chapters: list[ChapterStart]) -> str:
    """Start chapters; see ``ADD_CHAPTER_DESCRIPTION``.

    Returns:
        One line per chapter.
    """
    run = ctx.deps
    results: list[Result] = [
        run.draft.add_chapter(c.first_words, c.title, c.replaces, run.written)
        for c in chapters
    ]
    reply = chapter_reply(results)
    _log_call(run, ADD_CHAPTER, [asdict(c) for c in chapters], reply)
    return reply


def mark_ad(ctx: RunContext[_Run], ads: list[AdSpan]) -> str:
    """Mark ads; see ``MARK_AD_DESCRIPTION``.

    Returns:
        One line per ad.
    """
    run = ctx.deps
    results = [
        run.draft.mark_ad(
            a.first_words, a.last_words, a.sponsor, a.replaces, run.written
        )
        for a in ads
    ]
    reply = ad_reply(results)
    _log_call(run, MARK_AD, [asdict(a) for a in ads], reply)
    return reply


async def next_part(ctx: RunContext[_Run]) -> str:
    """Send the next part, or say the transcript has ended; see ``NEXT_PART_DESCRIPTION``.

    Returns:
        The part, or the reply that says the transcript has ended, again
        each time it is asked for after that.
    """
    run = ctx.deps
    if not run.ended:
        run.log_part(ctx.usage, {"outcome": "ok"}, stopped=False)
        run.sent += 1
        run.requests = 0
    if run.ended:
        return chapters_ended(run.draft.shown())
    return chapters_part(run.transcript, run.starts, run.sent, run.draft.shown())


def _defined_as(description: str, parameters: dict[str, Any]) -> ToolPrepareFunc[_Run]:
    """Send a tool's definition as the approved text gives it, word for word."""

    async def prepare(
        ctx: RunContext[_Run], definition: ToolDefinition
    ) -> ToolDefinition:
        return replace(
            definition, description=description, parameters_json_schema=parameters
        )

    return prepare


CHAPTERS: Agent[_Run, str] = Agent(
    deps_type=_Run,
    output_type=str,
    tools=[
        Tool(
            add_chapter,
            name=ADD_CHAPTER,
            max_retries=TOOL_RETRIES,
            sequential=True,
            prepare=_defined_as(ADD_CHAPTER_DESCRIPTION, ADD_CHAPTER_PARAMETERS),
        ),
        Tool(
            mark_ad,
            name=MARK_AD,
            max_retries=TOOL_RETRIES,
            sequential=True,
            prepare=_defined_as(MARK_AD_DESCRIPTION, MARK_AD_PARAMETERS),
        ),
        Tool(
            next_part,
            name=NEXT_PART,
            max_retries=TOOL_RETRIES,
            sequential=True,
            prepare=_defined_as(NEXT_PART_DESCRIPTION, NEXT_PART_PARAMETERS),
        ),
    ],
)
"""The chapters run. Tests replace its model with ``CHAPTERS.override``."""


async def _read_in_parts(
    run: _Run, instructions: str, first_message: str, model: Model
) -> ChaptersRun:
    """Run the conversation over the transcript, part by part, until it closes or is stopped.

    Raises:
        EditorReplyIncompleteError: If the closing reply was cut off or filtered.
        EditorRefusedError: If the provider's content filter ended a response
            with nothing to use.
        Exception: Whatever the model's provider or Pydantic AI raised.
    """
    usage = RunUsage()
    prompt = first_message
    result: AgentRunResult[str] | None = None
    while True:
        stopped: Stop | None = None
        with refusals():
            async with CHAPTERS.iter(
                prompt,
                message_history=None if result is None else result.all_messages(),
                model=model,
                deps=run,
                instructions=instructions,
                model_settings=SETTINGS,
                usage=usage,
                # The limit is per part (PART_REQUEST_LIMIT); a whole run has none.
                usage_limits=UsageLimits(request_limit=None),
                capabilities=[RetryConnection(run.log_params)],
            ) as agent_run:
                try:
                    async for node in agent_run:
                        if Agent.is_model_request_node(node):
                            if run.requests >= PART_REQUEST_LIMIT:
                                stopped = Stop.REQUEST_LIMIT
                                break
                            run.requests += 1
                        elif Agent.is_call_tools_node(node):
                            run.written = run.reading
                            if node.model_response.tool_calls:
                                run.early = 0
                except BaseException as e:
                    # The requests that were answered are spent all the same.
                    _, ended = ended_by(refused(e))
                    run.log_part(usage, ended, stopped=False)
                    raise
        if stopped is None and not run.ended:
            run.early += 1
            if run.early >= EARLY_REPLY_LIMIT:
                stopped = Stop.EARLY_REPLIES
        if stopped is not None:
            run.log_part(usage, {"outcome": "ok"}, stopped=True)
            return ChaptersRun(stopped=stopped, note=None, usage=usage)
        result = agent_run.result
        assert result is not None
        if not run.ended:
            prompt = NOT_ENDED
            continue
        run.log_part(usage, {"outcome": "ok"}, stopped=False)
        finish = result.response.finish_reason
        if finish == "length":
            raise EditorReplyIncompleteError(
                "the model's closing reply was cut off at its length limit"
            )
        if finish == "content_filter":
            raise EditorReplyIncompleteError(
                "the provider's content filter stopped the model's closing reply"
            )
        return ChaptersRun(
            stopped=None, note=result.output.strip() or None, usage=usage
        )


async def run_chapters(
    transcript: Transcript,
    duration: float,
    creators: list[CreatorChapter],
    header: EpisodeHeader,
    model: Model,
    log_params: dict[str, str],
) -> tuple[ChapterDraft, ChaptersRun]:
    """Have the editor write one episode's chapters, from the creator's.

    Args:
        transcript: The episode's transcript as published.
        duration: How long the episode is, in seconds.
        creators: The creator's chapters; empty when the creator gave none.
        header: The podcast and the episode, for the first message.
        model: The model to run on.
        log_params: The episode and the editor model, for the log.

    Returns:
        The chapters as the run left them, and how the run went.

    Raises:
        EditorReplyIncompleteError: If the closing reply was cut off or filtered.
        EditorRefusedError: If the provider's content filter ended a response
            with nothing to use.
        Exception: Whatever the model's provider or Pydantic AI raised.
    """
    draft = ChapterDraft(transcript, duration, creators, header.episode)
    starts = part_starts(transcript)
    run = _Run(
        draft=draft,
        transcript=transcript,
        starts=starts,
        log_params={**log_params, "run": "chapters"},
        written=(starts[0], starts[1]),
    )
    result = await _read_in_parts(
        run,
        system_prompt(bool(creators)),
        chapters_first_message(header, transcript, starts, creators, draft.shown()),
        model,
    )
    return draft, result
