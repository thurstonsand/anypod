"""One chapters run on one episode, on the loop ``parts`` runs, after its corrections.

The run reads the transcript as published, names and spellings in place,
part by part, each part showing where the chapters start as they stand. Its
tools change a ``ChapterDraft`` held in memory, which the caller stores.
"""

from dataclasses import asdict, dataclass, replace
import logging
from typing import Any

from pydantic_ai import Agent, RunContext, Tool
from pydantic_ai.models import Model
from pydantic_ai.tools import ToolDefinition, ToolPrepareFunc

from ..chapters.description import CreatorChapter
from ..chapters.draft import ChapterDraft, Result
from ..transcripts.transcript import Transcript
from .chapters_prompt import (
    ADD_CHAPTER,
    ADD_CHAPTER_DESCRIPTION,
    ADD_CHAPTER_PARAMETERS,
    MARK_AD,
    MARK_AD_DESCRIPTION,
    MARK_AD_PARAMETERS,
    ad_reply,
    chapter_reply,
    chapters_ended,
    chapters_first_message,
    chapters_part,
    system_prompt,
)
from .parts import NEXT_PART_TOOL, TOOL_RETRIES, PartReader, PartsRun, read_in_parts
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


@dataclass(kw_only=True)
class _ChaptersRun(PartReader):
    """What one chapters run's tools work on.

    Attributes:
        draft: The chapters the tools change.
        transcript: The episode's transcript.
    """

    draft: ChapterDraft
    transcript: Transcript

    async def part(self, part: int) -> str:
        """Write one part with the chapters as they stand."""
        return chapters_part(self.transcript, self.starts, part, self.draft.shown())

    async def end(self) -> str:
        """Say the transcript has ended, with the chapters as they stand."""
        return chapters_ended(self.draft.shown())


def _log_call(run: _ChaptersRun, tool: str, arguments: object, reply: str) -> None:
    logger.info(
        "The editor called a tool.",
        extra={**run.log_params, "tool": tool, "arguments": arguments, "reply": reply},
    )


def add_chapter(ctx: RunContext[_ChaptersRun], chapters: list[ChapterStart]) -> str:
    """Start chapters; see ``ADD_CHAPTER_DESCRIPTION``.

    Returns:
        One line per chapter.
    """
    run = ctx.deps
    results: list[Result] = [
        run.draft.add_chapter(c.first_words, c.title, c.replaces, run.reading)
        for c in chapters
    ]
    reply = chapter_reply(results)
    _log_call(run, ADD_CHAPTER, [asdict(c) for c in chapters], reply)
    return reply


def mark_ad(ctx: RunContext[_ChaptersRun], ads: list[AdSpan]) -> str:
    """Mark ads; see ``MARK_AD_DESCRIPTION``.

    Returns:
        One line per ad.
    """
    run = ctx.deps
    results = [
        run.draft.mark_ad(
            a.first_words, a.last_words, a.sponsor, a.replaces, run.reading
        )
        for a in ads
    ]
    reply = ad_reply(results)
    _log_call(run, MARK_AD, [asdict(a) for a in ads], reply)
    return reply


def _defined_as(
    description: str, parameters: dict[str, Any]
) -> ToolPrepareFunc[_ChaptersRun]:
    """Send a tool's definition as the approved text gives it, word for word."""

    async def prepare(
        ctx: RunContext[_ChaptersRun], definition: ToolDefinition
    ) -> ToolDefinition:
        return replace(
            definition, description=description, parameters_json_schema=parameters
        )

    return prepare


CHAPTERS: Agent[_ChaptersRun, str] = Agent(
    deps_type=_ChaptersRun,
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
        NEXT_PART_TOOL,
    ],
)
"""The chapters run. Tests replace its model with ``CHAPTERS.override``."""


async def run_chapters(
    transcript: Transcript,
    duration: float,
    creators: list[CreatorChapter],
    header: EpisodeHeader,
    model: Model,
    log_params: dict[str, str],
) -> tuple[ChapterDraft, PartsRun]:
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
        Exception: Whatever the model's provider or Pydantic AI raised.
    """
    draft = ChapterDraft(transcript, duration, creators)
    starts = part_starts(transcript)
    run = _ChaptersRun(
        starts=starts,
        log_params={**log_params, "run": "chapters"},
        draft=draft,
        transcript=transcript,
    )
    result = await read_in_parts(
        CHAPTERS,
        run,
        system_prompt(bool(creators)),
        chapters_first_message(header, transcript, starts, creators, draft.shown()),
        model,
    )
    return draft, result
