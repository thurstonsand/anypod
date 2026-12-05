"""One run of the editor's corrections on one episode, on the loop ``parts`` runs.

The first message sends the first part; ``next_part`` sends each next one as
the transcript reads by then, with every fix and move so far. The tools work
on an ``EpisodeEdit`` held in memory, which the caller commits.
"""

import asyncio
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, replace
import logging
from typing import Any

from pydantic_ai import Agent, RunContext, Tool
from pydantic_ai.models import Model
from pydantic_ai.tools import ToolDefinition, ToolPrepareFunc

from ..transcripts.edit import EpisodeEdit, FixResult, Passage, SpellingFix, tokens
from ..transcripts.transcript import Transcript
from .parts import (
    NEXT_PART_TOOL,
    TOOL_RETRIES,
    PartReader,
    PartsRun,
    read_in_parts,
)
from .prompt import (
    CORRECTIONS_ENDED,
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
    SYSTEM_PROMPT,
    EpisodeHeader,
    first_message,
    fix_reply,
    move_reply,
    name_reply,
    part_message,
    part_starts,
)

logger = logging.getLogger(__name__)


def _words(text: str) -> str:
    """Reduce text to its words in lower case, each between spaces, for finding a quote."""
    return f" {' '.join(tokens(text))} "


def _spoken(transcript: Transcript) -> str:
    return " ".join(sentence.text for sentence in transcript.sentences)


@dataclass(kw_only=True)
class _Run(PartReader):
    """What one corrections run's tools work on.

    Attributes:
        edit: The edit the tools make.
        labels: The episode's numbered labels, in order.
        given: The words of each source a quote may come from other than the
            transcript as fixed so far: the transcript as the run opened on it,
            and each title and description, as ``_words`` gives them.
    """

    edit: EpisodeEdit
    labels: tuple[str, ...]
    given: tuple[str, ...]

    async def part(self, part: int) -> str:
        """Write one part as the transcript reads with the edit so far."""
        now = await asyncio.to_thread(self.edit.view)
        return part_message(now.transcript, self.starts, part, ())

    async def end(self) -> str:
        """Say the transcript has ended."""
        return CORRECTIONS_ENDED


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
        NEXT_PART_TOOL,
    ],
)
"""The editor. Tests replace its model with ``EDITOR.override``."""


async def run_editor(
    edit: EpisodeEdit,
    header: EpisodeHeader,
    model: Model,
    log_params: dict[str, str],
) -> PartsRun:
    """Run the editor's corrections on one episode, leaving what it did in ``edit``.

    Args:
        edit: The edit, freshly opened.
        header: The podcast and the episode, for the first message.
        model: The model to run on.
        log_params: The episode and the editor model, for the log.

    Returns:
        How the run went.

    Raises:
        EditorReplyIncompleteError: If the closing reply was cut off or filtered.
        Exception: Whatever the model's provider or Pydantic AI raised.
    """
    view = await asyncio.to_thread(edit.view)
    starts = part_starts(view.transcript)
    descriptions: Sequence[str | None] = (
        header.podcast,
        header.podcast_description,
        header.episode,
        header.episode_description,
    )
    run = _Run(
        starts=starts,
        log_params={**log_params, "run": "corrections"},
        edit=edit,
        labels=tuple(label.label for label in view.labels),
        given=tuple(
            _words(source)
            for source in (_spoken(view.transcript), *descriptions)
            if source
        ),
    )
    return await read_in_parts(
        EDITOR, run, SYSTEM_PROMPT, first_message(header, view, starts), model
    )
