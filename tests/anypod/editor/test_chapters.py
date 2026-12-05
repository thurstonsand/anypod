"""Tests for the chapters run's loop over the parts of a transcript.

The model is a scripted ``FunctionModel``, put in place with
``CHAPTERS.override``.
"""

from datetime import date

from helpers.model_script import Script, next_part
from pydantic_ai.messages import TextPart, ToolCallPart
import pytest

from anypod.chapters.description import CreatorChapter
from anypod.editor.chapters import CHAPTERS, run_chapters
from anypod.editor.limits import Stop
from anypod.editor.prompt import EpisodeHeader
from anypod.transcripts.transcript import Sentence, Transcript, TranscriptKind, Word

HEADER = EpisodeHeader(
    podcast="Decoder",
    podcast_description=None,
    episode="Ep",
    published=date(2026, 11, 1),
    episode_description=None,
    uploader=None,
)


def _transcript() -> Transcript:
    """Two parts of nine-word sentences, each word half a second; "hello there" opens sentence 10 and sentence 450."""
    sentences: list[Sentence] = []
    for s in range(500):
        texts = [f"w{s}x{i}" for i in range(9)]
        if s in (10, 450):
            texts[:2] = ["hello", "there"]
        start = s * 4.5
        words = tuple(
            Word(start + i * 0.5, start + i * 0.5 + 0.4, text)
            for i, text in enumerate(texts)
        )
        sentences.append(
            Sentence(start, words[-1].end, "Nilay", " ".join(texts) + ".", words)
        )
    return Transcript(
        kind=TranscriptKind.ANYPOD, tenths=True, sentences=tuple(sentences)
    )


def _add(first_words: str) -> ToolCallPart:
    return ToolCallPart(
        "add_chapter",
        {
            "chapters": [
                {"first_words": first_words, "title": "Greeting", "replaces": None}
            ]
        },
    )


async def _run(script: Script) -> tuple[list[float], Stop | None]:
    with CHAPTERS.override(model=script.model):
        draft, result = await run_chapters(
            _transcript(),
            2250.0,
            [CreatorChapter(0, "Intro")],
            HEADER,
            script.model,
            {"download_id": "ep"},
        )
    return [c.start for c in draft.chapters()], result.stopped


@pytest.mark.asyncio
async def test_a_tool_called_after_next_part_in_one_message_reads_the_part_the_model_had_read() -> (
    None
):
    """The model wrote the message before it saw part 2, so its words are found in part 1."""
    script = Script(
        [next_part(), _add("hello there")], [next_part()], [TextPart("Nothing was.")]
    )

    starts, stopped = await _run(script)

    assert script.replies("add_chapter") == ["Chapter starts at 0:00:45."]
    assert (starts, stopped) == ([0.0, 45.0], None)


@pytest.mark.asyncio
async def test_a_tool_call_between_replies_before_the_end_starts_their_count_again() -> (
    None
):
    """Three bare replies in a row stop the run; one with a tool call before it counts as the first."""
    script = Script(
        [TextPart("Done.")],
        [_add("w1x0")],
        [TextPart("Done.")],
        [TextPart("Done.")],
        [TextPart("Done.")],
    )

    _, stopped = await _run(script)

    assert (len(script.requests), stopped) == (5, Stop.EARLY_REPLIES)
