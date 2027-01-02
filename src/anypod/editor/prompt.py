"""Every word the editor's model reads: its prompt, its first message, its tools and their replies.

The owner approved this text word for word. It is anypod's own, sent only to
the provider of ``editor.model``, and appears on neither MCP nor REST.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from itertools import pairwise
import math
from typing import Any

from ..db.types import Download, Feed
from ..transcripts.edit import (
    MOVE_LIMIT,
    EditorView,
    FixResult,
    MoveOutcome,
    MoveResult,
    NameOutcome,
    NameResult,
)
from ..transcripts.transcript import Sentence, Transcript, Word, clock

_SYSTEM_PROMPT = """\
You edit the machine transcript of one podcast episode before it is published. \
Speech recognition wrote the words and misspells names. A diarizer split the voices \
into speaker labels and does not know who they are. Correct the misspelled names with \
fix_spelling, say who each unrecognised label is with name_speaker, and give passages \
the diarizer put under the wrong label to the right one with move_passage. The \
transcript comes in parts, in order. Finish each part before you read the next: \
correct its spellings, move its misplaced passages, and name a speaker as soon as a \
part settles who they are. When a later part shows that a name you gave is wrong, \
name that label again. When a part needs nothing more, reply "Next." When nothing \
is left to fix, reply with one sentence that says which labels you left unnamed and \
why, or that none are.

Spelling
- Fix the names of people, organisations, products and places, and technical terms. \
Leave grammar, filler and ordinary words as they are, and leave a speaker's own slip \
or wrong word as they said it.
- Fix a spelling only when the descriptions, the names this podcast has used before, \
or the conversation make the right one certain.{search}

Speakers
- Use the name the show uses for the person, correctly spelled: the full name when \
the transcript or the descriptions give it, otherwise the first name or handle they \
are called by.
- A name needs evidence that this label is that person: they introduce themselves, \
someone addresses them by name and they answer, the descriptions name a role only \
they fill, or a person, not a show or a company, uploaded the episode and this label \
presents it. A person who is talked about is not thereby a speaker.
- The diarizer sometimes splits one person across multiple labels. Give all the same \
name.
- A label that is a played recording (a news clip, an advert, another show) is named \
only when the transcript says whose recording it is.
- Leave a label unnamed when the evidence does not settle it. A wrong name is worse \
than none.

Who spoke
- The diarizer misses some changes of speaker: a question and its answer under one \
label, or one person's reply inside the other's line. When the conversation makes it \
certain that a passage is said by another label's speaker, give it to that label with \
move_passage.
- Move whole sentences, from where the other person starts to where they stop.
- Move only what the words settle. A wrong move is worse than none."""

_SEARCH_RULE = """
- When a name matters to this episode, none of those settles its spelling and you do \
not know it yourself, look it up with web_search, once. Most episodes need no search. \
Never search to confirm a spelling you already believe is right, to learn a name nobody \
said, or for a name mentioned only in passing. If the results do not settle it, leave \
the name as it is."""


def system_prompt(can_search: bool) -> str:
    """Return the editor's instructions.

    Args:
        can_search: Whether the run has ``web_search``.
    """
    return _SYSTEM_PROMPT.format(search=_SEARCH_RULE if can_search else "")


WEB_SEARCH = "web_search"
WEB_SEARCH_DESCRIPTION = "Searches the web. Use only to settle how a name is spelled."
WEB_SEARCH_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {
        "query": {
            "type": "string",
            "description": (
                "The name as heard, with what identifies the person or thing, such "
                "as their job or employer."
            ),
        }
    },
    "required": ["query"],
    "additionalProperties": False,
}
NO_SEARCH_RESULTS = "The search found nothing."
SEARCH_FAILED = "The search failed. Go on without it."


def search_objective(query: str) -> str:
    """Say what a search is for, as the search API reads it beside the query."""
    return f"Find how this name is spelled: {query}"


FIX_SPELLING = "fix_spelling"
FIX_SPELLING_DESCRIPTION = (
    "Replaces misspellings everywhere they appear in this episode, as whole words, "
    "ignoring case. Returns how many places each one changed, with the first in "
    "context."
)
FIX_SPELLING_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {
        "fixes": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "wrong": {
                        "type": "string",
                        "description": (
                            "The misspelling, copied exactly from the transcript, "
                            "with enough words that it cannot match correct text."
                        ),
                    },
                    "right": {"type": "string"},
                    "remember": {
                        "type": "boolean",
                        "description": (
                            "`true` when these words are wrong wherever this podcast "
                            "says them, such as a host's mangled name. They are then "
                            "replaced in all of its episodes, ignoring case. `false` "
                            "when they could be right in another episode, as ordinary "
                            "words (`in and out`) or another real person's name "
                            "(`Suzanne Collins`) could."
                        ),
                    },
                },
                "required": ["wrong", "right", "remember"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["fixes"],
    "additionalProperties": False,
}

FIX_SPELLING_PARAMETERS_WITHOUT_REMEMBER: dict[str, Any] = {
    **FIX_SPELLING_PARAMETERS,
    "properties": {
        "fixes": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    name: schema
                    for name, schema in FIX_SPELLING_PARAMETERS["properties"]["fixes"][
                        "items"
                    ]["properties"].items()
                    if name != "remember"
                },
                "required": ["wrong", "right"],
                "additionalProperties": False,
            },
        }
    },
}
"""``fix_spelling``'s parameters on a podcast that remembers no spellings."""

NAME_SPEAKER = "name_speaker"
NAME_SPEAKER_DESCRIPTION = "Names one speaker label in this episode."
NAME_SPEAKER_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {
        "label": {"type": "string", "description": "Such as `Speaker 2`."},
        "name": {"type": "string"},
        "quote": {
            "type": "string",
            "description": (
                "The words the name rests on, copied exactly from one place in the "
                "transcript or the descriptions."
            ),
        },
    },
    "required": ["label", "name", "quote"],
    "additionalProperties": False,
}

MOVE_PASSAGE = "move_passage"
MOVE_PASSAGE_DESCRIPTION = (
    "Gives passages of this episode to another speaker label, for words the diarizer "
    "put under the wrong one."
)
MOVE_PASSAGE_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {
        "moves": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "first_words": {
                        "type": "string",
                        "description": (
                            "The passage's first words, copied exactly from the "
                            "transcript, enough of them to occur only once."
                        ),
                    },
                    "last_words": {
                        "type": "string",
                        "description": (
                            "Its last words, copied exactly from the same line or a "
                            "later one."
                        ),
                    },
                    "label": {
                        "type": "string",
                        "description": "The label that says it, such as `Speaker 2`.",
                    },
                },
                "required": ["first_words", "last_words", "label"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["moves"],
    "additionalProperties": False,
}

QUOTE_NOT_FOUND = (
    "Not named: those words are not in the transcript or the descriptions as one "
    "passage. Copy the quote from one place."
)

UNKNOWN_SPEAKER = "Speaker ?"
"""How the transcript marks words the diarizer gave to nobody."""

PART_WORDS = 3_000
"""About how many words of the transcript one message sends."""

TRANSCRIPT_ENDED = (
    "The transcript has ended. When nothing is left to fix, reply with your closing "
    "sentence."
)


@dataclass(frozen=True, slots=True)
class EpisodeHeader:
    """What the first message says about the podcast and the episode.

    Attributes:
        podcast: The podcast's title.
        podcast_description: Its description, if it has one.
        episode: The episode's title.
        published: The day it was published.
        episode_description: Its description as the source gives it, if any.
        uploader: Who the source says uploaded it, if it says.
    """

    podcast: str
    podcast_description: str | None
    episode: str
    published: date
    episode_description: str | None
    uploader: str | None

    @classmethod
    def of(cls, feed: Feed, download: Download) -> EpisodeHeader:
        """Take what the first message says from the episode's feed and row."""
        return cls(
            podcast=feed.title or download.feed_id,
            podcast_description=feed.description,
            episode=download.title,
            published=download.published.date(),
            episode_description=download.description,
            uploader=download.uploader,
        )


def uploaded_by(uploader: str | None) -> str:
    """Write the first message's line that says who uploaded the episode."""
    return f"Uploaded by: {uploader or 'unknown'}"


def _and(items: Sequence[str]) -> str:
    """Join items as ``a``, ``a and b`` or ``a, b and c``."""
    if len(items) < 2:
        return "".join(items)
    return f"{', '.join(items[:-1])} and {items[-1]}"


def _timed(sentence: Sentence) -> tuple[Word, ...]:
    """The words of a sentence of anypod's transcript, which times every word."""
    assert sentence.words is not None
    return sentence.words


def part_starts(transcript: Transcript) -> list[float]:
    """Cut a transcript into parts of about ``PART_WORDS`` words, each ending a sentence.

    A part ends with the first sentence that brings it to ``PART_WORDS``
    words and whose last word starts before the next sentence's first. A
    last part under a third of that joins the part before it.

    Args:
        transcript: The transcript as the edit opens on it.

    Returns:
        When each part starts, in seconds, and after them infinity: a word
        belongs to the part its start falls in, whatever fixes and moves
        later do to the sentences around it. The first part starts at minus
        infinity.
    """
    starts = [-math.inf]
    count = 0
    sentences = transcript.sentences
    for sentence, after in pairwise(sentences):
        count += len(_timed(sentence))
        cut = _timed(after)[0].start
        if count >= PART_WORDS and cut > _timed(sentence)[-1].start:
            starts.append(cut)
            count = 0
    count += len(_timed(sentences[-1])) if sentences else 0
    if count < PART_WORDS // 3 and len(starts) > 1:
        starts.pop()
    starts.append(math.inf)
    return starts


def transcript_lines(
    transcript: Transcript,
    start: float,
    stop: float,
    marks: Sequence[tuple[float, str]],
) -> list[str]:
    """Write the words that start between two times one line per turn: its start, its label and what is said.

    Args:
        transcript: The episode as the edit shows it.
        start: The earliest a word may start, in seconds.
        stop: When the words stop, in seconds; a word starting then is left out.
        marks: Lines to show between the words, each with its time: a mark
            between ``start`` and ``stop`` is a line of its own before the
            first word that starts at or after it, or after the last.

    Returns:
        One line for each run of sentences by one label, such as
        ``[0:00:03] Speaker 2: Talk to Dan, talking to the client on that?``,
        and the marks. A line that starts inside a sentence starts at its
        first word.
    """
    pending = sorted((m for m in marks if start <= m[0] < stop), key=lambda m: m[0])
    lines: list[str] = []
    speaker: str | None = None
    at = 0.0
    texts: list[str] = []

    def flush() -> None:
        if texts:
            lines.append(f"[{clock(at)}] {speaker}: {' '.join(texts)}")
            texts.clear()

    for sentence in transcript.sentences:
        timed = _timed(sentence)
        words = [word for word in timed if start <= word.start < stop]
        if not words:
            continue
        label = sentence.speaker or UNKNOWN_SPEAKER
        run: list[str] = []
        for word in words:
            if pending and word.start >= pending[0][0]:
                if run:
                    texts.append(" ".join(run))
                    run = []
                flush()
                while pending and word.start >= pending[0][0]:
                    lines.append(pending.pop(0)[1])
            if texts and not run and label != speaker:
                flush()
            if not texts and not run:
                speaker = label
                at = sentence.start if word is timed[0] else word.start
            run.append(word.text)
        texts.append(" ".join(run))
    flush()
    lines.extend(line for _, line in pending)
    return lines


def part_message(
    transcript: Transcript,
    starts: Sequence[float],
    part: int,
    marks: Sequence[tuple[float, str]],
) -> str:
    """Write one part of the transcript as it reads now.

    Args:
        transcript: The episode as the edit shows it.
        starts: Where each part starts, as ``part_starts`` gives them.
        part: Which part, counting from 1.
        marks: Lines to show between the words, as ``transcript_lines``
            takes them.

    Returns:
        The part, under a line such as ``Part 3 of 26.``
    """
    return "\n".join(
        [
            f"Part {part} of {len(starts) - 1}.",
            *transcript_lines(transcript, starts[part - 1], starts[part], marks),
        ]
    )


def first_message(
    header: EpisodeHeader, view: EditorView, starts: Sequence[float]
) -> str:
    """Write the message that starts an edit, with the transcript's first part.

    Args:
        header: The podcast and the episode.
        view: The episode as the edit opens on it, with the podcast's
            remembered spellings already applied.
        starts: Where each part starts, as ``part_starts`` gives them.

    Returns:
        The message.
    """
    labels = [
        f"- {label.label}: {round(label.share * 100)} % of the words, "
        + (
            "not recognised"
            if label.name is None
            else f"recognised by voice as {label.name}"
        )
        for label in view.labels
    ]
    words = sum(len(_timed(sentence)) for sentence in view.transcript.sentences)
    parts = len(starts) - 1
    return "\n".join(
        [
            f"Podcast: {header.podcast}",
            f"Podcast description: {header.podcast_description or 'none'}",
            f"Episode: {header.episode} ({header.published.isoformat()})",
            uploaded_by(header.uploader),
            "Episode description:",
            header.episode_description or "none",
            "",
            "Names this podcast has used before: "
            + (", ".join(view.names_used) or "none"),
            "",
            "Speaker labels:",
            *labels,
            "",
            f"Transcript: {words:,} words in {parts} {'part' if parts == 1 else 'parts'}, "
            'sent one at a time. "Speaker ?" marks words the diarizer gave to nobody.',
            "",
            part_message(view.transcript, starts, 1, ()),
        ]
    )


def fix_reply(results: Sequence[FixResult]) -> str:
    """Answer one call of ``fix_spelling``, one line per fix.

    Args:
        results: What each fix of the call changed, in the order given.

    Returns:
        The reply.
    """
    lines: list[str] = []
    for result in results:
        fix = result.fix
        if not fix.right.strip():
            lines.append(f'"{fix.wrong}": right is empty, nothing changed.')
        elif result.owner_corrected:
            lines.append(
                f'"{fix.wrong}": the owner corrected these words, nothing changed.'
            )
        elif result.first is None:
            lines.append(f'"{fix.wrong}": not in the transcript, nothing changed.')
        elif result.places == 1:
            lines.append(
                f'"{fix.wrong}" -> "{fix.right}": 1 place, in "...{result.first}..."'
            )
        else:
            lines.append(
                f'"{fix.wrong}" -> "{fix.right}": {result.places:,} places, '
                f'the first in "...{result.first}..."'
            )
    return "\n".join(lines)


def name_reply(result: NameResult, labels: Sequence[str]) -> str:
    """Answer one call of ``name_speaker``.

    Args:
        result: What naming the label did.
        labels: The episode's numbered labels, for a label it does not have.

    Returns:
        The reply, one line.
    """
    match result.outcome:
        case NameOutcome.NAMED if result.same_as:
            return (
                f"{result.label} is {result.name}, the same person as "
                f"{_and(result.same_as)}."
            )
        case NameOutcome.NAMED:
            return f"{result.label} is {result.name}."
        case NameOutcome.RENAMED:
            return f"{result.label} is now {result.name}, not {result.previous}."
        case NameOutcome.RECOGNISED:
            return f"Not named: {result.label} is recognised by voice as {result.name}."
        case NameOutcome.OWNER_NAMED:
            return f"Not named: the owner named {result.label} as {result.name}."
        case NameOutcome.NOT_A_NAME if result.name:
            return f'Not named: "{result.name}" is a label, not a name.'
        case NameOutcome.NOT_A_NAME:
            return "Not named: the name is empty."
        case NameOutcome.UNKNOWN_LABEL:
            return (
                f"Not named: this episode has no {result.label}. "
                f"Its labels are {_and(labels)}."
            )


def move_reply(results: Sequence[MoveResult]) -> str:
    """Answer one call of ``move_passage``, one line per move.

    Args:
        results: What each move of the call did, in the order given.

    Returns:
        The reply.
    """
    lines: list[str] = []
    for result in results:
        passage = result.passage
        match result.outcome:
            case MoveOutcome.MOVED:
                assert result.start is not None and result.end is not None
                words = "1 word" if result.words == 1 else f"{result.words} words"
                lines.append(
                    f"Moved {words}, {clock(result.start)} to {clock(result.end)}, "
                    f"to {result.label}."
                )
            case MoveOutcome.ALREADY:
                lines.append(
                    f"Not moved: those words are already under {result.label}."
                )
            case MoveOutcome.UNKNOWN_LABEL:
                lines.append(f"Not moved: this episode has no {result.label}.")
            case MoveOutcome.REPEATED:
                lines.append(
                    f'Not moved: "{passage.first_words}" occurs {result.words} '
                    "times; copy more of its words."
                )
            case MoveOutcome.NOT_FOUND:
                lines.append(
                    f'Not moved: "{passage.first_words}" is not in the transcript.'
                )
            case MoveOutcome.TOO_FAR:
                lines.append(
                    f'Not moved: "{passage.last_words}" is not within {MOVE_LIMIT} '
                    f'words after "{passage.first_words}".'
                )
    return "\n".join(lines)
