"""Every word the chapters run's model reads: its prompt, its first message, its tools and their replies.

The owner approved this text word for word, as ``prompt`` holds the
corrections run's. The system prompt is built for each episode: its lines
about the creator's chapters are sent only when the creator gave some.
"""

from collections.abc import Sequence
from typing import Any

from ..chapters.description import CreatorChapter
from ..chapters.draft import (
    AD_LIMIT,
    AD_MIN,
    MIN_GAP,
    MOVE_LIMIT,
    Ad,
    Outcome,
    Result,
    Shown,
)
from ..transcripts.transcript import Transcript, clock
from .prompt import EpisodeHeader, part_message

_OPENING = """\
You mark the chapters of one podcast episode before it is published. Each line of the \
transcript gives the time a speaker starts, the speaker and what they say. Start \
chapters with add_chapter and mark every ad with mark_ad. The transcript comes in \
parts, in order. Finish each part, then read the next with next_part. When the \
transcript has ended and nothing is left to do, reply with one sentence that says what \
you left unmarked because the transcript did not settle it, or that nothing was.

Chapters
- The listener uses chapters to see what the episode covers, to jump to a topic, and \
to skip an ad with one tap."""

_CREATOR_CHAPTERS = """\
- The creator's chapters are already in place, at the times the creator wrote. Where \
one starts up to a minute before or after its topic does, replace it to start at the \
topic's first word, keeping its title.
- Inside a creator's chapter, add a chapter only where the conversation turns to a \
separate topic its title does not cover."""

_NO_CREATOR_CHAPTERS = """\
- Start a chapter wherever the conversation turns to a new topic or segment a listener \
would want to find, usually every 5 to 15 minutes, the first at the episode's first \
words. Title each in a few words, as the show would."""

_ADS = """\
Ads
- An ad is a paid sponsor's message, read by a host or played as a recording, \
including a host's list of the episode's sponsors. A sponsor thanked or named in \
passing inside other talk is not an ad.
- An ad runs from the first words that are there only because of it, such as "this \
episode is brought to you by" or "support for the show comes from", to the last words \
of the sponsor's message.
- Ads read one after another are marked one by one. An ad under 10 seconds is not \
marked."""

_SPONSOR_CHAPTER = """\
- A creator's chapter named for a sponsor shows roughly where that sponsor's ad is. \
Mark the ad by its own first and last words, and have it replace that chapter."""

_ADS_END = """\
- A plug for the show's own merchandise, store, membership, Patreon, newsletter, \
events or other shows is not an ad, even when a host reads it like one. Leave it in \
its chapter, or give it a chapter of its own when it is long.
- When a part ends in the middle of an ad, read the next part before you mark it."""


def system_prompt(creator_gave: bool) -> str:
    """Build the chapters run's system prompt for one episode.

    Args:
        creator_gave: Whether the creator gave chapters.

    Returns:
        The prompt.
    """
    if creator_gave:
        return "\n".join(
            [_OPENING, _CREATOR_CHAPTERS, "", _ADS, _SPONSOR_CHAPTER, _ADS_END]
        )
    return "\n".join([_OPENING, _NO_CREATOR_CHAPTERS, "", _ADS, _ADS_END])


NEXT_PART = "next_part"
NEXT_PART_DESCRIPTION = (
    "Returns the next part of the transcript. Call it when the part you have read "
    "needs nothing more."
)
NEXT_PART_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {},
    "additionalProperties": False,
}

NOT_ENDED = "The transcript has not ended; next_part returns the next part."
"""The answer to a reply the model gives before the transcript has ended."""

ADD_CHAPTER = "add_chapter"
ADD_CHAPTER_DESCRIPTION = (
    "Starts chapters of this episode, each at the word its first words begin with. "
    "A chapter runs until the next one starts."
)
ADD_CHAPTER_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {
        "chapters": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "first_words": {
                        "type": "string",
                        "description": (
                            "The chapter's first words, copied exactly from the "
                            "transcript, enough of them to occur only once."
                        ),
                    },
                    "title": {
                        "type": "string",
                        "description": "A few words, as the show would title it.",
                    },
                    "replaces": {
                        "type": ["string", "null"],
                        "description": (
                            "The start of the chapter this one replaces, such as "
                            "`0:02:16`: a creator's chapter you are starting at the "
                            "right word, or one of yours you got wrong. `null` when it "
                            "replaces none."
                        ),
                    },
                },
                "required": ["first_words", "title", "replaces"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["chapters"],
    "additionalProperties": False,
}

MARK_AD = "mark_ad"
MARK_AD_DESCRIPTION = (
    "Makes ads chapters of their own, each from its first words to its last, so the "
    "listener can skip it. A chapter that starts inside an ad moves to the ad's end, "
    "and the chapter an ad interrupts resumes after it."
)
MARK_AD_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {
        "ads": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "first_words": {
                        "type": "string",
                        "description": (
                            "The ad's first words, copied exactly from the "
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
                    "sponsor": {
                        "type": "string",
                        "description": "Whose ad it is, such as `Squarespace`.",
                    },
                    "replaces": {
                        "type": ["string", "null"],
                        "description": (
                            "The start of the chapter this ad replaces, such as "
                            "`1:00:00`: a creator's chapter that is this ad, or an ad "
                            "of yours you marked wrong. `null` when it replaces none."
                        ),
                    },
                },
                "required": ["first_words", "last_words", "sponsor", "replaces"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["ads"],
    "additionalProperties": False,
}


def _published(shown: Sequence[Shown]) -> list[Shown]:
    return [s for s in shown if s.published]


def mark_line(shown: Shown) -> str:
    """Write the line that shows in a part where a chapter starts."""
    kind = "" if shown.ad else "Chapter: "
    return f"=== [{clock(shown.start)}] {kind}{shown.title} ({shown.whose}) ==="


def chapters_part(
    transcript: Transcript, starts: Sequence[float], part: int, shown: Sequence[Shown]
) -> str:
    """Write one part of the transcript with a line where each chapter starts.

    Args:
        transcript: The episode's transcript.
        starts: Where each part starts, as ``part_starts`` gives them.
        part: Which part, counting from 1.
        shown: The episode's chapters as they stand.

    Returns:
        The part.
    """
    marks = [(s.start, mark_line(s)) for s in _published(shown)]
    return part_message(transcript, starts, part, marks)


def chapters_first_message(
    header: EpisodeHeader,
    transcript: Transcript,
    starts: Sequence[float],
    creators: Sequence[CreatorChapter],
    shown: Sequence[Shown],
) -> str:
    """Write the message that starts a chapters run, with the transcript's first part.

    Args:
        header: The podcast and the episode.
        transcript: The episode's transcript.
        starts: Where each part starts, as ``part_starts`` gives them.
        creators: The creator's chapters; empty when the creator gave none.
        shown: The episode's chapters as the run opens on them.

    Returns:
        The message.
    """
    words = sum(len(sentence.words or ()) for sentence in transcript.sentences)
    parts = len(starts) - 1
    listing = (
        [
            "The creator's chapters:",
            *(f"{clock(c.start)} {c.title}" for c in creators),
            "",
        ]
        if creators
        else []
    )
    return "\n".join(
        [
            f"Podcast: {header.podcast}",
            f"Podcast description: {header.podcast_description or 'none'}",
            f"Episode: {header.episode} ({header.published.isoformat()})",
            "Episode description:",
            header.episode_description or "none",
            "",
            *listing,
            f"Transcript: {words:,} words in {parts} {'part' if parts == 1 else 'parts'}, "
            'sent one at a time. "Speaker ?" marks words the diarizer gave to nobody.',
            "",
            chapters_part(transcript, starts, 1, shown),
        ]
    )


def chapters_ended(shown: Sequence[Shown]) -> str:
    """Write what ``next_part`` returns after the last part, with the episode's chapters."""
    published = _published(shown)
    if not published:
        return "The transcript has ended. The episode has no chapters."
    return "\n".join(
        [
            "The transcript has ended. The episode's chapters now:",
            *(f"{clock(s.start)} {s.title} ({s.whose})" for s in published),
        ]
    )


def _replacing(result: Result) -> str:
    replaced = result.replaced
    if replaced is None:
        return ""
    return f', replacing "{replaced.title}" at {clock(replaced.start)}'


def _span(ad: Ad) -> str:
    return f'"{ad.title}", from {clock(ad.start)} to {clock(ad.end)}'


def _no_such_chapter(result: Result) -> str:
    sentence = f"no chapter starts at {result.asked}."
    near = result.near
    if isinstance(near, Shown):
        sentence += f' The nearest is "{near.title}" at {clock(near.start)}.'
    return sentence


def chapter_reply(results: Sequence[Result]) -> str:
    """Answer one call of ``add_chapter``, one line per chapter.

    Args:
        results: What each chapter of the call did, in order.

    Returns:
        The reply.
    """
    lines: list[str] = []
    for result in results:
        match result.outcome:
            case Outcome.ADDED:
                assert result.start is not None
                lines.append(
                    f"Chapter starts at {clock(result.start)}{_replacing(result)}."
                )
            case Outcome.TOO_CLOSE:
                assert isinstance(result.near, Shown)
                at = clock(result.near.start)
                lines.append(
                    f'Not added: "{result.near.title}" starts at {at}, within '
                    f"{MIN_GAP:g} seconds. To move it, replace it: set replaces to {at}."
                )
            case Outcome.NO_SUCH_CHAPTER:
                lines.append(f"Not added: {_no_such_chapter(result)}")
            case Outcome.IN_AD:
                assert isinstance(result.near, Ad)
                lines.append(f"Not added: that is inside {_span(result.near)}.")
            case Outcome.EMPTY:
                lines.append("Not added: the chapter has no title.")
            case Outcome.NOT_FOUND:
                lines.append("Not added: those first words are not in the transcript.")
            case Outcome.REPEATED:
                lines.append(
                    f"Not added: those first words occur {result.count} times; copy "
                    "more of them."
                )
            case Outcome.MOVED_TOO_FAR:
                assert result.creator is not None
                lines.append(
                    f"Not added: that is {result.seconds} seconds from "
                    f"{clock(result.creator.start)}, where the creator started "
                    f'"{result.creator.title}". A creator\'s chapter moves at most '
                    f"{MOVE_LIMIT:g} seconds."
                )
            case Outcome.TOO_FAR | Outcome.TOO_SHORT | Outcome.OVERLAPS:
                raise AssertionError(f"a chapter cannot be {result.outcome}")
    return "\n".join(lines)


def ad_reply(results: Sequence[Result]) -> str:
    """Answer one call of ``mark_ad``, one line per ad.

    Args:
        results: What each ad of the call did, in order.

    Returns:
        The reply.
    """
    lines: list[str] = []
    for result in results:
        match result.outcome:
            case Outcome.ADDED:
                assert result.start is not None and result.end is not None
                end = clock(result.end)
                line = f"Ad from {clock(result.start)} to {end}{_replacing(result)}."
                for pushed in result.pushed:
                    line += f' "{pushed.title}" now starts at {end}.'
                lines.append(line)
            case Outcome.EMPTY:
                lines.append("Not marked: the ad has no sponsor.")
            case Outcome.NOT_FOUND:
                lines.append("Not marked: those first words are not in the transcript.")
            case Outcome.REPEATED:
                lines.append(
                    f"Not marked: those first words occur {result.count} times; copy "
                    "more of them."
                )
            case Outcome.NO_SUCH_CHAPTER:
                lines.append(f"Not marked: {_no_such_chapter(result)}")
            case Outcome.TOO_FAR:
                lines.append(
                    "Not marked: those last words do not follow the first within "
                    f"{AD_LIMIT:,} words."
                )
            case Outcome.TOO_SHORT:
                lines.append(
                    f"Not marked: it is {result.seconds} seconds long, and an ad under "
                    f"{AD_MIN:g} seconds stays in its chapter."
                )
            case Outcome.OVERLAPS:
                assert isinstance(result.near, Ad)
                lines.append(f"Not marked: that overlaps {_span(result.near)}.")
            case Outcome.TOO_CLOSE | Outcome.IN_AD | Outcome.MOVED_TOO_FAR:
                raise AssertionError(f"an ad cannot be {result.outcome}")
    return "\n".join(lines)
