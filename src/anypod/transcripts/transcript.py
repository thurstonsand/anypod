"""An episode's transcript as every reader sees it: sentences with times and speakers.

Whatever produced a transcript, the tools that read it and the search index
see the same shape. Times are seconds, already rounded to the transcript's
resolution, and written for callers in one form: ``h:mm:ss``, or ``m:ss``
under an hour, with tenths when the transcript has them. Chapters, and the
editor's view of a transcript, write whole seconds with the hours always
shown (``clock``).
"""

from dataclasses import dataclass
from enum import StrEnum
import math
import re

_SENTENCE_END = re.compile("[.?!\u2026][\"')\\]\u201d\u2019]*$")
_ABBREVIATIONS = frozenset({"mr.", "mrs.", "ms.", "dr.", "st.", "vs.", "jr.", "sr."})


class TranscriptKind(StrEnum):
    """Which transcript a download has, if any."""

    NONE = "none"
    SOURCE = "source"
    ANYPOD = "anypod"


@dataclass(frozen=True, slots=True)
class Word:
    """One word of a transcript that times every word.

    Attributes:
        start: When it starts, in seconds, as the transcriber measured it.
        end: When it ends, in seconds.
        text: The word, with the punctuation the transcriber gave it.
    """

    start: float
    end: float
    text: str


@dataclass(frozen=True, slots=True)
class Sentence:
    """One sentence of a transcript.

    Attributes:
        start: When it starts, in seconds.
        end: When it ends, in seconds; never before ``start``.
        speaker: Who says it, or None when the transcript does not say.
        text: What is said.
        words: Each word with its own times, whose texts joined by spaces are
            ``text``; None when the transcript does not time its words, as the
            source's captions do not.
    """

    start: float
    end: float
    speaker: str | None
    text: str
    words: tuple[Word, ...] | None


@dataclass(frozen=True, slots=True)
class Transcript:
    """One episode's transcript.

    Attributes:
        kind: Who made it: the source, or anypod.
        tenths: Whether its times are good to a tenth of a second; when not,
            they are whole seconds.
        sentences: Every sentence in order. Each ends no later than the next
            one starts.
    """

    kind: TranscriptKind
    tenths: bool
    sentences: tuple[Sentence, ...]


def closes_sentence(word: str) -> bool:
    """Whether a sentence ends with this word, as its punctuation shows.

    Args:
        word: A word as transcribed, with its punctuation.

    Returns:
        True when it ends in a full stop, question or exclamation mark or
        ellipsis that is not part of a common abbreviation.
    """
    return bool(_SENTENCE_END.search(word)) and word.lower() not in _ABBREVIATIONS


def quantize(seconds: float, tenths: bool) -> float:
    """Round a time to whole seconds or to tenths, halves rounding up.

    Args:
        seconds: The time in seconds.
        tenths: Whether to keep tenths.

    Returns:
        The rounded time. One input always rounds the same way, so two
        sentences that meet at one instant still meet after rounding.
    """
    if tenths:
        return math.floor(seconds * 10 + 0.5) / 10
    return float(math.floor(seconds + 0.5))


def format_time(seconds: float, tenths: bool) -> str:
    """Write a time as ``h:mm:ss`` or ``m:ss``, with ``.s`` when ``tenths`` is set.

    Args:
        seconds: The time in seconds.
        tenths: Whether to write tenths.

    Returns:
        The time, such as ``1:13:30``, ``4:05`` or ``4:05.3``.
    """
    scaled = round(quantize(seconds, tenths) * 10)
    whole, tenth = divmod(scaled, 10)
    hours, rest = divmod(whole, 3600)
    minutes, secs = divmod(rest, 60)
    text = f"{hours}:{minutes:02}:{secs:02}" if hours else f"{minutes}:{secs:02}"
    return f"{text}.{tenth}" if tenths else text


def clock(seconds: float) -> str:
    """Write a time as ``h:mm:ss``, hours always shown and the seconds rounded down.

    Args:
        seconds: The time in seconds.

    Returns:
        The time, such as ``0:02:16``.
    """
    whole = math.floor(seconds)
    hours, rest = divmod(whole, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours}:{minutes:02}:{secs:02}"
