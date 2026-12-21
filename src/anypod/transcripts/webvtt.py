"""Write a transcript as WebVTT captions, naming the speaker of each cue.

A sentence whose words are timed becomes cues of at most ``CUE_WORDS``
words, each timed by its own words to the millisecond; one that is not
becomes one cue, timed as the sentence is. The speaker is a WebVTT voice
span, ``<v Speaker 1>``. A source's own captions are stored as WebVTT,
converted from SubRip by :func:`srt_to_webvtt` when that is what the
source offers, with each cue on one line, by :func:`flatten_cues`.
"""

from html import escape
import math
import re

from .transcript import Sentence, Transcript

CUE_WORDS = 16
"""The most words a cue shows at once."""

_SRT_TIMESTAMP = re.compile(r"\b(\d+):(\d{2}):(\d{2}),(\d{3})\b")


def _timestamp(seconds: float) -> str:
    """Write a time as WebVTT's ``hh:mm:ss.ttt``."""
    millis = round(seconds * 1000)
    hours, rest = divmod(millis, 3_600_000)
    minutes, rest = divmod(rest, 60_000)
    secs, millis = divmod(rest, 1000)
    return f"{hours:02}:{minutes:02}:{secs:02}.{millis:03}"


def _cues(sentence: Sentence) -> list[tuple[float, float, str]]:
    """Cut one sentence into cues of a few words each."""
    if not sentence.words:
        return [(sentence.start, sentence.end, sentence.text)]
    words = sentence.words
    parts = math.ceil(len(words) / CUE_WORDS)
    size = math.ceil(len(words) / parts)
    groups = [words[i : i + size] for i in range(0, len(words), size)]
    return [
        (group[0].start, group[-1].end, " ".join(w.text for w in group))
        for group in groups
    ]


def to_webvtt(transcript: Transcript) -> str:
    """Write a transcript as WebVTT.

    Args:
        transcript: The transcript.

    Returns:
        The WebVTT text. A cue whose words are timed takes their times, to the
        millisecond, and ends no later than the next cue starts unless that
        would leave it no time at all; a cue with a speaker carries it as a
        voice span.
    """
    cues = [
        (start, end, sentence.speaker, text)
        for sentence in transcript.sentences
        for start, end, text in _cues(sentence)
    ]
    blocks = ["WEBVTT"]
    for i, (start, end, speaker, text) in enumerate(cues):
        if i + 1 < len(cues) and cues[i + 1][0] > start:
            end = min(end, cues[i + 1][0])
        body = escape(text, quote=False)
        if speaker is not None:
            body = f"<v {escape(speaker, quote=False)}>{body}"
        blocks.append(f"{_timestamp(start)} --> {_timestamp(end)}\n{body}")
    return "\n\n".join(blocks) + "\n"


def flatten_cues(vtt: str) -> str:
    """Join each cue's text lines into one line.

    Podcast apps render every line break inside a cue as a paragraph break,
    which splits sentences mid-phrase. Header, NOTE, and STYLE blocks have no
    timing line and are left unchanged.

    Args:
        vtt: WebVTT file content.

    Returns:
        The content with every cue's payload on a single line.
    """
    normalized = vtt.replace("\r\n", "\n")
    body = normalized.rstrip("\n")
    blocks = body.split("\n\n")
    flattened: list[str] = []
    for block in blocks:
        lines = block.split("\n")
        timing_idx = next((i for i, line in enumerate(lines) if "-->" in line), None)
        if timing_idx is None:
            flattened.append(block)
            continue
        text = " ".join(
            line.strip() for line in lines[timing_idx + 1 :] if line.strip()
        )
        flattened.append("\n".join([*lines[: timing_idx + 1], text]))
    return "\n\n".join(flattened) + normalized[len(body) :]


def srt_to_webvtt(srt: str) -> str:
    """Convert SubRip captions to WebVTT.

    The cues keep their numbers, which WebVTT reads as cue identifiers, and
    their text; only the header and the timing lines change, whose comma
    before the milliseconds becomes a dot and whose hours get two digits.

    Args:
        srt: SubRip file content.

    Returns:
        The same captions as WebVTT.
    """
    lines = srt.removeprefix("\ufeff").replace("\r\n", "\n").replace("\r", "\n")
    converted = [
        _SRT_TIMESTAMP.sub(lambda m: f"{int(m[1]):02}:{m[2]}:{m[3]}.{m[4]}", line)
        if "-->" in line
        else line
        for line in lines.split("\n")
    ]
    return "WEBVTT\n\n" + "\n".join(converted).strip("\n") + "\n"
