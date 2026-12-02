"""Captions burned into a clip's picture, written as an ASS script for libass.

Three styles, drawn from the episode's transcript as it is when the clip is
cut:

- ``highlight``: a few words at a time in capitals, the word being spoken in
  yellow, timed by each word's own start and end.
- ``speakers``: up to two lines of a sentence, under the speaker's name in a
  colour of its own, the same in every clip of the episode.
- ``pop``: one large word at a time, scaling in as it is spoken.

Every size is a share of the frame's width, so a caption reads the same in any
frame on a phone held upright, where a frame is about 360 px wide: there, a
capital letter is at least 14 px tall.

A caption appears when its first word starts and goes when the next one
starts, but never stays more than ``HOLD_SECONDS`` after its last word ends
or past the clip's end: a longer silence starts a new caption, so words
never hang over it. Words that start at the same time are shown as one. Where
speech is fast, a caption takes in the next words while it would be on
screen for less than its style's ``least_seconds`` and they still fit, so no
caption flashes by faster than it can be read. ``speakers`` never puts two
speakers in one caption, so it first gives a turn too short to read to the
speaker on both sides of it.

Transcript text is not trusted: it reaches libass only as plain text, with
line breaks flattened and the characters libass reads as markup escaped.
"""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from enum import Enum, auto
import math
from pathlib import Path
import unicodedata

from ..db.types import ClipCaptions
from ..transcripts import Sentence, Transcript
from ..transcripts.transcript import closes_sentence

FONTS_DIR = Path(__file__).parent / "fonts"
"""The fonts the captions are drawn in, which ship with anypod."""

HOLD_SECONDS = 0.6
"""The longest a caption stays after its last word ends.

A silence longer than this between two words also puts them in separate
captions.
"""

LEAST_CAPITAL = 0.042
"""The least height of a capital letter, as a share of the frame's width.

15 px in a frame 360 px wide, a pixel over the 14 px a phone needs, so a
browser's scaling cannot take it under.
"""

_YELLOW = "&H00E6FF&"
_WHITE = "&HFFFFFF&"
_SPEAKER_COLOURS = (
    "&H5CD3FF&",  # gold
    "&HFFC46B&",  # blue
    "&H81E07E&",  # green
    "&HB88FFF&",  # pink
    "&H5CA4FF&",  # orange
    "&HFF9BC4&",  # purple
)
"""Each speaker's colour, as ASS writes it (blue, green, red), in the order they first speak."""


class _Grouping(Enum):
    """How a style puts words together on screen."""

    FILL = auto()
    """As many words as fit, up to a sentence's end."""

    SINGLE = auto()
    """One word, taking a short one along with the next."""


@dataclass(frozen=True, slots=True)
class _Font:
    """A font the captions use.

    Attributes:
        family: Its family name, as libass finds it in ``FONTS_DIR``.
        capital: A capital letter's height as a share of the font size, which
            libass takes as the font's ascent and descent together.
    """

    family: str
    capital: float


_MONTSERRAT = _Font("Montserrat ExtraBold", 700 / 1562)
_INTER = _Font("Inter 24pt SemiBold", 1490 / 2929)
_ANTON = _Font("Anton", 1760 / 3550)


@dataclass(frozen=True, slots=True)
class _Style:
    """One caption style's look and its rules for grouping words.

    Attributes:
        font: The font.
        capital: A capital letter's height as a share of the frame's width.
        outline: The outline's width as a share of the font size.
        shadow: The shadow's offset as a share of the font size.
        spacing: Extra space between letters as a share of the font size.
        bottom: The space below the caption as a share of the frame's height.
        grouping: How words are put together on screen.
        line_chars: The most characters on one line of a caption.
        lines: The most lines of words in one caption.
        least_seconds: The shortest time a caption should be on screen; a
            shorter one takes in the next word while it fits.
        named: Whether it shows who speaks, so that a caption never holds
            two speakers' words. A style that does not still starts a new
            caption where the speaker changes, unless the one before would
            flash by: a diarizer often gives a lone word mid-sentence to the
            other speaker.
    """

    font: _Font
    capital: float
    outline: float
    shadow: float
    spacing: float
    bottom: float
    grouping: _Grouping
    line_chars: int
    lines: int
    least_seconds: float
    named: bool


_STYLES = {
    ClipCaptions.HIGHLIGHT: _Style(
        font=_MONTSERRAT,
        capital=LEAST_CAPITAL,
        outline=4 / 54,
        shadow=2 / 54,
        spacing=0,
        bottom=96 / 720,
        grouping=_Grouping.FILL,
        line_chars=20,
        lines=1,
        least_seconds=0.8,
        named=False,
    ),
    ClipCaptions.SPEAKERS: _Style(
        font=_INTER,
        capital=LEAST_CAPITAL,
        outline=2.5 / 38,
        # Without a shadow: at three lines this size, blending it into every
        # frame cost a quarter of the clip's render time.
        shadow=0,
        spacing=0,
        bottom=44 / 720,
        grouping=_Grouping.FILL,
        line_chars=32,
        lines=2,
        least_seconds=1.0,
        named=True,
    ),
    ClipCaptions.POP: _Style(
        font=_ANTON,
        capital=0.06,
        outline=5 / 104,
        shadow=3 / 104,
        spacing=1 / 104,
        bottom=120 / 720,
        grouping=_Grouping.SINGLE,
        line_chars=14,
        lines=1,
        least_seconds=0.35,
        named=False,
    ),
}

SIDE_MARGIN = 60 / 1280
"""The space left and right of a caption, as a share of the frame's width."""

POP_IN = r"{\fscx82\fscy82\t(0,70,\fscx100\fscy100)}"
"""Scales a ``pop`` word in from 82 % over its first 70 ms."""


@dataclass(frozen=True, slots=True)
class _Token:
    """One word as the captions place it.

    Attributes:
        start: When it starts, in seconds from the clip's start.
        end: When it ends, in seconds from the clip's start.
        text: The word, with its punctuation.
        speaker: Who says it, or None.
        closes: Whether a sentence ends with it.
    """

    start: float
    end: float
    text: str
    speaker: str | None
    closes: bool


def plain(text: str) -> str:
    r"""Write transcript text so that libass shows it as it is, never as markup.

    Line breaks and every other run of white space become one space, so the
    text stays on its script line; control characters and lone surrogates are
    dropped. Braces are escaped, and a backslash is followed by a zero-width
    space, so it cannot start ``\N``, ``\n``, ``\h`` or an escape.

    Args:
        text: Text from a transcript.

    Returns:
        The text, safe to put in an ASS event.
    """
    escaped: list[str] = []
    for char in " ".join(text.split()):
        if unicodedata.category(char) in ("Cc", "Cs"):
            continue
        if char == "\\":
            escaped.append("\\\u200b")
        elif char in "{}":
            escaped.append("\\" + char)
        else:
            escaped.append(char)
    return "".join(escaped)


def _tokens(sentences: Sequence[Sentence], start: float, end: float) -> list[_Token]:
    """Place every word said in a clip, timed from the clip's start.

    A sentence that does not time its words, as the source's captions do not,
    spreads its time over its words by their length.
    """
    tokens: list[_Token] = []
    for sentence in sentences:
        if sentence.end <= start or sentence.start >= end:
            continue
        if sentence.words is not None:
            timed = [(word.start, word.end, word.text) for word in sentence.words]
        else:
            texts = sentence.text.split()
            weights = [len(text) + 1 for text in texts]
            span = (sentence.end - sentence.start) / max(sum(weights), 1)
            at = sentence.start
            timed: list[tuple[float, float, str]] = []
            for text, weight in zip(texts, weights, strict=True):
                timed.append((at, at + weight * span, text))
                at += weight * span
        for i, (word_start, word_end, text) in enumerate(timed):
            if word_end <= start or word_start >= end:
                continue
            tokens.append(
                _Token(
                    start=max(word_start, start) - start,
                    end=min(word_end, end) - start,
                    text=text,
                    speaker=sentence.speaker,
                    closes=i == len(timed) - 1 or closes_sentence(text),
                )
            )
    return tokens


def _together(tokens: Sequence[_Token]) -> list[_Token]:
    """Join words that start at the same time into one, so no caption of theirs is given no time.

    Two such words that did not fit one caption would each start one at the
    same moment, leaving the first on screen for none.
    """
    joined: list[_Token] = []
    for token in tokens:
        if joined and joined[-1].start == token.start:
            last = joined[-1]
            joined[-1] = replace(
                last,
                end=max(last.end, token.end),
                text=f"{last.text} {token.text}",
                closes=token.closes,
            )
        else:
            joined.append(token)
    return joined


def _smoothed(tokens: Sequence[_Token], least_seconds: float) -> list[_Token]:
    """Give a fleeting turn to the speaker on both sides of it.

    A diarizer often gives a lone word in the middle of one speaker's sentence
    to another, which would show that word under its own name for less time
    than it can be read. A turn shorter than ``least_seconds``, between two
    turns of one speaker with no silence over ``HOLD_SECONDS`` around it, is
    shown as theirs.
    """
    turns: list[list[_Token]] = []
    for token in tokens:
        if turns and turns[-1][-1].speaker == token.speaker:
            turns[-1].append(token)
        else:
            turns.append([token])
    for before, turn, after in zip(turns, turns[1:], turns[2:], strict=False):
        if (
            before[-1].speaker == after[0].speaker
            and turn[-1].end - turn[0].start < least_seconds
            and turn[0].start - before[-1].end <= HOLD_SECONDS
            and after[0].start - turn[-1].end <= HOLD_SECONDS
        ):
            turn[:] = [
                replace(
                    token,
                    speaker=before[-1].speaker,
                    closes=closes_sentence(token.text),
                )
                for token in turn
            ]
    return [token for turn in turns for token in turn]


def _length(tokens: Sequence[_Token]) -> int:
    """Count the characters of words written on one line."""
    return sum(len(token.text) for token in tokens) + len(tokens) - 1


def _short(token: _Token) -> bool:
    """Whether a word is short enough to ride with the next in ``pop``."""
    return len(token.text.strip(".,?!")) < 4 and token.text[-1] not in ".,?!"


def _joins(style: _Style, caption: list[_Token], token: _Token) -> bool:
    """Whether a word joins the caption before it rather than starting one."""
    last = caption[-1]
    if (
        (style.named and token.speaker != last.speaker)
        or token.start - last.end > HOLD_SECONDS
        or _length([*caption, token]) > style.line_chars * style.lines
    ):
        return False
    if token.start - caption[0].start < style.least_seconds:
        return True
    if token.speaker != last.speaker:
        return False
    match style.grouping:
        case _Grouping.FILL:
            return not last.closes
        case _Grouping.SINGLE:
            return len(caption) == 1 and _short(last)


def _captions(style: _Style, tokens: Sequence[_Token]) -> list[list[_Token]]:
    """Put the words together as the style shows them, in order."""
    captions: list[list[_Token]] = []
    for token in tokens:
        if captions and _joins(style, captions[-1], token):
            captions[-1].append(token)
        else:
            captions.append([token])
    return captions


def _until(captions: Sequence[Sequence[_Token]], i: int, length: float) -> float:
    """When caption ``i`` leaves the screen, no later than the clip's ``length``."""
    leave = min(captions[i][-1].end + HOLD_SECONDS, length)
    if i + 1 < len(captions):
        leave = min(leave, captions[i + 1][0].start)
    return leave


def _stamp(seconds: float) -> str:
    """Write a time as ASS does, ``h:mm:ss.cc``."""
    centis = max(0, round(seconds * 100))
    whole, cc = divmod(centis, 100)
    hours, rest = divmod(whole, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours}:{minutes:02}:{secs:02}.{cc:02}"


def _event(start: float, end: float, text: str) -> str:
    """Write one ASS event in the script's only style."""
    return f"Dialogue: 0,{_stamp(start)},{_stamp(end)},Caption,,0,0,0,,{text}"


def _highlight(captions: Sequence[Sequence[_Token]], length: float) -> list[str]:
    """Show each caption once per word, that word in yellow until the next starts."""
    events: list[str] = []
    for i, caption in enumerate(captions):
        leave = _until(captions, i, length)
        words = [plain(token.text.upper()) for token in caption]
        for j, token in enumerate(caption):
            until = caption[j + 1].start if j + 1 < len(caption) else leave
            shown = " ".join(
                rf"{{\c{_YELLOW}}}{word}{{\c{_WHITE}}}" if k == j else word
                for k, word in enumerate(words)
            )
            start = caption[0].start if j == 0 else token.start
            events.append(_event(start, until, shown))
    return events


def _two_lines(caption: Sequence[_Token], line_chars: int) -> str:
    """Write a caption's words, broken where its two lines come out most even."""
    words = [plain(token.text) for token in caption]
    if len(caption) == 1 or _length(caption) <= line_chars:
        return " ".join(words)
    best = min(
        range(1, len(caption)),
        key=lambda k: abs(_length(caption[:k]) - _length(caption[k:])),
    )
    return " ".join(words[:best]) + r"\N" + " ".join(words[best:])


def _speakers(
    captions: Sequence[Sequence[_Token]],
    style: _Style,
    colours: dict[str, str],
    label_size: int,
    length: float,
) -> list[str]:
    """Show each caption under its speaker's name, in the speaker's colour."""
    events: list[str] = []
    for i, caption in enumerate(captions):
        speaker = caption[0].speaker
        label = (
            ""
            if speaker is None
            else rf"{{\fs{label_size}\c{colours[speaker]}}}{plain(speaker.upper())}"
            r"{\r}\N"
        )
        text = label + _two_lines(caption, style.line_chars)
        events.append(_event(caption[0].start, _until(captions, i, length), text))
    return events


def _pop(captions: Sequence[Sequence[_Token]], length: float) -> list[str]:
    """Show each word, or a short word with the next, scaling in as it starts."""
    return [
        _event(
            caption[0].start,
            _until(captions, i, length),
            POP_IN
            + " ".join(plain(token.text.upper().strip(",")) for token in caption),
        )
        for i, caption in enumerate(captions)
    ]


def _speaker_colours(transcript: Transcript) -> dict[str, str]:
    """Give each speaker a colour, in the order they first speak in the episode."""
    colours: dict[str, str] = {}
    for sentence in transcript.sentences:
        if sentence.speaker is not None and sentence.speaker not in colours:
            colours[sentence.speaker] = _SPEAKER_COLOURS[
                len(colours) % len(_SPEAKER_COLOURS)
            ]
    return colours


def caption_script(
    captions: ClipCaptions,
    transcript: Transcript,
    start: float,
    end: float,
    width: int,
    height: int,
) -> str:
    """Write the captions of a clip as an ASS script, timed from the clip's start.

    Args:
        captions: The style; not ``none``.
        transcript: The episode's transcript. ``highlight`` and ``pop`` need
            its words' times.
        start: Where the clip starts in the episode, in seconds.
        end: Where the clip ends in the episode, in seconds.
        width: The clip's frame width, in pixels.
        height: The clip's frame height, in pixels.

    Returns:
        The script, whose sizes are in the frame's pixels.
    """
    style = _STYLES[captions]
    size = math.ceil(style.capital * width / style.font.capital)
    tokens = _together(_tokens(transcript.sentences, start, end))
    if style.named:
        tokens = _smoothed(tokens, style.least_seconds)
    groups = _captions(style, tokens)
    match captions:
        case ClipCaptions.HIGHLIGHT:
            events = _highlight(groups, end - start)
        case ClipCaptions.SPEAKERS:
            label_size = math.ceil(LEAST_CAPITAL * width / style.font.capital)
            events = _speakers(
                groups,
                style,
                _speaker_colours(transcript),
                min(label_size, size),
                end - start,
            )
        case ClipCaptions.POP:
            events = _pop(groups, end - start)
        case ClipCaptions.NONE:
            raise ValueError("A clip without captions has no caption script.")
    side = round(SIDE_MARGIN * width)
    return "\n".join(
        [
            "[Script Info]",
            "ScriptType: v4.00+",
            f"PlayResX: {width}",
            f"PlayResY: {height}",
            "WrapStyle: 0",
            "ScaledBorderAndShadow: yes",
            "",
            "[V4+ Styles]",
            "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, "
            "OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, "
            "ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, "
            "MarginL, MarginR, MarginV, Encoding",
            f"Style: Caption,{style.font.family},{size},&H00FFFFFF,&H00FFFFFF,"
            f"&H00000000,&H80000000,0,0,0,0,100,100,"
            f"{style.spacing * size:.1f},0,1,{style.outline * size:.1f},"
            f"{style.shadow * size:.1f},2,{side},{side},"
            f"{round(style.bottom * height)},1",
            "",
            "[Events]",
            "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, "
            "Effect, Text",
            *events,
            "",
        ]
    )
