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
capital letter is at least 14 px tall. ``speakers``, which shows the most
words, gives that up where it would take more than the lower third of the
frame's height, as in a 16:9 frame, and draws its letters smaller to stay
within it. Every line is measured with its font's own widths to fit the
frame less its side margins, since libass would break a wider line itself and
give a caption more lines than its style allows. Over a picture whose colours
nothing controls, such as a podcast's artwork, the bottom of the frame is
shaded under the captions for the whole clip.

A caption appears when its first word starts and goes when the next one
starts, but never stays more than ``HOLD_SECONDS`` after its last word ends
or past the clip's end: a longer silence starts a new caption, so words
never hang over it. Words that start at the same time are shown as one. Where
speech is fast, a caption takes in the next words while it would be on
screen for less than its style's ``least_seconds`` and they still fit, so no
caption flashes by faster than it can be read. ``speakers``, whose two lines
hold more words than are read in its five seconds, ends a caption early
rather than leave it on screen longer, after the last word of a phrase where
one is in reach. It never puts two speakers in one caption, so it first
gives a turn too short to read to the speaker on both sides of it.

Transcript text is not trusted: it reaches libass only as plain text, with
line breaks flattened and the characters libass reads as markup escaped.
"""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from enum import Enum, auto
import math
from pathlib import Path
import string
import struct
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

PAUSE_SECONDS = 0.3
"""A silence between two words this long or longer is a pause.

Where a caption must end early, it prefers a pause. Most words follow the
last after under a tenth of a second; one in twenty after a pause.
"""

LEAST_CAPITAL = 0.042
"""The least height of a capital letter, as a share of the frame's width.

15 px in a frame 360 px wide, a pixel over the 14 px a phone needs, so a
browser's scaling cannot take it under. ``speakers`` goes under it where its
name and two lines would otherwise reach above the lower third of the frame's
height: in a 16:9 frame, its capitals are about 10 px at 360 px wide.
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
    """A font the captions use, with the measures libass sets it by.

    libass takes a font size as the font's Windows ascent and descent
    together, so every measure here is a share of the font size.

    Attributes:
        family: Its family name, as libass finds it in ``FONTS_DIR``.
        headroom: The space between a line's top and the top of its highest
            capital, a round one such as O, which rises a little over the
            others.
        capital: A capital letter's height.
        advances: How far each character it has moves the pen.
        missing: How far a character it lacks is taken to move the pen: an
            em, as wide as most glyphs a fallback font draws.
    """

    family: str
    headroom: float
    capital: float
    advances: dict[str, float]
    missing: float

    @classmethod
    def read(cls, family: str, file_name: str) -> _Font:
        """Read a TrueType font's measures from its tables.

        Args:
            family: Its family name.
            file_name: Its file in ``FONTS_DIR``, with TrueType outlines and
                a Windows Unicode (format 4) character map.

        Returns:
            The font.
        """
        data = (FONTS_DIR / file_name).read_bytes()
        (table_count,) = struct.unpack_from(">H", data, 4)
        tables = {
            data[at : at + 4].decode(): struct.unpack_from(">I", data, at + 8)[0]
            for at in range(12, 12 + 16 * table_count, 16)
        }
        (units_per_em,) = struct.unpack_from(">H", data, tables["head"] + 18)
        win_ascent, win_descent = struct.unpack_from(">HH", data, tables["OS/2"] + 74)
        (cap_height,) = struct.unpack_from(">h", data, tables["OS/2"] + 88)
        size = win_ascent + win_descent
        (metric_count,) = struct.unpack_from(">H", data, tables["hhea"] + 34)
        glyph_advances = [
            struct.unpack_from(">H", data, tables["hmtx"] + 4 * i)[0]
            for i in range(metric_count)
        ]

        cmap = tables["cmap"]
        (map_count,) = struct.unpack_from(">H", data, cmap + 2)
        [windows] = [
            cmap + offset
            for platform, encoding, offset in (
                struct.unpack_from(">HHI", data, cmap + 4 + 8 * i)
                for i in range(map_count)
            )
            if (platform, encoding) == (3, 1)
        ]
        (doubled,) = struct.unpack_from(">H", data, windows + 6)
        ends_at = windows + 14
        starts_at = ends_at + doubled + 2
        deltas_at = starts_at + doubled
        offsets_at = deltas_at + doubled
        glyphs: dict[str, int] = {}
        for segment in range(0, doubled, 2):
            (last,) = struct.unpack_from(">H", data, ends_at + segment)
            (first,) = struct.unpack_from(">H", data, starts_at + segment)
            (delta,) = struct.unpack_from(">H", data, deltas_at + segment)
            (offset,) = struct.unpack_from(">H", data, offsets_at + segment)
            for code in range(first, min(last, 0xFFFE) + 1):
                glyph = code
                if offset:
                    at = offsets_at + segment + offset + 2 * (code - first)
                    (glyph,) = struct.unpack_from(">H", data, at)
                glyph = (glyph + delta) & 0xFFFF if glyph else 0
                if glyph:
                    glyphs[chr(code)] = glyph

        (long_offsets,) = struct.unpack_from(">h", data, tables["head"] + 50)
        offset_format, offset_scale = (">I", 1) if long_offsets else (">H", 2)

        def top(glyph: int) -> int:
            """Read how high a glyph's outline reaches, from its header in ``glyf``."""
            at = tables["loca"] + struct.calcsize(offset_format) * glyph
            (offset,) = struct.unpack_from(offset_format, data, at)
            (y_max,) = struct.unpack_from(
                ">h", data, tables["glyf"] + offset_scale * offset + 8
            )
            return y_max

        highest = max(top(glyphs[char]) for char in string.ascii_uppercase)
        return cls(
            family,
            (win_ascent - highest) / size,
            cap_height / size,
            {
                char: glyph_advances[min(glyph, metric_count - 1)] / size
                for char, glyph in glyphs.items()
            },
            units_per_em / size,
        )

    def width(self, text: str) -> float:
        """Measure how far a line of text moves the pen, as a share of the font size."""
        return sum(self.advances.get(char, self.missing) for char in text)


_MONTSERRAT = _Font.read("Montserrat ExtraBold", "Montserrat-ExtraBold.ttf")
_INTER = _Font.read("Inter 24pt SemiBold", "Inter-SemiBold.ttf")
_ANTON = _Font.read("Anton", "Anton-Regular.ttf")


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
        ceiling: The highest a caption may reach, as a share of the frame's
            height from its bottom, measured to its highest capitals'
            outline; its letters are drawn smaller to stay under it. None
            sizes them by the frame's width alone.
        capitals: Whether its words are shown in capitals.
        grouping: How words are put together on screen.
        line_chars: The most characters on one line of a caption, or None
            for as many as fit the frame's width.
        lines: The most lines of words in one caption.
        least_seconds: The shortest time a caption should be on screen; a
            shorter one takes in the next word while it fits.
        most_seconds: The longest a caption may be on screen, or
            ``math.inf`` for no limit. One that would stay longer ends at
            an earlier word, and the next caption starts there; a lone word
            the transcript times longer leaves when the time is up.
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
    ceiling: float | None
    capitals: bool
    grouping: _Grouping
    line_chars: int | None
    lines: int
    least_seconds: float
    most_seconds: float
    named: bool

    def size(self, width: int, height: int) -> int:
        """Its font size in a frame, in the frame's pixels.

        As large as ``capital`` asks, unless the caption would then reach
        above ``ceiling``: libass stacks its rows a font size apart over
        ``bottom``, and the highest row's capitals, with their outline, stop
        short of that row's top by the font's headroom.
        """
        size = math.ceil(self.capital * width / self.font.capital)
        if self.ceiling is None:
            return size
        rows = self.lines + self.named
        tall = rows - self.font.headroom + self.outline
        return min(size, math.floor((self.ceiling - self.bottom) * height / tall))


_STYLES = {
    ClipCaptions.HIGHLIGHT: _Style(
        font=_MONTSERRAT,
        capital=LEAST_CAPITAL,
        outline=4 / 54,
        shadow=2 / 54,
        spacing=0,
        bottom=96 / 720,
        ceiling=None,
        capitals=True,
        grouping=_Grouping.FILL,
        line_chars=20,
        lines=1,
        least_seconds=0.8,
        most_seconds=math.inf,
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
        ceiling=1 / 3,
        capitals=False,
        grouping=_Grouping.FILL,
        line_chars=None,
        lines=2,
        least_seconds=1.0,
        most_seconds=5.0,
        named=True,
    ),
    ClipCaptions.POP: _Style(
        font=_ANTON,
        capital=0.06,
        outline=5 / 104,
        shadow=3 / 104,
        spacing=1 / 104,
        bottom=120 / 720,
        ceiling=None,
        capitals=True,
        grouping=_Grouping.SINGLE,
        line_chars=14,
        lines=1,
        least_seconds=0.35,
        most_seconds=math.inf,
        named=False,
    ),
}

SIDE_MARGIN = 60 / 1280
"""The space left and right of a caption, as a share of the frame's width."""

SHADE_ALPHA = "&H33&"
"""How see-through the shade under captions on artwork is, as ASS writes it: a fifth."""

SHADE_REACH = 1.0
"""How far the shade reaches above a caption's highest line, as a share of the font size.

Its top half fades into the picture, so the caption is on the shade at full strength."""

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


@dataclass(frozen=True, slots=True)
class _Layout:
    """How a style's words are laid out in lines across one frame.

    libass breaks a line wider than the frame less its side margins on its
    own, which would give a caption a line more than its style allows, so
    every line is measured to fit before it is written.

    Attributes:
        style: The style.
        size: Its font size, in the frame's pixels.
        room: The widest a line may be, in the frame's pixels.
    """

    style: _Style
    size: int
    room: float

    def _width(self, tokens: Sequence[_Token]) -> float:
        """Measure the words written on one line, in the frame's pixels."""
        text = " ".join(token.text for token in tokens)
        if self.style.capitals:
            text = text.upper()
        return (
            self.style.font.width(text) + self.style.spacing * len(text)
        ) * self.size

    def _fits(self, tokens: Sequence[_Token]) -> bool:
        """Whether words fit on one line."""
        chars = sum(len(token.text) for token in tokens) + len(tokens) - 1
        limit = self.style.line_chars
        return (limit is None or chars <= limit) and self._width(tokens) <= self.room

    def lines(self, caption: Sequence[_Token]) -> list[Sequence[_Token]] | None:
        """Break a caption into lines: one when it fits, else the two that come out most even.

        Returns:
            The lines, or None when the caption needs more than its style allows.
        """
        if self._fits(caption):
            return [caption]
        if self.style.lines < 2:
            return None
        splits = [
            (caption[:k], caption[k:])
            for k in range(1, len(caption))
            if self._fits(caption[:k]) and self._fits(caption[k:])
        ]
        if not splits:
            return None
        return list(
            min(
                splits,
                key=lambda split: abs(self._width(split[0]) - self._width(split[1])),
            )
        )


def _short(token: _Token) -> bool:
    """Whether a word is short enough to ride with the next in ``pop``."""
    return len(token.text.strip(".,?!")) < 4 and token.text[-1] not in ".,?!"


def _joins(layout: _Layout, caption: list[_Token], token: _Token) -> bool:
    """Whether a word joins the caption before it rather than starting one."""
    style = layout.style
    last = caption[-1]
    if (
        (style.named and token.speaker != last.speaker)
        or token.start - last.end > HOLD_SECONDS
        or layout.lines([*caption, token]) is None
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


def _phrase_ends(caption: Sequence[_Token], k: int) -> bool:
    """Whether a phrase ends after the caption's first ``k`` words: at a sentence's end, a comma or a pause."""
    last = caption[k - 1]
    return (
        last.closes
        or last.text[-1] in ",;:"
        or caption[k].start - last.end >= PAUSE_SECONDS
    )


def _early_end(style: _Style, caption: Sequence[_Token]) -> int | None:
    """Where a caption ends when its words take longer than its style's ``most_seconds``.

    It ends after the most words said within ``most_seconds`` of its start
    that keep it on screen for ``least_seconds``, ending a phrase if one does.

    Returns:
        How many of its words it keeps, or None when it need not end early
        or no word lets it.
    """
    start = caption[0].start
    if caption[-1].end - start <= style.most_seconds:
        return None
    ends = [
        k
        for k in range(1, len(caption))
        if caption[k - 1].end - start <= style.most_seconds
        and min(caption[k - 1].end + HOLD_SECONDS, caption[k].start) - start
        >= style.least_seconds
    ]
    if not ends:
        return None
    return max(ends, key=lambda k: (_phrase_ends(caption, k), k))


def _captions(layout: _Layout, tokens: Sequence[_Token]) -> list[list[_Token]]:
    """Put the words together as the style shows them, in order."""
    captions: list[list[_Token]] = []
    for token in tokens:
        if captions and _joins(layout, captions[-1], token):
            captions[-1].append(token)
        else:
            captions.append([token])
        while (k := _early_end(layout.style, captions[-1])) is not None:
            captions[-1], rest = captions[-1][:k], captions[-1][k:]
            captions.append(rest)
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


def _speakers(
    captions: Sequence[Sequence[_Token]],
    layout: _Layout,
    colours: dict[str, str],
    length: float,
) -> list[str]:
    """Show each caption under its speaker's name, in the speaker's colour.

    The name is drawn at the words' size, or smaller when it is too wide for
    one line: libass would break it, and the caption under it would rise by
    a line.
    """
    events: list[str] = []
    for i, caption in enumerate(captions):
        speaker = caption[0].speaker
        if speaker is None:
            label = ""
        else:
            name = speaker.upper()
            fitted = min(
                layout.size, math.floor(layout.room / layout.style.font.width(name))
            )
            label = rf"{{\fs{fitted}\c{colours[speaker]}}}{plain(name)}{{\r}}\N"
        lines = layout.lines(caption) or [caption]
        text = label + r"\N".join(
            " ".join(plain(token.text) for token in line) for line in lines
        )
        leave = min(
            _until(captions, i, length), caption[0].start + layout.style.most_seconds
        )
        events.append(_event(caption[0].start, leave, text))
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


def _shade(style: _Style, size: int, width: int, height: int, length: float) -> str:
    """Darken the bottom of the frame, under the highest caption the style can show, for the whole clip.

    Its top edge is blurred, so the picture fades into it.
    """
    rows = style.lines + style.named
    top = height - round(style.bottom * height + (rows + SHADE_REACH) * size)
    soft = round(SHADE_REACH * size / 2)
    below = height - top + soft
    return _event(
        0,
        length,
        rf"{{\an7\pos(0,{top})\bord0\shad0\blur{soft}\c&H000000&"
        rf"\alpha{SHADE_ALPHA}\p1}}m {-soft} 0 l {width + soft} 0 "
        rf"{width + soft} {below} {-soft} {below}",
    )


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
    shaded: bool,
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
        shaded: Whether to darken the bottom of the frame under the captions
            for the whole clip, for a picture they cannot be relied on to
            stand out from, such as a podcast's artwork.

    Returns:
        The script, whose sizes are in the frame's pixels.
    """
    style = _STYLES[captions]
    size = style.size(width, height)
    tokens = _together(_tokens(transcript.sentences, start, end))
    if style.named:
        tokens = _smoothed(tokens, style.least_seconds)
    side = round(SIDE_MARGIN * width)
    layout = _Layout(style, size, width - 2 * side)
    groups = _captions(layout, tokens)
    match captions:
        case ClipCaptions.HIGHLIGHT:
            events = _highlight(groups, end - start)
        case ClipCaptions.SPEAKERS:
            events = _speakers(
                groups, layout, _speaker_colours(transcript), end - start
            )
        case ClipCaptions.POP:
            events = _pop(groups, end - start)
        case ClipCaptions.NONE:
            raise ValueError("A clip without captions has no caption script.")
    if shaded:
        events.insert(0, _shade(style, size, width, height, end - start))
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
