"""Turn a source's WebVTT captions into sentences.

Captions come in cues of a few seconds that rarely end where a sentence
does, so the cues are cut at sentence ends and joined into sentences. A cut
inside a cue gets its time by the share of the cue's characters before it;
YouTube's rolling captions carry a time for every word, which is used
instead, and repeat each line in the next cue, which is dropped. A speaker
change the captioner marked (``>>``, or a line that opens with ``-``) starts
a sentence, and a sentence that runs on without punctuation is cut once it
has lasted 15 seconds. Caption times are good to about a second, so the
sentences' times are whole seconds.
"""

from collections.abc import Iterator
from dataclasses import dataclass
import html
from itertools import pairwise
import re

from .transcript import Sentence, quantize

_CUE_TIMESTAMP = re.compile(r"(?:(\d+):)?(\d{2}):(\d{2})[.,](\d{3})")
_WORD_TIMESTAMP = re.compile(r"<((?:\d+:)?\d{2}:\d{2}[.,]\d{3})>")
_TAG = re.compile(r"<[^>]*>")
_SENTENCE_END = re.compile("[.?!\u2026][\"')\\]\u201d\u2019]*$")
_ABBREVIATIONS = frozenset({"mr.", "mrs.", "ms.", "dr.", "st.", "vs.", "jr.", "sr."})
_TURN_MARKS = frozenset({"-", "\u2013", "\u2014"})
MAX_SENTENCE_SECONDS = 15.0


@dataclass(slots=True)
class _Piece:
    """A run of words inside one cue that no sentence boundary splits.

    Attributes:
        start: When its first word starts, in seconds.
        end: When its last word ends, in seconds.
        text: Its words, joined by single spaces.
        turn: Whether a new speaker starts with it.
        closes: Whether a sentence ends with it.
    """

    start: float
    end: float
    text: str
    turn: bool
    closes: bool


def _seconds(timestamp: re.Match[str]) -> float:
    """Read a WebVTT timestamp match as seconds."""
    hours, minutes, seconds, millis = timestamp.groups()
    return (
        int(hours or 0) * 3600 + int(minutes) * 60 + int(seconds) + int(millis) / 1000
    )


def _clean(raw: str) -> str:
    """Strip a caption line's markup and entities, and collapse its spaces."""
    return " ".join(html.unescape(_TAG.sub("", raw)).split())


def _cues(text: str) -> Iterator[tuple[float, float, list[str]]]:
    """Yield each cue's start, end and payload lines, markup still in."""
    # Only an empty line ends a cue; YouTube's rolling captions open a cue
    # with a line holding a single space.
    for block in re.split(r"\n\n+", text.replace("\r\n", "\n")):
        lines = block.strip("\n").split("\n")
        for i, line in enumerate(lines):
            if "-->" not in line:
                continue
            left, right = line.split("-->", 1)
            start, end = _CUE_TIMESTAMP.search(left), _CUE_TIMESTAMP.search(right)
            if start and end:
                yield _seconds(start), _seconds(end), lines[i + 1 :]
            break


def _closes_sentence(word: str) -> bool:
    """Whether a sentence ends with this word."""
    return bool(_SENTENCE_END.search(word)) and word.lower() not in _ABBREVIATIONS


def _split(words: list[tuple[str, bool]], start: float, end: float) -> list[_Piece]:
    """Cut words spoken from ``start`` to ``end`` into pieces at sentence boundaries.

    Args:
        words: Each word, and whether a new speaker starts with it.
        start: When the first word starts.
        end: When the last word ends.

    Returns:
        The pieces, each timed by the share of the characters before it.
    """
    total = sum(len(word) + 1 for word, _ in words)
    pieces: list[_Piece] = []
    current: list[str] = []
    turn = False
    offset = piece_offset = 0

    def time_at(chars: int) -> float:
        return start + (end - start) * chars / total

    def close(closes: bool) -> None:
        pieces.append(
            _Piece(
                time_at(piece_offset),
                time_at(offset),
                " ".join(current),
                turn,
                closes,
            )
        )

    for word, starts_turn in words:
        if starts_turn and current:
            close(False)
            current, piece_offset = [], offset
        if not current:
            turn = starts_turn
        current.append(word)
        offset += len(word) + 1
        if _closes_sentence(word):
            close(True)
            current, piece_offset = [], offset
    if current:
        close(False)
    return pieces


@dataclass(slots=True)
class _Word:
    """One word of a cue.

    Attributes:
        text: The word.
        turn: Whether a new speaker starts with it.
        time: When it starts, when the captions give it its own time.
    """

    text: str
    turn: bool
    time: float | None


def _cue_words(raw_lines: list[str]) -> list[_Word]:
    """Read a cue's lines into words, keeping the times rolling captions give them."""
    words: list[_Word] = []
    for raw in raw_lines:
        parts = _WORD_TIMESTAMP.split(raw)
        first_on_line = True
        for i, part in enumerate(parts[0::2]):
            stamp = _CUE_TIMESTAMP.fullmatch(parts[2 * i - 1]) if i else None
            time = _seconds(stamp) if stamp else None
            for j, text in enumerate(_clean(part).split()):
                turn = text == ">>" or (first_on_line and text in _TURN_MARKS)
                words.append(_Word(text, turn, time if j == 0 else None))
                first_on_line = False
    return words


def _new_words(words: list[_Word], previous: list[str]) -> list[_Word]:
    """Drop what a rolling cue repeats from the cue before it.

    A rolling cue opens with the text of the cue before it and adds the new
    words; between two such cues sits a short cue holding only the last of
    them. Cues are stored with their lines joined, so the repeat is found by
    words, not by lines.
    """
    texts = [word.text for word in words]
    if previous and texts[: len(previous)] == previous:
        return words[len(previous) :]
    if texts and previous[-len(texts) :] == texts:
        return []
    return words


def _cue_pieces(words: list[_Word], start: float, end: float) -> list[_Piece]:
    """Cut a cue's words into pieces, timing each run by its first word's time."""
    pieces: list[_Piece] = []
    run_start, run = start, list[_Word]()

    def flush(run_end: float) -> None:
        if run:
            spoken = [(word.text, word.turn) for word in run]
            pieces.extend(_split(spoken, run_start, max(run_start, run_end)))

    for word in words:
        if word.time is not None:
            flush(word.time)
            run_start, run = word.time, []
        run.append(word)
    flush(end)
    return pieces


def _pieces(text: str) -> list[_Piece]:
    """Read every cue into pieces, in order, dropping rolling captions' repeats."""
    rolling = _WORD_TIMESTAMP.search(text) is not None
    pieces: list[_Piece] = []
    previous: list[str] = []
    for start, end, raw_lines in _cues(text):
        words = _cue_words(raw_lines)
        shown = [word.text for word in words]
        if rolling:
            words = _new_words(words, previous)
        previous = shown
        pieces.extend(_cue_pieces(words, start, max(start, end)))
    return pieces


def _sentence(pieces: list[_Piece]) -> Sentence:
    """Join the pieces of one sentence."""
    return Sentence(
        start=quantize(pieces[0].start, tenths=False),
        end=quantize(pieces[-1].end, tenths=False),
        speaker=None,
        text=" ".join(piece.text for piece in pieces),
    )


def parse_captions(text: str) -> tuple[Sentence, ...]:
    """Read WebVTT captions as sentences in whole seconds.

    Args:
        text: The captions file's text.

    Returns:
        The sentences in order; each ends no later than the next one starts.
    """
    pieces = _pieces(text)
    # Cues can overlap; each piece starts no earlier than the one before it
    # and ends no later than the next one starts.
    for before, after in pairwise(pieces):
        after.start = max(after.start, before.start)
        before.end = max(before.start, min(before.end, after.start))
    if pieces:
        pieces[-1].end = max(pieces[-1].end, pieces[-1].start)

    sentences: list[Sentence] = []
    current: list[_Piece] = []
    for piece in pieces:
        if current and (
            piece.turn or piece.start - current[0].start >= MAX_SENTENCE_SECONDS
        ):
            sentences.append(_sentence(current))
            current = []
        current.append(piece)
        if piece.closes:
            sentences.append(_sentence(current))
            current = []
    if current:
        sentences.append(_sentence(current))
    return tuple(sentences)
