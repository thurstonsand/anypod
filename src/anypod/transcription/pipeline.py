"""The decisions of anypod's transcription, apart from the models that run it.

The settings here follow the pipeline measured in the speech-recognition
bake-off: Parakeet decodes the audio in 60-second chunks that overlap by 10
seconds; the diarizer hears it in one-hour windows and splits each person
into many voices, which are then joined by voice print, more strictly between
voices that each speak often; a blank of 2.5 seconds or more where the
diarizer hears speech is decoded a second time; and every voice that says at
least 5 % of the words gets a voice print. Everything that needs a model is in
``engine``; what is here takes plain data and is tested on its own.
"""

from bisect import bisect_left, bisect_right
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from itertools import pairwise
import re

import numpy as np
from numpy.typing import NDArray

from ..transcripts.raw import RawTurn, RawWord, speaker_labels

SAMPLE_RATE = 16_000

CHUNK_SECONDS = 60.0
OVERLAP_SECONDS = 10.0
TOKEN_SECONDS = 0.08
"""How long the transcriber's last token of a word is taken to last: one encoder frame."""
_BARE = re.compile(r"[^\w']")

WINDOW_SECONDS = 3600.0
"""How much audio the diarizer hears at once; its memory grows with the square of it."""
CLUSTER_THRESHOLD = 0.3
"""The diarizer's own clustering threshold inside a window."""
MERGE_SIMILARITY = 0.55
"""How alike two main voices must be, on average, to be one voice.

On 28 measured episodes, two different people were at most 0.53 alike, and
above 0.4 on five episodes, four of them recorded in one room, whose sound
their prints share; one person's voices were 0.54 to 0.86 alike. Joining two
people cannot be undone downstream, while one person left as two voices can
still be given one name, so the bar sits high.
"""
ATTACH_SIMILARITY = 0.4
"""How alike a minor group must be to another, on average, to join it."""
MAIN_SHARE = 0.05
"""The share of the speech a group needs to be a main voice: two main voices
join only at ``MERGE_SIMILARITY``."""

GAP_SECONDS = 2.5
"""A blank between words at least this long gets a second look."""
GAP_SPEECH_SECONDS = 1.0
"""How much of a blank the diarizer must hear as speech for it to be decoded again."""
GAP_PAD_SECONDS = 10.0
"""How much audio on each side of a blank its second decode hears."""

VOICE_SHARE = 0.05
"""The share of an episode's words a voice needs to get a voice print."""
PRINT_MIN_SECONDS = 1.5
PRINT_SEGMENTS = 40
PRINT_SPAN_SECONDS = 10.0


def chunk_starts(duration: float) -> list[float]:
    """Return where each chunk the transcriber decodes starts.

    Args:
        duration: How long the audio is, in seconds.

    Returns:
        The start of each chunk, in seconds; consecutive chunks overlap by
        ``OVERLAP_SECONDS``.
    """
    step = CHUNK_SECONDS - OVERLAP_SECONDS
    return [
        float(start)
        for start in np.arange(0, max(duration - OVERLAP_SECONDS, 1e-3), step)
    ]


def words_from_tokens(
    tokens: Sequence[str], timestamps: Sequence[float], offset: float
) -> list[RawWord]:
    """Join the transcriber's tokens into words.

    A token that starts with a space starts a word. A word starts at its
    first token and ends one frame after its last.

    Args:
        tokens: The tokens, in order.
        timestamps: When each token starts, from the start of the decoded audio.
        offset: Where the decoded audio starts in the episode, in seconds.

    Returns:
        The words, timed from the start of the episode.
    """
    words: list[tuple[float, float, str]] = []
    for token, time in zip(tokens, timestamps, strict=True):
        if token.startswith(" ") or not words:
            words.append((offset + time, offset + time, token.strip()))
        else:
            start, _, text = words[-1]
            words[-1] = (start, offset + time, text + token)
        start, _, text = words[-1]
        words[-1] = (start, offset + time + TOKEN_SECONDS, text)
    return [
        RawWord(start=start, end=end, text=text) for start, end, text in words if text
    ]


def chunk_words(
    words: Iterable[RawWord], index: int, count: int, start: float
) -> list[RawWord]:
    """Keep the words of one chunk that no other chunk keeps.

    Each word belongs to the chunk whose middle it is nearest: the overlap
    between two chunks is split at its midpoint.

    Args:
        words: The chunk's words, timed from the start of the episode.
        index: The chunk's position.
        count: How many chunks there are.
        start: Where the chunk starts, in seconds.

    Returns:
        The words this chunk keeps.
    """
    low = start + OVERLAP_SECONDS / 2 if index > 0 else 0.0
    high = (
        start + CHUNK_SECONDS - OVERLAP_SECONDS / 2
        if index < count - 1
        else float("inf")
    )
    return [word for word in words if low <= word.start < high]


def _speech_in(turns: Sequence[RawTurn], start: float, end: float) -> float:
    """Measure how much of ``start`` to ``end`` some stretch of speech covers."""
    covered = 0.0
    reached = start
    for turn in sorted(turns, key=lambda t: t.start):
        low, high = max(turn.start, reached), min(turn.end, end)
        if high > low:
            covered += high - low
            reached = high
    return covered


def speech_gaps(
    words: Sequence[RawWord], turns: Sequence[RawTurn]
) -> list[tuple[float, float]]:
    """Find the blanks between words where the diarizer heard speech.

    Args:
        words: The words, in order of start.
        turns: The diarizer's stretches of speech.

    Returns:
        Each blank's start and end: at least ``GAP_SECONDS`` between two
        words, of which the diarizer heard at least ``GAP_SPEECH_SECONDS``
        as speech.
    """
    gaps: list[tuple[float, float]] = []
    for before, after in pairwise(words):
        start, end = before.end, after.start
        if end - start < GAP_SECONDS:
            continue
        near = [turn for turn in turns if turn.start < end and turn.end > start]
        if _speech_in(near, start, end) >= GAP_SPEECH_SECONDS:
            gaps.append((start, end))
    return gaps


def _same_word(a: str, b: str) -> bool:
    """Whether two words are one, ignoring case and punctuation."""
    return _BARE.sub("", a.lower()) == _BARE.sub("", b.lower())


def fill_gaps(
    words: Sequence[RawWord], found: Iterable[tuple[tuple[float, float], list[RawWord]]]
) -> list[RawWord]:
    """Add the words a second decode found inside each blank.

    A found word that starts within one frame of a word already there and is
    the same word is that word timed a frame differently, and is dropped.

    Args:
        words: The words, in order of start.
        found: Each blank and the words its second decode found around it.

    Returns:
        Every word, in order of start, with those that start inside a blank
        added.
    """
    starts = [word.start for word in words]

    def known(word: RawWord) -> bool:
        low = bisect_left(starts, word.start - TOKEN_SECONDS)
        high = bisect_right(starts, word.start + TOKEN_SECONDS)
        return any(_same_word(word.text, other.text) for other in words[low:high])

    added = [
        word
        for (start, end), decoded in found
        for word in decoded
        if start <= word.start < end and not known(word)
    ]
    return sorted([*words, *added], key=lambda word: word.start)


def merge_voices(
    prints: dict[str, NDArray[np.float64]], seconds: dict[str, float]
) -> dict[str, str]:
    """Join the diarizer's voices that are the same voice.

    Average-link clustering on cosine similarity: the two groups whose
    voices are most alike on average join, while they are alike by at least
    ``MERGE_SIMILARITY``, or by at least ``ATTACH_SIMILARITY`` when one of
    them is not yet a main voice. Every window's voices are joined together,
    those of one window too, since the diarizer splits one person into many
    within a window.

    Args:
        prints: Each voice's voice print, by its label.
        seconds: How long each voice speaks, by its label.

    Returns:
        For each label, the label of the group it joined: the first label of
        that group in the order given.
    """
    labels = list(prints)
    if not labels:
        return {}
    vectors = np.asarray([prints[label] for label in labels], dtype=np.float64)
    vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
    similarity = vectors @ vectors.T
    np.fill_diagonal(similarity, -np.inf)
    sizes = np.ones(len(labels))
    speech = np.asarray([seconds[label] for label in labels], dtype=np.float64)
    main = MAIN_SHARE * speech.sum()
    groups: list[list[int]] = [[i] for i in range(len(labels))]
    alive = np.ones(len(labels), dtype=bool)
    while alive.sum() > 1:
        both = alive[:, None] & alive[None, :]
        minor = ~((speech[:, None] >= main) & (speech[None, :] >= main))
        allowed = both & (
            (similarity >= MERGE_SIMILARITY)
            | (minor & (similarity >= ATTACH_SIMILARITY))
        )
        candidates = np.where(allowed, similarity, -np.inf)
        i, j = divmod(int(np.argmax(candidates)), len(labels))
        if not allowed[i, j]:
            break
        i, j = min(i, j), max(i, j)
        merged = (sizes[i] * similarity[i] + sizes[j] * similarity[j]) / (
            sizes[i] + sizes[j]
        )
        similarity[i, :] = merged
        similarity[:, i] = merged
        similarity[i, i] = -np.inf
        sizes[i] += sizes[j]
        speech[i] += speech[j]
        groups[i].extend(groups[j])
        alive[j] = False
    return {
        labels[member]: labels[min(groups[root])]
        for root in np.flatnonzero(alive)
        for member in groups[root]
    }


def renumber(turns: Sequence[RawTurn]) -> list[RawTurn]:
    """Name each voice ``v1``, ``v2`` and so on, in the order it first speaks.

    Args:
        turns: The stretches of speech, in order of start.

    Returns:
        The same stretches under the new labels.
    """
    names: dict[str, str] = {}
    return [
        turn.model_copy(
            update={"label": names.setdefault(turn.label, f"v{len(names) + 1}")}
        )
        for turn in turns
    ]


def voices_to_print(
    words: Sequence[RawWord], turns: Sequence[RawTurn]
) -> dict[str, int]:
    """Find the voices that say enough of the episode to get a voice print.

    Args:
        words: The words, in order of start.
        turns: The stretches of speech, in order of start.

    Returns:
        How many words each such voice says, by its label.
    """
    counts = Counter(label for label in speaker_labels(words, turns) if label)
    return {
        label: count
        for label, count in counts.items()
        if count >= VOICE_SHARE * len(words)
    }


@dataclass(frozen=True, slots=True)
class Span:
    """A stretch of audio, in seconds."""

    start: float
    end: float


def print_spans(turns: Iterable[RawTurn]) -> list[Span]:
    """Choose the audio a voice print is made from.

    Args:
        turns: One voice's stretches of speech.

    Returns:
        The middle ``PRINT_SPAN_SECONDS`` of each of the voice's longest
        ``PRINT_SEGMENTS`` stretches of at least ``PRINT_MIN_SECONDS``.
    """
    long = [turn for turn in turns if turn.end - turn.start >= PRINT_MIN_SECONDS]
    longest = sorted(long, key=lambda turn: turn.start - turn.end)[:PRINT_SEGMENTS]
    spans: list[Span] = []
    for turn in longest:
        middle = (turn.start + turn.end) / 2
        half = PRINT_SPAN_SECONDS / 2
        spans.append(Span(max(turn.start, middle - half), min(turn.end, middle + half)))
    return spans


def mean_print(embeddings: Iterable[Sequence[float]]) -> NDArray[np.float64]:
    """Average embeddings of one voice into its voice print.

    Args:
        embeddings: The embeddings, of any length each.

    Returns:
        The mean of the embeddings scaled to unit length, itself of unit length.
    """
    unit = [np.asarray(e, dtype=np.float64) / np.linalg.norm(e) for e in embeddings]
    mean = np.mean(unit, axis=0)
    return mean / np.linalg.norm(mean)
