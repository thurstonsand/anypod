"""The corrections laid over a raw transcript: spellings and speaker names.

A raw transcript is never rewritten. What readers see is the raw transcript
with three layers applied, in this order: the podcast's remembered spellings,
then the episode's own fixes, batch by batch, then the names of its voices.
Removing a layer's row puts every episode it touched back as heard.

A spelling replaces whole words, ignoring case, everywhere they appear. The
spellings of one pass are all matched against the text as it stood before
the pass; where two of them match overlapping words, the one that starts
first wins, then the longer, then the one listed first.
"""

from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
import re

from ..db.types import Layers, Spelling


@dataclass(frozen=True, slots=True)
class SpokenWord:
    """One word as readers see it, with the diarizer label of who says it.

    Attributes:
        start: When it starts, in seconds.
        end: When it ends, in seconds.
        text: The word, with its punctuation.
        label: The diarizer's label for its voice, or None for nobody.
    """

    start: float
    end: float
    text: str
    label: str | None


@dataclass(frozen=True, slots=True)
class Replacement:
    """One place a spelling changed.

    Attributes:
        spelling: The index of the spelling in the pass.
        first: The index of the first word written in its place, in the words
            after the pass.
        count: How many words were written there; a match that shares a word
            with another is written together with it, and both count all of
            them.
    """

    spelling: int
    first: int
    count: int


def _pattern(wrong: str) -> re.Pattern[str]:
    """Match ``wrong`` as whole words, ignoring case and the spaces between them."""
    words = wrong.split()
    if not words:
        raise ValueError("A spelling's wrong side has no words.")
    return re.compile(
        r"(?<!\w)" + r"\s+".join(map(re.escape, words)) + r"(?!\w)", re.IGNORECASE
    )


def _times(old: Sequence[SpokenWord], new: Sequence[str]) -> list[tuple[float, float]]:
    """Time the words that replace ``old``.

    As many words as were replaced keep the old words' times one for one.
    Otherwise the replaced words' whole span, from the first one's start to
    the last one's end, is shared out in proportion to each new word's length,
    so ``Peace go`` read as ``Pisco`` lasts from ``Peace`` to ``go``.
    """
    if len(old) == len(new):
        return [(w.start, w.end) for w in old]
    start, end = old[0].start, old[-1].end
    lengths = [len(text) for text in new]
    total = sum(lengths)
    times: list[tuple[float, float]] = []
    done = 0
    for length in lengths:
        times.append(
            (
                start + (end - start) * done / total,
                start + (end - start) * (done + length) / total,
            )
        )
        done += length
    return times


def apply_spellings(
    words: Sequence[SpokenWord], spellings: Sequence[Spelling]
) -> tuple[list[SpokenWord], list[Replacement]]:
    """Apply one pass of spellings to a transcript's words.

    Every spelling is matched against ``words`` as they are, so one spelling
    never matches what another in the same pass wrote. Matches that share a
    word, such as two in ``foo-bar``, rewrite their words together, and the
    words written take the label of the first word they replace.

    Args:
        words: The words, in order.
        spellings: The spellings of the pass.

    Returns:
        The words after the pass, and every place a spelling changed, in
        order.

    Raises:
        ValueError: If a spelling's wrong side has no words.
    """
    if not spellings or not words:
        return list(words), []
    offsets: list[int] = []
    at = 0
    for word in words:
        offsets.append(at)
        at += len(word.text) + 1
    text = " ".join(word.text for word in words)
    found = [
        (m.start(), m.end(), i)
        for i, spelling in enumerate(spellings)
        for m in _pattern(spelling.wrong).finditer(text)
    ]
    found.sort(key=lambda f: (f[0], f[0] - f[1], f[2]))
    chosen: list[tuple[int, int, int]] = []
    for start, end, i in found:
        if not chosen or start >= chosen[-1][1]:
            chosen.append((start, end, i))

    def word_at(char: int) -> int:
        return bisect_right(offsets, char) - 1

    # Matches that share a word are rewritten together, as one stretch of words.
    groups: list[list[tuple[int, int, int]]] = []
    for match in chosen:
        if groups and word_at(match[0]) <= word_at(groups[-1][-1][1] - 1):
            groups[-1].append(match)
        else:
            groups.append([match])

    out: list[SpokenWord] = []
    replacements: list[Replacement] = []
    w = 0
    for group in groups:
        first, last = word_at(group[0][0]), word_at(group[-1][1] - 1)
        out.extend(words[w:first])
        old = words[first : last + 1]
        pieces: list[str] = []
        cursor = offsets[first]
        for start, end, i in group:
            pieces.append(text[cursor:start])
            pieces.append(spellings[i].right)
            cursor = end
        pieces.append(text[cursor : offsets[last] + len(words[last].text)])
        new = "".join(pieces).split()
        replacements.extend(
            Replacement(spelling=i, first=len(out), count=len(new)) for _, _, i in group
        )
        out.extend(
            SpokenWord(start=s, end=e, text=t, label=old[0].label)
            for t, (s, e) in zip(new, _times(old, new), strict=True)
        )
        w = last + 1
    out.extend(words[w:])
    return out, replacements


def correct(words: Sequence[SpokenWord], layers: Layers) -> list[SpokenWord]:
    """Apply a transcript's spelling layers: remembered spellings, then each batch of fixes.

    Args:
        words: The words as transcribed.
        layers: The layers of the episode.

    Returns:
        The words as readers see them.
    """
    out, _ = apply_spellings(words, layers.remembered)
    for batch in layers.fixes:
        out, _ = apply_spellings(out, batch)
    return out
