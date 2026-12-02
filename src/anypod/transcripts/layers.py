"""The corrections laid over a raw transcript: spellings and speaker names.

A raw transcript is never rewritten. What readers see is the raw transcript
with three layers applied, in this order: the podcast's remembered spellings,
then the episode's own fixes, batch by batch, then the names of its voices.
Removing a layer's row puts every episode it touched back as heard.

A spelling replaces whole words, ignoring case, everywhere they appear. The
spellings of one pass are all matched against the text as it stood before
the pass, in one scan from its start: at each place the longest spelling
that matches there wins, and the scan goes on after the words it matched.
Spellings whose wrong sides differ only in case are one, the one listed
first.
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


@dataclass(slots=True)
class _Node:
    """One character of the wrong sides of a pass, as a trie.

    Attributes:
        chars: The characters the spellings through here wrote, which match
            each other ignoring case.
        children: The characters that follow, by their case-folded form.
        spelling: The index of the spelling that ends here, if any.
    """

    chars: list[str]
    children: dict[str, _Node]
    spelling: int | None


def _fold(char: str) -> str:
    """Fold a character's case the way a case-insensitive match compares it, such as final sigma to sigma."""
    for folded in (char.casefold(), char.lower()):
        if len(folded) == 1:
            return folded
    return char


def _char_pattern(node: _Node) -> str:
    """Match a node's character, or any space between words."""
    if node.chars == [" "]:
        return r"\s+"
    if len(node.chars) == 1:
        return re.escape(node.chars[0])
    return f"[{''.join(map(re.escape, node.chars))}]"


def _pattern(spellings: Sequence[Spelling]) -> tuple[re.Pattern[str], list[int]]:
    """Match any of the spellings' wrong sides as whole words, ignoring case and spaces.

    The wrong sides are woven into one trie, so the text is scanned once
    however many spellings a pass has. Each node tries the longer wrong sides
    through it before the one that ends there, so a match is the longest one
    at its place. A run of nodes with one way on is written as one piece, so
    only a branch nests the pattern deeper, however long a wrong side is.

    Returns:
        The pattern, and the index of the spelling each of its groups
        stands for: a match's ``lastindex`` is the group of its spelling.

    Raises:
        ValueError: If a spelling's wrong side has no words.
    """
    root = _Node([], {}, None)
    for i, spelling in enumerate(spellings):
        words = spelling.wrong.split()
        if not words:
            raise ValueError("A spelling's wrong side has no words.")
        node = root
        for char in " ".join(words):
            node = node.children.setdefault(_fold(char), _Node([], {}, None))
            if char not in node.chars:
                node.chars.append(char)
        if node.spelling is None:
            node.spelling = i
    owners: list[int] = []

    def emit(node: _Node) -> str:
        branches: list[str] = []
        for child in node.children.values():
            run = [_char_pattern(child)]
            while child.spelling is None and len(child.children) == 1:
                [child] = child.children.values()
                run.append(_char_pattern(child))
            branches.append("".join(run) + emit(child))
        if node.spelling is not None:
            owners.append(node.spelling)
            branches.append(r"()(?!\w)")
        return branches[0] if len(branches) == 1 else f"(?:{'|'.join(branches)})"

    return re.compile(r"(?<!\w)" + emit(root), re.IGNORECASE), owners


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
    pattern, owners = _pattern(spellings)
    chosen: list[tuple[int, int, int]] = []
    for m in pattern.finditer(text):
        assert m.lastindex is not None
        chosen.append((m.start(), m.end(), owners[m.lastindex - 1]))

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
