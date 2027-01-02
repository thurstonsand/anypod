"""The corrections laid over a raw transcript: moves, spellings and speaker names.

A raw transcript is never rewritten. What readers see is the raw transcript
with four layers applied, in this order: the passages the editor gave to
another label, then the podcast's remembered spellings, then the episode's
own fixes, batch by batch, then the names of its voices. Removing a layer's
row puts every episode it touched back as heard.

A move names its words by their place among the transcribed words, so it
gives the same words to its label whatever the spellings over them change,
and a spelling's words take the label of the first word they replace. A
move applies only to the raw transcript it was made on: a redo publishes
its new transcript a moment before it deletes the old one's moves, and a
reader in that moment sees the new words with no moves.

A spelling replaces whole words, ignoring case, everywhere they appear. The
spellings of one pass are all matched against the text as it stood before
the pass, in one scan from its start: at each place the longest spelling
that matches there wins, and the scan goes on after the words it matched.
Spellings whose wrong sides differ only in case are one, the one listed
first. Words a spelling of the owner's wrote are the owner's: a spelling
that is not the owner's leaves alone every place that has one of them. The
podcast's remembered spellings are two passes: the owner's, then the
editor's.
"""

from bisect import bisect_right
from collections import defaultdict
from collections.abc import Iterable, Sequence
from copy import copy
from dataclasses import dataclass, replace
from functools import cache, lru_cache
from itertools import pairwise
import re
import sys

from ..db.types import Layers, Move, Spelling, fold


@dataclass(frozen=True, slots=True)
class SpokenWord:
    """One word as readers see it, with the diarizer label of who says it.

    Attributes:
        start: When it starts, in seconds.
        end: When it ends, in seconds.
        text: The word, with its punctuation.
        label: The diarizer's label for its voice, or None for nobody.
        by_owner: Whether a spelling the owner set wrote it.
        heard: The first and last of the transcribed words it stands for,
            by their index among the raw transcript's words.
    """

    start: float
    end: float
    text: str
    label: str | None
    by_owner: bool
    heard: tuple[int, int]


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
        char: The character, as ``fold`` gives it.
        children: The characters that follow, by the same.
        spelling: The index of the spelling that ends here, if any.
    """

    char: str
    children: dict[str, _Node]
    spelling: int | None


@cache
def _folding_alike() -> dict[str, str]:
    """Every character another one folds to, with all the characters that fold to it."""
    alike: dict[str, set[str]] = defaultdict(set)
    for code in range(sys.maxunicode + 1):
        char = chr(code)
        folded = fold(char)
        if folded != char:
            alike[folded].update((folded, char))
    return {folded: "".join(sorted(chars)) for folded, chars in alike.items()}


def _char_pattern(node: _Node) -> str:
    """Match every character that folds to a node's, or any space between words."""
    if node.char == " ":
        return r"\s+"
    chars = _folding_alike().get(node.char, node.char)
    if len(chars) == 1:
        return re.escape(chars)
    return f"[{''.join(map(re.escape, chars))}]"


def _pattern(spellings: Sequence[Spelling]) -> tuple[re.Pattern[str], list[int]]:
    """Match any of the spellings' wrong sides as whole words, ignoring case and spaces.

    Two characters match when ``fold`` gives the same for both, the
    comparison ``spelling_key`` makes, so two wrong sides with one key match
    the same words.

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
    root = _Node("", {}, None)
    for i, spelling in enumerate(spellings):
        words = spelling.wrong.split()
        if not words:
            raise ValueError("A spelling's wrong side has no words.")
        node = root
        for char in map(fold, " ".join(words)):
            node = node.children.setdefault(char, _Node(char, {}, None))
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

    return re.compile(r"(?<!\w)" + emit(root)), owners


_WORD = re.compile(r"\w+")


def _folded_words(text: str) -> list[str]:
    """Split text into its runs of letters and digits, folded as spellings match them."""
    return [
        word.lower() if word.isascii() else "".join(map(fold, word))
        for word in _WORD.findall(text)
    ]


@lru_cache(maxsize=2**17)
def _needs(wrong: str) -> tuple[str, ...]:
    """What a text must hold for a wrong side to match in it: its word, or each pair of words in a row."""
    words = _folded_words(wrong)
    return tuple(words) if len(words) < 2 else tuple(map(" ".join, pairwise(words)))


class SpellingsSaid:
    """Leave out the spellings that can change nothing in a text.

    A podcast remembers thousands of spellings and a text says few of them,
    so they are looked up by the words they need: testing every one against
    every text takes seconds.

    Attributes:
        _by_need: The index and the needs of each spelling, by its first need.
        _wordless: The index of each spelling without letters or digits,
            which is never left out.
        _spellings: The spellings, in order.
        _only: The ``id`` of each spelling that applies; None for every one.
    """

    def __init__(self, spellings: Sequence[Spelling]) -> None:
        self._spellings = spellings
        self._only: set[int] | None = None
        self._by_need: dict[str, list[tuple[int, tuple[str, ...]]]] = defaultdict(list)
        self._wordless: list[int] = []
        for i, spelling in enumerate(spellings):
            if needs := _needs(spelling.wrong):
                self._by_need[needs[0]].append((i, needs))
            else:
                self._wordless.append(i)

    @classmethod
    def of_any(cls, episodes: Iterable[Layers]) -> SpellingsSaid:
        """Look up the spellings any of some episodes remembers, for ``only`` to pick each one's from.

        Args:
            episodes: The layers of each, read together, so that episodes of
                one podcast hold the same ``Spelling`` objects.
        """
        return cls(
            list({id(s): s for layers in episodes for s in layers.remembered}.values())
        )

    def only(self, spellings: Iterable[Spelling]) -> SpellingsSaid:
        """Leave out all but some of the spellings, without looking up their words again.

        That takes far longer than correcting a passage, and the episodes of a
        podcast remember nearly the same spellings.

        Args:
            spellings: Some of the very objects this was made with.
        """
        some = copy(self)
        some._only = set(map(id, spellings))
        return some

    def within(self, words: Sequence[SpokenWord]) -> list[Spelling]:
        """Return the spellings whose words are said in a row, in their order.

        Args:
            words: The words the spellings would apply to.

        Returns:
            The spellings, without those that match nowhere in ``words``.
        """
        said = _folded_words(" ".join(word.text for word in words))
        spoken = {*said, *map(" ".join, pairwise(said))}
        found = [
            i
            for need in self._by_need.keys() & spoken
            for i, needs in self._by_need[need]
            if spoken.issuperset(needs)
        ]
        said_here = [self._spellings[i] for i in sorted(found + self._wordless)]
        if self._only is None:
            return said_here
        return [s for s in said_here if id(s) in self._only]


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
    words written take the label of the first word they replace. A pass is
    the owner's spellings or none of them. One that is not the owner's
    matches only within the stretches between words the owner's wrote, so
    it changes none of them; the words an owner's pass writes are the
    owner's.

    Args:
        words: The words, in order.
        spellings: The spellings of the pass, all of them the owner's or
            none.

    Returns:
        The words after the pass, and every place a spelling changed, in
        order.

    Raises:
        ValueError: If a spelling's wrong side has no words.
    """
    if not spellings or not words:
        return list(words), []
    by_owner = spellings[0].by_owner
    assert all(s.by_owner == by_owner for s in spellings)
    offsets: list[int] = []
    at = 0
    for word in words:
        offsets.append(at)
        at += len(word.text) + 1
    text = " ".join(word.text for word in words)
    pattern, owners = _pattern(spellings)

    def word_at(char: int) -> int:
        return bisect_right(offsets, char) - 1

    stretches: list[tuple[int, int]] = []
    for i, word in enumerate(words):
        if word.by_owner and not by_owner:
            continue
        end = offsets[i] + len(word.text)
        if stretches and stretches[-1][1] == offsets[i] - 1:
            stretches[-1] = (stretches[-1][0], end)
        else:
            stretches.append((offsets[i], end))
    chosen: list[tuple[int, int, int]] = []
    for start, end in stretches:
        for m in pattern.finditer(text, start, end):
            assert m.lastindex is not None
            chosen.append((m.start(), m.end(), owners[m.lastindex - 1]))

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
        heard = (old[0].heard[0], old[-1].heard[1])
        out.extend(
            SpokenWord(
                start=s,
                end=e,
                text=t,
                label=old[0].label,
                by_owner=by_owner,
                heard=heard,
            )
            for t, (s, e) in zip(new, _times(old, new), strict=True)
        )
        w = last + 1
    out.extend(words[w:])
    return out, replacements


def move(
    words: Sequence[SpokenWord], moves: Sequence[Move], transcript: str
) -> list[SpokenWord]:
    """Give each move made on this transcript its words, in order, so that a later move wins.

    Args:
        words: The words as transcribed.
        moves: The moves, each naming words by their index in ``words``.
        transcript: The ``digest`` of the raw transcript ``words`` come from;
            a move made on another applies nowhere.

    Returns:
        The words with their labels after the moves.
    """
    labels = [word.label for word in words]
    for m in moves:
        if m.transcript == transcript:
            labels[m.first : m.last + 1] = [m.label] * (m.last + 1 - m.first)
    return [
        word if word.label == label else replace(word, label=label)
        for word, label in zip(words, labels, strict=True)
    ]


def correct_spellings(
    words: Sequence[SpokenWord],
    remembered: SpellingsSaid,
    fixes: Iterable[Sequence[Spelling]],
) -> list[SpokenWord]:
    """Apply the podcast's remembered spellings, then each batch of an episode's fixes.

    The remembered spellings the owner set apply first, in a pass of their
    own, and then the editor's, so that these leave the owner's words alone.
    Both replace words as transcribed only.

    Args:
        words: Words as transcribed: a whole episode's, or a stretch of them
            with enough around it that no spelling reaches past its ends.
        remembered: The podcast's remembered spellings.
        fixes: The episode's own fixes, by batch.

    Returns:
        The words as readers see them.
    """
    said = remembered.within(words)
    out, _ = apply_spellings(words, [s for s in said if s.by_owner])
    out, _ = apply_spellings(out, [s for s in said if not s.by_owner])
    for batch in fixes:
        out, _ = apply_spellings(out, SpellingsSaid(batch).within(out))
    return out


def correct(
    words: Sequence[SpokenWord], layers: Layers, transcript: str
) -> list[SpokenWord]:
    """Apply a transcript's layers but its names: moves, remembered spellings, then each batch of fixes.

    Args:
        words: The words as transcribed.
        layers: The layers of the episode.
        transcript: The ``digest`` of the raw transcript ``words`` come from.

    Returns:
        The words as readers see them, each with the label that says it.
    """
    return correct_spellings(
        move(words, layers.moves, transcript),
        SpellingsSaid(layers.remembered),
        layers.fixes,
    )
