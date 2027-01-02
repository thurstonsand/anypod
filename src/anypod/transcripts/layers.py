"""The corrections laid over a raw transcript: moves, spellings and speaker names.

A raw transcript is never rewritten. What readers see is the raw transcript
with three layers applied: the passages the editor gave to another label,
then spellings, then the names of its voices. Removing a layer's row puts
every episode it touched back as heard.

A move names its words by their place among the transcribed words, so it
gives the same words to its label whatever the spellings over them change,
and a spelling's words take the label of the first word they replace. A
move applies only to the raw transcript it was made on: a redo publishes
its new transcript a moment before it deletes the old one's moves, and a
reader in that moment sees the new words with no moves.

A spelling replaces whole words, ignoring case, everywhere they were heard.
Every spelling is matched against the words as transcribed, never against
what another spelling wrote, so each word has at most one writer. Where
several want the same words, the first of these wins: the owner's fix of the
episode, the owner's rule for the podcast, the episode's fix, the podcast's
rule. Within one of them the text is scanned once from its start: at each
place the longest spelling that matches there wins, and the scan goes on
after the words it matched. Spellings whose wrong sides differ only in case
are one, the one listed first.

A podcast's rule corrects inside a web or email address, such as
``claud.ai``, but never puts a space in one: ``theverge.com`` stays whole
when the podcast reads ``Theverge`` as ``The Verge``.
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
        spelling: The spelling.
        first: The index of the first word written in its place, in the words
            after the pass.
        count: How many words were written there; a match that shares a word
            with another is written together with it, and both count all of
            them.
    """

    spelling: Spelling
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


def folded_words(text: str) -> list[str]:
    """Split text into its runs of letters and digits, folded as spellings match them.

    Args:
        text: Any text.

    Returns:
        Its words, in order.
    """
    return [
        word.lower() if word.isascii() else "".join(map(fold, word))
        for word in _WORD.findall(text)
    ]


@lru_cache(maxsize=2**17)
def _needs(wrong: str) -> tuple[str, ...]:
    """What a text must hold for a wrong side to match in it: its word, or each pair of words in a row."""
    words = folded_words(wrong)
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
        said = folded_words(" ".join(word.text for word in words))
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


def _unchanged(old: Sequence[SpokenWord], new: Sequence[str]) -> tuple[int, int]:
    """Count the words a replacement starts and ends with that it leaves as they were.

    They only say where a spelling applies, so they keep their own times and
    speaker. Unless it changes nothing, at least one word on each side is
    left to stand for the change.
    """
    if [word.text for word in old] == list(new):
        return len(old), 0
    most = min(len(old), len(new)) - 1
    head = 0
    while head < most and old[head].text == new[head]:
        head += 1
    tail = 0
    while tail < most - head and old[-1 - tail].text == new[-1 - tail]:
        tail += 1
    return head, tail


_ADDRESS = re.compile(
    r"[\w.+-]*@[\w-]+(?:\.[\w-]+)+"
    r"|(?<![\w.])[\w-]+(?:\.[\w-]+)*\.(?:com|org|net|edu|gov|gg|me|link|ai|io|fm|tv|co|uk"
    r"|dev|app|news|show|house|ly|us|ca|info|xyz|live|shop|store)\b(?:/\S*)?",
    re.IGNORECASE,
)
"""A web or email address."""

type _Match = tuple[int, int, Spelling]
"""Where a spelling matches, as its first and last characters in the text, and the spelling."""


class _Text:
    """Words joined into one text, and the matches of spellings in it.

    Attributes:
        text: The words, a space between each two.
        words: The words.
        offsets: Where each word starts in the text.
    """

    def __init__(self, words: Sequence[SpokenWord]) -> None:
        self.words = words
        self.offsets: list[int] = []
        at = 0
        for word in words:
            self.offsets.append(at)
            at += len(word.text) + 1
        self.text = " ".join(word.text for word in words)

    def word_at(self, char: int) -> int:
        """Return the index of the word a character is in."""
        return bisect_right(self.offsets, char) - 1

    def find(self, spellings: Sequence[Spelling], free: Sequence[bool]) -> list[_Match]:
        """Match spellings in one scan, within the stretches of words that are free.

        Args:
            spellings: The spellings.
            free: Whether each word may be replaced.

        Returns:
            The matches, in order; none overlaps another.

        Raises:
            ValueError: If a spelling's wrong side has no words.
        """
        if not spellings:
            return []
        pattern, owners = _pattern(spellings)
        stretches: list[tuple[int, int]] = []
        for start, word, is_free in zip(self.offsets, self.words, free, strict=True):
            if not is_free:
                continue
            end = start + len(word.text)
            if stretches and stretches[-1][1] == start - 1:
                stretches[-1] = (stretches[-1][0], end)
            else:
                stretches.append((start, end))
        found: list[_Match] = []
        for start, end in stretches:
            for m in pattern.finditer(self.text, start, end):
                assert m.lastindex is not None
                found.append((m.start(), m.end(), spellings[owners[m.lastindex - 1]]))
        return found

    def rewrite(
        self, matches: Sequence[_Match]
    ) -> tuple[list[SpokenWord], list[Replacement]]:
        """Write the right side of each match in place of its words.

        Matches that share a word, such as two in ``foo-bar``, rewrite their
        words together.

        Args:
            matches: The matches, in order.

        Returns:
            The words after it, and every place a spelling changed, in order.
        """
        groups: list[list[_Match]] = []
        for match in matches:
            if groups and self.word_at(match[0]) <= self.word_at(groups[-1][-1][1] - 1):
                groups[-1].append(match)
            else:
                groups.append([match])
        out: list[SpokenWord] = []
        replacements: list[Replacement] = []
        w = 0
        for group in groups:
            first, last = self.word_at(group[0][0]), self.word_at(group[-1][1] - 1)
            out.extend(self.words[w:first])
            old = self.words[first : last + 1]
            pieces: list[str] = []
            cursor = self.offsets[first]
            for start, end, spelling in group:
                pieces.append(self.text[cursor:start])
                pieces.append(spelling.right)
                cursor = end
            pieces.append(
                self.text[cursor : self.offsets[last] + len(self.words[last].text)]
            )
            new = "".join(pieces).split()
            replacements.extend(
                Replacement(spelling=spelling, first=len(out), count=len(new))
                for _, _, spelling in group
            )
            by_owner = any(spelling.by_owner for _, _, spelling in group)
            head, tail = _unchanged(old, new)
            out.extend(replace(word, by_owner=by_owner) for word in old[:head])
            old, kept = old[head : len(old) - tail], old[len(old) - tail :]
            new = new[head : len(new) - tail]
            if old:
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
            out.extend(replace(word, by_owner=by_owner) for word in kept)
            w = last + 1
        out.extend(self.words[w:])
        return out, replacements


def apply_spellings(
    words: Sequence[SpokenWord], spellings: Sequence[Spelling]
) -> tuple[list[SpokenWord], list[Replacement]]:
    """Apply spellings to a transcript as it reads, as whoever reads it asks for a fix.

    Every spelling is matched against ``words`` as they are, so one never
    matches what another wrote. One that is not the owner's matches only
    within the stretches between words the owner's wrote, so it changes none
    of them.

    Args:
        words: The words as they read, in order.
        spellings: The spellings, all of them the owner's or none.

    Returns:
        The words after them, and every place a spelling changed, in order.

    Raises:
        ValueError: If a spelling's wrong side has no words.
    """
    if not spellings or not words:
        return list(words), []
    by_owner = spellings[0].by_owner
    assert all(s.by_owner == by_owner for s in spellings)
    text = _Text(words)
    return text.rewrite(
        text.find(spellings, [by_owner or not word.by_owner for word in words])
    )


def _keeps_addresses_whole(text: str, matches: Sequence[_Match]) -> list[_Match]:
    """Leave out the matches inside a web or email address that would put a space in it."""
    if not any(len(spelling.right.split()) > 1 for _, _, spelling in matches):
        return list(matches)
    addresses = [m.span() for m in _ADDRESS.finditer(text)]
    return [
        (start, end, spelling)
        for start, end, spelling in matches
        if len(spelling.right.split()) < 2
        or not any(
            a <= start and end <= z and (a, z) != (start, end) for a, z in addresses
        )
    ]


def correct_spellings(
    words: Sequence[SpokenWord], rules: SpellingsSaid, fixes: Sequence[Spelling]
) -> tuple[list[SpokenWord], list[Replacement]]:
    """Apply a podcast's rules and an episode's fixes to words as transcribed.

    Args:
        words: Words as transcribed: a whole episode's, or a stretch of them
            with enough around it that no spelling reaches past its ends.
        rules: The podcast's remembered spellings.
        fixes: The episode's own fixes.

    Returns:
        The words as readers see them, and every place a spelling changed,
        in order.
    """
    if not words:
        return [], []
    text = _Text(words)
    free = [True] * len(words)
    matches: list[_Match] = []
    own, remembered = SpellingsSaid(fixes).within(words), rules.within(words)
    for by_owner in (True, False):
        for spellings, are_rules in ((own, False), (remembered, True)):
            found = text.find([s for s in spellings if s.by_owner == by_owner], free)
            if are_rules:
                found = _keeps_addresses_whole(text.text, found)
            for start, end, _ in found:
                for i in range(text.word_at(start), text.word_at(end - 1) + 1):
                    free[i] = False
            matches += found
    return text.rewrite(sorted(matches, key=lambda match: match[0]))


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


def correct(
    words: Sequence[SpokenWord], layers: Layers, transcript: str
) -> list[SpokenWord]:
    """Apply a transcript's layers but its names: moves, then spellings.

    Args:
        words: The words as transcribed.
        layers: The layers of the episode.
        transcript: The ``digest`` of the raw transcript ``words`` come from.

    Returns:
        The words as readers see them, each with the label that says it.
    """
    out, _ = correct_spellings(
        move(words, layers.moves, transcript),
        SpellingsSaid(layers.remembered),
        layers.fixes,
    )
    return out
