"""Work out the fixes that make an episode read a given way, each from the words as heard.

A fix is asked for in the words readers see, which another fix or a rule of
the podcast may have written. What is stored must match the words as
transcribed, so the place is looked up there: with ``Hertzog`` read as
``Herzog`` by a rule, ``Kitty Herzog`` read as ``Katie Herzog`` is stored as
``Kitty Hertzog`` read as ``Katie Herzog``.
"""

from collections import Counter, defaultdict
from collections.abc import Sequence

from ..db.types import Spelling, spelling_key
from .layers import SpellingsSaid, SpokenWord, correct_spellings


class Reading:
    """An episode's words as they read, found by the transcribed words they stand for.

    Attributes:
        _at: For each transcribed word, the words that stand for it, in order.
    """

    def __init__(self, words: Sequence[SpokenWord]) -> None:
        self._at: dict[int, list[SpokenWord]] = defaultdict(list)
        for word in words:
            for heard in range(word.heard[0], word.heard[1] + 1):
                self._at[heard].append(word)

    def whole(self, first: int, last: int) -> tuple[int, int]:
        """Widen a span of transcribed words until no word that reads in it also stands for one outside."""
        while True:
            ends = [word.heard for heard in (first, last) for word in self._at[heard]]
            wider = min(a for a, _ in ends), max(z for _, z in ends)
            if wider == (first, last):
                return wider
            first, last = wider

    def text(self, first: int, last: int) -> str:
        """What a whole span of transcribed words reads as."""
        words = [word for heard in range(first, last + 1) for word in self._at[heard]]
        return " ".join({id(word): word.text for word in words}.values())

    def by_owner(self, heard: int) -> bool:
        """Whether the owner wrote what a transcribed word reads as."""
        return self._at[heard][0].by_owner


def spelling_of(
    heard: Sequence[SpokenWord],
    reads: Reading,
    first: int,
    last: int,
    by_owner: bool,
    punctuated: bool = False,
) -> Spelling:
    """Write a whole span as the spelling that makes it read as it does.

    Args:
        heard: The episode's words as transcribed.
        reads: The episode as it reads.
        first: The span's first transcribed word.
        last: Its last.
        by_owner: Whether the spelling is the owner's.
        punctuated: Whether to keep the punctuation both sides start or end
            with, so that it matches only where the same is there.

    Returns:
        The spelling.
    """
    wrong = " ".join(word.text for word in heard[first : last + 1])
    right = reads.text(first, last)
    if punctuated:
        return Spelling(wrong, right, by_owner=by_owner)
    while min(len(wrong), len(right)) > 1 and wrong[-1] == right[-1]:
        if wrong[-1].isalnum():
            break
        wrong, right = wrong[:-1].rstrip(), right[:-1].rstrip()
    while min(len(wrong), len(right)) > 1 and wrong[0] == right[0]:
        if wrong[0].isalnum():
            break
        wrong, right = wrong[1:].lstrip(), right[1:].lstrip()
    return Spelling(wrong, right, by_owner=by_owner)


def _differences(
    count: int, reads: Reading, now: Reading, by_owner: bool
) -> list[tuple[int, int]]:
    """Find the spans of ``count`` transcribed words that read differently in two readings.

    With ``by_owner``, a span the owner wrote in the first alone is one too.
    """
    runs: list[list[tuple[int, int]]] = [[]]
    at = 0
    while at < count:
        first = last = at
        while True:
            wider = now.whole(*reads.whole(first, last))
            if wider == (first, last):
                break
            first, last = wider
        if reads.text(first, last) != now.text(first, last) or (
            by_owner and reads.by_owner(first) and not now.by_owner(first)
        ):
            runs[-1].append((first, last))
        elif runs[-1]:
            runs.append([])
        at = last + 1
    # A word written between two others may stand for either of them, so spans
    # side by side can differ and read the same together.
    return [
        span
        for run in runs
        if run
        and (
            reads.text(run[0][0], run[-1][1]) != now.text(run[0][0], run[-1][1])
            or (by_owner and any(not now.by_owner(first) for first, _ in run))
        )
        for span in run
    ]


def settle(
    heard: Sequence[SpokenWord],
    wanted: Sequence[SpokenWord],
    rules: SpellingsSaid,
    fixes: Sequence[Spelling],
    by_owner: bool,
) -> list[Spelling]:
    """Return the fixes that make an episode read as ``wanted``.

    Each place that would read otherwise becomes a fix of its own words,
    replacing any fix of the same words. Where those words are heard elsewhere
    and read otherwise there, the fix takes in the punctuation, then the words
    around it until it tells the two apart.

    Args:
        heard: The episode's words as transcribed.
        wanted: Its words as they should read.
        rules: The podcast's remembered spellings.
        fixes: The fixes the episode has.
        by_owner: Whether the new fixes are the owner's. One that is not
            leaves alone the words the owner wrote, which ``wanted`` keeps.

    Returns:
        The fixes that change or hold a place, old and new.
    """
    own: dict[str, Spelling] = {}
    for fix in fixes:
        own.setdefault(spelling_key(fix.wrong), fix)
    reads = Reading(wanted)
    tries: Counter[tuple[int, int]] = Counter()
    while True:
        now, replaced = correct_spellings(heard, rules, list(own.values()))
        differ = _differences(len(heard), reads, Reading(now), by_owner)
        if not differ:
            used = {id(r.spelling) for r in replaced}
            return [fix for fix in own.values() if id(fix) in used]
        for span in differ:
            width = 2 ** (tries[span] - 2) if tries[span] > 1 else 0
            if width > 2 * len(heard):
                raise ValueError("No fixes make the episode read as wanted.")
            first, last = span
            for _ in range(width):
                if first > 0 and (by_owner or not reads.by_owner(first - 1)):
                    first -= 1
                if last + 1 < len(heard) and (by_owner or not reads.by_owner(last + 1)):
                    last += 1
            fix = spelling_of(
                heard,
                reads,
                *reads.whole(first, last),
                by_owner,
                punctuated=tries[span] > 0,
            )
            tries[span] += 1
            key = spelling_key(fix.wrong)
            if by_owner or key not in own or not own[key].by_owner:
                own[key] = fix
