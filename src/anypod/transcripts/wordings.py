"""What the words of a search were heard as, worked out from the spellings that write them.

The search index holds transcripts as they were transcribed, and a search asks
for words as readers see them. A spelling that writes the words searched for
says what to look for instead: ``Jesse Single`` read as ``Jesse Singal`` makes
``single`` after ``jesse`` another wording of ``singal`` in that podcast. A
spelling can also take words away: ``cloud`` is not said where ``cloud code``
reads as ``Claude Code``.
"""

from collections import defaultdict
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass

from ..db.layer_db import EpisodeKey, ScopedSpelling
from .query import Term, words_of

type Scope = tuple[str, str | None]
"""Where a spelling applies: an episode, as its feed ID and download ID, or a whole feed, with None."""

type Words = tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Rewrite:
    """A spelling as the words a search compares.

    Attributes:
        scope: Where it applies.
        wrong: The words it replaces.
        right: The words it writes.
        parted: The words it replaces, as ``parted`` splits them.
    """

    scope: Scope
    wrong: Words
    right: Words
    parted: Words


@dataclass(frozen=True, slots=True)
class Wordings:
    """Where a term of a search may be said, as transcribed.

    Attributes:
        heard: Each other wording of the term, and the scopes it reads as the
            term in.
        written: The episodes with a fix of their own that writes the whole
            term, so that it is said in them wherever the fix applies.
        rewritten: For each scope, the wordings that hold the term as
            transcribed and that a spelling replaces, each as ``spaced``
            writes it, and whether what it reads as still holds the term.
    """

    heard: dict[Term, set[Scope]]
    written: set[EpisodeKey]
    rewritten: dict[Scope, dict[str, bool]]


def spaced(words: Iterable[str]) -> str:
    """Write words with a space on each side of every one, so that text search finds whole words alone."""
    return "".join(f" {word} " for word in words)


def parted(pieces: Iterable[str]) -> list[str]:
    """Split pieces of text into words, with a ``.`` where punctuation parts one piece from the next.

    A spelling replaces words only where the same punctuation is between them.
    """
    parts: list[str] = []
    for piece in pieces:
        if parts and not piece[:1].isalnum() and parts[-1] != ".":
            parts.append(".")
        parts += words_of(piece)
        if not piece[-1:].isalnum():
            parts.append(".")
    return parts


def rewrites(spellings: Iterable[ScopedSpelling]) -> list[Rewrite]:
    """Split spellings into words, leaving out a podcast's that change none, such as in case alone.

    An episode's fix that changes none holds its words against the podcast's.
    """
    found: list[Rewrite] = []
    for s in spellings:
        wrong, right = tuple(words_of(s.wrong)), tuple(words_of(s.right))
        if wrong and (wrong != right or s.download_id is not None):
            found.append(
                Rewrite(
                    (s.feed_id, s.download_id),
                    wrong,
                    right,
                    tuple(parted(s.wrong.split())),
                )
            )
    return found


@dataclass(frozen=True, slots=True)
class _Edges:
    """Spellings by the first and by the last word each writes."""

    starting: dict[str, list[Rewrite]]
    ending: dict[str, list[Rewrite]]


def _may_overlap(term: Term, words: Words) -> bool:
    """Tell cheaply whether ``_overlaps`` could find any way.

    A term that lies in words whole has its first word there; any other way
    reaches one of their ends.
    """
    if not words:
        return False
    *leading, last = term.words
    return any(
        word in leading or word == last or (term.prefix and word.startswith(last))
        for word in (words[0], words[-1])
    ) or (term.words[0] in words if leading else True)


def _overlaps(term: Term, words: Words) -> Iterator[tuple[int, int, int]]:
    """Find every way a term can lie across words that neighbours may surround.

    Yields:
        Where the term would start in ``words``, negative when it starts
        before them, and the first and the end of the term's words that lie in
        them.
    """
    last = len(term.words) - 1
    for at in range(-last, len(words)):
        first, end = max(0, -at), min(last + 1, len(words) - at)
        if all(
            words[at + i] == term.words[i]
            or (term.prefix and i == last and words[at + i].startswith(term.words[i]))
            for i in range(first, end)
        ):
            yield at, first, end


def _core(rewrite: Rewrite, before: int, after: int) -> Words:
    """Cut from an episode's fix the words it keeps, which only say where it applies.

    The editor quotes the words around a misspelling, so the fixes of one
    name differ in all but the name; cut, they are looked for together. What
    is left may be said where the fix does not apply, but the episode has
    the fix. A whole feed's spelling keeps every word.

    Args:
        rewrite: The spelling.
        before: How many words at its start may be cut.
        after: How many at its end.

    Returns:
        The wrong side without them, never empty.
    """
    wrong, right = rewrite.wrong, rewrite.right
    if rewrite.scope[1] is None:
        return wrong
    first, end = 0, len(wrong)
    while first < before and end - first > 1 and wrong[first] == right[first]:
        first += 1
    while after and end - first > 1 and wrong[end - 1] == right[end - 1 - len(wrong)]:
        end -= 1
        after -= 1
    return wrong[first:end]


def _meet(one: Scope, other: Scope) -> Scope | None:
    """Return where two spellings both apply, or None when nowhere."""
    if one[0] != other[0]:
        return None
    if one[1] is None or one == other:
        return other
    return one if other[1] is None else None


def _beside(
    words: Words, prefix: bool, written: _Edges, at_start: bool
) -> list[Rewrite]:
    """Find the spellings whose words could lie over part of a term, whole at the side of another's."""
    if at_start:
        return [
            r for word in dict.fromkeys(words) for r in written.ending.get(word, ())
        ]
    found = [r for word in dict.fromkeys(words) for r in written.starting.get(word, ())]
    if prefix:
        found += [
            rewrite
            for first, starting in written.starting.items()
            if first.startswith(words[-1]) and first not in words
            for rewrite in starting
        ]
    return found


def _rest(
    words: Words, prefix: bool, scope: Scope, written: _Edges, at_start: bool
) -> Iterator[tuple[Words, bool, Scope]]:
    """Word the part of a term beside what one spelling wrote: as it is, or as others wrote it.

    Args:
        words: The part of the term, which may be empty.
        prefix: Whether its last word also matches longer ones.
        scope: Where the spelling beside it applies.
        written: The spellings that may have written it.
        at_start: Whether it comes before that spelling's words.
    """
    yield words, prefix, scope
    if not words:
        return
    term = Term(words, prefix)
    for rewrite in _beside(words, prefix, written, at_start):
        met = _meet(scope, rewrite.scope)
        if met is None:
            continue
        for at, first, end in _overlaps(term, rewrite.right):
            # The other's words end or start here, or there are unchanged
            # words of the term between.
            if at_start:
                if at + end == len(rewrite.right):
                    wrong = _core(rewrite, max(0, at), 0)
                    for left, _, where in _rest(
                        words[:first], False, met, written, at_start
                    ):
                        yield left + wrong + words[end:], False, where
            elif at <= 0:
                wrong = _core(rewrite, 0, len(rewrite.right) - at - end)
                for right, longer, where in _rest(
                    words[end:], prefix, met, written, at_start
                ):
                    yield (
                        words[:first] + wrong + right,
                        longer and bool(right),
                        where,
                    )


def wordings(term: Term, spellings: Sequence[Rewrite]) -> Wordings:
    """Work out what a term of a search may have been transcribed as.

    Args:
        term: The term.
        spellings: Every spelling either side of which has a word of the term.

    Returns:
        Its other wordings, and those that spellings replace.
    """
    heard: dict[Term, set[Scope]] = defaultdict(set)
    written: set[EpisodeKey] = set()
    rewritten: dict[Scope, dict[str, bool]] = defaultdict(dict)
    words = term.words
    edges = _Edges(defaultdict(list), defaultdict(list))
    for rewrite in spellings:
        if rewrite.right and _may_overlap(term, rewrite.right):
            edges.starting[rewrite.right[0]].append(rewrite)
            edges.ending[rewrite.right[-1]].append(rewrite)
    for rewrite in spellings:
        feed_id, download_id = rewrite.scope
        for at, first, end in (
            _overlaps(term, rewrite.right) if _may_overlap(term, rewrite.right) else ()
        ):
            wrong = _core(rewrite, max(0, at), len(rewrite.right) - at - end)
            whole = end - first == len(words)
            if (
                whole
                and download_id is not None
                and not term.occurrences(list(rewrite.wrong))
            ):
                written.add((feed_id, download_id))
            for left, _, met in _rest(words[:first], False, rewrite.scope, edges, True):
                for right, prefix, where in _rest(
                    words[end:], term.prefix, met, edges, False
                ):
                    wording = left + wrong + right
                    if not term.occurrences(list(wording)):
                        heard[Term(wording, prefix and bool(right))].add(where)
        for _, first, end in (
            _overlaps(term, rewrite.wrong) if _may_overlap(term, rewrite.wrong) else ()
        ):
            left, right = words[:first], words[end:]
            wording = spaced(left + rewrite.parted + right)
            reads = [*left, *rewrite.right, *right]
            rewritten[rewrite.scope][wording] = rewritten[rewrite.scope].get(
                wording, False
            ) or bool(term.occurrences(reads))
    return Wordings(heard, written, rewritten)
