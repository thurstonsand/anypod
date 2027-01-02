"""Judge a podcast's rules, the spellings it remembers, against each other and its episodes' own fixes.

An episode's own fix wins over a rule. Where its words hold a rule's and it
writes something else, the episode overrules the rule. One episode is an
exception; two or more say the rule may be wrong, so it is due a review,
and again only once twice as many episodes overrule it. Two rules that
contradict each other are due one until each has been reviewed.
"""

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from ..db.types import Spelling, spelling_key
from .layers import folded_words

OVERRULED = 2
"""How many episodes must overrule a rule for a review."""

GROUP_LIMIT = 10
"""The most rules one review judges."""


@dataclass(frozen=True, slots=True)
class Rule:
    """A podcast's live rule, and what its last review saw.

    Attributes:
        id: Its row's identifier.
        spelling: What it replaces, and with what.
        queued: Whether an episode's edit contradicted it since.
        reviewed: How many episodes overruled it at its last review; None
            when it never had one.
    """

    id: int
    spelling: Spelling
    queued: bool
    reviewed: int | None


def contradict(one: Spelling, other: Spelling) -> bool:
    """Whether two rules cannot both be right.

    They correct the same words to different ones, or one corrects what the
    other writes. A rule that only changes how words are capitalised
    contradicts none that writes those words.
    """
    wrong, right = spelling_key(one.wrong), spelling_key(one.right)
    other_wrong, other_right = spelling_key(other.wrong), spelling_key(other.right)
    if wrong == other_wrong:
        return one.right != other.right
    return (right == other_wrong != other_right) or (other_right == wrong != right)


def _holds(words: Sequence[str], part: Sequence[str]) -> bool:
    """Whether some words have others among them, in a row."""
    return any(
        words[i : i + len(part)] == part for i in range(len(words) - len(part) + 1)
    )


def overrules(fix: Spelling, rule: Spelling) -> bool:
    """Whether an episode's fix covers a rule's words and writes something else.

    Spaces and punctuation do not count, so ``blockedandreported.org``
    agrees with ``Blocked and Reported``.
    """
    wrong, right = folded_words(rule.wrong), folded_words(rule.right)
    return (
        bool(wrong)
        and "".join(wrong) != "".join(right)
        and _holds(folded_words(fix.wrong), wrong)
        and "".join(right) not in "".join(folded_words(fix.right))
    )


def overruled(
    rules: Iterable[Spelling], fixes: Iterable[tuple[str, Spelling]]
) -> dict[str, dict[str, list[Spelling]]]:
    """Find the episodes whose own fixes overrule each rule.

    Args:
        rules: The podcast's rules.
        fixes: Its episodes' own fixes, each with its episode.

    Returns:
        For the ``spelling_key`` of each overruled rule's wrong side, the
        fixes that overrule it by episode. Where several rules match the same
        words of a fix, only the longest is overruled, as only it applied.
    """
    starting: dict[str, list[tuple[list[str], Spelling]]] = defaultdict(list)
    for rule in rules:
        if words := folded_words(rule.wrong):
            starting[words[0]].append((words, rule))
    found: dict[str, dict[str, list[Spelling]]] = defaultdict(lambda: defaultdict(list))
    for episode, fix in fixes:
        words = folded_words(fix.wrong)
        at = 0
        while at < len(words):
            matches = [
                match
                for match in starting.get(words[at], ())
                if words[at : at + len(match[0])] == match[0]
            ]
            if not matches:
                at += 1
                continue
            said, rule = max(matches, key=lambda match: len(match[0]))
            if overrules(fix, rule):
                found[spelling_key(rule.wrong)][episode].append(fix)
            at += len(said)
    return {key: dict(episodes) for key, episodes in found.items()}


def due(
    rules: Sequence[Rule], overruled: Mapping[str, Mapping[str, object]]
) -> list[list[Rule]]:
    """Group the rules due a review, each with the rules it contradicts.

    Args:
        rules: The podcast's live rules.
        overruled: The episodes that overrule each, by the ``spelling_key`` of
            its wrong side.

    Returns:
        The groups, each of the editor's rules alone and ``GROUP_LIMIT`` of them
        at most; the rest of a larger one is due another review after it.
    """
    by_wrong = {spelling_key(rule.spelling.wrong): rule for rule in rules}
    against: dict[str, set[str]] = defaultdict(set)
    for key, rule in by_wrong.items():
        other = by_wrong.get(spelling_key(rule.spelling.right))
        if other is not None and contradict(rule.spelling, other.spelling):
            against[key].add(spelling_key(other.spelling.wrong))
            against[spelling_key(other.spelling.wrong)].add(key)

    def is_due(key: str, rule: Rule) -> bool:
        if rule.queued or (key in against and rule.reviewed is None):
            return True
        return len(overruled.get(key, ())) >= max(OVERRULED, 2 * (rule.reviewed or 0))

    groups: list[list[Rule]] = []
    seen: set[str] = set()
    for key, rule in by_wrong.items():
        if key in seen or rule.spelling.by_owner or not is_due(key, rule):
            continue
        group: list[Rule] = []
        waiting = [key]
        while waiting and len(group) < GROUP_LIMIT:
            next_key = waiting.pop(0)
            member = by_wrong[next_key]
            if next_key in seen or member.spelling.by_owner:
                continue
            seen.add(next_key)
            group.append(member)
            waiting += sorted(against[next_key])
        groups.append(group)
    return groups
