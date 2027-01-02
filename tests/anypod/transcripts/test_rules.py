"""Tests for judging a podcast's spelling rules against each other and its episodes' own fixes."""

import pytest

from anypod.db.types import Spelling
from anypod.transcripts.rules import (
    GROUP_LIMIT,
    Rule,
    contradict,
    due,
    overruled,
    overrules,
)


def _spelling(wrong: str, right: str) -> Spelling:
    return Spelling(wrong, right, by_owner=False)


def _rule(number: int, wrong: str, right: str, reviewed: int | None = None) -> Rule:
    return Rule(number, _spelling(wrong, right), queued=False, reviewed=reviewed)


@pytest.mark.parametrize(
    ("one", "other", "expected"),
    [
        (("Wick", "Whick"), ("Whick", "Wick"), True),
        (("Hertzog", "Herzog"), ("Herzog", "Hertzog"), True),
        (("Cloud", "Claude"), ("cloud", "Claud"), True),
        (("Claud", "Claude"), ("Claude", "Cloud"), True),
        (("Hassan", "Hasan"), ("Hasan", "Hasan"), False),
        (("Hassan", "Hasan"), ("Hasan", "HASAN"), False),
        (("Hassan", "Hasan"), ("Hasaan", "Hasan"), False),
    ],
)
def test_two_rules_contradict_when_one_corrects_what_the_other_writes(
    one: tuple[str, str], other: tuple[str, str], expected: bool
) -> None:
    """Either order gives the same answer, and a change of capitals contradicts nothing."""
    assert contradict(_spelling(*one), _spelling(*other)) is expected
    assert contradict(_spelling(*other), _spelling(*one)) is expected


@pytest.mark.parametrize(
    ("fix", "rule", "expected"),
    [
        (("Katie Hertzog", "Katie Hertzog"), ("Hertzog", "Herzog"), True),
        (("Kitty Hertzog", "Katie Herzog"), ("Hertzog", "Herzog"), False),
        (("Hertzogs", "Hertzogs"), ("Hertzog", "Herzog"), False),
        (
            ("blocked and reported.org", "blockedandreported.org"),
            ("blocked and reported", "Blocked and Reported"),
            False,
        ),
        (("the verge.com", "theverge.com"), ("the verge", "The Verge"), False),
    ],
)
def test_a_fix_overrules_a_rule_whose_words_it_covers_and_writes_otherwise(
    fix: tuple[str, str], rule: tuple[str, str], expected: bool
) -> None:
    """A fix that writes what the rule writes, spaced otherwise or with more around it, agrees with it."""
    assert overrules(_spelling(*fix), _spelling(*rule)) is expected


def test_only_the_longest_rule_at_a_place_is_overruled() -> None:
    """A rule another one keeps from applying there is not blamed for the place."""
    short, long = (
        _spelling("Hertzog", "Herzog"),
        _spelling("Kitty Hertzog", "Katie Herzog"),
    )
    fix = _spelling("Kitty Hertzog said", "Kitty Hertz said")

    found = overruled([short, long], [("ep", fix)])

    assert found == {"kitty hertzog": {"ep": [fix]}}


@pytest.mark.parametrize(
    ("episodes", "reviewed", "expected"),
    [
        (1, None, False),
        (2, None, True),
        (2, 0, True),
        (3, 2, False),
        (4, 2, True),
    ],
)
def test_a_rule_is_due_at_two_episodes_then_at_twice_those_last_reviewed(
    episodes: int, reviewed: int | None, expected: bool
) -> None:
    """One episode is an exception, and a review is not repeated for a few more."""
    rule = _rule(1, "Hassan", "Hasan", reviewed)
    against = {"hassan": dict.fromkeys(map(str, range(episodes)))}

    assert due([rule], against) == ([[rule]] if expected else [])


def test_contradicting_rules_are_due_together_once_without_the_owners() -> None:
    """A pair is judged in one review; one that stays after a review is not due again."""
    wick, whick = _rule(1, "Wick", "Whick"), _rule(2, "Whick", "Wick")
    owners = Rule(3, Spelling("Cloud", "Claude", True), queued=True, reviewed=None)

    assert due([wick, whick, owners], {}) == [[wick, whick]]
    assert (
        due([_rule(1, "Wick", "Whick", 0), _rule(2, "Whick", "Wick", 0), owners], {})
        == []
    )


def test_a_large_group_is_split_and_every_rule_is_in_one_part() -> None:
    """Rules that all correct to what one corrects away are more than one review takes."""
    rules = [
        _rule(0, "Right", "Wrong"),
        *(_rule(n, f"Name {n}", "Right") for n in range(1, 2 * GROUP_LIMIT)),
    ]

    groups = due(rules, {})

    assert max(map(len, groups)) <= GROUP_LIMIT
    assert sorted(r.id for group in groups for r in group) == [r.id for r in rules]
