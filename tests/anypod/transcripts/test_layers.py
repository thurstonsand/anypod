"""Tests for spelling corrections over a transcript's words."""

import random
import re

import pytest

from anypod.db.types import Layers, Spelling, spelling_key
from anypod.transcripts.layers import (
    Replacement,
    SpokenWord,
    apply_spellings,
    correct,
)


def _words(*items: tuple[float, float, str]) -> list[SpokenWord]:
    return [
        SpokenWord(start=s, end=e, text=t, label="v1", by_owner=False, heard=(i, i))
        for i, (s, e, t) in enumerate(items)
    ]


def _texts(words: list[SpokenWord]) -> list[str]:
    return [w.text for w in words]


def test_apply_spellings_replaces_whole_words_ignoring_case_and_keeps_punctuation() -> (
    None
):
    """A misspelling is found in any case and beside punctuation, never inside a longer word."""
    words = _words(
        (0.0, 0.4, "HASSAN's"),
        (0.5, 0.9, "stream,"),
        (1.0, 1.4, "hassan."),
        (1.5, 1.9, "Hassanova"),
    )

    hassan = Spelling("Hassan", "Hasan", by_owner=False)
    out, replacements = apply_spellings(words, [hassan])

    assert _texts(out) == ["Hasan's", "stream,", "Hasan.", "Hassanova"]
    assert replacements == [
        Replacement(hassan, first=0, count=1),
        Replacement(hassan, first=2, count=1),
    ]


def test_apply_spellings_joins_two_words_into_one_spanning_both() -> None:
    """``Peace go`` read as ``Pisco`` starts where Peace did and ends where go did."""
    words = _words((9.0, 9.6, "Call"), (10.0, 10.3, "Peace"), (10.4, 10.7, "go,"))

    out, _ = apply_spellings(words, [Spelling("peace go", "Pisco", by_owner=False)])

    assert [(w.start, w.end, w.text) for w in out] == [
        (9.0, 9.6, "Call"),
        (10.0, 10.7, "Pisco,"),
    ]


def test_apply_spellings_splits_one_word_by_the_length_of_each_part() -> None:
    """One word read as two shares its time out by how long each new word is."""
    words = _words((2.0, 3.0, "Aiweiwei"), (3.1, 3.4, "said"))

    out, _ = apply_spellings(words, [Spelling("Aiweiwei", "Ai Weiwei", by_owner=False)])

    assert [(w.start, w.end, w.text) for w in out] == [
        (2.0, 2.25, "Ai"),
        (2.25, 3.0, "Weiwei"),
        (3.1, 3.4, "said"),
    ]


def test_apply_spellings_keeps_each_words_time_when_the_count_is_the_same() -> None:
    """Two words corrected to two keep their own times one for one."""
    words = _words((1.0, 1.2, "Dan"), (1.5, 2.5, "Saltmen"))

    out, _ = apply_spellings(
        words, [Spelling("Dan Saltmen", "Dan Saltman", by_owner=False)]
    )

    assert [(w.start, w.end, w.text) for w in out] == [
        (1.0, 1.2, "Dan"),
        (1.5, 2.5, "Saltman"),
    ]


def test_apply_spellings_matches_every_fix_against_the_text_before_the_batch() -> None:
    """A fix never matches words another fix of the same batch wrote."""
    words = _words((0.0, 0.5, "Vosh"), (1.0, 1.5, "Vaush"))

    out, replacements = apply_spellings(
        words,
        [
            Spelling("Vosh", "Vaush", by_owner=False),
            Spelling("Vaush", "Vaush (V)", by_owner=False),
        ],
    )

    assert _texts(out) == ["Vaush", "Vaush", "(V)"]
    assert [r.spelling.wrong for r in replacements] == ["Vosh", "Vaush"]


def test_apply_spellings_prefers_the_earliest_then_longest_of_overlapping_matches() -> (
    None
):
    """Where two fixes match overlapping words, the longer one starting first wins."""
    words = _words((0.0, 0.5, "Ezra"), (0.6, 1.0, "Levont"), (1.1, 1.5, "Levont"))

    out, replacements = apply_spellings(
        words,
        [
            Spelling("Levont", "Levant", by_owner=False),
            Spelling("Ezra Levont", "Ezra Levant", by_owner=False),
        ],
    )

    assert _texts(out) == ["Ezra", "Levant", "Levant"]
    assert [r.spelling.wrong for r in replacements] == ["Ezra Levont", "Levont"]


def test_apply_spellings_scans_on_after_each_match_and_takes_the_first_of_same_words() -> (
    None
):
    """``a a`` is found after ``x a`` took the first ``a``; of two cases of one wrong side, the first listed wins."""
    words = _words(
        *((float(i), i + 0.5, t) for i, t in enumerate(["x", "a", "a", "a"]))
    )
    vosh = _words((0.0, 0.5, "vosh"))

    out, replacements = apply_spellings(
        words,
        [Spelling("a a", "AA", by_owner=False), Spelling("x a", "XA", by_owner=False)],
    )
    vaush, _ = apply_spellings(
        vosh,
        [
            Spelling("Vosh", "Vaush", by_owner=False),
            Spelling("VOSH", "V", by_owner=False),
        ],
    )

    assert _texts(out) == ["XA", "AA"]
    assert [r.spelling.wrong for r in replacements] == ["x a", "a a"]
    assert _texts(vaush) == ["Vaush"]


def test_apply_spellings_takes_the_longer_of_wrong_sides_that_differ_only_in_case_folding() -> (
    None
):
    """Greek ``os`` with a final sigma and with a sigma match the same text, so the longer spelling through them wins."""
    final_sigma, sigma, kalo = (
        "\u03bf\u03c2",
        "\u03bf\u03c3",
        "\u03ba\u03b1\u03bb\u03cc",
    )
    words = _words((0.0, 0.5, sigma), (0.6, 1.0, kalo))

    out, replacements = apply_spellings(
        words,
        [
            Spelling(final_sigma, "A", by_owner=False),
            Spelling(f"{sigma} {kalo}", "B", by_owner=False),
        ],
    )

    assert _texts(out) == ["B"]
    assert [r.spelling.right for r in replacements] == ["B"]


def test_apply_spellings_matches_a_wrong_side_of_any_length() -> None:
    """A wrong side of 150 words is matched whole, like a short one."""
    texts = ["example"] * 150 + ["end"]
    words = _words(*((float(i), i + 0.5, t) for i, t in enumerate(texts)))

    out, _ = apply_spellings(
        words, [Spelling(" ".join(["example"] * 150), "E", by_owner=False)]
    )

    assert _texts(out) == ["E", "end"]


def _expected(text: str, spellings: list[Spelling]) -> str:
    """Apply a pass the slow way its contract reads, position by position.

    From the start of the text, the longest wrong side matching as whole
    words at a position, the first listed among equals, is replaced, and
    the search goes on after it.
    """
    patterns = [
        re.compile(
            r"(?<!\w)" + r"\s+".join(map(re.escape, s.wrong.split())) + r"(?!\w)",
            re.IGNORECASE,
        )
        for s in spellings
    ]
    pieces: list[str] = []
    done = at = 0
    while at < len(text):
        found = [
            (m.end(), -i)
            for i, pattern in enumerate(patterns)
            if (m := pattern.match(text, at))
        ]
        if not found:
            at += 1
            continue
        end, i = max(found)
        pieces += [text[done:at], spellings[-i].right]
        done = at = end
    return " ".join("".join([*pieces, text[done:]]).split())


def test_apply_spellings_of_the_editor_match_only_between_the_owners_words() -> None:
    """With random words the owner wrote, the editor's pass reads as its contract on each stretch between them."""
    rng = random.Random(7)
    vocabulary = ["a", "A", "ab", "b", "B.", "a-b", "b,", "Ba", "c", "a'b"]
    for _ in range(3000):
        texts = rng.choices(vocabulary, k=rng.randint(1, 12))
        share = rng.choice([0, 0.25])
        owned = [rng.random() < share for _ in texts]
        words = [
            SpokenWord(
                start=i, end=i + 0.5, text=t, label="v1", by_owner=o, heard=(i, i)
            )
            for i, (t, o) in enumerate(zip(texts, owned, strict=True))
        ]
        spellings = [
            Spelling(
                " ".join(
                    rng.choice(["a", "A", "b", "ab", "ba", "c"])
                    for _ in range(rng.randint(1, 3))
                ),
                f"R{i}",
                by_owner=False,
            )
            for i in range(rng.randint(1, 6))
        ]
        expected: list[str] = []
        stretch: list[str] = []
        for text, by_owner in [*zip(texts, owned, strict=True), ("", True)]:
            if not by_owner:
                stretch.append(text)
                continue
            if stretch:
                expected.append(_expected(" ".join(stretch), spellings))
                stretch = []
            if text:
                expected.append(text)

        out, replacements = apply_spellings(words, spellings)

        assert " ".join(_texts(out)) == " ".join(expected), (texts, owned, spellings)
        assert [w.text for w in out if w.by_owner] == [
            t for t, o in zip(texts, owned, strict=True) if o
        ]
        assert all(
            not w.by_owner
            for r in replacements
            for w in out[r.first : r.first + r.count]
        )


def test_correct_gives_each_place_to_the_first_of_its_four_writers() -> None:
    """The owner's fix, the owner's rule, the episode's fix, the podcast's rule: each only where no earlier one wrote, and none over another's words."""
    words = _words(
        *((float(i), i + 0.5, t) for i, t in enumerate(["a", "b", "c", "d", "e"]))
    )
    layers = Layers(
        remembered=(
            *(Spelling(w, f"{w}-rule", by_owner=False) for w in "abcd"),
            Spelling("d-rule", "stacked", by_owner=False),
            *(Spelling(w, f"{w}-owners-rule", by_owner=True) for w in "ab"),
        ),
        fixes=(
            *(Spelling(w, f"{w}-fix", by_owner=False) for w in "abc"),
            Spelling("a", "a-owners-fix", by_owner=True),
            Spelling("d e", "D E", by_owner=False),
        ),
        moves=(),
        names={},
    )

    out = correct(words, layers, "t")

    assert [(w.text, w.by_owner) for w in out] == [
        ("a-owners-fix", True),
        ("b-owners-rule", True),
        ("c-fix", False),
        ("D", False),
        ("E", False),
    ]


@pytest.mark.parametrize(
    "said,wrong,right,reads",
    [
        ("theverge.com", "theverge", "The Verge", "theverge.com"),
        ("claud.ai", "claud", "Claude", "Claude.ai"),
        ("theverge", "theverge", "The Verge", "The Verge"),
        ("sub.maxstories.net.", "maxstories", "Mac Stories", "sub.maxstories.net."),
        ("blindscom.com", "blindscom.com", "Blinds dot com", "Blinds dot com"),
    ],
)
def test_correct_lets_a_rule_fix_an_address_but_not_split_it(
    said: str, wrong: str, right: str, reads: str
) -> None:
    """A rule that writes one word corrects a web address; one that writes two leaves it whole."""
    layers = Layers(
        remembered=(Spelling(wrong, right, by_owner=False),),
        fixes=(),
        moves=(),
        names={},
    )

    assert " ".join(_texts(correct(_words((0.0, 1.0, said)), layers, "t"))) == reads


@pytest.mark.parametrize(
    "said,wrong,reads",
    [
        (("the", "foo-bar,"), "Foo", "the X-bar,"),
        (("foo-", "bar."), "foo- bar", "X."),
        (("(HASSAN's", "house)"), "hassan's  house", "(X)"),
        (
            ("\u039a\u038c\u03a3\u039c\u039f\u03a3",),
            "\u03ba\u03cc\u03c3\u03bc\u03bf\u03c2",
            "X",
        ),
        (("one", "$", "two"), "$", "one X two"),
        (("bar", "foo"), "foo bar", "bar foo"),
    ],
)
def test_correct_finds_a_remembered_spelling_wherever_it_matches(
    said: tuple[str, ...], wrong: str, reads: str
) -> None:
    """Leaving out the spellings an episode never says loses none that it does."""
    words = _words(*((float(i), i + 1.0, text) for i, text in enumerate(said)))
    layers = Layers(
        remembered=(
            Spelling("never said", "Y", by_owner=False),
            Spelling(wrong, "X", by_owner=False),
        ),
        fixes=(),
        moves=(),
        names={},
    )

    assert " ".join(_texts(correct(words, layers, "t"))) == reads


def test_a_spelling_matches_what_its_key_says_is_the_same() -> None:
    """Dotless i is another letter, and a final sigma a sigma, both in the key and in the words a spelling matches."""
    words = _words(
        (0.0, 1.0, "kirmizi"), (1.0, 2.0, "\u039a\u038c\u03a3\u039c\u039f\u03a3")
    )
    dotless = "k\u0131rm\u0131z\u0131"
    final_sigma = "\u03ba\u03cc\u03c3\u03bc\u03bf\u03c2"

    out, _ = apply_spellings(
        words,
        [
            Spelling(dotless, "red", by_owner=False),
            Spelling(final_sigma, "world", by_owner=False),
        ],
    )

    assert _texts(out) == ["kirmizi", "world"]
    assert spelling_key(dotless) != spelling_key("kirmizi")
    assert spelling_key(final_sigma) == spelling_key(
        "\u039a\u038c\u03a3\u039c\u039f\u03a3"
    )


def test_apply_spellings_rewrites_two_matches_in_one_word_together() -> None:
    """``foo-bar`` with both halves fixed becomes one rewrite of that word, timed by length."""
    words = _words((0.0, 6.0, "foo-bar"), (6.5, 7.0, "baz"))

    bar = Spelling("bar", "BAR", by_owner=False)
    foo = Spelling("foo", "F O", by_owner=False)
    out, replacements = apply_spellings(words, [bar, foo])

    assert [(w.start, w.end, w.text) for w in out] == [
        (0.0, 1.0, "F"),
        (1.0, 6.0, "O-BAR"),
        (6.5, 7.0, "baz"),
    ]
    assert replacements == [
        Replacement(foo, first=0, count=2),
        Replacement(bar, first=0, count=2),
    ]


def test_apply_spellings_refuses_a_fix_with_no_words() -> None:
    """A blank wrong side would match everywhere, so it is an error."""
    with pytest.raises(ValueError):
        apply_spellings(_words((0.0, 1.0, "hi")), [Spelling("  ", "x", by_owner=False)])
