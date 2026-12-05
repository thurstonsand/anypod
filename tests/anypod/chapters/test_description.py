"""Tests for reading the creator's chapters from an episode's description."""

import pytest

from anypod.chapters.description import CreatorChapter, creator_chapters


@pytest.mark.unit
def test_a_list_from_0_00_with_three_ascending_entries_is_read_in_its_forms() -> None:
    """Times before or after titles, in brackets or not, with separators, under a heading, among other text."""
    description = """Nilay talks to Jon Favreau about politics.

Chapters:
(0:00) Intro
2:16 - Why Democrats won the midterms
Politics vs. culture 16:03
1:02:03 | Inside Crooked Media

Links: https://example.com 4:00 isn't a chapter."""

    assert creator_chapters(description, 4000) == [
        CreatorChapter(0, "Intro"),
        CreatorChapter(136, "Why Democrats won the midterms"),
        CreatorChapter(963, "Politics vs. culture"),
        CreatorChapter(3723, "Inside Crooked Media"),
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    "description",
    [
        "0:05 Intro\n2:16 Topic\n16:03 Another",
        "0:00 Intro\n2:16 Topic",
        "0:00 Intro\nThe second topic is about tariffs.\n2:16 Topic\n16:03 Another",
        "Recorded on 0:00 at the studio.",
        None,
    ],
)
def test_a_list_not_from_0_00_or_under_three_entries_or_broken_by_text_gives_none(
    description: str | None,
) -> None:
    """YouTube's rule: it starts at 0:00, and three entries in one run of lines."""
    assert creator_chapters(description, 4000) == []


@pytest.mark.unit
def test_an_entry_out_of_order_or_past_the_end_is_left_out() -> None:
    """A creator's typo drops that entry, not the rest of the list."""
    description = (
        "0:00 Intro\n14:11 A\n14:10 Typo\n14:51 B\n15:34 C\n2:00:00 Past the end"
    )

    assert [c.title for c in creator_chapters(description, 3600)] == [
        "Intro",
        "A",
        "B",
        "C",
    ]


@pytest.mark.unit
def test_a_patreon_description_is_read_through_its_html() -> None:
    """Patreon stores HTML: paragraphs and line breaks are lines, and entities are text."""
    description = (
        "<p>This week:</p><p>0:00 Intro<br>3:30 Q&amp;A<br/>"
        "<strong>10:00</strong> Outro</p>"
    )

    assert creator_chapters(description, 3600) == [
        CreatorChapter(0, "Intro"),
        CreatorChapter(210, "Q&A"),
        CreatorChapter(600, "Outro"),
    ]
