"""Tests for the chapters the editor writes: the creator's as the start, changed by ``add_chapter`` and ``mark_ad``."""

import math

import pytest

from anypod.chapters.description import CreatorChapter
from anypod.chapters.draft import (
    ChapterDraft,
    Counts,
    Outcome,
    Whose,
    creator_only,
    long_enough,
)
from anypod.db.types import Chapter
from anypod.editor.chapters_prompt import chapter_reply
from anypod.transcripts.transcript import Sentence, Transcript, TranscriptKind, Word

EVERYTHING = (-math.inf, math.inf)


def _transcript(
    times: list[float], words: dict[float, str] | None = None
) -> Transcript:
    """One speaker saying ``w<time>`` at each time, or the word ``words`` gives for it."""
    timed = tuple(
        Word(t, t + 0.5, (words or {}).get(t, f"w{t:g}")) for t in sorted(times)
    )
    sentence = Sentence(
        timed[0].start, timed[-1].end, "Nilay", " ".join(w.text for w in timed), timed
    )
    return Transcript(kind=TranscriptKind.ANYPOD, tenths=True, sentences=(sentence,))


def _draft(
    creators: list[tuple[float, str]],
    times: list[float] | None = None,
    words: dict[float, str] | None = None,
) -> ChapterDraft:
    times = [float(t) for t in range(300)] if times is None else times
    return ChapterDraft(
        _transcript(times, words),
        max(times) + 1,
        [CreatorChapter(start, title) for start, title in creators],
        "The episode",
    )


def _listed(draft: ChapterDraft) -> list[tuple[float, str, Whose]]:
    return [(s.start, s.title, s.whose) for s in draft.shown() if s.published]


@pytest.mark.unit
def test_the_creators_chapters_start_in_place_and_one_replaced_is_the_creators_changed() -> (
    None
):
    """Replacing moves a creator's chapter to the right word, keeps it the creator's, and counts it moved."""
    draft = _draft([(0, "Intro"), (100, "Politics vs. culture")])
    assert _listed(draft) == [
        (0, "Intro", Whose.CREATOR),
        (100, "Politics vs. culture", Whose.CREATOR),
    ]

    result = draft.add_chapter("w95 w96", "Politics vs. culture", "0:01:40", EVERYTHING)

    assert (result.outcome, result.start) == (Outcome.ADDED, 95)
    assert result.replaced is not None and result.replaced.start == 100
    assert _listed(draft) == [
        (0, "Intro", Whose.CREATOR),
        (95, "Politics vs. culture", Whose.CHANGED),
    ]
    assert draft.counts() == Counts(
        chapters=2, creators=2, moved=1, added=0, sponsors=()
    )
    assert draft.chapters()[1] == Chapter(
        start=95,
        title="Politics vs. culture",
        ad=False,
        resumed=False,
        creator_start=100,
        creator_title="Politics vs. culture",
    )


@pytest.mark.unit
def test_a_chapter_within_10_seconds_of_another_is_refused_and_one_further_is_yours() -> (
    None
):
    """Ten seconds either side of a chapter's start is too near; replacing it is how to move it."""
    draft = _draft([(0, "Intro"), (100, "Topic")])

    near = draft.add_chapter("w91", "Too near", None, EVERYTHING)
    far = draft.add_chapter("w130", "Tariffs", None, EVERYTHING)

    assert near.outcome == Outcome.TOO_CLOSE
    assert near.near is not None and near.near.title == "Topic"
    assert far.outcome == Outcome.ADDED
    assert _listed(draft)[-1] == (130, "Tariffs", Whose.YOURS)
    assert draft.counts().added == 1


@pytest.mark.unit
def test_an_ad_pushes_the_chapters_whose_starts_it_covers_to_its_end() -> None:
    """Two creator's chapters inside an ad both move to its end, where the later one is published."""
    draft = _draft([(0, "Intro"), (60, "Squarespace Ad"), (70, "Tariffs")])

    result = draft.mark_ad("w58", "w75", "Squarespace", None, EVERYTHING)

    assert (result.outcome, result.start, result.end) == (Outcome.ADDED, 58, 76)
    assert [s.title for s in result.pushed] == ["Tariffs"]
    assert _listed(draft) == [
        (0, "Intro", Whose.CREATOR),
        (58, "Ad: Squarespace", Whose.YOURS),
        (76, "Tariffs", Whose.CREATOR),
    ]


@pytest.mark.unit
def test_an_ad_covers_a_start_with_nothing_said_between_it_and_the_ad() -> None:
    """A creator's chapter written in the silence before an ad starts at the ad's end."""
    times = [float(t) for t in [*range(50), *range(60, 200)]]
    draft = _draft([(0, "Intro"), (52, "Tariffs")], times)

    draft.mark_ad("w60", "w80", "Squarespace", None, EVERYTHING)

    assert _listed(draft) == [
        (0, "Intro", Whose.CREATOR),
        (60, "Ad: Squarespace", Whose.YOURS),
        (81, "Tariffs", Whose.CREATOR),
    ]


@pytest.mark.unit
def test_the_chapter_an_ad_interrupts_resumes_after_it_unless_nothing_is_said() -> None:
    """The resumed chapter keeps the title and whose of the one interrupted; one with no words is not published."""
    draft = _draft([(0, "Intro"), (200, "Tariffs")])

    draft.mark_ad("w100", "w129", "Comcast Business", None, EVERYTHING)

    assert _listed(draft) == [
        (0, "Intro", Whose.CREATOR),
        (100, "Ad: Comcast Business", Whose.YOURS),
        (130, "Intro", Whose.CREATOR),
        (200, "Tariffs", Whose.CREATOR),
    ]
    assert draft.counts() == Counts(
        chapters=4, creators=3, moved=0, added=0, sponsors=("Comcast Business",)
    )
    assert draft.chapters()[2].resumed

    silent = [float(t) for t in [*range(130), *range(140, 200)]]
    quiet = _draft([(0, "Intro"), (135, "Tariffs")], silent)
    quiet.mark_ad("w100", "w129", "Comcast Business", None, EVERYTHING)
    assert [title for _, title, _ in _listed(quiet)] == [
        "Intro",
        "Ad: Comcast Business",
        "Tariffs",
    ]


@pytest.mark.unit
def test_a_chapter_the_editor_starts_just_after_an_ad_takes_the_resumed_ones_place() -> (
    None
):
    """Within 10 seconds of the ad's end it starts at that end, so no sliver of the old chapter is left."""
    draft = _draft([(0, "Intro")])
    draft.mark_ad("w100", "w129", "Comcast Business", None, EVERYTHING)

    result = draft.add_chapter("w133 w134", "Tariffs", None, EVERYTHING)

    assert (result.outcome, result.start) == (Outcome.ADDED, 130)
    assert [title for _, title, _ in _listed(draft)] == [
        "Intro",
        "Ad: Comcast Business",
        "Tariffs",
    ]


@pytest.mark.unit
def test_an_ad_replaces_a_creators_chapter_named_for_its_sponsor() -> None:
    """The ad takes the creator's sponsor chapter's place and records it; other ads may not overlap it."""
    draft = _draft([(0, "Intro"), (100, "Firefox Ad"), (140, "Tariffs")])

    result = draft.mark_ad("w101", "w139", "Firefox", "0:01:40", EVERYTHING)
    overlap = draft.mark_ad("w120", "w150", "Shopify", None, EVERYTHING)
    short = draft.mark_ad("w200", "w205", "Shopify", None, EVERYTHING)

    assert result.outcome == Outcome.ADDED
    assert result.replaced is not None and result.replaced.title == "Firefox Ad"
    assert [title for _, title, _ in _listed(draft)] == [
        "Intro",
        "Ad: Firefox",
        "Tariffs",
    ]
    assert draft.chapters()[1].creator_title == "Firefox Ad"
    assert (overlap.outcome, short.outcome, short.seconds) == (
        Outcome.OVERLAPS,
        Outcome.TOO_SHORT,
        6,
    )


@pytest.mark.unit
def test_a_chapter_replacing_an_ad_is_kept_10_seconds_from_the_chapters_the_ad_pushed() -> (
    None
):
    """Without the ad, the chapter it pushed goes back to its own start, which the gap is judged from; a refusal leaves the ad."""
    draft = _draft([(0, "Intro"), (110, "Tariffs")])
    draft.mark_ad("w100", "w129", "Comcast Business", None, EVERYTHING)
    assert (130, "Tariffs", Whose.CREATOR) in _listed(draft)

    refused = draft.add_chapter("w115", "Tariffs explained", "0:01:40", EVERYTHING)
    added = draft.add_chapter("w125", "Tariffs explained", "0:01:40", EVERYTHING)

    assert refused.outcome == Outcome.TOO_CLOSE
    assert refused.near is not None and refused.near.start == 110
    assert added.outcome == Outcome.ADDED
    assert _listed(draft) == [
        (0, "Intro", Whose.CREATOR),
        (110, "Tariffs", Whose.CREATOR),
        (125, "Tariffs explained", Whose.YOURS),
    ]


@pytest.mark.unit
def test_a_replaces_that_names_no_chapter_gives_the_nearest() -> None:
    """The time is compared as the editor saw it, to the second."""
    draft = _draft([(0, "Intro"), (136, "Why Democrats won the midterms")])

    result = draft.add_chapter("w130", "Midterms", "0:02:15", EVERYTHING)

    assert (result.outcome, result.asked) == (Outcome.NO_SUCH_CHAPTER, "0:02:15")
    assert result.near is not None and result.near.start == 136


@pytest.mark.unit
def test_first_words_are_found_only_in_the_parts_read_and_a_repeat_by_the_part_being_read() -> (
    None
):
    """Words in a part not yet sent are not there; words said twice mean the one in the part being read."""
    draft = _draft(
        [(0, "Intro")],
        words={50.0: "hello", 51.0: "there", 250.0: "hello", 251.0: "there"},
    )

    unread = draft.add_chapter("w280", "Later", None, (-math.inf, 200))
    repeated = draft.add_chapter("hello there", "Greeting", None, (-math.inf, 300))
    in_part = draft.add_chapter("hello there", "Greeting", None, (200, 300))

    assert unread.outcome == Outcome.NOT_FOUND
    assert (repeated.outcome, repeated.count) == (Outcome.REPEATED, 2)
    assert (in_part.outcome, in_part.start) == (Outcome.ADDED, 250)


@pytest.mark.unit
def test_an_ads_last_words_must_follow_its_first_within_1200_words() -> None:
    """Last words further on, or not there, mark nothing."""
    draft = _draft([], [float(t) for t in range(1500)])

    far = draft.mark_ad("w10", "w1300", "Squarespace", None, EVERYTHING)

    assert far.outcome == Outcome.TOO_FAR
    assert draft.chapters() == []


@pytest.mark.unit
def test_the_first_published_chapter_starts_at_0() -> None:
    """Where the creator gave none, the editor's first chapter covers the episode's start."""
    draft = _draft([])

    draft.add_chapter("w5", "Cold open", None, EVERYTHING)

    assert _listed(draft) == [(0, "Cold open", Whose.YOURS)]


@pytest.mark.unit
def test_a_creators_chapter_moves_at_most_60_seconds_from_where_the_creator_started_it() -> (
    None
):
    """Measured from the creator's start even after an earlier move; a retitle in place, an ad and the editor's own chapters are not limited."""
    draft = _draft([(0, "Intro"), (100, "Tariffs")])

    first = draft.add_chapter("w150", "Tariffs", "0:01:40", EVERYTHING)
    again = draft.add_chapter("w170", "Tariffs", "0:02:30", EVERYTHING)
    back = draft.add_chapter("w39", "Tariffs", "0:02:30", EVERYTHING)
    retitled = draft.add_chapter("w150", "Tariffs explained", "0:02:30", EVERYTHING)
    ours = draft.add_chapter("w250", "Mailbag", None, EVERYTHING)
    moved_ours = draft.add_chapter("w200", "Mailbag", "0:04:10", EVERYTHING)

    assert first.outcome == Outcome.ADDED
    assert (again.outcome, again.seconds, again.creator) == (
        Outcome.MOVED_TOO_FAR,
        70,
        CreatorChapter(100, "Tariffs"),
    )
    assert (back.outcome, back.seconds) == (Outcome.MOVED_TOO_FAR, 61)
    assert retitled.outcome == Outcome.ADDED
    assert (ours.outcome, moved_ours.outcome) == (Outcome.ADDED, Outcome.ADDED)
    assert _listed(draft) == [
        (0, "Intro", Whose.CREATOR),
        (150, "Tariffs explained", Whose.CHANGED),
        (200, "Mailbag", Whose.YOURS),
    ]


@pytest.mark.unit
def test_a_move_past_60_seconds_is_answered_with_the_creators_start() -> None:
    """The reply names how far, the creator's start and title, and the limit."""
    draft = _draft(
        [(0, "Intro"), (1424, "Trump Accepting the Results")],
        [float(t) for t in range(1600)],
    )

    result = draft.add_chapter(
        "w1022", "Trump Accepting the Results", "0:23:44", EVERYTHING
    )

    assert chapter_reply([result]) == (
        'Not added: that is 402 seconds from 0:23:44, where the creator started "Trump '
        "Accepting the Results\". A creator's chapter moves at most 60 seconds."
    )
    assert [s.start for s in draft.shown()] == [0, 1424]


@pytest.mark.unit
def test_the_first_chapter_is_moved_or_retitled_against_where_the_others_start() -> (
    None
):
    """Without it, the next chapter is not taken to start at 0: moving it onto that one is refused, retitling it in place is not."""
    draft = _draft([(0, "Intro"), (60, "Interview"), (120, "Outro")])

    onto = draft.add_chapter("w60", "Intro", "0:00:00", EVERYTHING)
    retitled = draft.add_chapter("w0", "Welcome", "0:00:00", EVERYTHING)

    assert onto.outcome == Outcome.TOO_CLOSE
    assert onto.near is not None and onto.near.title == "Interview"
    assert retitled.outcome == Outcome.ADDED
    assert _listed(draft) == [
        (0, "Welcome", Whose.CHANGED),
        (60, "Interview", Whose.CREATOR),
        (120, "Outro", Whose.CREATOR),
    ]


@pytest.mark.unit
def test_talk_no_chapter_covers_is_published_under_the_episodes_title_around_an_ad() -> (
    None
):
    """An ad with no chapter before it keeps both its ends."""
    draft = _draft([])

    draft.mark_ad("w100", "w119", "Squarespace", None, EVERYTHING)

    assert [(c.start, c.title, c.ad, c.resumed) for c in draft.chapters()] == [
        (0, "The episode", False, False),
        (100, "Ad: Squarespace", True, False),
        (120, "The episode", False, True),
    ]
    assert draft.counts() == Counts(
        chapters=3, creators=0, moved=0, added=2, sponsors=("Squarespace",)
    )


@pytest.mark.unit
def test_a_chapter_under_10_seconds_is_not_published_unless_it_is_the_first() -> None:
    """Its time joins the chapter before it; the editor still sees it."""
    draft = _draft([(0, "Intro"), (5, "Cold open"), (100, "Tariffs"), (200, "Mailbag")])
    draft.mark_ad("w104", "w194", "Comcast Business", None, EVERYTHING)

    assert (195, "Tariffs", Whose.CREATOR) in _listed(draft)
    assert [(c.start, c.title) for c in draft.chapters()] == [
        (0, "Intro"),
        (5, "Cold open"),
        (104, "Ad: Comcast Business"),
        (200, "Mailbag"),
    ]
    assert draft.counts().chapters == 4
    assert [
        (c.start, c.title)
        for c in creator_only(
            [
                CreatorChapter(0, "Intro"),
                CreatorChapter(3, "Hi"),
                CreatorChapter(9, "Talk"),
            ],
            15,
        )
    ] == [(0, "Intro"), (3, "Hi")]


@pytest.mark.unit
def test_a_creators_chapter_an_ad_pushed_is_retitled_where_it_shows() -> None:
    """The retitle moves nothing, so the 60-second limit does not refuse it, and the ad still pushes it."""
    draft = _draft([(0, "Intro"), (100, "Tariffs")])
    draft.mark_ad("w90", "w179", "Comcast Business", None, EVERYTHING)

    result = draft.add_chapter("w180", "Tariffs and trade", "0:03:00", EVERYTHING)

    assert (result.outcome, result.start) == (Outcome.ADDED, 180)
    assert (180, "Tariffs and trade", Whose.CHANGED) in _listed(draft)


@pytest.mark.unit
def test_a_published_chapter_resumes_only_a_topic_published_before_its_ad() -> None:
    """After an opening ad, or after the topic before the ad was too short to publish, the chapter is not a resumed one."""
    opening = _draft([])
    opening.mark_ad("w0", "w19", "Squarespace", None, EVERYTHING)
    pruned = _draft([(0, "Intro"), (100, "Interview")])
    pruned.mark_ad("w105", "w124", "Squarespace", None, EVERYTHING)

    assert [(c.start, c.title, c.resumed) for c in opening.chapters()] == [
        (0, "Ad: Squarespace", False),
        (20, "The episode", False),
    ]
    assert [
        (c.start, c.title, c.resumed, c.creator_start) for c in pruned.chapters()
    ] == [
        (0, "Intro", False, 0),
        (105, "Ad: Squarespace", False, None),
        (125, "Interview", False, 100),
    ]


@pytest.mark.unit
def test_a_chapter_of_exactly_10_seconds_between_float_times_is_kept() -> None:
    """22.3 to 32.3 is 9.999999999999996 in floats, and still 10 seconds."""
    assert long_enough([0.0, 22.3, 32.3], 100.0) == [True, True, True]
    assert long_enough([0.0, 22.3, 32.2], 100.0) == [True, False, True]
