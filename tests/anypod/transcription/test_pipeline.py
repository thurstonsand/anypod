"""Tests for the transcription pipeline's decisions, without any model."""

import math

import numpy as np
import pytest

from anypod.transcription.pipeline import (
    Span,
    chunk_starts,
    chunk_words,
    fill_gaps,
    mean_print,
    merge_voices,
    print_spans,
    renumber,
    speech_gaps,
    voices_to_print,
    words_from_tokens,
)
from anypod.transcripts.raw import RawTurn, RawWord


def _word(start: float, end: float, text: str = "word") -> RawWord:
    return RawWord(start=start, end=end, text=text)


def _turn(start: float, end: float, label: str) -> RawTurn:
    return RawTurn(start=start, end=end, label=label)


# --- chunk_starts ---


@pytest.mark.unit
@pytest.mark.parametrize(
    ("duration", "starts"),
    [
        (130.0, [0.0, 50.0, 100.0]),
        (110.0, [0.0, 50.0]),
        (5.0, [0.0]),
    ],
)
def test_chunk_starts_steps_by_the_chunk_less_its_overlap(
    duration: float, starts: list[float]
) -> None:
    """Chunks start every 50 seconds and stop once the rest is all overlap."""
    assert chunk_starts(duration) == starts


# --- words_from_tokens ---


@pytest.mark.unit
def test_words_from_tokens_joins_tokens_and_times_words_from_the_episode() -> None:
    """A spaced token starts a word, which ends one frame after its last token."""
    words = words_from_tokens(
        [" Hel", "lo,", " world", ".", " "], [0.0, 0.16, 0.8, 1.04, 1.2], offset=100.0
    )

    assert [(w.text, w.start, w.end) for w in words] == [
        ("Hello,", 100.0, pytest.approx(100.24)),
        ("world.", 100.8, pytest.approx(101.12)),
    ]


@pytest.mark.unit
def test_words_from_tokens_starts_a_word_at_an_unspaced_first_token() -> None:
    """The first token starts a word even without a leading space."""
    words = words_from_tokens(["he", "llo"], [2.0, 2.08], offset=0.0)

    assert [w.text for w in words] == ["hello"]


# --- chunk_words ---


@pytest.mark.unit
def test_chunk_words_splits_each_overlap_at_its_midpoint() -> None:
    """A middle chunk keeps words from 5 s after its start to 5 s before its end."""
    words = [_word(t, t + 0.1) for t in (50.0, 54.99, 55.0, 104.99, 105.0)]

    kept = chunk_words(words, index=1, count=3, start=50.0)

    assert [w.start for w in kept] == [55.0, 104.99]


@pytest.mark.unit
def test_chunk_words_first_and_last_chunks_keep_their_outer_edges() -> None:
    """The first chunk keeps from 0 s and the last to the end of the audio."""
    first = chunk_words([_word(0.0, 0.1), _word(55.0, 55.1)], 0, 2, 0.0)
    last = chunk_words([_word(54.0, 54.1), _word(500.0, 500.1)], 1, 2, 50.0)

    assert [w.start for w in first] == [0.0]
    assert [w.start for w in last] == [500.0]


# --- speech_gaps and fill_gaps ---


@pytest.mark.unit
def test_speech_gaps_needs_a_long_blank_that_the_diarizer_hears_as_speech() -> None:
    """Only blanks of 2.5 s or more holding 1 s of diarized speech are taken."""
    words = [
        _word(0.0, 10.0),
        _word(12.4, 12.5),  # 2.4 s blank, full of speech: too short
        _word(15.0, 15.5),  # 2.5 s blank, 1.0 s of speech in overlapping turns
        _word(20.0, 21.0),  # 4.5 s blank, 0.9 s of speech
        _word(30.0, 31.0),  # 9 s blank, no speech
    ]
    turns = [
        _turn(9.0, 12.5, "a"),
        _turn(13.0, 13.5, "a"),
        _turn(13.2, 14.0, "b"),
        _turn(16.0, 16.9, "a"),
    ]

    assert speech_gaps(words, turns) == [(12.5, 15.0)]


@pytest.mark.unit
def test_fill_gaps_adds_only_words_that_start_inside_the_blank() -> None:
    """Words of the second decode outside the blank are already there and dropped."""
    words = [_word(9.0, 10.0, "before"), _word(13.0, 13.5, "after")]
    decoded = [
        _word(9.0, 10.0, "before"),
        _word(10.0, 10.4, "first"),
        _word(12.9, 13.0, "last"),
        _word(13.0, 13.5, "after"),
    ]

    filled = fill_gaps(words, [((10.0, 13.0), decoded)])

    assert [w.text for w in filled] == ["before", "first", "last", "after"]


@pytest.mark.unit
def test_fill_gaps_drops_a_word_already_there_a_frame_apart() -> None:
    """The word after a blank, timed a frame early by the second decode, is not added twice."""
    words = [_word(9.0, 10.0, "before"), _word(13.0, 13.5, "After,")]
    decoded = [_word(11.0, 11.4, "said"), _word(12.96, 13.4, "after")]

    filled = fill_gaps(words, [((10.0, 13.0), decoded)])

    assert [w.text for w in filled] == ["before", "said", "After,"]


# --- merge_voices ---


def _at(degrees: float) -> np.ndarray[tuple[int], np.dtype[np.float64]]:
    return np.array([math.cos(math.radians(degrees)), math.sin(math.radians(degrees))])


@pytest.mark.unit
def test_merge_voices_links_alike_voices_by_average_not_nearest_member() -> None:
    """A voice like one member of a group but unlike the group on average stays apart.

    x and y (cosine 0.64) join. z is 0.5 like y but -0.34 like x, so its
    average with the group, 0.08, is under 0.4; single linkage would join it.
    """
    merged = merge_voices(
        {"x": _at(0), "y": _at(50), "z": _at(110), "w": _at(5)},
        {"x": 10.0, "y": 1.0, "z": 10.0, "w": 10.0},
    )

    assert merged == {"x": "x", "y": "x", "w": "x", "z": "z"}


def _alike(similarity: float) -> np.ndarray[tuple[int], np.dtype[np.float64]]:
    return _at(math.degrees(math.acos(similarity)))


@pytest.mark.unit
@pytest.mark.parametrize(("similarity", "joined"), [(0.54, False), (0.56, True)])
def test_merge_voices_joins_two_main_voices_only_when_alike_by_055(
    similarity: float, joined: bool
) -> None:
    """Two voices that each speak half the time, as alike as two people in one room, stay two."""
    merged = merge_voices(
        {"a": _at(0), "b": _alike(similarity)}, {"a": 100.0, "b": 100.0}
    )

    assert (merged["b"] == "a") is joined


@pytest.mark.unit
@pytest.mark.parametrize(("similarity", "joined"), [(0.39, False), (0.41, True)])
def test_merge_voices_joins_a_minor_voice_to_a_main_one_from_04(
    similarity: float, joined: bool
) -> None:
    """A voice with under 5 % of the speech joins a main voice alike by 0.4."""
    merged = merge_voices(
        {"a": _at(0), "b": _alike(similarity)}, {"a": 100.0, "b": 4.0}
    )

    assert (merged["b"] == "a") is joined


@pytest.mark.unit
def test_merge_voices_stops_a_grown_minor_group_from_joining_a_main_one() -> None:
    """Minor voices that together reach 5 % are a main voice and keep apart from another at 0.44.

    m1 and m2 (cosine 0.9) join first, into a group of 10 % of the speech.
    That group is 0.44 alike to the host on average, which would join a
    minor voice but not a main one.
    """
    host = _at(0)
    angle = math.degrees(math.acos(0.45))
    merged = merge_voices(
        {"host": host, "m1": _at(angle - 12.9), "m2": _at(angle + 12.9)},
        {"host": 90.0, "m1": 4.0, "m2": 6.0},
    )

    assert merged == {"host": "host", "m1": "m1", "m2": "m1"}


# --- renumber ---


@pytest.mark.unit
def test_renumber_names_voices_in_the_order_they_first_speak() -> None:
    """Labels become v1, v2 by first stretch, whatever they were called."""
    turns = [_turn(0, 1, "w01_spk3"), _turn(1, 2, "w00_spk0"), _turn(2, 3, "w01_spk3")]

    assert [t.label for t in renumber(turns)] == ["v1", "v2", "v1"]


# --- voices_to_print ---


@pytest.mark.unit
@pytest.mark.parametrize(
    ("total", "printed"), [(20, {"a": 19, "b": 1}), (21, {"a": 20})]
)
def test_voices_to_print_takes_voices_with_five_percent_of_the_words(
    total: int, printed: dict[str, int]
) -> None:
    """One word in 20 is 5 % and gets a print; one in 21 does not."""
    words = [_word(i, i + 0.5) for i in range(total)]
    turns = [_turn(0, total - 1, "a"), _turn(total - 1, total, "b")]

    assert voices_to_print(words, turns) == printed


# --- print_spans and mean_print ---


@pytest.mark.unit
def test_print_spans_takes_the_middle_of_each_long_enough_stretch() -> None:
    """Stretches under 1.5 s are skipped and long ones give their middle 10 s."""
    turns = [_turn(0, 1.4, "a"), _turn(10, 11.5, "a"), _turn(100, 130, "a")]

    assert print_spans(turns) == [Span(110, 120), Span(10, 11.5)]


@pytest.mark.unit
def test_print_spans_takes_the_forty_longest_stretches() -> None:
    """A voice with more than 40 stretches is printed from its 40 longest."""
    turns = [_turn(i * 100, i * 100 + 2 + i * 0.01, "a") for i in range(45)]

    spans = print_spans(turns)

    assert len(spans) == 40
    assert min(s.start for s in spans) == 500


@pytest.mark.unit
def test_mean_print_averages_unit_embeddings_to_a_unit_print() -> None:
    """Each embedding counts the same whatever its length."""
    vector = mean_print([[3.0, 0.0], [0.0, 0.5]])

    assert vector.tolist() == pytest.approx([math.sqrt(0.5), math.sqrt(0.5)])
