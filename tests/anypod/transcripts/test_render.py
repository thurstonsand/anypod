"""Tests for rendering anypod's raw transcript as sentences, and as WebVTT."""

import pytest

from anypod.db.types import AS_TRANSCRIBED, Layers, Move, Spelling
from anypod.transcripts.raw import RawTranscript, RawTurn, RawWord, speaker_labels
from anypod.transcripts.render import render
from anypod.transcripts.transcript import TranscriptKind, Word
from anypod.transcripts.webvtt import to_webvtt


def _raw(words: list[RawWord], turns: list[RawTurn]) -> RawTranscript:
    return RawTranscript(
        version=1,
        duration=600.0,
        models={"transcriber": "test"},
        words=words,
        turns=turns,
        voices=[],
    )


def _w(start: float, text: str, end: float | None = None) -> RawWord:
    return RawWord(start=start, end=start + 0.3 if end is None else end, text=text)


def _t(start: float, end: float, label: str) -> RawTurn:
    return RawTurn(start=start, end=end, label=label)


# --- speaker_labels ---


@pytest.mark.unit
def test_speaker_labels_takes_the_turn_that_overlaps_a_word_most() -> None:
    """A word spanning two turns belongs to the one it overlaps more."""
    words = [_w(4.8, "straddles", end=5.6)]
    turns = [_t(0.0, 5.0, "a"), _t(5.0, 9.0, "b")]

    assert speaker_labels(words, turns) == ["b"]


@pytest.mark.unit
def test_speaker_labels_takes_a_turn_within_a_second_or_none() -> None:
    """A word outside every turn takes one that ends within a second, else nobody."""
    words = [_w(10.8, "near"), _w(20.0, "far")]
    turns = [_t(5.0, 10.0, "a")]

    assert speaker_labels(words, turns) == ["a", None]


@pytest.mark.unit
def test_speaker_labels_finds_the_nearest_turn_behind_shorter_overlapping_ones() -> (
    None
):
    """A long turn that ends just before a word wins over later, shorter turns inside it."""
    words = [_w(10.5, "after")]
    turns = [_t(0.0, 10.0, "a"), _t(1.0, 2.0, "b"), _t(3.0, 4.0, "b")]

    assert speaker_labels(words, turns) == ["a"]


# --- render ---


@pytest.mark.unit
def test_render_numbers_speakers_in_order_of_first_appearance() -> None:
    """The first voice heard is Speaker 1, whatever the diarizer called it."""
    raw = _raw(
        [_w(0.0, "Hi."), _w(1.0, "Hello."), _w(2.0, "Again.")],
        [_t(0.0, 0.5, "v7"), _t(0.9, 1.5, "v2"), _t(1.9, 2.5, "v7")],
    )

    transcript = render(raw, AS_TRANSCRIBED)

    assert transcript.kind == TranscriptKind.ANYPOD
    assert transcript.tenths
    assert [(s.speaker, s.text) for s in transcript.sentences] == [
        ("Speaker 1", "Hi."),
        ("Speaker 2", "Hello."),
        ("Speaker 1", "Again."),
    ]


@pytest.mark.unit
def test_render_leaves_words_the_diarizer_gave_nobody_without_a_speaker() -> None:
    """Words outside every turn form a sentence with no speaker."""
    raw = _raw(
        [_w(0.0, "Mine"), _w(0.4, "now"), _w(30.0, "lost"), _w(30.4, "words")],
        [_t(0.0, 1.0, "v1")],
    )

    sentences = render(raw, AS_TRANSCRIBED).sentences

    assert [(s.speaker, s.text) for s in sentences] == [
        ("Speaker 1", "Mine now"),
        (None, "lost words"),
    ]


@pytest.mark.unit
def test_render_numbers_only_labels_with_a_share_of_the_words() -> None:
    """Labels under 0.3 % of the words have no speaker, but still end sentences."""
    words = [_w(i * 0.02, "w", end=i * 0.02 + 0.01) for i in range(1000)]
    turns = [
        _t(0.0, 0.015, "frag1"),
        _t(0.02, 0.035, "frag2"),
        _t(0.04, 19.975, "main"),
        _t(19.975, 20.1, "frag1"),
    ]

    sentences = render(_raw(words, turns), AS_TRANSCRIBED).sentences

    assert [(s.speaker, len(s.text.split())) for s in sentences] == [
        (None, 1),
        (None, 1),
        ("Speaker 1", 997),
        (None, 1),
    ]


@pytest.mark.unit
def test_render_ends_a_sentence_at_its_punctuation_or_a_change_of_speaker() -> None:
    """Punctuation and a new speaker both end a sentence; an abbreviation does not."""
    raw = _raw(
        [
            _w(0.0, "Ask"),
            _w(0.4, "Dr."),
            _w(0.8, "Lee"),
            _w(1.2, "today."),
            _w(1.6, "Then"),
            _w(2.0, "go"),
            _w(2.4, "No"),
        ],
        [_t(0.0, 2.3, "a"), _t(2.3, 3.0, "b")],
    )

    sentences = render(raw, AS_TRANSCRIBED).sentences

    assert [s.text for s in sentences] == ["Ask Dr. Lee today.", "Then go", "No"]


@pytest.mark.unit
def test_render_cuts_a_sentence_without_punctuation_at_thirty_seconds() -> None:
    """One speaker talking unpunctuated still reads as sentences."""
    raw = _raw(
        [_w(float(t), "and") for t in range(0, 65, 5)],
        [_t(0.0, 70.0, "a")],
    )

    starts = [s.start for s in render(raw, AS_TRANSCRIBED).sentences]

    assert starts == [0.0, 30.0, 60.0]


@pytest.mark.unit
def test_render_times_sentences_to_tenths_and_keeps_each_words_times() -> None:
    """Sentences round to tenths and end by the next one's start; words keep theirs."""
    raw = _raw(
        [
            RawWord(start=1.04, end=1.36, text="One"),
            RawWord(start=1.44, end=2.12, text="two."),
            RawWord(start=2.06, end=2.5, text="Three."),
        ],
        [_t(0.0, 3.0, "a")],
    )

    first, second = render(raw, AS_TRANSCRIBED).sentences

    assert (first.start, first.end) == (1.0, 2.1)
    assert (second.start, second.end) == (2.1, 2.5)
    assert first.words == (Word(1.04, 1.36, "One"), Word(1.44, 2.12, "two."))


@pytest.mark.unit
def test_render_of_an_empty_transcript_has_no_sentences() -> None:
    """An episode with no speech renders to no sentences."""
    assert render(_raw([], []), AS_TRANSCRIBED).sentences == ()


@pytest.mark.unit
def test_render_names_voices_and_keeps_the_numbers_of_the_others() -> None:
    """A named voice reads as its name; an unnamed one keeps the number it had."""
    raw = _raw(
        [_w(0.0, "Hi."), _w(1.0, "Hello."), _w(2.0, "Again.")],
        [_t(0.0, 0.5, "v7"), _t(0.9, 1.5, "v2"), _t(1.9, 2.5, "v9")],
    )
    layers = Layers(remembered=(), fixes=(), moves=(), names={"v7": "Nilay Patel"})

    sentences = render(raw, layers).sentences

    assert [s.speaker for s in sentences] == ["Nilay Patel", "Speaker 2", "Speaker 3"]


@pytest.mark.unit
def test_render_gives_moved_words_to_their_label_and_its_name_and_keeps_every_number() -> (
    None
):
    """A later move wins over an earlier one, names apply after, and numbers stay the diarizer's."""
    raw = _raw(
        [_w(0.0, "Hi."), _w(1.0, "Hello."), _w(2.0, "Again.")],
        [_t(0.0, 0.5, "v7"), _t(0.9, 1.5, "v2"), _t(1.9, 2.5, "v9")],
    )
    layers = Layers(
        remembered=(),
        fixes=(),
        moves=(
            Move(0, 1, "v9", raw.digest),
            Move(0, 0, "v2", raw.digest),
            Move(2, 2, "v7", raw.digest),
        ),
        names={"v7": "Nilay Patel"},
    )

    sentences = render(raw, layers).sentences

    assert [(s.speaker, s.text) for s in sentences] == [
        ("Speaker 2", "Hi."),
        ("Speaker 3", "Hello."),
        ("Nilay Patel", "Again."),
    ]


@pytest.mark.unit
def test_render_applies_no_move_made_on_another_transcript_of_the_episode() -> None:
    """A redo's words, as many as before, read as diarized until the old moves are gone."""
    turns = [_t(0.0, 0.5, "v7"), _t(0.9, 1.5, "v2")]
    old = _raw([_w(0.0, "Hi."), _w(1.0, "Hello.")], turns)
    new = _raw([_w(0.0, "Hey."), _w(1.0, "Hello.")], turns)
    layers = Layers(
        remembered=(), fixes=(), moves=(Move(0, 0, "v2", old.digest),), names={}
    )

    assert [(s.speaker, s.text) for s in render(old, layers).sentences] == [
        ("Speaker 2", "Hi."),
        ("Speaker 2", "Hello."),
    ]
    assert [(s.speaker, s.text) for s in render(new, layers).sentences] == [
        ("Speaker 1", "Hey."),
        ("Speaker 2", "Hello."),
    ]


@pytest.mark.unit
def test_render_applies_remembered_spellings_then_each_batch_of_fixes() -> None:
    """A batch of fixes reads the text the remembered spellings and earlier batches left."""
    raw = _raw(
        [_w(0.0, "Peace"), _w(0.4, "go"), _w(0.8, "and"), _w(1.2, "Hassan.")],
        [_t(0.0, 2.0, "v1")],
    )
    layers = Layers(
        remembered=(Spelling("Hassan", "Hasan", by_owner=False),),
        fixes=(
            (Spelling("Peace go", "Pisco", by_owner=False),),
            (Spelling("Pisco and Hasan", "x", by_owner=False),),
        ),
        moves=(),
        names={},
    )

    (sentence,) = render(raw, layers).sentences

    assert sentence.text == "x."
    assert sentence.words == (Word(0.0, 1.5, "x."),)


@pytest.mark.unit
def test_render_ends_sentences_at_the_punctuation_a_fix_leaves() -> None:
    """Sentences are cut after the fixes, so a fix that adds a full stop ends one."""
    raw = _raw(
        [_w(0.0, "Ask"), _w(0.4, "Avi"), _w(0.8, "then"), _w(1.2, "go")],
        [_t(0.0, 2.0, "v1")],
    )
    layers = Layers(
        remembered=(),
        fixes=((Spelling("Avi then", "Avi. Then", by_owner=False),),),
        moves=(),
        names={},
    )

    sentences = render(raw, layers).sentences

    assert [s.text for s in sentences] == ["Ask Avi.", "Then go"]


# --- to_webvtt ---


@pytest.mark.unit
def test_to_webvtt_names_each_cues_speaker_and_splits_long_sentences() -> None:
    """A 20-word sentence becomes two cues of ten, each with its speaker."""
    words = [_w(i * 0.5, f"w{i}") for i in range(19)] + [_w(9.5, "end.")]
    raw = _raw(words, [_t(0.0, 10.0, "a")])

    vtt = to_webvtt(render(raw, AS_TRANSCRIBED))

    assert vtt == (
        "WEBVTT\n\n"
        "00:00:00.000 --> 00:00:04.800\n"
        "<v Speaker 1>w0 w1 w2 w3 w4 w5 w6 w7 w8 w9\n\n"
        "00:00:05.000 --> 00:00:09.800\n"
        "<v Speaker 1>w10 w11 w12 w13 w14 w15 w16 w17 w18 end.\n"
    )


@pytest.mark.unit
def test_to_webvtt_escapes_text_and_leaves_unattributed_cues_bare() -> None:
    """Markup in a word is escaped, and a cue nobody said has no voice span."""
    raw = _raw([_w(0.0, "<b>&"), _w(0.4, "co.")], [])

    vtt = to_webvtt(render(raw, AS_TRANSCRIBED))

    assert vtt == "WEBVTT\n\n00:00:00.000 --> 00:00:00.700\n&lt;b&gt;&amp; co.\n"


@pytest.mark.unit
def test_to_webvtt_times_cues_from_their_words_to_the_millisecond() -> None:
    """A one-word sentence shorter than a tenth still lasts as long as its word."""
    raw = _raw(
        [RawWord(start=0.16, end=0.24, text="Hi."), _w(1.0, "Bye.")],
        [_t(0.0, 2.0, "a")],
    )

    vtt = to_webvtt(render(raw, AS_TRANSCRIBED))

    assert "00:00:00.160 --> 00:00:00.240\n<v Speaker 1>Hi." in vtt
