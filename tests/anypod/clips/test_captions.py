"""Tests for the caption script: what libass is told to draw, and when."""

import re

import pytest

from anypod.clips.captions import POP_IN, caption_script
from anypod.db.types import ClipCaptions
from anypod.transcripts import Sentence, Transcript, TranscriptKind, Word


def _anypod(*sentences: tuple[str | None, list[Word]]) -> Transcript:
    """Make anypod's transcript of sentences, each a speaker and its timed words."""
    return Transcript(
        kind=TranscriptKind.ANYPOD,
        tenths=True,
        sentences=tuple(
            Sentence(
                start=words[0].start,
                end=words[-1].end,
                speaker=speaker,
                text=" ".join(word.text for word in words),
                words=tuple(words),
            )
            for speaker, words in sentences
        ),
    )


def _events(script: str) -> list[tuple[str, str, str]]:
    """Read each event of a script as its start, end and text."""
    events: list[tuple[str, str, str]] = []
    for line in script.split("[Events]\n", 1)[1].splitlines()[1:]:
        if line:
            assert line.startswith("Dialogue: 0,"), line
            _, start, end, *_, text = line.split(",", 9)
            events.append((start, end, text))
    return events


_OUR_TAGS = re.compile(
    re.escape(POP_IN) + r"|\{\\c&H[0-9A-F]{6}&\}|\{\\fs\d+\\c&H[0-9A-F]{6}&\}|\{\\r\}"
)

HOSTILE = [
    "{\\fs200}big",
    "back\\slash\\",
    "\\n",
    "\\h\\N",
    "}{",
    "tab\there",
    "line\nDialogue: 0,0:00:00.00,9:00:00.00,Caption,,0,0,0,,INJECTED",
    '"quoted"',
    "colon:percent%",
    "nul\x00bell\x07",
    "lone\ud800surrogate",
    "para\u2028graph",
]


@pytest.mark.unit
@pytest.mark.parametrize(
    "captions", [ClipCaptions.HIGHLIGHT, ClipCaptions.SPEAKERS, ClipCaptions.POP]
)
def test_transcript_text_reaches_libass_as_plain_text(captions: ClipCaptions) -> None:
    """No transcript text adds a line to the script or a tag, a line break or an escape to an event.

    Unescaping what is left after taking out the script's own tags gives back
    every word, with its white space flattened and its control characters gone.
    """
    words = [Word(i * 0.4, i * 0.4 + 0.3, text) for i, text in enumerate(HOSTILE)]
    transcript = _anypod(("Speaker {\\b1}\n2", words))

    script = caption_script(captions, transcript, 0, 10, 1280, 720, shaded=False)

    breaks = 2 if captions == ClipCaptions.SPEAKERS else 0
    shown: list[str] = []
    for _, _, text in _events(script):
        assert text.count("\\N") <= breaks, text
        bare = _OUR_TAGS.sub(" ", text).replace("\\N", " ")
        assert not re.search(r"(?<!\\)[{}]", bare), text
        assert not re.search(r"\\[^{}\u200b]", bare), text
        shown.append(
            bare.replace("\\{", "{").replace("\\}", "}").replace("\\\u200b", "\\")
        )
    every = " ".join(shown)
    for text in HOSTILE:
        kept = "".join(char for char in text if char not in "\x00\x07\ud800")
        assert " ".join(kept.split()).upper().strip(",") in every.upper(), text


@pytest.mark.unit
@pytest.mark.parametrize(
    ("captions", "width", "height", "size"),
    [
        (ClipCaptions.HIGHLIGHT, 1280, 720, 120),
        (ClipCaptions.HIGHLIGHT, 720, 720, 68),
        (ClipCaptions.HIGHLIGHT, 1280, 240, 120),
        (ClipCaptions.POP, 1280, 720, 155),
        (ClipCaptions.POP, 720, 720, 88),
        (ClipCaptions.POP, 1280, 240, 155),
        (ClipCaptions.SPEAKERS, 720, 720, 60),
        (ClipCaptions.SPEAKERS, 720, 1280, 60),
        (ClipCaptions.SPEAKERS, 1280, 720, 69),
        (ClipCaptions.SPEAKERS, 1280, 240, 23),
    ],
)
def test_only_speakers_draws_its_letters_smaller_to_stay_in_the_lower_third(
    captions: ClipCaptions, width: int, height: int, size: int
) -> None:
    """``highlight`` and ``pop`` are sized by the frame's width in any frame; ``speakers`` too, until it would leave the lower third."""
    transcript = _anypod(("Speaker 1", [Word(0.2, 0.6, "Hello.")]))

    script = caption_script(captions, transcript, 0, 1, width, height, shaded=False)

    [style] = [line for line in script.splitlines() if line.startswith("Style: ")]
    assert int(style.split(",")[2]) == size


def _w(start: float, end: float, text: str) -> Word:
    return Word(start, end, text)


PAUSE_THEN_FAST = _anypod(
    (
        "Speaker 1",
        [_w(0.0, 0.3, "Well,"), _w(0.3, 0.5, "that's"), _w(0.5, 0.8, "it.")],
    ),
    (
        "Speaker 1",
        [
            _w(3.0, 3.1, "Then"),
            _w(3.1, 3.15, "a"),
            _w(3.15, 3.25, "very"),
            _w(3.25, 3.35, "fast"),
            _w(3.35, 3.5, "run."),
        ],
    ),
)
"""Three words, two seconds of silence, then five words at ten a second."""


@pytest.mark.unit
def test_a_caption_leaves_soon_after_its_last_word_and_does_not_flash_by() -> None:
    """``pop`` clears 0.6 s into a silence, and takes in words spoken too fast to show alone."""
    script = caption_script(
        ClipCaptions.POP, PAUSE_THEN_FAST, 0, 5, 1280, 720, shaded=False
    )

    assert [(s, e, t.removeprefix(POP_IN)) for s, e, t in _events(script)] == [
        ("0:00:00.00", "0:00:00.50", "WELL THAT'S"),
        ("0:00:00.50", "0:00:01.40", "IT."),
        ("0:00:03.00", "0:00:03.25", "THEN A VERY"),
        ("0:00:03.25", "0:00:04.10", "FAST RUN."),
    ]


@pytest.mark.unit
def test_highlight_colours_each_word_from_its_own_start() -> None:
    """The spoken word is yellow from its start until the next word's; the line goes in the silence."""
    script = caption_script(
        ClipCaptions.HIGHLIGHT, PAUSE_THEN_FAST, 0.3, 5, 1280, 720, shaded=False
    )

    assert _events(script)[:3] == [
        ("0:00:00.00", "0:00:00.20", "{\\c&H00E6FF&}THAT'S{\\c&HFFFFFF&} IT."),
        ("0:00:00.20", "0:00:01.10", "THAT'S {\\c&H00E6FF&}IT.{\\c&HFFFFFF&}"),
        ("0:00:02.70", "0:00:02.80", "{\\c&H00E6FF&}THEN{\\c&HFFFFFF&} A VERY FAST"),
    ]


@pytest.mark.unit
def test_speakers_times_a_source_transcript_by_its_sentences_and_names_who_speaks() -> (
    None
):
    """A sentence without word times still shows, under the speaker's name as given; no name shows none."""
    transcript = Transcript(
        kind=TranscriptKind.SOURCE,
        tenths=False,
        sentences=(
            Sentence(0, 2, "Speaker 2", "Nice to see you again.", None),
            Sentence(2, 4, None, "Thanks for having me.", None),
        ),
    )

    script = caption_script(
        ClipCaptions.SPEAKERS, transcript, 0, 4, 1280, 720, shaded=False
    )

    [(first_start, _, named), (second_start, _, unnamed)] = _events(script)
    assert (first_start, second_start) == ("0:00:00.00", "0:00:02.00")
    assert re.fullmatch(
        r"\{\\fs\d+\\c&H5CD3FF&\}SPEAKER 2\{\\r\}\\NNice to see you again\.", named
    )
    assert unnamed == "Thanks for having me."


MISHEARD_TURN = _anypod(
    ("Speaker 2", [_w(0.0, 0.1, "I")]),
    ("Speaker 1", [_w(0.2, 0.3, "was")]),
    (
        "Speaker 2",
        [_w(0.3, 0.6, "thinking"), _w(0.6, 0.7, "about"), _w(0.7, 1.0, "this.")],
    ),
    ("Speaker 1", [_w(1.2, 1.6, "Sure,"), _w(1.6, 2.0, "go"), _w(2.0, 2.3, "ahead.")]),
    ("Speaker 2", [_w(2.4, 2.8, "Right.")]),
)
"""A diarizer's lone word for the other speaker mid-sentence, then a real reply."""


@pytest.mark.unit
def test_a_fleeting_turn_does_not_flash_by_under_its_own_name() -> None:
    """A turn too short to read joins the speaker around it; a longer one keeps its name.

    The last caption leaves with the clip, at 3 s, not 0.6 s after its word.
    """
    script = caption_script(
        ClipCaptions.SPEAKERS, MISHEARD_TURN, 0, 3, 1280, 720, shaded=False
    )

    assert [
        (start, end, re.sub(r"\{[^}]*\}", "", text))
        for start, end, text in _events(script)
    ] == [
        ("0:00:00.00", "0:00:01.20", "SPEAKER 2\\NI was thinking about this."),
        ("0:00:01.20", "0:00:02.40", "SPEAKER 1\\NSure, go ahead."),
        ("0:00:02.40", "0:00:03.00", "SPEAKER 2\\NRight."),
    ]


SLOW_SENTENCE = _anypod(
    (
        "Speaker 1",
        [
            _w(0.5 * i, 0.5 * i + 0.4, text)
            for i, text in enumerate(
                [
                    "We",
                    "met",
                    "there,",
                    "and",
                    "then",
                    "we",
                    "all",
                    "went",
                    "home",
                    "to",
                    "eat",
                    "and",
                    "rest.",
                ]
            )
        ],
    )
)
"""A sentence of thirteen words, one every half second, that fits two lines but takes 6.4 s to say."""


@pytest.mark.unit
def test_a_speakers_caption_ends_early_at_a_phrase_to_stay_five_seconds_at_most() -> (
    None
):
    """A sentence said over more than 5 s splits at its comma, not at the last word in reach.

    Its rest is said within 5 s of its start, so it stays whole and leaves 5 s
    after it starts, before its 0.6 s hold after "rest." runs out.
    """
    script = caption_script(
        ClipCaptions.SPEAKERS, SLOW_SENTENCE, 0, 7.5, 1280, 720, shaded=False
    )

    assert [
        (start, end, re.sub(r"\{[^}]*\}", "", text))
        for start, end, text in _events(script)
    ] == [
        ("0:00:00.00", "0:00:01.50", "SPEAKER 1\\NWe met there,"),
        (
            "0:00:01.50",
            "0:00:06.50",
            "SPEAKER 1\\Nand then we all went home to eat and rest.",
        ),
    ]


@pytest.mark.unit
def test_pop_does_not_flash_a_word_by_where_the_speaker_changes() -> None:
    """A style that shows no names lets a short caption take in the other speaker's word."""
    script = caption_script(
        ClipCaptions.POP, MISHEARD_TURN, 0, 3, 1280, 720, shaded=False
    )

    assert [(s, e, t.removeprefix(POP_IN)) for s, e, t in _events(script)][:2] == [
        ("0:00:00.00", "0:00:00.60", "I WAS THINKING"),
        ("0:00:00.60", "0:00:01.20", "ABOUT THIS."),
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    "captions", [ClipCaptions.HIGHLIGHT, ClipCaptions.SPEAKERS, ClipCaptions.POP]
)
def test_words_that_start_together_show_together(captions: ClipCaptions) -> None:
    """Two words with one start time, too long to share a line, are both on screen for a time."""
    transcript = _anypod(
        (
            "Speaker 1",
            [
                _w(1.0, 1.5, "Extraordinarily"),
                _w(1.0, 1.5, "unforgettable"),
                _w(1.5, 2.0, "words."),
            ],
        )
    )

    events = _events(
        caption_script(captions, transcript, 0, 3, 1280, 720, shaded=False)
    )

    assert all(start < end for start, end, _ in events), events
    shown = " ".join(text.upper() for _, _, text in events)
    assert "EXTRAORDINARILY" in shown and "UNFORGETTABLE" in shown


@pytest.mark.unit
@pytest.mark.parametrize(
    "captions", [ClipCaptions.HIGHLIGHT, ClipCaptions.SPEAKERS, ClipCaptions.POP]
)
def test_captions_over_artwork_differ_from_those_over_a_picture_by_the_shade_alone(
    captions: ClipCaptions,
) -> None:
    """In a frame of one size, the shade is one drawing added before the captions; every caption is drawn as over a picture."""
    said = "So the quota system was never really about dairy at all, was it?"
    words = [
        _w(0.2 + i * 0.3, 0.45 + i * 0.3, text) for i, text in enumerate(said.split())
    ]
    transcript = _anypod(("Speaker 1", words[:6]), ("Speaker 2", words[6:]))

    over_picture = caption_script(captions, transcript, 0, 5, 720, 720, shaded=False)
    over_artwork = caption_script(captions, transcript, 0, 5, 720, 720, shaded=True)

    lines = over_artwork.splitlines()
    [shade] = [line for line in lines if "\\p1" in line]
    lines.remove(shade)
    assert lines == over_picture.splitlines()
    assert shade.startswith("Dialogue: 0,0:00:00.00,0:00:05.00,")
    assert lines.index("[Events]") + 2 == over_artwork.splitlines().index(shade)
