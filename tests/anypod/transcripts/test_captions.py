# pyright: reportPrivateUsage=false

"""Tests for reading a source's WebVTT captions as sentences."""

from helpers.transcripts import captions
import pytest

from anypod.transcripts import Sentence
from anypod.transcripts.captions import parse_captions
from anypod.ytdlp_wrapper.ytdlp_wrapper import _flatten_vtt_cues

# The opening of a stored Destiny transcript, in YouTube's rolling format:
# each cue repeats the line before it, and the new line times every word.
ROLLING = """WEBVTT
Kind: captions
Language: en

00:00:00.480 --> 00:00:03.429 align:start position:0%
 
All<00:00:00.719><c> of</c><00:00:00.960><c> this</c><00:00:01.280><c> type</c><00:00:01.520><c> of</c><00:00:01.680><c> behavior,</c><00:00:02.720><c> literally</c>

00:00:03.429 --> 00:00:03.439 align:start position:0%
All of this type of behavior, literally
 

00:00:03.439 --> 00:00:07.269 align:start position:0%
All of this type of behavior, literally
all<00:00:03.600><c> of</c><00:00:03.760><c> it</c><00:00:04.160><c> could</c><00:00:04.720><c> stop</c><00:00:05.520><c> if</c><00:00:05.839><c> all</c><00:00:06.160><c> the</c><00:00:06.319><c> heads</c><00:00:06.960><c> of</c>

00:00:07.269 --> 00:00:07.279 align:start position:0%
all of it could stop if all the heads of
 

00:00:07.279 --> 00:00:09.350 align:start position:0%
all of it could stop if all the heads of
that<00:00:07.520><c> community</c><00:00:07.919><c> were</c><00:00:08.080><c> to</c><00:00:08.320><c> say,</c><00:00:08.720><c> "This</c><00:00:09.040><c> isn't</c>

00:00:09.350 --> 00:00:09.360 align:start position:0%
that community were to say, "This isn't
 

00:00:09.360 --> 00:00:11.030 align:start position:0%
that community were to say, "This isn't
okay.<00:00:09.679><c> We</c><00:00:09.840><c> don't</c><00:00:10.000><c> do</c><00:00:10.080><c> this</c><00:00:10.240><c> [&nbsp;__&nbsp;]</c><00:00:10.480><c> anymore."</c><00:00:10.800><c> It</c>
"""


def test_cues_are_cut_at_sentence_ends_and_speaker_marks_in_whole_seconds() -> None:
    """A cut inside a cue is timed by its share of the cue's characters.

    A cue that overlaps the one before it cuts that one's last sentence short,
    so no sentence ends after the next one starts.
    """
    text = captions(
        # 18 of the cue's 27 characters come before the cut: 1.33 s.
        (0, 2, "So we went there. And then"),
        (2, 4, "we left early"),
        (4, 6, ">> Why did you leave"),
        (6, 8, "- Because it rained."),
        # Starts a second before the cue before it ends.
        (7, 9, "Sure. >> No"),
        (9.6, 10.6, "way."),
    )

    sentences = parse_captions(text)

    assert sentences == (
        Sentence(0, 1, None, "So we went there.", None),
        Sentence(1, 4, None, "And then we left early", None),
        Sentence(4, 6, None, ">> Why did you leave", None),
        Sentence(6, 7, None, "- Because it rained.", None),
        Sentence(7, 8, None, "Sure.", None),
        Sentence(8, 11, None, ">> No way.", None),
    )


@pytest.mark.parametrize(
    "text",
    [ROLLING, _flatten_vtt_cues(ROLLING)],
    ids=["as downloaded", "as stored"],
)
def test_rolling_captions_drop_their_repeats_and_use_each_words_time(
    text: str,
) -> None:
    """Each line is read once, and a sentence starts and ends with its own words.

    Downloads are stored with each cue's lines joined into one, so the
    repeats are found in that layout too.
    """
    sentences = parse_captions(text)

    assert sentences[:2] == (
        Sentence(
            0,
            10,
            None,
            "All of this type of behavior, literally all of it could stop if all "
            "the heads of that community were to say, \"This isn't okay.",
            None,
        ),
        Sentence(10, 11, None, "We don't do this [ __ ] anymore.\"", None),
    )


def test_a_sentence_without_punctuation_is_cut_once_it_has_run_15_seconds() -> None:
    """Unpunctuated captions still read as sentences of a few seconds."""
    text = captions(
        (0, 5, "and so we kept going"),
        (5, 10, "and going"),
        (10, 15, "and going"),
        (15, 20, "until the end"),
    )

    sentences = parse_captions(text)

    assert [(s.start, s.end) for s in sentences] == [(0, 15), (15, 20)]
