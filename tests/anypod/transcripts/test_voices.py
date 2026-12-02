"""Tests for recognising an episode's voices among the speakers already known."""

import math

from helpers.voices import voiceprint
import pytest

from anypod.transcripts.raw import RawTranscript, RawVoice
from anypod.transcripts.voices import (
    MATCH_SIMILARITY,
    Match,
    encode,
    known_speakers,
    match,
)


def _voice(label: str, *values: float) -> RawVoice:
    return RawVoice(label=label, words=100, voiceprint=list(values))


@pytest.mark.unit
def test_match_takes_the_most_alike_speaker_above_the_threshold() -> None:
    """A voice takes the closest known speaker, and nobody when none is close enough."""
    known = known_speakers([(1, encode([1.0, 0.0, 0.0])), (2, encode([0.0, 1.0, 0.0]))])
    near = math.cos(math.acos(MATCH_SIMILARITY) - 0.01)
    far = math.cos(math.acos(MATCH_SIMILARITY) + 0.01)

    matches = match(
        known,
        [
            _voice("v1", near, math.sqrt(1 - near**2), 0.0),
            _voice("v2", 0.0, far, math.sqrt(1 - far**2)),
        ],
    )

    assert [(m.label, m.speaker_id) for m in matches] == [("v1", 1), ("v2", None)]
    assert [m.similarity for m in matches] == [pytest.approx(near), None]
    assert [m.best for m in matches] == [pytest.approx(near), pytest.approx(far)]


@pytest.mark.unit
def test_match_compares_a_voice_with_the_mean_of_a_speakers_prints() -> None:
    """Being alike one of a speaker's prints is not enough; it is the mean that counts."""
    known = known_speakers([(1, encode([1.0, 0.0, 0.0])), (1, encode([0.0, 1.0, 0.0]))])

    (only,) = match(known, [_voice("v1", 0.8, -0.6, 0.0)])

    assert only.speaker_id is None
    assert only.best == pytest.approx(0.2 / math.sqrt(2))


@pytest.mark.unit
def test_match_lets_two_voices_of_one_episode_take_the_same_speaker() -> None:
    """A person the diarizer split in two is still one known speaker."""
    known = known_speakers([(7, encode([1.0, 0.0]))])

    matches = match(known, [_voice("v1", 0.95, 0.31), _voice("v3", 0.9, -0.43)])

    assert [m.speaker_id for m in matches] == [7, 7]


@pytest.mark.unit
def test_match_never_compares_voices_of_the_same_episode_with_each_other() -> None:
    """With nobody known, two identical voices are both new; the diarizer told them apart."""
    matches = match([], [_voice("v1", 1.0, 0.0), _voice("v2", 1.0, 0.0)])

    assert matches == [Match("v1", None, None, None), Match("v2", None, None, None)]


@pytest.mark.unit
def test_a_raw_transcript_leaves_out_prints_that_cannot_be_compared() -> None:
    """Prints of the wrong size, with no length or not a number read as no print, and the rest still match."""
    healthy = voiceprint(0.6, 0.8)
    raw = RawTranscript(
        version=1,
        duration=60.0,
        models={},
        words=[],
        turns=[],
        voices=[
            RawVoice(label="v1", words=10, voiceprint=[0.6, 0.8]),
            RawVoice(label="v2", words=10, voiceprint=voiceprint()),
            RawVoice(label="v3", words=10, voiceprint=voiceprint(math.nan, 1.0)),
            RawVoice(label="v4", words=10, voiceprint=voiceprint(math.inf)),
            RawVoice(label="v5", words=10, voiceprint=healthy),
        ],
    )
    known = known_speakers(
        [(i, encode(voice.voiceprint)) for i, voice in enumerate(raw.voices)]
    )

    matches = match(known, [RawVoice(label="v1", words=10, voiceprint=healthy)])

    assert [voice.label for voice in raw.voices] == ["v5"]
    assert [(m.speaker_id, m.similarity) for m in matches] == [(0, pytest.approx(1.0))]
