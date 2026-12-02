"""Recognise a newly transcribed episode's voices among the speakers already known.

Each known speaker is the mean of its voice prints. A new voice takes the
known speaker whose mean it is most alike, by cosine similarity, when that
similarity is at least ``MATCH_SIMILARITY``; otherwise it starts a speaker of
its own. Voices of one episode are compared with the speakers known from
other episodes, never with each other: the diarizer already heard them as
different people, and two of them may still take the same known speaker,
since it splits one person into several labels more often than it joins two.

This module uses no NumPy, so the server never loads it: there are a few
thousand prints of 512 values at most, and ``math.sumprod`` is fast enough.
"""

from array import array
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
import math
from operator import add

from .raw import RawVoice

MATCH_SIMILARITY = 0.73
"""How alike a voice must be to a speaker's mean print to be that speaker.

On the speech-recognition bake-off's 22 episodes, prints of the same person
in different episodes scored 0.78 or more and prints of different people 0.68
or less; this sits in that gap, nearer the different-speaker side's edge than
the same-speaker one's only by the spike's recommendation.
"""


@dataclass(frozen=True, slots=True)
class KnownSpeaker:
    """A speaker as matching sees it.

    Attributes:
        id: The speaker's identifier.
        mean: The mean of its prints, of unit length.
    """

    id: int
    mean: array[float]


@dataclass(frozen=True, slots=True)
class Match:
    """What one voice of an episode was recognised as.

    Attributes:
        label: The voice's label.
        speaker_id: The known speaker it is; None when it is nobody known.
        similarity: How alike it was to that speaker; None when nobody.
        best: The highest similarity it had to any known speaker, None when
            none was known; kept to report how near the threshold it came.
    """

    label: str
    speaker_id: int | None
    similarity: float | None
    best: float | None


def encode(voiceprint: Sequence[float]) -> bytes:
    """Store a voice print as float32 values.

    Args:
        voiceprint: The print.

    Returns:
        Its bytes.
    """
    return array("f", voiceprint).tobytes()


def decode(data: bytes) -> array[float]:
    """Read a voice print stored by ``encode``.

    Args:
        data: Its bytes.

    Returns:
        The print.
    """
    values = array("f")
    values.frombytes(data)
    return values


def _unit(values: Sequence[float]) -> array[float]:
    """Scale a vector to unit length."""
    norm = math.sqrt(math.sumprod(values, values))
    return array("d", (v / norm for v in values))


def known_speakers(prints: Iterable[tuple[int, bytes]]) -> list[KnownSpeaker]:
    """Average each speaker's prints.

    Args:
        prints: Every stored print, with the speaker it belongs to.

    Returns:
        Every speaker that has a print.
    """
    sums: dict[int, list[float]] = {}
    for speaker_id, data in prints:
        values = _unit(decode(data))
        total = sums.get(speaker_id)
        sums[speaker_id] = (
            list(values)
            if total is None
            else list(map(add, total, values, strict=True))
        )
    return [KnownSpeaker(id=sid, mean=_unit(total)) for sid, total in sums.items()]


def match(known: Sequence[KnownSpeaker], voices: Sequence[RawVoice]) -> list[Match]:
    """Recognise each voice of an episode among the known speakers.

    Args:
        known: The speakers known from other episodes.
        voices: The episode's voices with prints.

    Returns:
        What each voice is, in the order given.
    """
    matches: list[Match] = []
    for voice in voices:
        print_ = _unit(voice.voiceprint)
        scored = [(math.sumprod(s.mean, print_), s.id) for s in known]
        if not scored:
            matches.append(Match(voice.label, None, None, None))
            continue
        best, speaker_id = max(scored)
        if best >= MATCH_SIMILARITY:
            matches.append(Match(voice.label, speaker_id, best, best))
        else:
            matches.append(Match(voice.label, None, None, best))
    return matches
