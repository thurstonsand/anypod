"""Recognise a newly transcribed episode's voices among the speakers already known.

Each known speaker is the mean of its voice prints. A new voice takes the
known speaker whose mean it is most alike, by cosine similarity, when that
similarity is at least ``MATCH_SIMILARITY``; otherwise it starts a speaker of
its own. Voices of one episode are compared with the speakers known from
other episodes, never with each other: the diarizer already heard them as
different people. A known speaker is taken by at most one voice of an
episode, the one most alike it; another voice whose best match is the same
speaker starts a speaker of its own rather than falling to its second best.
The diarizer keeps two main voices of an episode apart only when their
fragments are under 0.55 alike on average on its own model, so two voices
that both resemble one known person are more often two people, or their
cross-talk, than one; a person it did split is joined again by the editor
naming both labels alike.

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
        speaker_id: The known speaker it is; None when it is nobody known,
            or when another voice of the same episode took that speaker,
            being more alike it or, equally alike, heard first.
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
    bests: list[tuple[float, int] | None] = []
    for voice in voices:
        print_ = _unit(voice.voiceprint)
        bests.append(
            max(((math.sumprod(s.mean, print_), s.id) for s in known), default=None)
        )
    takers: dict[int, tuple[float, int]] = {}
    for index, best in enumerate(bests):
        if best is not None and best[0] >= MATCH_SIMILARITY:
            similarity, speaker_id = best
            taker = takers.get(speaker_id)
            if taker is None or similarity > taker[0]:
                takers[speaker_id] = (similarity, index)
    matches: list[Match] = []
    for index, (voice, best) in enumerate(zip(voices, bests, strict=True)):
        if best is None:
            matches.append(Match(voice.label, None, None, None))
            continue
        similarity, speaker_id = best
        taker = takers.get(speaker_id)
        if taker is not None and taker[1] == index:
            matches.append(Match(voice.label, speaker_id, similarity, similarity))
        else:
            matches.append(Match(voice.label, None, None, similarity))
    return matches
