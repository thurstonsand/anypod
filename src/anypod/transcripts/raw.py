"""anypod's own transcript as the transcriber and diarizer wrote it.

The raw transcript is stored once per episode, as a JSON file, and never
rewritten: every word with its times, the diarizer's speaker label for each
stretch of speech, a voice print of each voice that says at least 5 % of the
words, and the models that produced it. Readers never see it directly; they
see the sentences it renders to.
"""

from bisect import bisect_right
from collections.abc import Sequence
from functools import cached_property
import hashlib
import logging
import math
from typing import Literal

from pydantic import BaseModel, ConfigDict, field_validator

logger = logging.getLogger(__name__)

RAW_VERSION = 1

VOICEPRINT_VALUES = 512
"""How many values a voice print has: the size of ERes2Net base's embedding."""

NEAREST_TURN_SECONDS = 1.0
"""How far a word outside every stretch of speech may sit from one to take its label."""


class RawWord(BaseModel):
    """One word as the transcriber wrote it.

    Attributes:
        start: When it starts, in seconds.
        end: When it ends, in seconds.
        text: The word, with its punctuation.
    """

    model_config = ConfigDict(frozen=True)

    start: float
    end: float
    text: str


class RawTurn(BaseModel):
    """One stretch of speech the diarizer gave to one voice.

    Attributes:
        start: When it starts, in seconds.
        end: When it ends, in seconds.
        label: The voice's label, the same for every stretch of that voice in
            the episode.
    """

    model_config = ConfigDict(frozen=True)

    start: float
    end: float
    label: str


class RawVoice(BaseModel):
    """A voice that says enough of the episode to be recognised later.

    Attributes:
        label: The voice's label in ``turns``.
        words: How many of the episode's words it says.
        voiceprint: Its speaker embedding, of unit length.
    """

    model_config = ConfigDict(frozen=True)

    label: str
    words: int
    voiceprint: list[float]


class RawTranscript(BaseModel):
    """One episode's raw transcript.

    Attributes:
        version: The file's format.
        duration: How long the audio is, in seconds.
        models: Each model that took part, by its role, as a name pinned to
            its revision.
        words: Every word, in order of its start.
        turns: Every stretch of speech the diarizer heard, in order of start.
        voices: The voice print of each voice with at least 5 % of the words.
            A print that is not ``VOICEPRINT_VALUES`` finite values with a
            length above zero is left out, so its label reads as one without
            a print: it cannot be compared with any other, and one such print
            would break the comparison of every voice after it.
    """

    model_config = ConfigDict(frozen=True)

    version: Literal[1]
    duration: float
    models: dict[str, str]
    words: list[RawWord]
    turns: list[RawTurn]
    voices: list[RawVoice]

    @field_validator("voices")
    @classmethod
    def _drop_unusable_prints(cls, voices: list[RawVoice]) -> list[RawVoice]:
        """Leave out the voices whose print cannot be compared."""
        usable = [voice for voice in voices if _comparable(voice.voiceprint)]
        if len(usable) < len(voices):
            logger.warning(
                "A raw transcript has voice prints that cannot be compared; "
                "their labels are read as ones without a print.",
                extra={
                    "labels": [voice.label for voice in voices if voice not in usable]
                },
            )
        return usable

    @cached_property
    def digest(self) -> str:
        """Identify this transcript: a redo that writes other words gives another.

        Returns:
            A short hexadecimal digest.
        """
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()[:16]


def _comparable(voiceprint: Sequence[float]) -> bool:
    """Say whether a voice print can be scaled to unit length and compared."""
    if len(voiceprint) != VOICEPRINT_VALUES or not all(map(math.isfinite, voiceprint)):
        return False
    return 0 < math.sumprod(voiceprint, voiceprint) < math.inf


def _gap(word: RawWord, turn: RawTurn) -> float:
    """Measure the silence between a word and a stretch of speech it does not overlap."""
    return max(turn.start - word.end, word.start - turn.end)


def speaker_labels(
    words: Sequence[RawWord], turns: Sequence[RawTurn]
) -> list[str | None]:
    """Give each word the label of the voice that says it.

    A word takes the stretch of speech that overlaps it most; one that
    overlaps none takes the nearest stretch within a second, and otherwise
    no label.

    Args:
        words: The words, in order of start.
        turns: The diarizer's stretches, in order of start.

    Returns:
        Each word's label, or None for a word the diarizer gave to nobody.
    """
    starts = [turn.start for turn in turns]
    # The turn that ends latest among those up to each one: the search for
    # turns overlapping a word stops once none further back can reach it,
    # and it is the nearest turn before a word that overlaps none.
    latest: list[int] = []
    for k, turn in enumerate(turns):
        if latest and turns[latest[-1]].end >= turn.end:
            latest.append(latest[-1])
        else:
            latest.append(k)
    labels: list[str | None] = []
    for word in words:
        i = bisect_right(starts, word.end)
        best: str | None = None
        most = 0.0
        j = i - 1
        while j >= 0 and turns[latest[j]].end > word.start:
            turn = turns[j]
            overlap = min(turn.end, word.end) - max(turn.start, word.start)
            if overlap > most:
                best, most = turn.label, overlap
            j -= 1
        if best is None:
            nearby = ([turns[latest[i - 1]]] if i else []) + list(turns[i : i + 1])
            gaps = [_gap(word, turn) for turn in nearby]
            if gaps and min(gaps) <= NEAREST_TURN_SECONDS:
                best = nearby[gaps.index(min(gaps))].label
        labels.append(best)
    return labels
