"""Turn anypod's raw transcript into the sentences every reader sees.

This is the one step from what the transcriber and diarizer wrote to what is
read, searched and served: each word takes the voice that says it, voices
that say at least ``NUMBERED_SHARE`` of the words are numbered ``Speaker 1``,
``Speaker 2`` in the order they first speak, and words are joined into
sentences that end at a sentence's punctuation or where the diarizer's label
changes. Times are good to a tenth of a second.
"""

from collections import Counter
from itertools import pairwise

from .raw import RawTranscript, RawWord, speaker_labels
from .transcript import (
    Sentence,
    Transcript,
    TranscriptKind,
    Word,
    closes_sentence,
    quantize,
)

MAX_SENTENCE_SECONDS = 30.0
"""How long a sentence runs without punctuation before it is cut."""

NUMBERED_SHARE = 0.003
"""The part of an episode's words a diarizer label must hold to be numbered.

The diarizer leaves many labels that hold a handful of words each, short
stretches it could not join to a voice; numbering them would put the episode's
main voices at numbers such as ``Speaker 108``. Their words have no speaker.
"""


def _sentence(words: list[RawWord], speaker: str | None, end: float) -> Sentence:
    """Join one sentence's words, ending it no later than ``end``."""
    start = quantize(words[0].start, tenths=True)
    return Sentence(
        start=start,
        end=max(start, quantize(min(words[-1].end, end), tenths=True)),
        speaker=speaker,
        text=" ".join(word.text for word in words),
        words=tuple(Word(word.start, word.end, word.text) for word in words),
    )


def render(raw: RawTranscript) -> Transcript:
    """Render a raw transcript as sentences with numbered speakers.

    Args:
        raw: The raw transcript.

    Returns:
        The transcript, whose sentences each have one speaker, or none for
        words the diarizer gave to nobody or to a label too small to number.
    """
    labels = speaker_labels(raw.words, raw.turns)
    counts = Counter(label for label in labels if label is not None)
    least = NUMBERED_SHARE * len(raw.words)
    numbers: dict[str, str] = {}
    for label in labels:
        if label is not None and label not in numbers and counts[label] >= least:
            numbers[label] = f"Speaker {len(numbers) + 1}"

    runs: list[tuple[list[RawWord], str | None]] = []
    current: list[RawWord] = []
    current_label: str | None = None
    for word, label in zip(raw.words, labels, strict=True):
        if current and (
            label != current_label
            or word.start - current[0].start >= MAX_SENTENCE_SECONDS
        ):
            runs.append((current, numbers.get(current_label or "")))
            current = []
        current.append(word)
        current_label = label
        if closes_sentence(word.text):
            runs.append((current, numbers.get(current_label or "")))
            current = []
    if current:
        runs.append((current, numbers.get(current_label or "")))

    sentences = [
        _sentence(words, speaker, after[0][0].start)
        for (words, speaker), after in pairwise(runs)
    ]
    if runs:
        words, speaker = runs[-1]
        sentences.append(_sentence(words, speaker, words[-1].end))
    return Transcript(
        kind=TranscriptKind.ANYPOD, tenths=True, sentences=tuple(sentences)
    )
