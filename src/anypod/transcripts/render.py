"""Turn anypod's raw transcript into the sentences every reader sees.

This is the one step from what the transcriber and diarizer wrote to what is
read, searched and served: each word takes the voice that says it, voices
are numbered ``Speaker 1``, ``Speaker 2`` in the order they first speak, and
words are joined into sentences that end at a sentence's punctuation or where
the speaker changes. Times are good to a tenth of a second.
"""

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
        words the diarizer gave to nobody.
    """
    numbers: dict[str, str] = {}
    runs: list[tuple[list[RawWord], str | None]] = []
    current: list[RawWord] = []
    current_speaker: str | None = None
    for word, label in zip(
        raw.words, speaker_labels(raw.words, raw.turns), strict=True
    ):
        speaker = (
            None
            if label is None
            else numbers.setdefault(label, f"Speaker {len(numbers) + 1}")
        )
        if current and (
            speaker != current_speaker
            or word.start - current[0].start >= MAX_SENTENCE_SECONDS
        ):
            runs.append((current, current_speaker))
            current = []
        current.append(word)
        current_speaker = speaker
        if closes_sentence(word.text):
            runs.append((current, current_speaker))
            current = []
    if current:
        runs.append((current, current_speaker))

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
