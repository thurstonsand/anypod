"""Turn anypod's raw transcript and its layers into the sentences every reader sees.

This is the one step from what the transcriber and diarizer wrote to what is
read, searched and served: each word takes the voice that says it, or the
label a move gave it, the spelling layers correct the words, voices that say
at least ``NUMBERED_SHARE`` of the words are numbered ``Speaker 1``,
``Speaker 2`` in the order they first speak unless their voice has a name,
and words are joined into sentences that end at a sentence's punctuation or
where the label changes. A sentence a move gave part of to another label is
so split in two where the move starts or ends. Times are good to a tenth of
a second.
"""

from collections import Counter
from collections.abc import Mapping, Sequence
from itertools import pairwise

from .layers import Layers, SpokenWord, correct
from .raw import RawTranscript, speaker_labels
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


def spoken_words(raw: RawTranscript) -> list[SpokenWord]:
    """Give each word of a raw transcript the label of the voice that says it.

    Args:
        raw: The raw transcript.

    Returns:
        Its words as transcribed, each with its label or None.
    """
    labels = speaker_labels(raw.words, raw.turns)
    return [
        SpokenWord(
            start=word.start,
            end=word.end,
            text=word.text,
            label=label,
            by_owner=False,
            heard=(i, i),
        )
        for i, (word, label) in enumerate(zip(raw.words, labels, strict=True))
    ]


def label_numbers(words: list[SpokenWord]) -> dict[str, str]:
    """Number the labels that say at least ``NUMBERED_SHARE`` of the words.

    Args:
        words: The words as transcribed, with their labels.

    Returns:
        ``Speaker 1``, ``Speaker 2`` by label, in the order each first speaks.
    """
    counts = Counter(word.label for word in words if word.label is not None)
    least = NUMBERED_SHARE * len(words)
    numbers: dict[str, str] = {}
    for word in words:
        label = word.label
        if label is not None and label not in numbers and counts[label] >= least:
            numbers[label] = f"Speaker {len(numbers) + 1}"
    return numbers


def _sentence(words: list[SpokenWord], speaker: str | None, end: float) -> Sentence:
    """Join one sentence's words, ending it no later than ``end``."""
    start = quantize(words[0].start, tenths=True)
    return Sentence(
        start=start,
        end=max(start, quantize(min(words[-1].end, end), tenths=True)),
        speaker=speaker,
        text=" ".join(word.text for word in words),
        words=tuple(Word(word.start, word.end, word.text) for word in words),
    )


def sentences(
    words: Sequence[SpokenWord], speakers: Mapping[str, str]
) -> list[Sentence]:
    """Join corrected words into sentences that each have one speaker.

    Args:
        words: The words as readers see them, in order.
        speakers: What each label that is shown as a speaker is shown as.

    Returns:
        The sentences; one whose label is not in ``speakers`` has no speaker.
    """
    runs: list[tuple[list[SpokenWord], str | None]] = []
    current: list[SpokenWord] = []
    for word in words:
        if current and (
            word.label != current[0].label
            or word.start - current[0].start >= MAX_SENTENCE_SECONDS
        ):
            runs.append((current, speakers.get(current[0].label or "")))
            current = []
        current.append(word)
        if closes_sentence(word.text):
            runs.append((current, speakers.get(current[0].label or "")))
            current = []
    if current:
        runs.append((current, speakers.get(current[0].label or "")))

    joined = [
        _sentence(run, speaker, after[0][0].start)
        for (run, speaker), after in pairwise(runs)
    ]
    if runs:
        run, speaker = runs[-1]
        joined.append(_sentence(run, speaker, run[-1].end))
    return joined


def shown_speakers(
    numbers: Mapping[str, str], names: Mapping[str, str]
) -> dict[str, str]:
    """Say what each label of an episode is shown as.

    Args:
        numbers: The numbered labels, as ``label_numbers`` gives them.
        names: The name of each label that has one.

    Returns:
        The name, or else the number, of each numbered label.
    """
    return {label: names.get(label, number) for label, number in numbers.items()}


def render(raw: RawTranscript, layers: Layers) -> Transcript:
    """Render a raw transcript, with its layers, as sentences with named or numbered speakers.

    Numbers come from the words as transcribed, before any move, so a voice
    keeps its number whatever the moves and spellings change and whichever
    other voices have names.

    Args:
        raw: The raw transcript.
        layers: The corrections that apply to it.

    Returns:
        The transcript, whose sentences each have one speaker, or none for
        words the diarizer gave to nobody or to a label too small to number.
    """
    heard = spoken_words(raw)
    return Transcript(
        kind=TranscriptKind.ANYPOD,
        tenths=True,
        sentences=tuple(
            sentences(
                correct(heard, layers, raw.digest),
                shown_speakers(label_numbers(heard), layers.names),
            )
        ),
    )
