"""Tests for how the editor's transcript is cut into parts."""

import math

from anypod.editor.prompt import name_reply, part_starts
from anypod.transcripts.edit import NameOutcome, NameResult
from anypod.transcripts.transcript import Sentence, Transcript, TranscriptKind, Word


def _sentence(start: float, words: int, last_start: float | None = None) -> Sentence:
    """A sentence of ``words`` words a tenth of a second apart, its last starting at ``last_start`` if given."""
    timed = [Word(start + i / 10, start + i / 10 + 0.05, "word") for i in range(words)]
    if last_start is not None:
        timed[-1] = Word(last_start, last_start + 0.05, "word.")
    return Sentence(
        start=start,
        end=timed[-1].end,
        speaker="Speaker 1",
        text=" ".join(w.text for w in timed),
        words=tuple(timed),
    )


def test_a_part_ends_only_between_sentences_whose_words_start_apart() -> None:
    """A sentence whose last word starts with the next sentence's first moves the cut to the next end."""
    transcript = Transcript(
        kind=TranscriptKind.ANYPOD,
        tenths=True,
        sentences=(
            _sentence(0.0, 3_000, last_start=400.0),
            _sentence(400.0, 1_000),
            _sentence(600.0, 1_000),
            _sentence(800.0, 1_000),
        ),
    )

    assert part_starts(transcript) == [-math.inf, 600.0, math.inf]


def test_name_reply_says_what_a_label_was_called_and_whom_the_owner_named() -> None:
    """A renaming gives the name it replaced; a refusal gives the owner's."""
    renamed = NameResult(NameOutcome.RENAMED, "Speaker 2", "Pisco", False, (), "Hassan")
    owners = NameResult(NameOutcome.OWNER_NAMED, "Speaker 3", "Mia", False, ())

    assert name_reply(renamed, []) == "Speaker 2 is now Pisco, not Hassan."
    assert name_reply(owners, []) == "Not named: the owner named Speaker 3 as Mia."
