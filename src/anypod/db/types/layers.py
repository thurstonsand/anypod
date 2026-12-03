"""The corrections stored over one episode's raw transcript, as rendering reads them.

``anypod.transcripts.layers`` applies them; they are defined here so that the
database layer can return them without importing the transcripts package.
"""

from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
import json


def fold(char: str) -> str:
    """Fold a character's case the way a spelling matches it, such as final sigma to sigma."""
    for folded in (char.casefold(), char.lower()):
        if len(folded) == 1:
            return folded
    return char


def spelling_key(wrong: str) -> str:
    """The form two wrong sides share when they match the same words.

    Rendering matches a wrong side with each character's case folded and any
    run of spaces as one, so two wrong sides with the same key are one
    spelling: a podcast remembers at most one, and removing either removes it.
    """
    return "".join(map(fold, " ".join(wrong.split())))


@dataclass(frozen=True, slots=True)
class Spelling:
    """Words the transcriber wrote, and what they should read.

    Attributes:
        wrong: The words as written, matched whole and ignoring case.
        right: What replaces them, as given.
        by_owner: Whether the owner set it with ``fix_spelling``. The words
            it writes are the owner's, and no fix of the editor's that comes
            after it changes them.
    """

    wrong: str
    right: str
    by_owner: bool


@dataclass(frozen=True, slots=True)
class Layers:
    """Every correction that applies to one episode.

    Attributes:
        remembered: The podcast's remembered spellings, applied first, in one
            pass.
        fixes: The episode's own fixes, in the batches they were made in,
            each batch applied in one pass after the one before.
        names: The name of each diarizer label that has one.
    """

    remembered: tuple[Spelling, ...]
    fixes: tuple[tuple[Spelling, ...], ...]
    names: Mapping[str, str]

    def digest(self) -> str:
        """Identify these layers: equal layers give equal digests, and any change another.

        Returns:
            A short hexadecimal digest.
        """
        data = [
            [[s.wrong, s.right, s.by_owner] for s in self.remembered],
            [[[s.wrong, s.right, s.by_owner] for s in batch] for batch in self.fixes],
            sorted(self.names.items()),
        ]
        return hashlib.sha256(json.dumps(data).encode()).hexdigest()[:16]


AS_TRANSCRIBED = Layers(remembered=(), fixes=(), names={})
"""No corrections: an episode read as the transcriber and diarizer wrote it."""
