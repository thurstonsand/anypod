"""The corrections stored over one episode's raw transcript, as rendering reads them.

``anypod.transcripts.layers`` applies them; they are defined here so that the
database layer can return them without importing the transcripts package.
"""

from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
import json


@dataclass(frozen=True, slots=True)
class Spelling:
    """Words the transcriber wrote, and what they should read.

    Attributes:
        wrong: The words as written, matched whole and ignoring case.
        right: What replaces them, as given.
    """

    wrong: str
    right: str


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
            [[s.wrong, s.right] for s in self.remembered],
            [[[s.wrong, s.right] for s in batch] for batch in self.fixes],
            sorted(self.names.items()),
        ]
        return hashlib.sha256(json.dumps(data).encode()).hexdigest()[:16]


AS_TRANSCRIBED = Layers(remembered=(), fixes=(), names={})
"""No corrections: an episode read as the transcriber and diarizer wrote it."""
