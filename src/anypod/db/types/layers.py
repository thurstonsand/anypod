"""The corrections stored over one episode's raw transcript, as rendering reads them.

``anypod.transcripts.layers`` applies them; they are defined here so that the
database layer can return them without importing the transcripts package.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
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
        digest: Identifies the spelling. It is worked out once, since the
            digest of an episode's layers reads thousands of them.
    """

    wrong: str
    right: str
    by_owner: bool
    digest: bytes = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        data = json.dumps([self.wrong, self.right, self.by_owner]).encode()
        object.__setattr__(self, "digest", hashlib.sha256(data).digest()[:16])


@dataclass(frozen=True, slots=True)
class Move:
    """Words the diarizer gave to the wrong label, given to another.

    It names the words by their place in the raw transcript it was made on,
    so it moves the same words however the spellings over them change, and
    applies to no other transcript of the episode.

    Attributes:
        first: The index of the passage's first word among the raw
            transcript's words.
        last: The index of its last word, inclusive.
        label: The diarizer label that says it.
        transcript: The ``digest`` of the raw transcript it was made on.
    """

    first: int
    last: int
    label: str
    transcript: str


@dataclass(frozen=True, slots=True)
class Layers:
    """Every correction that applies to one episode.

    Attributes:
        remembered: The podcast's remembered spellings, applied first, in one
            pass.
        fixes: The episode's own fixes, in the batches they were made in,
            each batch applied in one pass after the one before.
        moves: The passages given to another label, in the order they were
            made; a later one wins where two cover the same words.
        names: The name of each diarizer label that has one.
    """

    remembered: tuple[Spelling, ...]
    fixes: tuple[tuple[Spelling, ...], ...]
    moves: tuple[Move, ...]
    names: Mapping[str, str]

    def digest(self) -> str:
        """Identify these layers: equal layers give equal digests, and any change another.

        Returns:
            A short hexadecimal digest.
        """
        data = [
            len(self.remembered),
            [len(batch) for batch in self.fixes],
            [[m.first, m.last, m.label, m.transcript] for m in self.moves],
            sorted(self.names.items()),
        ]
        found = hashlib.sha256(json.dumps(data).encode())
        for spellings in (self.remembered, *self.fixes):
            found.update(b"".join([s.digest for s in spellings]))
        return found.hexdigest()[:16]


AS_TRANSCRIBED = Layers(remembered=(), fixes=(), moves=(), names={})
"""No corrections: an episode read as the transcriber and diarizer wrote it."""
