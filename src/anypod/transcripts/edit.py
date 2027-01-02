"""Edit one episode's transcript: fix its spellings, name its speakers and move its passages.

An edit is what the transcript editor does to one episode in one run. It
opens on the episode as readers see it, with every spelling and name its
layers give it, including the owner's corrections, holds every fix and name
it adds in memory, and writes them all in one transaction when it is
committed, with the event that records the edit, the episode's
``edited_at`` and its place in the chapters queue, then asks the search index to read again the episodes that
changed. An edit that is never committed, such as one whose run was killed,
leaves no trace, and one committed after its episode was transcribed again
or removed, after a correction changed its spellings or names, or after a
speaker it joins a label to was deleted or renamed, is refused whole with
``TranscriptChangedError``.

A committed edit adds to the episode: its moves come after the ones the
episode has, its fixes replace any that had the same words, and it names
only labels that had no name.

Spelling fixes come in batches. Every fix of a batch is matched against the
text as it reads before the batch, so one fix never matches what another of
the same batch wrote. What is stored is each place's words as they were
heard (``settle``), so a fix of words another fix or a rule wrote replaces
it there. A fix marked ``remember`` becomes a rule of the podcast, which
every episode applies where no fix of its own does: the fix as given, and
the words heard wherever another rule had written the words it corrects.

A rule that contradicts one the podcast has is not added: one that corrects
the same words otherwise, corrects what the other writes, or writes what the
other corrects. The fix stays in this episode, and the other rule is queued
for review. So does a fix marked ``remember`` on a podcast that remembers no
spellings, or whose wrong side the owner set or the podcast had removed,
with no review.

Naming a label names its speaker. A label with a voice print belongs to a
speaker other episodes of the podcast may share, so its name reaches all of
them; a label without one, under 5 % of the words, is named in this episode
alone. A name already one of the podcast's speakers' joins the label to that
speaker. A label that had a name before the edit, recognised by voice or
given by a correction, keeps it.

A move gives a passage the diarizer put under the wrong label to another of
the episode's numbered labels, which names apply to after, so the passage
reads as said by that label's speaker. It is found by its first and last
words in the text as it stands, fixes included, and stored by the places of
its words in the raw transcript, so later spellings leave it where it is.
Voices keep the diarizer's split: a move changes no voice print, and no
label's number or share.
"""

import asyncio
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
import re

from ..db import LayerDatabase
from ..db.layer_db import (
    MergeSpeaker,
    NameLabel,
    NameSpeaker,
    NewSpeaker,
    SpeakerChange,
    SpellingRules,
)
from ..db.types import Download, Event, Layers, Move, Spelling, spelling_key
from ..path_manager import PathManager
from .index import TranscriptIndex
from .layers import (
    SpellingsSaid,
    SpokenWord,
    apply_spellings,
    correct_spellings,
    move,
)
from .raw import RawTranscript
from .render import label_numbers, render, spoken_words
from .rules import contradict
from .settle import Reading, settle, spelling_of
from .store import read_raw
from .transcript import Transcript

CONTEXT_WORDS = 4
"""How many words on each side of a fix ``FixResult.first`` shows."""

LABEL = re.compile(r"speaker\s*(\d+|\?)", re.IGNORECASE)
"""A label such as ``Speaker 6`` or ``Speaker ?``, which is not a name."""

MOVE_LIMIT = 400
"""The most words one move gives to another label."""

_TOKEN = re.compile(r"[^\W_]+(?:'[^\W_]+)*")


def tokens(text: str) -> list[str]:
    """Reduce text to its words in lower case, without punctuation, to match words copied from it.

    Args:
        text: The text.

    Returns:
        Its words, in order.
    """
    return _TOKEN.findall(text.replace("\u2019", "'").casefold())


@dataclass(frozen=True, slots=True)
class SpellingFix:
    """One misspelling to replace in an episode.

    Attributes:
        wrong: The words as the transcript has them, matched whole and
            ignoring case.
        right: What they should read.
        remember: Whether the podcast remembers it, so that it applies to
            every episode of the podcast. A podcast that remembers no
            spellings gives the editor no such field, so it is false when
            left out.
    """

    wrong: str
    right: str
    remember: bool = False


@dataclass(frozen=True, slots=True)
class FixResult:
    """What one fix of a batch changed.

    Attributes:
        fix: The fix.
        places: How many places it changed; 0 when its words are not in the
            transcript, and then nothing is kept of it.
        first: The first place it changed, as the words around it read after
            the batch; None when it changed nothing.
        owner_corrected: Whether its words are only where the owner's
            corrections wrote them, which it leaves alone, so it changed
            nothing.
    """

    fix: SpellingFix
    places: int
    first: str | None
    owner_corrected: bool


class NameOutcome(StrEnum):
    """What naming a label did."""

    NAMED = "named"
    """The label has the name now."""
    NOT_A_NAME = "not_a_name"
    """The name was empty or a label, such as ``Speaker 6``; nothing changed."""
    UNKNOWN_LABEL = "unknown_label"
    """The episode has no such label; nothing changed."""
    RENAMED = "renamed"
    """The label had another name, given earlier in this edit, and has this one now."""
    RECOGNISED = "recognised"
    """The label's voice was recognised under another name before the edit; nothing changed."""
    OWNER_NAMED = "owner_named"
    """The owner gave the label another name before the edit; nothing changed."""


@dataclass(frozen=True, slots=True)
class NameResult:
    """What naming a label did.

    Attributes:
        outcome: What happened.
        label: The label, as given.
        name: For ``NAMED`` and ``RENAMED``, the name; for ``RECOGNISED``
            and ``OWNER_NAMED``, the name the label keeps; otherwise the name
            given.
        known: For ``NAMED`` and ``RENAMED``, whether the name was already a
            speaker's, so the label joined that speaker.
        same_as: The episode's other labels that have the same name now.
        previous: For ``RENAMED``, the name it had.
    """

    outcome: NameOutcome
    label: str
    name: str
    known: bool
    same_as: tuple[str, ...]
    previous: str | None = None


@dataclass(frozen=True, slots=True)
class Passage:
    """A passage to give to another label of an episode.

    Attributes:
        first_words: Its first words, as the transcript reads, enough of them
            to occur only once.
        last_words: Its last words, the first place they occur from the
            passage's start on.
        label: The label to give it to, such as ``Speaker 2``.
    """

    first_words: str
    last_words: str
    label: str


class MoveOutcome(StrEnum):
    """What moving a passage did."""

    MOVED = "moved"
    """The passage's words are the label's now."""
    ALREADY = "already"
    """Every word of the passage is the label's already; nothing changed."""
    UNKNOWN_LABEL = "unknown_label"
    """The episode has no such numbered label; nothing changed."""
    NOT_FOUND = "not_found"
    """The first words are not in the transcript; nothing changed."""
    REPEATED = "repeated"
    """The first words occur more than once; nothing changed."""
    TOO_FAR = "too_far"
    """The last words do not end the passage within ``MOVE_LIMIT`` words; nothing changed."""


@dataclass(frozen=True, slots=True)
class MoveResult:
    """What moving a passage did.

    Attributes:
        outcome: What happened.
        passage: The passage, as given.
        label: For ``MOVED`` and ``ALREADY``, the label as the episode
            numbers it; otherwise the label given.
        words: For ``MOVED``, how many words of the transcript as it reads
            moved; for ``REPEATED``, how many times the first words occur;
            otherwise 0.
        start: For ``MOVED``, when its first word starts, in seconds.
        end: For ``MOVED``, when its last word ends, in seconds.
    """

    outcome: MoveOutcome
    passage: Passage
    label: str
    words: int
    start: float | None
    end: float | None


@dataclass(frozen=True, slots=True)
class LabelView:
    """One numbered label of an episode, as the editor sees it.

    Attributes:
        label: Such as ``Speaker 2``.
        share: Its part of the episode's words, from 0 to 1.
        name: The name it has, recognised by voice or given in this edit;
            None for none.
    """

    label: str
    share: float
    name: str | None


@dataclass(frozen=True, slots=True)
class EditCounts:
    """What an edit did, as counts.

    Attributes:
        spellings_fixed: The fixes it keeps, remembered ones included.
        spellings_remembered: The fixes its podcast remembers.
        speakers_named: The numbered labels that have a name now and were not
            recognised under one before the edit.
        speakers_unnamed: The numbered labels with no name.
        passages_moved: The passages it gave to another label.
    """

    spellings_fixed: int
    spellings_remembered: int
    speakers_named: int
    speakers_unnamed: int
    passages_moved: int


@dataclass(frozen=True, slots=True)
class EditorView:
    """An episode as an edit shows it.

    Attributes:
        labels: Its numbered labels, in order.
        names_used: The names its podcast has used before: its named
            speakers and the right sides of its remembered spellings, most
            used first, at most 300.
        transcript: Its sentences with every spelling and move of the edit
            so far applied, each spoken by its label rather than its name.
    """

    labels: tuple[LabelView, ...]
    names_used: tuple[str, ...]
    transcript: Transcript


class EpisodeEdit:
    """One edit of one episode, held in memory until it is committed.

    Attributes:
        _layer_db: Where the edit is written.
        _index: The search index, brought up to date once the edit is written.
        _download: The episode.
        _raw: Its raw transcript.
        _heard: Its words as transcribed, with their labels.
        _numbers: ``Speaker N`` by label, for its numbered labels.
        _labels: Each numbered label by its ``Speaker N`` folded to lower case.
        _shares: Each numbered label's share of the words.
        _names_used: The names its podcast has used before.
        _opened: The episode's layers when the edit opened.
        _rules: What the edit may remember.
        _live: The podcast's rules with the edit's own, by ``spelling_key``
            of each wrong side.
        _new_rules: The rules the edit adds, by the same.
        _said: Looks up ``_live``.
        _contradicted: The wrong side's key of each rule the podcast had that
            a fix marked ``remember`` contradicted.
        _fixes: The episode's fixes, the edit's among them.
        _fixed: Every fix that changed a place, by ``spelling_key`` of its
            wrong side as given, and whether the podcast remembers it.
        _moves: The edit's moves, in order.
        _words: The words with every spelling and move of the edit so far
            applied, each with its label.
        _own: The transcribed words a fix of the episode's own wrote over.
        _opened_speakers: The speaker of each label with a voice print when
            the edit opened.
        _opened_printless: The speaker of each label without a print that
            was named when the edit opened.
        _opened_names: The name of every named speaker of the podcast when
            the edit opened, by its ID.
        _by_voice: Labels with a print whose speaker had a name when the edit
            opened, so their voice was recognised under it.
        _by_owner: Labels without a print that had a name when the edit
            opened, which only the owner's corrections give.
        _given: The name the edit gives each label it named, in the order
            each was first named; naming a label again replaces its name.
        _printed: The speaker of each label with a voice print, after the
            names given.
        _printless: The speaker of each label without a print that is named.
        _speaker_names: The name of each named speaker the edit knows of.
        _owners: Every named speaker of the podcast, by name folded to lower
            case.
        _changes: The speaker changes to write, in order.
        _next_ref: The reference of the next speaker the edit adds.
    """

    def __init__(
        self,
        layer_db: LayerDatabase,
        index: TranscriptIndex,
        download: Download,
        raw: RawTranscript,
        opened: Layers,
        rules: SpellingRules,
        printed: dict[str, tuple[int, str | None]],
        printless: dict[str, tuple[int, str]],
        names: dict[int, str],
        names_used: list[str],
    ) -> None:
        self._layer_db = layer_db
        self._index = index
        self._download = download
        self._raw = raw
        self._heard = spoken_words(raw)
        self._numbers = label_numbers(self._heard)
        self._labels = {n.casefold(): label for label, n in self._numbers.items()}
        counts = Counter(w.label for w in self._heard)
        self._shares = {
            label: counts[label] / len(self._heard) for label in self._numbers
        }
        self._names_used = tuple(names_used)
        self._opened = opened
        self._rules = rules
        self._live = {spelling_key(s.wrong): s for s in opened.remembered}
        self._new_rules: dict[str, Spelling] = {}
        self._said = SpellingsSaid(opened.remembered)
        self._contradicted: set[str] = set()
        self._fixes = list(opened.fixes)
        self._fixed: dict[str, bool] = {}
        self._moves: list[Move] = []
        self._words: list[SpokenWord] = []
        self._own: set[int] = set()
        self._read()
        self._opened_speakers = {
            label: speaker for label, (speaker, _) in printed.items()
        }
        self._opened_printless = {
            label: speaker for label, (speaker, _) in printless.items()
        }
        self._opened_names = dict(names)
        self._by_voice = {label for label, (_, name) in printed.items() if name}
        self._by_owner = set(printless)
        self._given: dict[str, str] = {}
        self._printed: dict[str, int] = {}
        self._printless: dict[str, int] = {}
        self._speaker_names: dict[int, str] = {}
        self._owners: dict[str, int] = {}
        self._changes: list[SpeakerChange] = []
        self._next_ref = -1
        self._give_names()

    @property
    def remembers(self) -> bool:
        """Whether the episode's podcast remembers spellings at all."""
        return self._rules.remembers

    def _layers(self) -> Layers:
        """The episode's spellings and moves with the edit's so far, without names."""
        return Layers(
            remembered=tuple(self._live.values()),
            fixes=tuple(self._fixes),
            moves=self._opened.moves + tuple(self._moves),
            names={},
        )

    def _moved(self) -> list[SpokenWord]:
        """The words as transcribed, each with its label after the moves so far."""
        return move(
            self._heard, self._opened.moves + tuple(self._moves), self._raw.digest
        )

    def _read(self) -> None:
        """Apply the spellings and moves as they stand."""
        self._words, replaced = correct_spellings(
            self._moved(), self._said, self._fixes
        )
        own = set(map(id, self._fixes))
        self._own = {
            heard
            for r in replaced
            if id(r.spelling) in own
            for word in self._words[r.first : r.first + r.count]
            for heard in range(word.heard[0], word.heard[1] + 1)
        }

    def _name_of(self, label: str) -> str | None:
        """The name a label has now."""
        speaker = self._printless.get(label, self._printed.get(label))
        return None if speaker is None else self._speaker_names.get(speaker)

    def view(self) -> EditorView:
        """Show the episode as it stands in this edit.

        Returns:
            Its labels, the names its podcast has used, and its transcript.
        """
        return EditorView(
            labels=tuple(
                LabelView(label=n, share=self._shares[label], name=self._name_of(label))
                for label, n in self._numbers.items()
            ),
            names_used=self._names_used,
            transcript=render(self._raw, self._layers()),
        )

    def counts(self) -> EditCounts:
        """Count what the edit has done so far.

        Returns:
            Its fixes and the labels it named and left unnamed.
        """
        names = {label: self._name_of(label) for label in self._numbers}
        return EditCounts(
            spellings_fixed=len(self._fixed),
            spellings_remembered=sum(self._fixed.values()),
            speakers_named=sum(
                1
                for label, name in names.items()
                if name is not None
                and label not in self._by_voice
                and label not in self._by_owner
            ),
            speakers_unnamed=sum(1 for name in names.values() if name is None),
            passages_moved=len(self._moves),
        )

    def _remember(self, rule: Spelling) -> bool:
        """Add a rule to the podcast's, unless it contradicts one of them or was settled.

        Returns:
            Whether the podcast has the rule now.
        """
        key = spelling_key(rule.wrong)
        if key in self._rules.settled:
            return False
        held = self._live.get(key)
        if held is not None and held.right == rule.right:
            return True
        against = {
            k
            for k, other in self._live.items()
            if k not in self._new_rules and contradict(rule, other)
        }
        if against:
            self._contradicted |= against
            return False
        self._new_rules[key] = self._live[key] = rule
        return True

    def fix_spelling(self, fixes: Sequence[SpellingFix]) -> list[FixResult]:
        """Fix one batch of misspellings, everywhere they appear but where the owner corrected.

        A place with words the owner's corrections wrote is left alone, and
        a fix with such a place is kept in this episode alone, even when it
        is to be remembered.

        Args:
            fixes: The batch, each matched against the text as it stood
                before the batch.

        Returns:
            What each fix changed, in the order given.

        Raises:
            ValueError: If a fix's wrong side has no words.
        """
        spellings = [
            Spelling(" ".join(f.wrong.split()), f.right, by_owner=False) for f in fixes
        ]
        after, replacements = apply_spellings(self._words, spellings)
        places = Counter(id(r.spelling) for r in replacements)
        # The same batch over words nobody owns finds the owner's places too.
        _, everywhere = apply_spellings(
            [replace(w, by_owner=False) for w in self._words], spellings
        )
        owners = Counter(id(r.spelling) for r in everywhere) - places
        first: dict[int, str] = {}
        for r in replacements:
            if id(r.spelling) not in first:
                around = after[
                    max(0, r.first - CONTEXT_WORDS) : r.first + r.count + CONTEXT_WORDS
                ]
                first[id(r.spelling)] = " ".join(w.text for w in around)
        remembered = {
            id(spelling)
            for fix, spelling in zip(fixes, spellings, strict=True)
            if fix.remember
            and self._rules.remembers
            and places[id(spelling)]
            and not owners[id(spelling)]
        }
        before, reads = Reading(self._words), Reading(after)
        sharing = Counter(r.first for r in replacements)
        for r in replacements:
            # Words another fix of the batch also wrote are not this rule's alone.
            if id(r.spelling) not in remembered or sharing[r.first] > 1:
                continue
            # Where other rules wrote the words it corrects, what was heard
            # there is a rule of its own.
            span = (after[r.first].heard[0], after[r.first + r.count - 1].heard[1])
            span = before.whole(*reads.whole(*span))
            as_heard = " ".join(w.text for w in self._heard[span[0] : span[1] + 1])
            if before.text(*span) != as_heard and self._own.isdisjoint(
                range(span[0], span[1] + 1)
            ):
                self._remember(spelling_of(self._heard, reads, *span, by_owner=False))
        for spelling in spellings:
            if places[id(spelling)]:
                kept = id(spelling) in remembered and self._remember(spelling)
                self._fixed[spelling_key(spelling.wrong)] = kept
        if replacements:
            self._said = SpellingsSaid(list(self._live.values()))
            self._fixes = settle(
                self._moved(), after, self._said, self._fixes, by_owner=False
            )
            self._read()
        return [
            FixResult(
                fix=fix,
                places=places[id(spelling)],
                first=first.get(id(spelling)),
                owner_corrected=not places[id(spelling)] and bool(owners[id(spelling)]),
            )
            for fix, spelling in zip(fixes, spellings, strict=True)
        ]

    def name_speaker(self, label: str, name: str) -> NameResult:
        """Name one numbered label of the episode, or name again one this edit named.

        Args:
            label: Such as ``Speaker 2``.
            name: Who it is.

        Returns:
            What naming it did.
        """
        name = " ".join(name.split())
        raw_label = self._labels.get(" ".join(label.split()).casefold())
        if not name or LABEL.fullmatch(name):
            return NameResult(NameOutcome.NOT_A_NAME, label, name, False, ())
        if raw_label is None:
            return NameResult(NameOutcome.UNKNOWN_LABEL, label, name, False, ())
        current = self._name_of(raw_label)
        known = name.casefold() in self._owners
        if known:
            # A name already in use is written as it is there.
            name = self._speaker_names[self._owners[name.casefold()]]
        if current is not None and current.casefold() == name.casefold():
            name, previous = current, None
        elif raw_label in self._by_voice or raw_label in self._by_owner:
            assert current is not None
            outcome = (
                NameOutcome.RECOGNISED
                if raw_label in self._by_voice
                else NameOutcome.OWNER_NAMED
            )
            return NameResult(outcome, label, current, False, ())
        else:
            previous = current
            # Labels the owner joined into one speaker are named together.
            opened = self._opened_speakers.get(raw_label)
            for other in [
                other
                for other in self._given
                if other != raw_label
                and opened is not None
                and self._opened_speakers.get(other) == opened
            ]:
                del self._given[other]
            self._given[raw_label] = name
            self._give_names()
        same_as = tuple(
            n
            for other, n in self._numbers.items()
            if other != raw_label
            and (other_name := self._name_of(other)) is not None
            and other_name.casefold() == name.casefold()
        )
        return NameResult(
            NameOutcome.NAMED if previous is None else NameOutcome.RENAMED,
            label,
            self._speaker_names[self._owners[name.casefold()]],
            known,
            same_as,
            previous,
        )

    def _give_names(self) -> None:
        """Work out the speaker changes that give every label the name this edit gave it.

        They are worked out again from the speakers as the edit opened each
        time a label is named, so a label named again leaves nothing of its
        earlier name behind.
        """
        self._printed = dict(self._opened_speakers)
        self._printless = dict(self._opened_printless)
        self._speaker_names = dict(self._opened_names)
        self._owners = {n.casefold(): s for s, n in self._opened_names.items()}
        self._changes = []
        self._next_ref = -1
        for label, name in self._given.items():
            # One name is given per speaker the edit opened on, so none reached it yet.
            assert self._name_of(label) is None
            self._name(label, name, self._owners.get(name.casefold()))

    def _name(self, label: str, name: str, owner: int | None) -> None:
        """Give a label without a name a name, as ``name_speaker`` describes."""
        speaker = self._printed.get(label)
        if speaker is not None:
            if owner is None:
                self._changes.append(NameSpeaker(speaker=speaker, name=name))
                self._speaker_names[speaker] = name
                self._owners[name.casefold()] = speaker
                return
            self._changes.append(
                MergeSpeaker(
                    speaker=speaker, into=owner, name=self._speaker_names[owner]
                )
            )
            for other, other_speaker in self._printed.items():
                if other_speaker == speaker:
                    self._printed[other] = owner
            return
        if owner is None:
            owner = self._next_ref
            self._next_ref -= 1
            self._changes.append(NewSpeaker(ref=owner, name=name))
            self._speaker_names[owner] = name
            self._owners[name.casefold()] = owner
        self._changes.append(
            NameLabel(label=label, speaker=owner, name=self._speaker_names[owner])
        )
        self._printless[label] = owner

    def move_passage(
        self, passage: Passage, reading: tuple[float, float]
    ) -> MoveResult:
        """Give a passage to another numbered label of the episode.

        Its first words are looked for in the whole transcript as it reads
        now, starting a word, ignoring case and punctuation. Where they occur
        more than once, the one place that starts within ``reading`` is
        meant; with none there, or more than one, the passage is refused as
        repeated. Its last words are found where they first occur from where
        the first words start, which may be inside them, since the first
        words may run past the passage to occur only once. Words a
        spelling wrote in place of the same transcribed words are moved
        together, and counted, when the passage takes any of them.

        Args:
            passage: The passage and its label.
            reading: The part of the episode the editor is reading, from the
                time a word may start at to the time words stop, in seconds.

        Returns:
            What moving it did.
        """
        label = self._labels.get(" ".join(passage.label.split()).casefold())
        if label is None:
            return MoveResult(
                MoveOutcome.UNKNOWN_LABEL, passage, passage.label, 0, None, None
            )
        flat: list[str] = []
        word_of: list[int] = []
        starting: dict[str, list[int]] = defaultdict(list)
        anywhere: dict[str, list[int]] = defaultdict(list)
        for i, word in enumerate(self._words):
            for k, token in enumerate(tokens(word.text)):
                if k == 0:
                    starting[token].append(len(flat))
                anywhere[token].append(len(flat))
                flat.append(token)
                word_of.append(i)

        def ends(words: list[str], at: dict[str, list[int]]) -> list[int]:
            """The last token of each place ``words`` occur from a position in ``at``, in order."""
            if not words:
                return []
            n = len(words)
            return [p + n - 1 for p in at[words[0]] if flat[p : p + n] == words]

        first_words = tokens(passage.first_words)
        found = ends(first_words, starting)
        if not found:
            return MoveResult(
                MoveOutcome.NOT_FOUND, passage, passage.label, 0, None, None
            )
        opens = [p - len(first_words) + 1 for p in found]
        if len(opens) > 1:
            here = [
                p
                for p in opens
                if reading[0] <= self._words[word_of[p]].start < reading[1]
            ]
            if len(here) != 1:
                return MoveResult(
                    MoveOutcome.REPEATED, passage, passage.label, len(opens), None, None
                )
            opens = here
        last_words = tokens(passage.last_words)
        opening = opens[0]
        first = word_of[opening]
        last = next(
            (
                word_of[p]
                for p in ends(last_words, anywhere)
                if p - len(last_words) + 1 >= opening
            ),
            None,
        )
        # Words a spelling wrote in place of the same transcribed words move together.
        while first > 0 and (
            self._words[first - 1].heard[1] >= self._words[first].heard[0]
        ):
            first -= 1
        while (
            last is not None
            and last + 1 < len(self._words)
            and (self._words[last + 1].heard[0] <= self._words[last].heard[1])
        ):
            last += 1
        if last is None or last - first >= MOVE_LIMIT:
            return MoveResult(
                MoveOutcome.TOO_FAR, passage, passage.label, 0, None, None
            )
        if all(word.label == label for word in self._words[first : last + 1]):
            return MoveResult(
                MoveOutcome.ALREADY, passage, self._numbers[label], 0, None, None
            )
        start, end = self._words[first].start, self._words[last].end
        self._moves.append(
            Move(
                first=self._words[first].heard[0],
                last=self._words[last].heard[1],
                label=label,
                transcript=self._raw.digest,
            )
        )
        self._read()
        return MoveResult(
            MoveOutcome.MOVED,
            passage,
            self._numbers[label],
            last - first + 1,
            start,
            end,
        )

    async def commit(self, event: Event) -> None:
        """Write the whole edit and mark the episode edited, then update search in the background.

        Args:
            event: The event that records the edit, written in the same
                transaction.

        Raises:
            TranscriptChangedError: If the episode was transcribed again or
                removed since the edit was opened, a correction changed its
                spellings or names, or a speaker it joins a label to was
                deleted or renamed; nothing of it is written.
            DatabaseOperationError: If the write fails; nothing of the edit
                is written then.
        """
        assert self._download.transcribed_at is not None
        await self._layer_db.commit_edit(
            self._download.feed_id,
            self._download.id,
            self._download.transcribed_at,
            opened=self._opened.digest(),
            speakers=self._opened_speakers,
            fixes=self._fixes,
            remembered=list(self._new_rules.values()),
            contradicted=self._contradicted,
            moves=self._moves,
            changes=self._changes,
            event=event,
        )
        self._index.request_sync(self._download.feed_id)


class TranscriptEdits:
    """Open edits of episodes' transcripts.

    Attributes:
        _layer_db: Reads and writes the layers.
        _index: The search index, brought up to date after each commit.
        _paths: Locates raw transcripts.
    """

    def __init__(
        self, layer_db: LayerDatabase, index: TranscriptIndex, paths: PathManager
    ) -> None:
        self._layer_db = layer_db
        self._index = index
        self._paths = paths

    async def open(self, download: Download) -> EpisodeEdit:
        """Start an edit of an episode anypod transcribed and recognised the voices of.

        Args:
            download: The episode.

        Returns:
            The edit, holding nothing yet.

        Raises:
            ValueError: If its voices have not been recognised yet.
            FileNotFoundError: If its raw transcript is gone.
        """
        raw = await asyncio.to_thread(
            read_raw, self._paths.raw_transcript_path(download.feed_id, download.id)
        )
        key = (download.feed_id, download.id)
        # The layers are read first: a correction after this read changes
        # them, so the commit refuses the edit even if it changed what is
        # read below.
        opened = (await self._layer_db.layers([key]))[key]
        rules = await self._layer_db.spelling_rules(download.feed_id)
        speakers = await self._layer_db.episode_speakers(download.feed_id, download.id)
        if missing := {v.label for v in raw.voices} - speakers.printed.keys():
            raise ValueError(
                f"The voices {sorted(missing)} of {download.feed_id}/{download.id} "
                "have not been recognised yet."
            )
        return await asyncio.to_thread(
            EpisodeEdit,
            self._layer_db,
            self._index,
            download,
            raw,
            opened,
            rules,
            speakers.printed,
            speakers.printless,
            speakers.names,
            speakers.used,
        )
