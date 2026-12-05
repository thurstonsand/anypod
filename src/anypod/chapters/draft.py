"""An episode's chapters while the editor writes them: the creator's to start, changed by ``add_chapter`` and ``mark_ad``.

The draft holds topics and ads apart, and works out the chapters a listener
sees from them each time they change:

- A topic starts where it was written: the creator's time, or the word the
  editor named. The creator's topics start in place; one the editor replaces
  keeps the creator's chapter it came from, as changed.
- An ad runs from its first word to the word after its last. An ad covers a
  topic's start when the start falls inside it, or nothing is said between
  that start and the ad's first word; the topic then starts at the ad's end.
  Topics so stacked at one end leave the one written last.
- Where an ad ends and no topic starts, the topic it interrupted resumes
  under its own title.
- A chapter with no word starting in it is not published, and the first
  published chapter starts at 0, unless it is an ad with words before it.
- What is published leaves out a chapter shorter than ``MIN_LENGTH``
  seconds, other than the first, its time joining the chapter before it,
  and puts talk no chapter covers, before an ad or after one with no topic
  before it, under the episode's title.

Every start the editor gives is the start of a word of the transcript, found
by the words it begins with among the parts the editor has read.
"""

from bisect import bisect_left
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
import math

from ..db.types import Chapter
from ..transcripts.edit import tokens
from ..transcripts.transcript import Transcript, Word, clock
from .description import CreatorChapter

MIN_GAP = 10.0
"""How near, in seconds, the editor may start a topic to another topic's start."""

MOVE_LIMIT = 60.0
"""How far, in seconds, a creator's chapter may move from where the creator started it."""

MIN_LENGTH = 10.0
"""How long, in seconds, a published chapter other than the first must be."""

AD_MIN = 10.0
"""How long, in seconds, an ad must be to be marked."""

AD_LIMIT = 1_200
"""The most words one ad may take."""

AD_PREFIX = "Ad: "
"""What an ad's title starts with, before its sponsor."""


@dataclass(frozen=True, slots=True)
class Topic:
    """A chapter of the conversation, where it was written.

    Attributes:
        start: Where it was written to start, in seconds.
        title: Its title.
        creator: The creator's chapter it is, or replaced; None for the
            editor's own.
        changed: Whether the editor replaced the creator's chapter with it.
    """

    start: float
    title: str
    creator: CreatorChapter | None
    changed: bool


@dataclass(frozen=True, slots=True)
class Ad:
    """An ad, from its first word to the word after its last.

    Attributes:
        start: When its first word starts, in seconds.
        end: When the word after its last starts, or the episode's end.
        sponsor: Whose ad it is.
        replaced: The creator's chapter it replaced, if any.
    """

    start: float
    end: float
    sponsor: str
    replaced: CreatorChapter | None

    @property
    def title(self) -> str:
        """Its chapter's title."""
        return f"{AD_PREFIX}{self.sponsor}"


class Whose(StrEnum):
    """Whose a chapter is, as the editor's messages say it."""

    CREATOR = "the creator's"
    CHANGED = "the creator's, changed"
    YOURS = "yours"


@dataclass(frozen=True, slots=True)
class Shown:
    """One chapter as the listener sees it.

    Attributes:
        start: When it starts, in seconds; 0 for the first published one.
        title: Its title.
        whose: Whose it is.
        source: The topic or ad it shows; for a resumed chapter, the topic
            it resumes.
        resumed: Whether it resumes a topic after an ad.
        published: Whether a word starts in it.
    """

    start: float
    title: str
    whose: Whose
    source: Topic | Ad
    resumed: bool
    published: bool

    @property
    def ad(self) -> bool:
        """Whether it is an ad."""
        return isinstance(self.source, Ad)


class Outcome(StrEnum):
    """What a call to start a chapter or mark an ad did."""

    ADDED = "added"
    EMPTY = "empty"
    NOT_FOUND = "not_found"
    REPEATED = "repeated"
    NO_SUCH_CHAPTER = "no_such_chapter"
    IN_AD = "in_ad"
    TOO_CLOSE = "too_close"
    TOO_FAR = "too_far"
    MOVED_TOO_FAR = "moved_too_far"
    TOO_SHORT = "too_short"
    OVERLAPS = "overlaps"


@dataclass(frozen=True, slots=True)
class Result:
    """What one chapter or ad of a call did.

    Attributes:
        outcome: What happened.
        start: Where the chapter or ad starts now, for ``ADDED``.
        end: Where an ad ends, for ``ADDED``.
        replaced: The chapter it replaced, as it was shown.
        pushed: Chapters an ad moved to its end, as they are shown now.
        near: The chapter in the way, for ``TOO_CLOSE``, ``IN_AD`` and
            ``OVERLAPS``, or nearest the time asked for, for
            ``NO_SUCH_CHAPTER``.
        asked: The time asked for, for ``NO_SUCH_CHAPTER``.
        count: How many times the first words occur, for ``REPEATED``.
        seconds: How long the ad is, for ``TOO_SHORT``, or how far the
            chapter would be from where the creator started it, for
            ``MOVED_TOO_FAR``.
        creator: The creator's chapter it would move, for ``MOVED_TOO_FAR``.
    """

    outcome: Outcome
    start: float | None = None
    end: float | None = None
    replaced: Shown | None = None
    pushed: tuple[Shown, ...] = ()
    near: Shown | Ad | None = None
    asked: str | None = None
    count: int = 0
    seconds: int = 0
    creator: CreatorChapter | None = None


@dataclass(frozen=True, slots=True)
class Counts:
    """How many published chapters of each kind a draft has.

    Attributes:
        chapters: Every published chapter.
        creators: The creator's, a resumed one among them when it resumes
            the creator's.
        moved: Those of the creator's whose start is not the creator's.
        added: The editor's own, a resumed one among them when it resumes
            the editor's.
        sponsors: Each ad's sponsor, in order.
    """

    chapters: int
    creators: int
    moved: int
    added: int
    sponsors: tuple[str, ...]


def parse_clock(text: str) -> int | None:
    """Read a time such as ``0:02:16`` or ``2:16`` as whole seconds, or None."""
    parts = text.strip().split(":")
    if not 1 <= len(parts) <= 3 or not all(p.isdigit() for p in parts):
        return None
    seconds = 0
    for part in parts:
        seconds = seconds * 60 + int(part)
    return seconds


class ChapterDraft:
    """An episode's chapters while one run of the editor changes them.

    Attributes:
        _words: Every word of the transcript, in order.
        _starts: When each word starts, in order.
        _flat: Each word's tokens, one after another, as ``tokens`` gives them.
        _word_of: The word each token belongs to.
        _starting: Where each token starts a word, by token.
        _anywhere: Where each token is, by token.
        _duration: How long the episode is, in seconds.
        _untitled: The topic talk no chapter covers is published under,
            titled as the episode.
        _topics: The topics, in the order they were written.
        _ads: The ads, in the order they were marked.
    """

    def __init__(
        self,
        transcript: Transcript,
        duration: float,
        creators: Sequence[CreatorChapter],
        episode_title: str,
    ) -> None:
        self._words: list[Word] = [
            word for sentence in transcript.sentences for word in sentence.words or ()
        ]
        self._starts = [word.start for word in self._words]
        self._flat: list[str] = []
        self._word_of: list[int] = []
        self._starting: defaultdict[str, list[int]] = defaultdict(list)
        self._anywhere: defaultdict[str, list[int]] = defaultdict(list)
        for i, word in enumerate(self._words):
            for k, token in enumerate(tokens(word.text)):
                if k == 0:
                    self._starting[token].append(len(self._flat))
                self._anywhere[token].append(len(self._flat))
                self._flat.append(token)
                self._word_of.append(i)
        self._duration = max(duration, self._words[-1].end if self._words else 0.0)
        self._topics = [
            Topic(c.start, c.title, creator=c, changed=False) for c in creators
        ]
        self._ads: list[Ad] = []
        self._untitled = Topic(0.0, episode_title, creator=None, changed=False)

    # --- What the listener sees ---

    def _said(self, start: float, stop: float) -> bool:
        """Whether a word starts at or after ``start`` and before ``stop``."""
        i = bisect_left(self._starts, start)
        return i < len(self._starts) and self._starts[i] < stop

    def _covers(self, ad: Ad, time: float) -> bool:
        return ad.start <= time < ad.end or (
            time < ad.start and not self._said(time, ad.start)
        )

    def _whose(self, topic: Topic) -> Whose:
        if topic.creator is None:
            return Whose.YOURS
        return Whose.CHANGED if topic.changed else Whose.CREATOR

    def _layout(self) -> list[Shown]:
        """Work out every chapter, published or not, where each starts before the first is moved to 0."""
        ads = sorted(self._ads, key=lambda a: a.start)
        placed: list[tuple[float, int, float, Shown]] = []
        for written in self._topics:
            at = written.start
            for ad in ads:
                if self._covers(ad, at):
                    at = ad.end
            shown = Shown(at, written.title, self._whose(written), written, False, True)
            placed.append((at, 1, written.start, shown))
        for ad in ads:
            shown = Shown(ad.start, ad.title, Whose.YOURS, ad, False, True)
            placed.append((ad.start, 0, ad.start, shown))
        placed.sort(key=lambda p: p[:3])
        listed: list[Shown] = []
        topic: Shown | None = None
        for i, (_, _, _, shown) in enumerate(placed):
            listed.append(shown)
            if not shown.ad:
                topic = shown
                continue
            ad = shown.source
            assert isinstance(ad, Ad)
            after = placed[i + 1][0] if i + 1 < len(placed) else math.inf
            if topic is not None and after != ad.end and ad.end < self._duration:
                listed.append(
                    replace(topic, start=ad.end, resumed=True, published=True)
                )
        return [
            replace(
                shown,
                published=self._said(
                    shown.start,
                    listed[i + 1].start if i + 1 < len(listed) else math.inf,
                ),
            )
            for i, shown in enumerate(listed)
        ]

    def shown(self) -> list[Shown]:
        """Work out every chapter, published or not, in the order they start.

        Returns:
            The chapters; ``published`` marks the ones a listener gets.
        """
        shown = self._layout()
        first = next((i for i, s in enumerate(shown) if s.published), None)
        if first is not None and (
            not shown[first].ad or not self._said(0.0, shown[first].start)
        ):
            shown[first] = replace(shown[first], start=0.0)
        return shown

    def _published(self) -> list[Shown]:
        """The chapters a listener gets, talk no chapter covers under the episode's title, none too short."""
        listed: list[Shown] = []
        topic = False
        shown = [s for s in self.shown() if s.published]
        for i, s in enumerate(shown):
            if not listed and s.start > 0:
                listed.append(
                    Shown(
                        0.0,
                        self._untitled.title,
                        Whose.YOURS,
                        self._untitled,
                        False,
                        True,
                    )
                )
            listed.append(s)
            topic = topic or not s.ad
            if s.ad and not topic:
                ad = s.source
                assert isinstance(ad, Ad)
                stop = shown[i + 1].start if i + 1 < len(shown) else math.inf
                if self._said(ad.end, stop):
                    listed.append(
                        Shown(
                            ad.end,
                            self._untitled.title,
                            Whose.YOURS,
                            self._untitled,
                            True,
                            True,
                        )
                    )
        keep = long_enough([s.start for s in listed], self._duration)
        published: list[Shown] = []
        topic_before: Shown | None = None
        for chapter, kept in zip(listed, keep, strict=True):
            if not kept:
                continue
            # A chapter resumes only the topic published before the ad it follows.
            resumes = chapter.resumed and (
                topic_before is not None and topic_before.source is chapter.source
            )
            published.append(replace(chapter, resumed=resumes))
            if not chapter.ad:
                topic_before = chapter
        return published

    def chapters(self) -> list[Chapter]:
        """The published chapters, as they are stored."""
        stored: list[Chapter] = []
        for shown in self._published():
            source = shown.source
            creator = (
                source.replaced
                if isinstance(source, Ad)
                else None
                if shown.resumed
                else source.creator
            )
            stored.append(
                Chapter(
                    start=shown.start,
                    title=shown.title,
                    ad=shown.ad,
                    resumed=shown.resumed,
                    creator_start=None if creator is None else creator.start,
                    creator_title=None if creator is None else creator.title,
                )
            )
        return stored

    def counts(self) -> Counts:
        """Count the published chapters of each kind."""
        published = self._published()
        topics = [s for s in published if not s.ad]
        creators = [
            s
            for s in topics
            if isinstance(s.source, Topic) and s.source.creator is not None
        ]
        return Counts(
            chapters=len(published),
            creators=len(creators),
            moved=sum(
                1
                for s in creators
                if not s.resumed
                and isinstance(s.source, Topic)
                and s.source.creator is not None
                and math.floor(s.start) != math.floor(s.source.creator.start)
            ),
            added=len(topics) - len(creators),
            sponsors=tuple(
                s.source.sponsor for s in published if isinstance(s.source, Ad)
            ),
        )

    # --- Finding words ---

    def _find(
        self, first_words: str, last_words: str | None, reading: tuple[float, float]
    ) -> tuple[int, int | None] | Result:
        """Find a passage among the words read so far by its first words and, when given, its last.

        Its first words must start a word, ignoring case and punctuation.
        Where they occur more than once, the one place in the part being
        read is meant. Its last words are found where they first occur from
        where the first words start.

        Returns:
            The indices of its first and last word, the last None when no
            last words were given; or why it was not found.
        """
        read = bisect_left(self._starts, reading[1])

        def places(words: list[str], at: dict[str, list[int]]) -> list[int]:
            if not words:
                return []
            n = len(words)
            return [
                p
                for p in at.get(words[0], ())
                if self._flat[p : p + n] == words
                and self._word_of[min(p + n - 1, len(self._flat) - 1)] < read
            ]

        opens = places(tokens(first_words), self._starting)
        if not opens:
            return Result(Outcome.NOT_FOUND)
        if len(opens) > 1:
            here = [
                p
                for p in opens
                if reading[0] <= self._words[self._word_of[p]].start < reading[1]
            ]
            if len(here) != 1:
                return Result(Outcome.REPEATED, count=len(opens))
            opens = here
        opening = opens[0]
        first = self._word_of[opening]
        if last_words is None:
            return (first, None)
        ending = tokens(last_words)
        last = next(
            (
                self._word_of[p + len(ending) - 1]
                for p in places(ending, self._anywhere)
                if p >= opening
            ),
            None,
        )
        if last is None or last - first >= AD_LIMIT:
            return Result(Outcome.TOO_FAR)
        return (first, last)

    def _replaced(self, replaces: str | None) -> Shown | Result | None:
        """The chapter shown at the time ``replaces`` names; None when it names none."""
        if replaces is None:
            return None
        shown = [s for s in self.shown() if not s.resumed]
        asked = parse_clock(replaces)
        if asked is not None:
            for s in sorted(shown, key=lambda s: not s.published):
                if math.floor(s.start) == asked:
                    return s
        resumed = [
            s
            for s in self.shown()
            if s.resumed and s.published and math.floor(s.start) == asked
        ]
        if resumed:
            # A resumed chapter goes away by itself when another takes its place.
            return None
        published = [s for s in shown if s.published]
        nearest = min(
            published,
            key=lambda s: abs(s.start - (asked or 0)),
            default=None,
        )
        return Result(
            Outcome.NO_SUCH_CHAPTER,
            near=nearest,
            asked=replaces.strip() if asked is None else clock(asked),
        )

    def _remove(self, replaced: Shown | None) -> None:
        if replaced is None:
            return
        if isinstance(replaced.source, Ad):
            self._ads.remove(replaced.source)
        else:
            self._topics.remove(replaced.source)

    # --- The editor's tools ---

    def add_chapter(
        self,
        first_words: str,
        title: str,
        replaces: str | None,
        reading: tuple[float, float],
    ) -> Result:
        """Start a chapter at the word its first words begin with.

        A chapter that starts within ``MIN_GAP`` seconds after an ad's end,
        where a resumed chapter starts, starts at the ad's end in its place.

        Args:
            first_words: The words it starts with.
            title: Its title.
            replaces: The shown start of the chapter it replaces, or None.
            reading: The part being read.

        Returns:
            What starting it did.
        """
        title = " ".join(title.split())
        if not title:
            return Result(Outcome.EMPTY)
        found = self._find(first_words, None, reading)
        if isinstance(found, Result):
            return found
        replaced = self._replaced(replaces)
        if isinstance(replaced, Result):
            return replaced
        replacing = None if replaced is None else replaced.source
        start = self._words[found[0]].start
        for ad in self._ads:
            if ad is not replacing and ad.start <= start < ad.end:
                return Result(Outcome.IN_AD, near=ad)
        # Judged against where the chapters start without the replaced one, before
        # the first moves to 0: without a replaced ad, the chapters it pushed go back
        # to their starts.
        topics, ads = list(self._topics), list(self._ads)
        self._remove(replaced)
        layout = self._layout()
        creator = replacing.creator if isinstance(replacing, Topic) else None
        if (
            isinstance(replacing, Topic)
            and replaced is not None
            and start == replaced.start
        ):
            # A retitle in place keeps where the chapter was written, so an ad
            # that pushed it still does.
            start = replacing.start
        else:
            for s in layout:
                if s.resumed and s.published and s.start < start < s.start + MIN_GAP:
                    start = s.start
        if creator is not None and abs(start - creator.start) > MOVE_LIMIT:
            self._topics, self._ads = topics, ads
            return Result(
                Outcome.MOVED_TOO_FAR,
                seconds=math.ceil(abs(start - creator.start)),
                creator=creator,
            )
        near = next(
            (
                s
                for s in layout
                if s.published
                and not s.ad
                and not s.resumed
                and abs(s.start - start) < MIN_GAP
            ),
            None,
        )
        if near is not None:
            self._topics, self._ads = topics, ads
            return Result(Outcome.TOO_CLOSE, near=near)
        topic = Topic(start, title, creator=creator, changed=creator is not None)
        self._topics.append(topic)
        now = next(s for s in self.shown() if s.source is topic and not s.resumed)
        return Result(Outcome.ADDED, start=now.start, replaced=replaced)

    def mark_ad(
        self,
        first_words: str,
        last_words: str,
        sponsor: str,
        replaces: str | None,
        reading: tuple[float, float],
    ) -> Result:
        """Make an ad a chapter of its own, from its first words to its last.

        Args:
            first_words: Its first words.
            last_words: Its last words.
            sponsor: Whose ad it is.
            replaces: The shown start of the chapter it replaces, or None.
            reading: The part being read.

        Returns:
            What marking it did, with the chapters it moved to its end.
        """
        sponsor = " ".join(sponsor.split())
        if not sponsor:
            return Result(Outcome.EMPTY)
        found = self._find(first_words, None, reading)
        if isinstance(found, Result):
            return found
        replaced = self._replaced(replaces)
        if isinstance(replaced, Result):
            return replaced
        found = self._find(first_words, last_words, reading)
        if isinstance(found, Result):
            return found
        first, last = found
        assert last is not None
        replacing = None if replaced is None else replaced.source
        start = self._words[first].start
        end = (
            self._words[last + 1].start
            if last + 1 < len(self._words)
            else self._duration
        )
        if end - start < AD_MIN:
            return Result(Outcome.TOO_SHORT, seconds=math.floor(end - start))
        for ad in self._ads:
            if ad is not replacing and ad.start < end and start < ad.end:
                return Result(Outcome.OVERLAPS, near=ad)
        before = {
            id(s.source): s.start
            for s in self.shown()
            if s.published and not s.resumed and not s.ad
        }
        old = replaced.source if replaced is not None else None
        ad = Ad(
            start,
            end,
            sponsor,
            replaced=old.creator
            if isinstance(old, Topic)
            else old.replaced
            if isinstance(old, Ad)
            else None,
        )
        self._remove(replaced)
        self._ads.append(ad)
        pushed = tuple(
            s
            for s in self.shown()
            if s.published
            and not s.resumed
            and not s.ad
            and s.start == end
            and before.get(id(s.source)) not in (None, end)
        )
        return Result(
            Outcome.ADDED, start=start, end=end, replaced=replaced, pushed=pushed
        )


def long_enough(starts: Sequence[float], duration: float) -> list[bool]:
    """Say which chapters are published by length: the first, and each at least ``MIN_LENGTH`` seconds long.

    A chapter's length runs to the next published one, so each is judged
    from the last back.

    Args:
        starts: When each chapter starts, in order.
        duration: How long the episode is, in seconds.

    Returns:
        Whether each is published.
    """
    keep = [True] * len(starts)
    stop = duration
    for i in range(len(starts) - 1, 0, -1):
        # Rounded so a chapter of exactly MIN_LENGTH between float times is kept.
        keep[i] = round(stop - starts[i], 6) >= MIN_LENGTH
        if keep[i]:
            stop = starts[i]
    return keep


def creator_only(creators: Sequence[CreatorChapter], duration: float) -> list[Chapter]:
    """Store the creator's chapters as they are, for an episode the editor does not chapter.

    Args:
        creators: The creator's chapters.
        duration: How long the episode is, in seconds.

    Returns:
        Them, as stored, leaving out any but the first shorter than
        ``MIN_LENGTH`` seconds.
    """
    keep = long_enough([c.start for c in creators], duration)
    return [
        Chapter(
            start=c.start,
            title=c.title,
            ad=False,
            resumed=False,
            creator_start=c.start,
            creator_title=c.title,
        )
        for c, kept in zip(creators, keep, strict=True)
        if kept
    ]
