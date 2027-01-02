"""The editor's review of a podcast's spelling rules: which are due one, and what becomes of them.

``transcripts/rules.py`` says which rules are due a review, from the rules and
the episodes' own fixes alone. A review is one request in a conversation of
its own: it shows the model the rules, how the podcast's titles and
descriptions spell each side, and some places each applies or is overruled.
The model keeps, replaces or removes each. An answer that would leave two
rules contradicting each other, or that brings back one the owner settled,
is sent back to be made again.
"""

import asyncio
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from itertools import groupby
from operator import attrgetter
import re

from pydantic import BaseModel
from pydantic_ai import Agent, ModelRetry, RunContext
from pydantic_ai.models import Model
from pydantic_ai.usage import RunUsage

from ..db import (
    DownloadDatabase,
    EventDatabase,
    FeedDatabase,
    LayerDatabase,
    events,
)
from ..db.layer_db import EpisodeKey, ReviewedSpelling
from ..db.types import Download, Layers, Spelling, spelling_key
from ..transcripts import TranscriptKind, transcript_kind
from ..transcripts.index import Stretch, TranscriptIndex
from ..transcripts.layers import (
    SpellingsSaid,
    SpokenWord,
    correct_spellings,
    folded_words,
)
from ..transcripts.rules import Rule, contradict, due, overruled, overrules
from .agent import RetryRequest, refusals
from .models import EditorFailure
from .rules_prompt import (
    NAMES_SHOWN,
    PLACES_SHOWN,
    Mentions,
    Place,
    RuleEvidence,
    review_message,
    system_prompt,
)
from .search import web_search

CONTEXT_WORDS = 8
"""How many words on each side of a place a review shows."""

MENTION_CHARS = 40
"""How many characters on each side of a mention in a description a review shows."""

REPLACEMENTS = 3
"""The most rules one is replaced by."""

ANSWER_RETRIES = 3
"""How often an answer that cannot be applied is sent back."""


class VerdictKind(StrEnum):
    """What a review makes of a rule."""

    KEEP = "keep"
    REPLACE = "replace"
    REMOVE = "remove"


class NewRule(BaseModel):
    """A rule to have in place of one reviewed."""

    wrong: str
    right: str


class Verdict(BaseModel):
    """What the model makes of one rule, by its number in the message."""

    rule: int
    verdict: VerdictKind
    rules: list[NewRule]
    reason: str


@dataclass(frozen=True, slots=True)
class Review:
    """Rules due a review, and what an answer must fit.

    Attributes:
        feed_id: The podcast's feed.
        group: The rules.
        overruled: The fixes that overrule each rule by episode, by the
            ``spelling_key`` of its wrong side.
        others: The podcast's other live rules.
        settled: The ``spelling_key`` of each wrong side the owner set or the
            podcast had removed.
    """

    feed_id: str
    group: tuple[Rule, ...]
    overruled: dict[str, dict[str, list[Spelling]]]
    others: tuple[Spelling, ...]
    settled: frozenset[str]

    @property
    def key(self) -> frozenset[int]:
        """What tells this review from another: its rules' rows."""
        return frozenset(rule.id for rule in self.group)

    def becomes(self, verdicts: Sequence[Verdict]) -> list[tuple[Spelling, ...]]:
        """Work out what each rule becomes.

        Args:
            verdicts: The model's answer.

        Returns:
            The rules to have in place of each, in the group's order.

        Raises:
            ModelRetry: If the answer cannot be applied, saying why.
        """
        by_number = {verdict.rule: verdict for verdict in verdicts}
        if sorted(v.rule for v in verdicts) != list(range(1, len(self.group) + 1)):
            raise ModelRetry("Give exactly one verdict for each rule.")
        becomes: list[tuple[Spelling, ...]] = []
        taken = set(self.settled)
        for number, rule in enumerate(self.group, 1):
            verdict = by_number[number]
            match verdict.verdict:
                case VerdictKind.KEEP:
                    new = (rule.spelling,)
                case VerdictKind.REMOVE:
                    new = ()
                case VerdictKind.REPLACE:
                    new = tuple(
                        Spelling(
                            " ".join(r.wrong.split()),
                            " ".join(r.right.split()),
                            by_owner=False,
                        )
                        for r in verdict.rules
                    )
                    self._check_replacements(number, rule.spelling, new)
            if verdict.verdict is not VerdictKind.REPLACE and verdict.rules:
                raise ModelRetry(f"Rule {number}: give rules only with replace.")
            becomes.append(new)
        live = [*self.others, *(new for some in becomes for new in some)]
        wrongs = {spelling_key(rule.spelling.wrong) for rule in self.group}
        taken |= {spelling_key(other.wrong) for other in self.others}
        for rule, new in (
            (rule, new)
            for rule, some in zip(self.group, becomes, strict=True)
            for new in some
        ):
            key = spelling_key(new.wrong)
            if key in taken or key in wrongs - {spelling_key(rule.spelling.wrong)}:
                raise ModelRetry(
                    f'"{new.wrong}" cannot be replaced here: another rule has '
                    "those words, or the podcast removed one that did."
                )
            taken.add(key)
            for other in live:
                if other is not new and contradict(new, other):
                    raise ModelRetry(
                        f'"{new.wrong}" -> "{new.right}" contradicts '
                        f'"{other.wrong}" -> "{other.right}".'
                        + (
                            ""
                            if spelling_key(other.wrong) in wrongs
                            else " That rule is not under review, so it stays."
                        )
                    )
        return becomes

    def _check_replacements(
        self, number: int, rule: Spelling, new: Sequence[Spelling]
    ) -> None:
        """Refuse replacements that are none, too many, empty or of other words."""
        if not 1 <= len(new) <= REPLACEMENTS:
            raise ModelRetry(
                f"Rule {number}: give one to {REPLACEMENTS} rules to replace it with."
            )
        said = f" {' '.join(folded_words(rule.wrong))} "
        for spelling in new:
            if not spelling.right:
                raise ModelRetry(f"Rule {number}: a right side is empty.")
            if said not in f" {' '.join(folded_words(spelling.wrong))} ":
                raise ModelRetry(
                    f'Rule {number}: "{spelling.wrong}" does not have the words '
                    f'"{rule.wrong}".'
                )


REVIEWER: Agent[Review, list[Verdict]] = Agent(
    deps_type=Review,
    output_type=list[Verdict],
    retries=ANSWER_RETRIES,
)
"""The reviewer. Tests replace its model with ``REVIEWER.override``."""


@REVIEWER.output_validator
def _applies(ctx: RunContext[Review], verdicts: list[Verdict]) -> list[Verdict]:
    """Send back an answer that cannot be applied."""
    ctx.deps.becomes(verdicts)
    return verdicts


def _mentions(words: str, episodes: Sequence[Download]) -> Mentions:
    """Count some words in the titles and descriptions of episodes, newest first."""
    pattern = re.compile(
        r"(?<!\w)" + r"\s+".join(map(re.escape, words.split())) + r"(?!\w)",
        re.IGNORECASE,
    )
    count = 0
    first: str | None = None
    for episode in episodes:
        for text in (episode.title, episode.description or ""):
            for m in pattern.finditer(text):
                count += 1
                if first is None:
                    around = text[
                        max(0, m.start() - MENTION_CHARS) : m.end() + MENTION_CHARS
                    ]
                    first = (
                        f"{episode.title} ({episode.published.date()}): "
                        f'"...{" ".join(around.split())}..."'
                    )
    return Mentions(words, count, first)


def _around(words: Sequence[SpokenWord], first: int, last: int) -> str:
    """The words that stand for a span of transcribed words, and those around them."""
    return " ".join(
        word.text
        for word in words
        if word.heard[1] >= first - CONTEXT_WORDS
        and word.heard[0] <= last + CONTEXT_WORDS
    )


def _one_each(places: dict[EpisodeKey, list[Place]]) -> tuple[Place, ...]:
    """Pick up to ``PLACES_SHOWN`` places, one from each episode in turn."""
    picked: list[Place] = []
    for turn in range(PLACES_SHOWN):
        picked += [episode[turn] for episode in places.values() if turn < len(episode)]
        if len(picked) >= PLACES_SHOWN:
            break
    return tuple(picked[:PLACES_SHOWN])


def _evidence(
    rule: Rule,
    episodes: dict[EpisodeKey, Download],
    layers: dict[EpisodeKey, Layers],
    rules: SpellingsSaid,
    heard: Sequence[Stretch],
    overruled: int,
) -> RuleEvidence:
    """Find the places a rule applies and the places an episode overrules it.

    Args:
        rule: The rule.
        episodes: The podcast's transcribed episodes, newest first.
        layers: Each one's layers.
        rules: The podcast's rules.
        heard: Every stretch that says the rule's words, by episode.
        overruled: How many episodes overrule it.
    """
    count = 0
    applies: dict[EpisodeKey, list[Place]] = defaultdict(list)
    against: dict[EpisodeKey, list[Place]] = defaultdict(list)
    for key, stretches in groupby(heard, attrgetter("key")):
        episode = episodes[key]
        for stretch in stretches:
            fixes = layers[key].fixes
            reads, replaced = correct_spellings(stretch.words, rules, fixes)
            for r in replaced:
                first = reads[r.first].heard[0]
                last = reads[r.first + r.count - 1].heard[1]
                if not stretch.first <= first <= stretch.last:
                    continue
                by_rule = r.spelling is rule.spelling
                if not by_rule and not (
                    any(r.spelling is fix for fix in fixes)
                    and overrules(r.spelling, rule.spelling)
                ):
                    continue
                count += by_rule
                (applies if by_rule else against)[key].append(
                    Place(
                        episode.title,
                        episode.published.date(),
                        _around(stretch.words, first, last),
                        None if by_rule else _around(reads, first, last),
                    )
                )
    return RuleEvidence(
        rule=rule.spelling,
        places=count,
        episodes=len(applies),
        overruled=overruled,
        applies=_one_each(applies),
        overrules=_one_each(against),
    )


class RuleReviews:
    """Review the rules of podcasts that are due one.

    Attributes:
        _layer_db: Reads and writes the rules.
        _download_db: Reads the episodes' titles and descriptions.
        _feed_db: Gives the podcast's title.
        _event_db: Records the reviews that fail.
        _index: Finds where rules apply.
    """

    def __init__(
        self,
        layer_db: LayerDatabase,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        event_db: EventDatabase,
        index: TranscriptIndex,
    ) -> None:
        self._layer_db = layer_db
        self._download_db = download_db
        self._feed_db = feed_db
        self._event_db = event_db
        self._index = index

    async def due(self, feed_id: str) -> list[Review]:
        """Find the reviews a podcast's rules are due.

        Args:
            feed_id: The podcast's feed.

        Returns:
            One for each group of rules; none when it remembers no spellings.

        Raises:
            DatabaseOperationError: If a database query fails.
        """
        rows, fixes = await self._layer_db.feed_spellings(feed_id)
        if not rows:
            return []
        rules: list[Rule] = []
        for row in rows:
            assert row.id is not None
            rules.append(
                Rule(
                    row.id,
                    Spelling(row.wrong, row.right, by_owner=row.download_id is None),
                    queued=row.review_queued_at is not None,
                    reviewed=row.overruled_at_review,
                )
            )

        def find() -> tuple[dict[str, dict[str, list[Spelling]]], list[list[Rule]]]:
            against = overruled([rule.spelling for rule in rules], fixes)
            return against, due(rules, against)

        against, groups = await asyncio.to_thread(find)
        if not groups:
            return []
        settled = (await self._layer_db.spelling_rules(feed_id)).settled
        reviews: list[Review] = []
        for group in groups:
            ids = {rule.id for rule in group}
            reviews.append(
                Review(
                    feed_id,
                    tuple(group),
                    against,
                    tuple(rule.spelling for rule in rules if rule.id not in ids),
                    settled,
                )
            )
        return reviews

    async def _message(self, review: Review) -> str:
        """Gather what the model is shown."""
        feed_id = review.feed_id
        await self._index.sync(feed_id)
        episodes = await self._download_db.get_newest_first(feed_id)
        by_key = {
            (d.feed_id, d.id): d
            for d in episodes
            if transcript_kind(d) is TranscriptKind.ANYPOD
        }
        layers = await self._layer_db.layers(list(by_key))

        def gather() -> tuple[list[Mentions], list[RuleEvidence]]:
            live = next(iter(layers.values())).remembered if layers else ()
            by_wrong = {spelling_key(s.wrong): s for s in live}
            said = SpellingsSaid(live)
            evidence: list[RuleEvidence] = []
            for rule in review.group:
                key = spelling_key(rule.spelling.wrong)
                # The very object the layers hold, so a place tells it from a fix.
                held = Rule(
                    rule.id,
                    by_wrong.get(key, rule.spelling),
                    rule.queued,
                    rule.reviewed,
                )
                evidence.append(
                    _evidence(
                        held,
                        by_key,
                        layers,
                        said,
                        list(self._index.stretches(by_key, rule.spelling.wrong)),
                        len(review.overruled.get(key, ())),
                    )
                )
            sides = dict.fromkeys(
                side
                for rule in review.group
                for side in (rule.spelling.wrong, rule.spelling.right)
            )
            return [_mentions(side, episodes) for side in sides], evidence

        mentions, evidence = await asyncio.to_thread(gather)
        feed = await self._feed_db.get_feed_by_id(feed_id)
        return review_message(
            feed.title or feed_id,
            await self._layer_db.speaker_names(feed_id, NAMES_SHOWN),
            mentions,
            evidence,
        )

    async def run(
        self, review: Review, model: Model, model_name: str, log_params: dict[str, str]
    ) -> tuple[bool, RunUsage, int]:
        """Have the model judge the rules, and write what becomes of them.

        Args:
            review: The rules.
            model: The model to run on.
            model_name: The model, as ``editor.model`` names it, for the event.
            log_params: The feed and the editor model, for the log.

        Returns:
            Whether it was written, which it is not when a rule changed
            meanwhile, the requests and tokens it used, and how many web
            searches it made.

        Raises:
            EditorRefusedError: If the provider's content filter ended the
                response.
            DatabaseOperationError: If a database operation fails.
            Exception: Whatever the model's provider or Pydantic AI raised.
        """
        message = await self._message(review)
        search = web_search(log_params)
        with refusals():
            result = await REVIEWER.run(
                message,
                model=model,
                deps=review,
                instructions=system_prompt(can_search=search is not None),
                toolsets=[] if search is None else [search.toolset()],
                capabilities=[RetryRequest(log_params)],
            )
        verdicts = {verdict.rule: verdict for verdict in result.output}
        reviewed = [
            ReviewedSpelling(
                id=rule.id,
                spelling=rule.spelling,
                becomes=becomes,
                overruled=len(
                    review.overruled.get(spelling_key(rule.spelling.wrong), ())
                ),
            )
            for rule, becomes in zip(
                review.group, review.becomes(result.output), strict=True
            )
        ]
        event = events.spelling_rules_reviewed(
            review.feed_id,
            model_name,
            [
                (r.spelling, r.becomes, verdicts[number].reason)
                for number, r in enumerate(reviewed, 1)
            ],
        )
        return (
            await self._layer_db.write_review(review.feed_id, reviewed, event),
            result.usage,
            0 if search is None else search.made,
        )

    async def fail(
        self, review: Review, model_name: str, failure: EditorFailure
    ) -> None:
        """Record that a review could not finish; its rules stay as they are and due one.

        Raises:
            DatabaseOperationError: If the event cannot be written.
        """
        await self._event_db.append(
            events.spelling_review_failed(
                review.feed_id,
                model_name,
                [rule.spelling for rule in review.group],
                failure.error,
                failure.response,
            )
        )
