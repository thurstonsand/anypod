"""Every word the editor's model reads when it reviews a podcast's spelling rules.

The owner approved ``system_prompt`` word for word. Like the editor's other
text it is sent only to the provider of ``editor.model``, and appears on
neither MCP nor REST.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from ..db.types import Spelling

_SYSTEM_PROMPT = """\
You review spelling rules of one podcast. Speech recognition wrote its transcripts \
and misspells names. A rule replaces words in every episode, as whole words, ignoring \
case. An editor wrote each rule while reading one episode; since then, editors of \
other episodes overruled it there, or wrote a rule that contradicts it. An episode's \
own fix always wins over a rule, so your verdict does not change those places. Decide \
what the rule should do everywhere else.

Give one verdict for each rule:
- keep: it is right in most of the places it changes. The places that overrule it are \
exceptions, and keep their own fix.
- replace: it is wrong in many places, or writes the wrong spelling. Give one to three \
rules to have instead: the same misspelling with enough words around it to match only \
where it is right, or with the right spelling on the right side.
- remove: its words are usually right as transcribed, or nothing shows what they \
should read.

How the podcast writes a name in its own titles and descriptions is the best evidence \
of its spelling. An editor's fix in an episode is weaker, since that editor may not \
have known the name, and the transcript's own spelling is no evidence. When the podcast \
never writes the name, use the spelling the person or company uses{uncertain} side \
with the episodes' own fixes. After those, go by what the places \
say and what you know of the people, products and places named. Settle on one spelling \
of each name: no rule may have on its right side what another rule replaces. Nobody \
checks the places a rule changes, so a wrong rule is worse than none."""


def system_prompt(can_search: bool) -> str:
    """Return the reviewer's instructions.

    Args:
        can_search: Whether the run has ``web_search``.
    """
    return _SYSTEM_PROMPT.format(
        uncertain=(
            ". If you are not certain of it, look it up with web_search, once; if that does "
            "not settle it,"
            if can_search
            else "; if you are not certain of it,"
        )
    )


PLACES_SHOWN = 10
"""The most places shown where a rule applies, and where it is overruled."""

NAMES_SHOWN = 60
"""The most speakers' names shown."""


@dataclass(frozen=True, slots=True)
class Mentions:
    """How often a podcast's titles and descriptions have some words.

    Attributes:
        words: The words.
        count: How many times.
        first: The newest, as the title and day of its episode and the words
            around it; None when they never do.
    """

    words: str
    count: int
    first: str | None


@dataclass(frozen=True, slots=True)
class Place:
    """One place a rule's words were heard.

    Attributes:
        episode: The episode's title.
        published: The day it was published.
        heard: The words around it as transcribed.
        reads: The words around it as they read, where an episode overrules
            the rule.
    """

    episode: str
    published: date
    heard: str
    reads: str | None


@dataclass(frozen=True, slots=True)
class RuleEvidence:
    """What a review shows of one rule.

    Attributes:
        rule: The rule.
        places: How many places it changes.
        episodes: In how many episodes.
        overruled: How many episodes overrule it.
        applies: Some of the places it changes.
        overrules: Some of the places an episode overrules it.
    """

    rule: Spelling
    places: int
    episodes: int
    overruled: int
    applies: tuple[Place, ...]
    overrules: tuple[Place, ...]


def _count(count: int, noun: str) -> str:
    return f"{count:,} {noun}{'' if count == 1 else 's'}"


def review_message(
    podcast: str,
    names: Sequence[str],
    mentions: Sequence[Mentions],
    rules: Sequence[RuleEvidence],
) -> str:
    """Write the one message of a review.

    Args:
        podcast: The podcast's title.
        names: The names of its speakers, most heard first.
        mentions: How its titles and descriptions write each side of the rules.
        rules: The rules, numbered from 1 in this order.

    Returns:
        The message.
    """
    lines = [
        f"Podcast: {podcast}",
        f"Names this podcast has used before: {', '.join(names) or 'none'}",
        "",
        "In this podcast's titles and descriptions:",
    ]
    for mention in mentions:
        said = (
            "never"
            if mention.first is None
            else f"{_count(mention.count, 'time')}, such as in {mention.first}"
        )
        lines.append(f'- "{mention.words}": {said}')
    for number, rule in enumerate(rules, 1):
        overrule = "episode overrules" if rule.overruled == 1 else "episodes overrule"
        lines += [
            "",
            f'Rule {number}: "{rule.rule.wrong}" -> "{rule.rule.right}"',
            f"It changes {_count(rule.places, 'place')} in "
            f"{_count(rule.episodes, 'episode')}. {rule.overruled:,} {overrule} it.",
        ]
        if rule.applies:
            lines.append("Places it changes, as transcribed:")
            lines += [
                f"- {p.episode} ({p.published}): ...{p.heard}..." for p in rule.applies
            ]
        if rule.overrules:
            lines.append(
                "Places an episode overrules it, as transcribed and as it reads:"
            )
            lines += [
                f"- {p.episode} ({p.published}): ...{p.heard}... reads ...{p.reads}..."
                for p in rule.overrules
            ]
    return "\n".join(lines)
