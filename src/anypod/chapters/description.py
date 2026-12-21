"""The creator's chapters, read from an episode's description by YouTube's own rule.

YouTube makes chapters of a list of times in a video's description that
starts at 0:00, ascends, and has at least three entries. Patreon and X
descriptions are read the same way; Patreon's are HTML, so their tags are
taken off first. Nothing is fetched: the description as anypod stored it is
the only source.
"""

from collections.abc import Sequence
from dataclasses import dataclass
import html
import re
import unicodedata

_STAMP = r"(?:\d{1,2}:)?\d{1,3}:[0-5]\d"
_PREFIX = re.compile(
    rf"^(?:[\u2022*\u25ba\u25b6\-\u2013\u2014]\s*)?[\[(]?(?P<stamp>{_STAMP})[\])]?(?:\s*[\u2013\u2014\-:|]\s*|\s+)(?P<title>.+)$"
)
_SUFFIX = re.compile(
    rf"^(?P<title>.+?)\s*(?:[\u2013\u2014\-|:]\s*)?[\[(]?(?P<stamp>{_STAMP})[\])]?$"
)
_BLOCK_TAGS = re.compile(r"<(?:/?(?:div|p|li|ul|ol|h\d)\b[^>]*|br\b[^>]*)>", re.I)
_TAGS = re.compile(r"<[^>]+>")
_TRIM = " \t:\u2013\u2014-|\u2022*\u25ba\u25b6"

MIN_ENTRIES = 3
"""How many entries a list needs to be chapters."""


@dataclass(frozen=True, slots=True)
class CreatorChapter:
    """One chapter as the creator listed it.

    Attributes:
        start: When it starts, in seconds: whole ones from a description.
        title: Its title, as written.
    """

    start: float
    title: str


def _lines(description: str) -> list[str]:
    """Split a description into its lines of text, without HTML."""
    text = _BLOCK_TAGS.sub("\n", description)
    text = html.unescape(_TAGS.sub("", text))
    text = unicodedata.normalize("NFKC", text).replace("\u200b", "")
    return [line.strip() for line in text.splitlines()]


def _seconds(stamp: str) -> int:
    seconds = 0
    for part in stamp.split(":"):
        seconds = seconds * 60 + int(part)
    return seconds


def _entry(line: str) -> CreatorChapter | None:
    """Read one line as a time and a title, the time before the title or after it."""
    match = _PREFIX.match(line) or _SUFFIX.match(line)
    if match is None:
        return None
    title = match["title"].strip(_TRIM)
    if not any(c.isalnum() for c in title):
        return None
    return CreatorChapter(float(_seconds(match["stamp"])), title)


def ascending(
    chapters: Sequence[CreatorChapter], duration: float
) -> list[CreatorChapter]:
    """Keep the chapters that each start after the one kept before them, within the episode.

    A chapter that does not is left out, as a creator's typo.

    Args:
        chapters: The creator's chapters, in the order listed.
        duration: How long the episode is, in seconds.

    Returns:
        Those whose start is after the one kept before it, the first's at
        or after 0, and before the episode ends.
    """
    listed: list[CreatorChapter] = []
    for chapter in chapters:
        after = listed[-1].start < chapter.start if listed else chapter.start >= 0
        if after and chapter.start < duration:
            listed.append(chapter)
    return listed


def creator_chapters(description: str | None, duration: float) -> list[CreatorChapter]:
    """Read the creator's chapters from a description.

    The list is the first run of lines that each give a time and a title,
    blank lines allowed between them, whose first time is 0:00. An entry
    whose time does not come after the one before it is left out, as a
    creator's typo, and so is a time at or past the episode's end.

    Args:
        description: The episode's description as stored.
        duration: How long the episode is, in seconds.

    Returns:
        The chapters in order; empty when the description has no such list
        of at least ``MIN_ENTRIES``.
    """
    if not description:
        return []
    run: list[CreatorChapter] = []
    for line in [*_lines(description), "-"]:
        if not line:
            continue
        entry = _entry(line)
        if entry is not None:
            run.append(entry)
            continue
        listed = ascending(run, duration) if run and run[0].start == 0 else []
        if len(listed) >= MIN_ENTRIES:
            return listed
        run = []
    return []
