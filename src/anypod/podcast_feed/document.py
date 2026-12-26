"""Read a podcast feed's RSS: the show, and each episode with its main file.

An episode is an ``item`` with an ``enclosure`` and a ``pubDate`` that
reads; only that first enclosure is read, as the episode's file. An item
with no date is dropped, since a date anypod made up would change on every
read. Relative URLs are resolved against the URL the feed was read from. An episode's ID is the first 16 hex
characters of the SHA-256 of its ``guid``, or of its file's URL without the
query when it has no ``guid``, since a ``guid`` can be any text and an ID
goes into file paths and URLs. Python's own XML parser reads the document;
it refuses entity expansion attacks and external entities.

An episode's ``podcast:chapters`` file, when it is JSON chapters, is read
here too, as the creator's chapters.
"""

import codecs
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
import hashlib
import json
import math
from pathlib import PurePosixPath
from typing import cast
from urllib.parse import urljoin, urlsplit, urlunsplit
import xml.etree.ElementTree as ET

from ..chapters.description import CreatorChapter, ascending
from ..config.types import PodcastCategories, PodcastType
from ..db.types import EpisodeType
from ..mimetypes import mimetypes

_ITUNES = (
    "http://www.itunes.com/dtds/podcast-1.0.dtd",
    "http://www.itunes.com/DTDs/Podcast-1.0.dtd",
)
_PODCAST = (
    "https://podcastindex.org/namespace/1.0",
    "https://github.com/Podcastindex-org/podcast-namespace/blob/main/docs/1.0.md",
)
_CONTENT = "http://purl.org/rss/1.0/modules/content/"

_VTT_TYPES = frozenset({"text/vtt"})
_SRT_TYPES = frozenset(
    {"application/x-subrip", "application/srt", "text/srt", "application/x-srt"}
)
_CHAPTERS_TYPE = "application/json+chapters"

# Types hosts give enclosures that Python's table does not name.
_TYPE_EXTS = {
    "audio/mp3": "mp3",
    "audio/x-mp3": "mp3",
    "audio/mpeg3": "mp3",
    "audio/x-mpeg": "mp3",
    "audio/x-mpeg-3": "mp3",
    "audio/m4a": "m4a",
    "audio/x-m4a": "m4a",
    "audio/x-aac": "aac",
    "audio/wav": "wav",
}

_ID_LENGTH = 16


@dataclass(frozen=True, slots=True)
class PodcastTranscript:
    """A transcript the show publishes for an episode, as WebVTT or SubRip.

    Attributes:
        url: Where the transcript is.
        is_srt: Whether it is SubRip rather than WebVTT.
        language: Its language as the feed gives it, its own or the show's.
    """

    url: str
    is_srt: bool
    language: str | None


@dataclass(frozen=True, slots=True)
class PodcastEpisode:
    """One episode of a podcast feed.

    Attributes:
        download_id: anypod's ID for it, derived from its ``guid``.
        title: Its title.
        link: Its page, if the feed gives one.
        published: When it was published.
        description: Its show notes, usually HTML, as the feed gives them.
        duration: Its length in whole seconds, if the feed says.
        file_url: Where its main file is, as the feed publishes it.
        file_type: The file's MIME type, if the feed says.
        file_length: The file's size in bytes, if the feed says.
        file_ext: The file's extension, from its URL or else its type.
        image_url: Its own artwork, if it has any.
        author: Its author, if the feed names one.
        transcripts: Its WebVTT and SubRip transcripts.
        chapters_url: Where its JSON chapters file is, if it has one.
        episode_type: Its ``itunes:episodeType``; full when it has none
            anypod knows.
        season: Its ``itunes:season``, if that is a positive whole number.
        episode_number: Its ``itunes:episode``, if that is a positive whole
            number.
    """

    download_id: str
    title: str
    link: str | None
    published: datetime
    description: str | None
    duration: int | None
    file_url: str
    file_type: str | None
    file_length: int | None
    file_ext: str | None
    image_url: str | None
    author: str | None
    transcripts: tuple[PodcastTranscript, ...]
    chapters_url: str | None
    episode_type: EpisodeType
    season: int | None
    episode_number: int | None

    def transcript(self, lang: str) -> PodcastTranscript | None:
        """Return the episode's transcript in a language: WebVTT when there is one, else SubRip.

        Args:
            lang: An ISO 639-1 code, such as ``en``; ``en-us`` matches it.

        Returns:
            The transcript, or None when it has none in that language.
        """
        matching = [
            t
            for t in self.transcripts
            if t.language is not None and _primary_language(t.language) == lang
        ]
        return next((t for t in matching if not t.is_srt), None) or next(
            iter(matching), None
        )


@dataclass(frozen=True, slots=True)
class PodcastDocument:
    """A podcast feed as anypod reads it.

    Attributes:
        title: The show's title.
        link: The show's website, if the feed gives one.
        description: The show's description.
        author: The show's author.
        language: The show's language, as the feed writes it.
        categories: Its Apple Podcasts categories that anypod recognises.
        explicit: Whether it is explicit, if the feed says.
        podcast_type: Episodic or serial, if the feed says.
        image_url: The show's artwork.
        episodes: Its episodes in the feed's order, each ID once.
        undated: How many items with a file were dropped for having no date
            that reads.
    """

    title: str | None
    link: str | None
    description: str | None
    author: str | None
    language: str | None
    categories: PodcastCategories | None
    explicit: bool | None
    podcast_type: PodcastType | None
    image_url: str | None
    episodes: tuple[PodcastEpisode, ...]
    undated: int

    def episode(self, download_id: str) -> PodcastEpisode | None:
        """Return the episode with an ID, or None when the feed does not list it."""
        return next((e for e in self.episodes if e.download_id == download_id), None)


def episode_id(guid: str | None, file_url: str) -> str:
    """Return the ID of an episode.

    Args:
        guid: The episode's ``guid``, or None when it has none.
        file_url: The URL of its main file.

    Returns:
        The first 16 hex characters of the SHA-256 of the ``guid``, or of the
        file URL without its query and fragment when there is no ``guid``.
    """
    key = guid or urlunsplit(urlsplit(file_url)._replace(query="", fragment=""))
    return hashlib.sha256(key.encode()).hexdigest()[:_ID_LENGTH]


def _primary_language(tag: str) -> str:
    """Return the language of a tag such as ``en-US``, lowercased: ``en``."""
    return tag.strip().replace("_", "-").split("-", 1)[0].lower()


def _children(
    element: ET.Element, name: str, namespaces: tuple[str, ...]
) -> Iterator[ET.Element]:
    """Yield an element's children with a name, in any of the namespaces given."""
    for namespace in namespaces:
        yield from element.iterfind(f"{{{namespace}}}{name}")


def _child(
    element: ET.Element, name: str, namespaces: tuple[str, ...]
) -> ET.Element | None:
    """Return an element's first child with a name in any of the namespaces given."""
    return next(_children(element, name, namespaces), None)


def _text(element: ET.Element | None) -> str | None:
    """Return an element's text without surrounding white space, or None when it has none."""
    if element is None or element.text is None:
        return None
    return element.text.strip() or None


def _attribute(element: ET.Element | None, name: str) -> str | None:
    """Return an attribute's value without surrounding white space, or None when empty."""
    if element is None:
        return None
    return (element.get(name) or "").strip() or None


def _resolve(url: str | None, base_url: str) -> str | None:
    """Resolve a URL the feed gives against the URL it was read from.

    An absolute URL is returned exactly as written, so an episode whose ID
    comes from its file URL keeps it. One that does not read is None.
    """
    if url is None:
        return None
    try:
        return url if urlsplit(url).scheme else urljoin(base_url, url)
    except ValueError:
        return None


def _published(text: str | None) -> datetime | None:
    """Read an RFC 822 date, taking one without a zone as UTC."""
    if text is None:
        return None
    try:
        published = parsedate_to_datetime(text)
    except TypeError, ValueError:
        return None
    return published if published.tzinfo else published.replace(tzinfo=UTC)


def _duration(text: str | None) -> int | None:
    """Read ``itunes:duration``: seconds, ``MM:SS`` or ``HH:MM:SS``."""
    if text is None:
        return None
    parts = text.split(":")
    if len(parts) > 3:
        return None
    try:
        values = [float(part) for part in parts]
    except ValueError:
        return None
    seconds = 0.0
    for value in values:
        if not math.isfinite(value) or value < 0:
            return None
        seconds = seconds * 60 + value
    return int(seconds) if 1 <= seconds < math.inf else None


def _positive_whole_number(text: str | None) -> int | None:
    """Read a positive whole number in ASCII digits; anything else, 0 included, is None.

    Hosts often leave an enclosure's length at 0, which says nothing.
    """
    if text is None or not (text.isascii() and text.isdigit()):
        return None
    return int(text) or None


def _file_ext(url: str, mime_type: str | None) -> str | None:
    """Return a file's extension: its URL's, when that names audio or video, else its type's."""
    suffix = PurePosixPath(urlsplit(url).path).suffix.lstrip(".").lower()
    guessed = mimetypes.guess_type(f"file.{suffix}")[0] if suffix else None
    if guessed is not None and guessed.split("/")[0] in ("audio", "video"):
        return suffix
    if mime_type is None:
        return None
    mime_type = mime_type.split(";")[0].strip().lower()
    ext = mimetypes.guess_extension(mime_type)
    return ext.lstrip(".") if ext else _TYPE_EXTS.get(mime_type)


def _explicit(text: str | None) -> bool | None:
    """Read ``itunes:explicit``, which feeds write as yes/no, true/false or explicit/clean."""
    match (text or "").lower():
        case "yes" | "true" | "explicit":
            return True
        case "no" | "false" | "clean":
            return False
        case _:
            return None


def _podcast_type(text: str | None) -> PodcastType | None:
    """Read ``itunes:type``."""
    match (text or "").lower():
        case "serial":
            return PodcastType.SERIAL
        case "episodic":
            return PodcastType.EPISODIC
        case _:
            return None


def _episode_type(text: str | None) -> EpisodeType:
    """Read ``itunes:episodeType`` in any case; one anypod does not know, or none, is full."""
    lowered = (text or "").lower()
    return EpisodeType(lowered) if lowered in EpisodeType else EpisodeType.FULL


def _categories(channel: ET.Element) -> PodcastCategories | None:
    """Read the show's first two ``itunes:category`` entries that Apple recognises.

    A subcategory Apple does not recognise is dropped and its category kept.
    """
    found: list[tuple[str, str | None]] = []
    for element in _children(channel, "category", _ITUNES):
        main = _attribute(element, "text")
        if main is None:
            continue
        sub = _attribute(_child(element, "category", _ITUNES), "text")
        for candidate in ((main, sub), (main, None)) if sub else ((main, None),):
            try:
                PodcastCategories([candidate])
            except ValueError:
                continue
            if candidate not in found:
                found.append(candidate)
            break
        if len(found) == 2:
            break
    return PodcastCategories(found) if found else None


def _transcripts(
    item: ET.Element, base_url: str, show_language: str | None
) -> tuple[PodcastTranscript, ...]:
    """Read an episode's WebVTT and SubRip ``podcast:transcript`` entries."""
    transcripts: list[PodcastTranscript] = []
    for element in _children(item, "transcript", _PODCAST):
        url = _resolve(_attribute(element, "url"), base_url)
        mime_type = (_attribute(element, "type") or "").lower()
        if url is None or mime_type not in _VTT_TYPES | _SRT_TYPES:
            continue
        transcripts.append(
            PodcastTranscript(
                url=url,
                is_srt=mime_type in _SRT_TYPES,
                language=_attribute(element, "language") or show_language,
            )
        )
    return tuple(transcripts)


def _chapters_url(item: ET.Element, base_url: str) -> str | None:
    """Return where an episode's first JSON ``podcast:chapters`` file is, if it has one."""
    return next(
        (
            url
            for element in _children(item, "chapters", _PODCAST)
            if (_attribute(element, "type") or "").lower() == _CHAPTERS_TYPE
            and (url := _resolve(_attribute(element, "url"), base_url)) is not None
        ),
        None,
    )


def _episode(
    item: ET.Element,
    published: datetime,
    base_url: str,
    show_author: str | None,
    show_language: str | None,
) -> PodcastEpisode | None:
    """Read one dated ``item`` with an enclosure, or None when its file's URL does not read."""
    enclosure = item.find("enclosure")
    file_url = _resolve(_attribute(enclosure, "url"), base_url)
    if file_url is None:
        return None
    file_type = _attribute(enclosure, "type")
    itunes_image = _child(item, "image", _ITUNES)
    title = (
        _text(item.find("title"))
        or _text(_child(item, "title", _ITUNES))
        or PurePosixPath(urlsplit(file_url).path).name
    )
    return PodcastEpisode(
        download_id=episode_id(_text(item.find("guid")), file_url),
        title=title,
        link=_resolve(_text(item.find("link")), base_url),
        published=published,
        description=_text(item.find(f"{{{_CONTENT}}}encoded"))
        or _text(item.find("description")),
        duration=_duration(_text(_child(item, "duration", _ITUNES))),
        file_url=file_url,
        file_type=file_type,
        file_length=_positive_whole_number(_attribute(enclosure, "length")),
        file_ext=_file_ext(file_url, file_type),
        image_url=_resolve(_attribute(itunes_image, "href"), base_url),
        author=_text(_child(item, "author", _ITUNES)) or show_author,
        transcripts=_transcripts(item, base_url, show_language),
        chapters_url=_chapters_url(item, base_url),
        episode_type=_episode_type(_text(_child(item, "episodeType", _ITUNES))),
        season=_positive_whole_number(_text(_child(item, "season", _ITUNES))),
        episode_number=_positive_whole_number(_text(_child(item, "episode", _ITUNES))),
    )


def parse_feed(content: bytes, base_url: str) -> PodcastDocument | None:
    """Read a podcast feed.

    Args:
        content: The document as the host sent it.
        base_url: The URL it was finally read from, after redirects, which
            relative URLs in it are resolved against.

    Returns:
        The feed, or None when the content is not an RSS document, including
        one declared in an encoding the parser cannot read. An RSS document
        with no episodes reads as a feed without episodes.
    """
    try:
        # Some feeds start with a byte order mark or white space, which an
        # XML declaration may not follow.
        root = ET.fromstring(content.removeprefix(codecs.BOM_UTF8).lstrip())
    except ET.ParseError, ValueError, LookupError:
        # Expat refuses multi-byte encodings such as Shift_JIS with a
        # ValueError, and an unknown encoding name is a LookupError.
        return None
    channel = root.find("channel")
    if root.tag != "rss" or channel is None:
        return None
    author = _text(_child(channel, "author", _ITUNES))
    language = _text(channel.find("language"))
    episodes: dict[str, PodcastEpisode] = {}
    undated = 0
    for item in channel.iterfind("item"):
        if _attribute(item.find("enclosure"), "url") is None:
            continue
        published = _published(_text(item.find("pubDate")))
        if published is None:
            undated += 1
            continue
        episode = _episode(item, published, base_url, author, language)
        if episode is not None and episode.download_id not in episodes:
            episodes[episode.download_id] = episode
    return PodcastDocument(
        title=_text(channel.find("title")),
        link=_resolve(_text(channel.find("link")), base_url),
        description=_text(channel.find("description"))
        or _text(_child(channel, "summary", _ITUNES)),
        author=author,
        language=language,
        categories=_categories(channel),
        explicit=_explicit(_text(_child(channel, "explicit", _ITUNES))),
        podcast_type=_podcast_type(_text(_child(channel, "type", _ITUNES))),
        image_url=_resolve(
            _attribute(_child(channel, "image", _ITUNES), "href")
            or _text(channel.find("image/url")),
            base_url,
        ),
        episodes=tuple(episodes.values()),
        undated=undated,
    )


def _title(value: object) -> str | None:
    """Return a chapter's title with its white space collapsed, or None when it has none."""
    if not isinstance(value, str):
        return None
    return " ".join(value.split()) or None


def parse_chapters(content: bytes, duration: float) -> list[CreatorChapter] | None:
    """Read a JSON chapters file as the creator's chapters.

    Each chapter's ``startTime`` and ``title`` are read; one marked
    ``"toc": false`` or without a title is left out, and the rest are kept
    by the rule a description's list is (``ascending``). The first kept
    starts at 0, as the first published chapter always does.

    Args:
        content: The file as the host sent it.
        duration: How long the episode is, in seconds.

    Returns:
        The chapters in order, or None when the content is not JSON with a
        ``chapters`` list whose every entry has a numeric ``startTime``.
    """
    try:
        data: object = json.loads(content)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    entries = cast(dict[str, object], data).get("chapters")
    if not isinstance(entries, list):
        return None
    chapters: list[CreatorChapter] = []
    for entry in cast(list[object], entries):
        if not isinstance(entry, dict):
            return None
        fields = cast(dict[str, object], entry)
        start = fields.get("startTime")
        if not isinstance(start, int | float) or isinstance(start, bool):
            return None
        title = _title(fields.get("title"))
        if fields.get("toc") is not False and title is not None:
            chapters.append(CreatorChapter(float(start), title))
    listed = ascending(chapters, duration)
    if listed:
        listed[0] = CreatorChapter(0.0, listed[0].title)
    return listed
