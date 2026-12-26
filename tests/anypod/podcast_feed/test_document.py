"""Tests for reading a podcast feed's RSS."""

from datetime import UTC, datetime
import hashlib

import pytest

from anypod.chapters.description import CreatorChapter
from anypod.config.types import PodcastCategories, PodcastType
from anypod.db.types import EpisodeType
from anypod.podcast_feed.document import episode_id, parse_chapters, parse_feed

SHOW = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"
     xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"
     xmlns:content="http://purl.org/rss/1.0/modules/content/"
     xmlns:podcast="https://podcastindex.org/namespace/1.0">
  <channel>
    <title>Example Show</title>
    <link>https://show.example.com/</link>
    <language>en-us</language>
    <description><![CDATA[<p>About <b>the</b> show.</p>]]></description>
    <itunes:author>Host Name</itunes:author>
    <itunes:explicit>yes</itunes:explicit>
    <itunes:type>serial</itunes:type>
    <itunes:image href="https://cdn.example.com/show.png"/>
    <itunes:category text="Society &amp; Culture">
      <itunes:category text="Documentary"/>
    </itunes:category>
    <itunes:category text="Made Up Category"/>
    <itunes:category text="Technology"/>
    {items}
  </channel>
</rss>
"""

ITEM_FULL = """
    <item>
      <guid isPermaLink="false">
        prx_7057_episode-two
      </guid>
      <title>Episode Two</title>
      <link>https://show.example.com/2</link>
      <pubDate>Tue, 15 Dec 2026 08:00:00 -0000</pubDate>
      <description>Short &lt;i&gt;teaser&lt;/i&gt;</description>
      <content:encoded><![CDATA[<p>Full notes with <a href="https://x.example">a link</a> &amp; more.</p>]]></content:encoded>
      <itunes:duration>1:02:03</itunes:duration>
      <itunes:image href="https://cdn.example.com/ep2.jpg"/>
      <enclosure url="https://track.example/redirect.mp3/cdn.example.com/ep2.mp3?token=abc" length="42049887" type="audio/mpeg"/>
      <enclosure url="https://cdn.example.com/ep2.mp4" length="99" type="video/mp4"/>
      <podcast:transcript url="https://cdn.example.com/ep2.srt" type="application/srt"/>
      <podcast:transcript url="https://cdn.example.com/ep2.vtt" type="text/vtt"/>
      <podcast:transcript url="https://cdn.example.com/ep2.txt" type="text/plain"/>
    </item>
"""


BASE = "https://feeds.example.com/show.xml"


def _feed(items: str) -> bytes:
    return SHOW.format(items=items).encode()


def test_episode_id_hashes_the_guid_or_else_the_file_url_without_its_query() -> None:
    """The ID is the first 16 hex characters of the SHA-256 of the guid, or of the file URL without its query."""
    assert (
        episode_id("abc-123", "https://cdn.example.com/a.mp3")
        == (hashlib.sha256(b"abc-123").hexdigest()[:16])
    )
    no_guid = episode_id(None, "https://cdn.example.com/a.mp3?sig=1&exp=2")
    assert no_guid == hashlib.sha256(b"https://cdn.example.com/a.mp3").hexdigest()[:16]
    assert no_guid == episode_id(None, "https://cdn.example.com/a.mp3?sig=9")
    assert no_guid != episode_id(None, "https://cdn.example.com/b.mp3?sig=1&exp=2")


def test_parse_reads_the_show() -> None:
    """The show's fields come from the channel; an unknown category is dropped."""
    document = parse_feed(_feed(ITEM_FULL), BASE)

    assert document is not None
    assert document.title == "Example Show"
    assert document.link == "https://show.example.com/"
    assert document.description == "<p>About <b>the</b> show.</p>"
    assert document.author == "Host Name"
    assert document.language == "en-us"
    assert document.explicit is True
    assert document.podcast_type == PodcastType.SERIAL
    assert document.image_url == "https://cdn.example.com/show.png"
    assert document.categories == PodcastCategories(
        [("Society & Culture", "Documentary"), ("Technology", None)]
    )


def test_parse_reads_an_episode_and_its_main_file_only() -> None:
    """An episode takes its notes from content:encoded, as written, and only its first enclosure."""
    document = parse_feed(_feed(ITEM_FULL), BASE)

    assert document is not None
    (episode,) = document.episodes
    assert (
        episode.download_id == hashlib.sha256(b"prx_7057_episode-two").hexdigest()[:16]
    )
    assert episode.title == "Episode Two"
    assert episode.link == "https://show.example.com/2"
    assert episode.published == datetime(2026, 12, 15, 8, 0, tzinfo=UTC)
    assert episode.description == (
        '<p>Full notes with <a href="https://x.example">a link</a> &amp; more.</p>'
    )
    assert episode.duration == 3723
    assert episode.file_url == (
        "https://track.example/redirect.mp3/cdn.example.com/ep2.mp3?token=abc"
    )
    assert episode.file_type == "audio/mpeg"
    assert episode.file_length == 42049887
    assert episode.file_ext == "mp3"
    assert episode.image_url == "https://cdn.example.com/ep2.jpg"
    assert episode.author == "Host Name"
    assert episode.chapters_url is None


def test_parse_falls_back_to_description_and_leaves_unstated_facts_unknown() -> None:
    """Without content:encoded the description is the notes; no duration or length stays None."""
    item = """
    <item>
      <title>Bare</title>
      <pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
      <description>Plain &lt;b&gt;notes&lt;/b&gt;</description>
      <enclosure url="https://cdn.example.com/download?id=7" length="0" type="audio/mpeg"/>
    </item>
    """
    document = parse_feed(_feed(item), BASE)

    assert document is not None
    (episode,) = document.episodes
    assert episode.description == "Plain <b>notes</b>"
    assert episode.duration is None
    assert episode.file_length is None
    assert episode.file_ext == "mp3"
    assert episode.download_id == episode_id(None, "https://cdn.example.com/download")


@pytest.mark.parametrize(
    ("duration", "seconds"),
    [
        ("2532", 2532),
        ("35:01", 2101),
        ("01:00:00", 3600),
        ("2532.7", 2532),
        ("0", None),
        ("inf", None),
        ("1e400", None),
    ],
)
def test_parse_reads_each_form_of_itunes_duration(
    duration: str, seconds: int | None
) -> None:
    """itunes:duration is seconds, MM:SS or HH:MM:SS; zero or infinity is no duration."""
    item = f"""
    <item>
      <guid>g</guid>
      <title>T</title>
      <pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
      <itunes:duration>{duration}</itunes:duration>
      <enclosure url="https://cdn.example.com/a.mp3" length="1" type="audio/mpeg"/>
    </item>
    """
    document = parse_feed(_feed(item), BASE)

    assert document is not None
    assert document.episodes[0].duration == seconds


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        (
            "<itunes:episodeType>Bonus</itunes:episodeType>"
            "<itunes:season> 3 </itunes:season><itunes:episode>07</itunes:episode>",
            (EpisodeType.BONUS, 3, 7),
        ),
        (
            "<itunes:episodeType>TRAILER</itunes:episodeType>",
            (EpisodeType.TRAILER, None, None),
        ),
        (
            "<itunes:episodeType>special</itunes:episodeType>"
            "<itunes:season>0</itunes:season><itunes:episode>-2</itunes:episode>",
            (EpisodeType.FULL, None, None),
        ),
        (
            "<itunes:season>1.5</itunes:season><itunes:episode>S1E4</itunes:episode>",
            (EpisodeType.FULL, None, None),
        ),
        ("", (EpisodeType.FULL, None, None)),
    ],
)
def test_parse_reads_an_episodes_type_season_and_number(
    tags: str, expected: tuple[EpisodeType, int | None, int | None]
) -> None:
    """A type is read in any case and an unknown one is full; a number that is not a positive whole one is absent."""
    item = f"""
    <item>
      <guid>g</guid>
      <title>T</title>
      <pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
      {tags}
      <enclosure url="https://cdn.example.com/a.mp3" length="1" type="audio/mpeg"/>
    </item>
    """
    document = parse_feed(_feed(item), BASE)

    assert document is not None
    (episode,) = document.episodes
    assert (episode.episode_type, episode.season, episode.episode_number) == expected


def test_parse_reads_a_file_type_python_does_not_name_and_a_length_in_other_digits() -> (
    None
):
    """audio/mp3 is an MP3; a length written in superscript digits is no length."""
    item = """
    <item>
      <guid>g</guid>
      <title>T</title>
      <pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
      <enclosure url="https://cdn.example.com/download?id=7" length="²" type="audio/mp3"/>
    </item>
    """
    document = parse_feed(_feed(item), BASE)

    assert document is not None
    assert document.episodes[0].file_ext == "mp3"
    assert document.episodes[0].file_length is None


def test_parse_reads_a_feed_that_starts_with_white_space() -> None:
    """White space before the XML declaration does not hide the feed."""
    content = b"\n  " + _feed(ITEM_FULL)

    document = parse_feed(content, BASE)

    assert document is not None
    assert len(document.episodes) == 1


def test_parse_skips_items_without_an_enclosure_and_repeats_of_a_guid() -> None:
    """An item with no enclosure, or one whose URL does not read, is not an episode; a repeated guid keeps its first item."""
    items = """
    <item><guid>a</guid><title>Text post</title></item>
    <item><guid>z</guid><title>Bad URL</title><pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate><enclosure url="https://[::1/z.mp3" type="audio/mpeg"/></item>
    <item><guid>b</guid><title>First</title><pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate><enclosure url="https://c.example/1.mp3" type="audio/mpeg"/></item>
    <item><guid>b</guid><title>Repeat</title><pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate><enclosure url="https://c.example/2.mp3" type="audio/mpeg"/></item>
    """
    document = parse_feed(_feed(items), BASE)

    assert document is not None
    assert [e.title for e in document.episodes] == ["First"]


@pytest.mark.parametrize(
    "content",
    [
        b"<!DOCTYPE html><html><head><title>Show</title></head><body></body></html>",
        b"not xml at all",
        b'<feed xmlns="http://www.w3.org/2005/Atom"><title>Atom</title></feed>',
    ],
)
def test_parse_returns_none_for_anything_but_rss(content: bytes) -> None:
    """HTML, text and Atom are not RSS."""
    assert parse_feed(content, BASE) is None


def test_parse_reads_rss_without_episodes_as_a_feed_without_episodes() -> None:
    """An RSS document whose items have no enclosure has no episodes."""
    document = parse_feed(_feed("<item><title>Blog post</title></item>"), BASE)

    assert document is not None
    assert document.episodes == ()


def test_transcript_prefers_webvtt_and_takes_the_show_language() -> None:
    """VTT is chosen over SRT; a transcript without a language has the show's, en-us matching en."""
    document = parse_feed(_feed(ITEM_FULL), BASE)

    assert document is not None
    transcript = document.episodes[0].transcript("en")
    assert transcript is not None
    assert transcript.url == "https://cdn.example.com/ep2.vtt"
    assert transcript.is_srt is False


def test_transcript_takes_srt_when_it_is_all_there_is_and_ignores_other_languages() -> (
    None
):
    """SRT is taken when no VTT is offered in the language; another language is no transcript."""
    item = """
    <item>
      <guid>g</guid>
      <title>T</title>
      <pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
      <enclosure url="https://cdn.example.com/a.mp3" type="audio/mpeg"/>
      <podcast:transcript url="https://cdn.example.com/a.es.vtt" type="text/vtt" language="es"/>
      <podcast:transcript url="https://cdn.example.com/a.en.srt" type="application/x-subrip" language="en-GB"/>
    </item>
    """
    document = parse_feed(_feed(item), BASE)

    assert document is not None
    episode = document.episodes[0]
    english = episode.transcript("en")
    assert english is not None
    assert english.url == "https://cdn.example.com/a.en.srt"
    assert english.is_srt is True
    assert episode.transcript("fr") is None


def test_parse_drops_items_without_a_date_that_reads_and_counts_them() -> None:
    """An item with no pubDate, or one that does not read, is not an episode."""
    items = """
    <item><guid>new</guid><title>New</title><pubDate>Tue, 15 Dec 2026 08:00:00 +0000</pubDate>
      <enclosure url="https://c.example/new.mp3" type="audio/mpeg"/></item>
    <item><guid>none</guid><title>No date</title>
      <enclosure url="https://c.example/none.mp3" type="audio/mpeg"/></item>
    <item><guid>bad</guid><title>Bad date</title><pubDate>sometime soon</pubDate>
      <enclosure url="https://c.example/bad.mp3" type="audio/mpeg"/></item>
    <item><guid>old</guid><title>Old</title><pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
      <enclosure url="https://c.example/old.mp3" type="audio/mpeg"/></item>
    """
    document = parse_feed(_feed(items), BASE)

    assert document is not None
    assert [e.title for e in document.episodes] == ["New", "Old"]
    assert document.undated == 2


@pytest.mark.parametrize("encoding", ["GB2312", "no-such-encoding"])
def test_parse_returns_none_for_an_encoding_the_parser_cannot_read(
    encoding: str,
) -> None:
    """A multi-byte or unknown declared encoding is not a feed, and raises nothing."""
    content = _feed(ITEM_FULL).replace(
        b'encoding="UTF-8"', f'encoding="{encoding}"'.encode()
    )

    assert parse_feed(content, BASE) is None


def test_parse_reads_a_feed_that_starts_with_a_byte_order_mark_and_a_newline() -> None:
    """A UTF-8 byte order mark followed by white space does not hide the feed."""
    content = b"\xef\xbb\xbf\n" + _feed(ITEM_FULL)

    document = parse_feed(content, BASE)

    assert document is not None
    assert len(document.episodes) == 1


def test_parse_resolves_relative_urls_against_the_url_read_from() -> None:
    """A relative enclosure, transcript, image and link resolve against the final URL; the ID hashes the resolved file."""
    item = """
    <item>
      <title>Relative</title>
      <link>/episodes/1</link>
      <pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
      <itunes:image href="art/1.jpg"/>
      <enclosure url="media/1.mp3?sig=x" type="audio/mpeg"/>
      <podcast:transcript url="//cdn.example.net/1.vtt" type="text/vtt"/>
      <podcast:chapters url="chapters/1.json" type="application/json+chapters"/>
    </item>
    """
    read_from = "https://host.example.com/podcasts/show/feed.xml"

    document = parse_feed(_feed(item), read_from)

    assert document is not None
    (episode,) = document.episodes
    assert (
        episode.file_url == "https://host.example.com/podcasts/show/media/1.mp3?sig=x"
    )
    assert episode.link == "https://host.example.com/episodes/1"
    assert episode.image_url == "https://host.example.com/podcasts/show/art/1.jpg"
    transcript = episode.transcript("en")
    assert transcript is not None
    assert transcript.url == "https://cdn.example.net/1.vtt"
    assert (
        episode.chapters_url == "https://host.example.com/podcasts/show/chapters/1.json"
    )
    assert episode.download_id == episode_id(
        None, "https://host.example.com/podcasts/show/media/1.mp3"
    )


# --- chapters ---


def test_chapters_url_is_a_json_podcast_chapters_in_either_namespace() -> None:
    """Podlove chapters and podcast:chapters of another type are passed over for JSON chapters under the older namespace URI."""
    item = """
    <item xmlns:psc="http://podlove.org/simple-chapters"
          xmlns:pc="https://github.com/Podcastindex-org/podcast-namespace/blob/main/docs/1.0.md">
      <title>Chapters</title>
      <pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
      <enclosure url="https://cdn.example.com/1.mp3" type="audio/mpeg"/>
      <psc:chapters version="1.2"><psc:chapter start="00:00:00" title="Intro"/></psc:chapters>
      <podcast:chapters url="https://cdn.example.com/1.xml" type="application/xml"/>
      <pc:chapters url="https://cdn.example.com/1.json" type="Application/JSON+Chapters"/>
    </item>
    """

    document = parse_feed(_feed(item), BASE)

    assert document is not None
    (episode,) = document.episodes
    assert episode.chapters_url == "https://cdn.example.com/1.json"


def test_parse_chapters_takes_start_and_title_and_leaves_out_hidden_and_untitled() -> (
    None
):
    """Chapters marked toc false and untitled ones go; the rest keep the description's ordering and bounds rule."""
    content = b"""{
      "version": "1.2.0",
      "chapters": [
        {"startTime": 0, "endTime": 30, "title": "Intro", "img": "https://cdn.example.com/1.jpg", "url": "https://example.com"},
        {"startTime": 30, "title": "Hidden", "toc": false},
        {"startTime": 45, "toc": true},
        {"startTime": 60, "title": "  "},
        {"startTime": 120.5, "title": "  Main\\n  topic ", "toc": true},
        {"startTime": 100, "title": "Out of order"},
        {"startTime": 120.5, "title": "Same start"},
        {"startTime": 599, "title": "Last"},
        {"startTime": 600, "title": "Past the end"}
      ]
    }"""

    assert parse_chapters(content, 600) == [
        CreatorChapter(0.0, "Intro"),
        CreatorChapter(120.5, "Main topic"),
        CreatorChapter(599.0, "Last"),
    ]


def test_parse_chapters_starts_the_first_at_zero() -> None:
    """A file whose first chapter starts late, or before 0, has its first kept chapter start at 0."""
    late = b'{"chapters": [{"startTime": 7, "title": "A"}, {"startTime": 60, "title": "B"}]}'
    negative = b'{"chapters": [{"startTime": -3, "title": "X"}, {"startTime": 9, "title": "A"}]}'

    assert parse_chapters(late, 600) == [
        CreatorChapter(0.0, "A"),
        CreatorChapter(60.0, "B"),
    ]
    assert parse_chapters(negative, 600) == [CreatorChapter(0.0, "A")]
    assert parse_chapters(b'{"chapters": []}', 600) == []


@pytest.mark.parametrize(
    "content",
    [
        b"<html><body>Not found</body></html>",
        b"\xff\xfe\x00garbage",
        b"[]",
        b'{"version": "1.2.0"}',
        b'{"chapters": {"startTime": 0, "title": "A"}}',
        b'{"chapters": ["0:00 A"]}',
        b'{"chapters": [{"title": "No start"}]}',
        b'{"chapters": [{"startTime": "0", "title": "A"}]}',
        b'{"chapters": [{"startTime": true, "title": "A"}]}',
    ],
)
def test_parse_chapters_returns_none_for_anything_but_json_chapters(
    content: bytes,
) -> None:
    """Content that is not JSON, or JSON without a chapters list of numeric starts, is not a chapters file."""
    assert parse_chapters(content, 600) is None
