"""Core wrapper around feedgen library for type-safe RSS feed generation.

This module provides a thin wrapper around the feedgen library to handle
RSS feed generation with podcast extensions. It encapsulates the type-unsafe
operations of feedgen and provides a clean interface for creating RSS feeds
from Anypod download data.
"""

from datetime import datetime
import logging
import re

from feedgen.feed import FeedGenerator  # type: ignore

from ..chapters.publish import MEDIA_TYPE as CHAPTERS_TYPE, chapters_digest
from ..db.types import Download, Feed, SourceType
from ..mimetypes import mimetypes
from ..path_manager import PathManager
from ..transcripts import TranscriptKind, transcript_kind
from .podcast_extension import Podcast, PodcastEntryExtension

logger = logging.getLogger(__name__)

_NOT_XML = re.compile("[^\t\n\r\u0020-\ud7ff\ue000-\ufffd\U00010000-\U0010ffff]")


def _xml_text(text: str) -> str:
    """Drop the characters XML cannot hold, one of which would stop the whole feed."""
    return _NOT_XML.sub("", text)


class FeedgenCore:
    """Type-safe wrapper for feedgen library with podcast support.

    Provides a clean interface for creating RSS feeds with podcast extensions
    from Anypod download data. Handles all feedgen-specific operations and
    type conversions internally.

    Args:
        paths: PathManager instance for resolving URLs and paths.
        feed_id: Unique identifier for the feed.
        feed: Feed database object containing metadata and settings.

    Attributes:
        _fg: Internal FeedGenerator instance.
        _paths: PathManager instance for resolving URLs and paths.
        _feed: Feed database object reference.
        _title: The feed's title, as published.
    """

    def __init__(self, paths: PathManager, feed_id: str, feed: Feed):
        if not feed.title:
            raise ValueError("Feed title is required when creating an RSS feed.")

        fg = FeedGenerator()  # type: ignore

        # Register our custom Podcast extension to override the default one.
        # We must provide both the feed extension (Podcast) and the entry extension
        # (PodcastEntryExtension) so that entries created via add_entry() also get
        # the podcast extension loaded (e.g., fe.podcast.itunes_title()).
        fg.register_extension("podcast", Podcast, PodcastEntryExtension)  # type: ignore

        feed_self_url = paths.feed_url(feed_id)
        self._link = feed.link or feed_self_url

        title = _xml_text(feed.title)
        fg.title(title)  # type: ignore
        if feed.subtitle:
            fg.podcast.itunes_subtitle(_xml_text(feed.subtitle))  # type: ignore
        fg.link(href=feed_self_url, rel="self")  # type: ignore
        fg.link(href=self._link, rel="alternate")  # type: ignore
        # Use a default description if missing or empty to satisfy feedgen requirements
        description = _xml_text(feed.description or "") or "No description available"
        fg.description(description)  # type: ignore
        fg.podcast.itunes_summary(description)  # type: ignore
        fg.language(feed.language or "en")  # type: ignore

        fg.category(feed.category.rss_list())  # type: ignore
        fg.podcast.itunes_category(  # type: ignore
            feed.category.itunes_rss_list()
        )
        fg.podcast.itunes_type(feed.podcast_type.rss_str())  # type: ignore

        explicit_str = "true" if feed.explicit else "false"
        fg.podcast.itunes_explicit(explicit_str)  # type: ignore

        # Prefer hosted feed image; fall back to remote URL
        image_url = feed.remote_image_url
        if feed.image_ext:
            image_url = paths.image_url(feed_id, None, feed.image_ext)
        if image_url:
            fg.podcast.itunes_image(image_url)  # type: ignore
            fg.image(  # type: ignore
                url=image_url,
                title=title,
                link=self._link,
                description=f"Artwork for {title}",
            )
        if feed.author:
            author = _xml_text(feed.author)
            fg.podcast.itunes_author(author)  # type: ignore
            if feed.author_email:
                fg.podcast.itunes_owner(  # type: ignore
                    name=author, email=feed.author_email
                )

        fg.lastBuildDate(None)  # type: ignore # None == now()
        fg.generator(  # type: ignore
            "AnyPod: https://github.com/thurstonsand/anypod"
        )
        # for now, hardcode to 60 minutes
        fg.ttl(60)  # type: ignore

        self._fg = fg  # type: ignore
        self._paths = paths
        self._feed = feed
        self._title = title

    def _get_rss_pubdate(self, download: Download) -> datetime:
        """Determine the RSS pubDate for a download.

        For manual feeds, uses discovered_at (when the video was added to the feed)
        to ensure newly added videos appear at the top regardless of original
        publication date. For other feed types, uses the original publication date.

        Args:
            download: The download to get the pubDate for.

        Returns:
            The datetime to use for RSS pubDate.
        """
        if self._feed.source_type == SourceType.MANUAL:
            return download.discovered_at or download.published
        return download.published

    def with_downloads(self, downloads: list[Download]) -> FeedgenCore:
        """Add download entries to the feed.

        Args:
            downloads: List of Download objects sorted by published date, descending.

        Returns:
            Self for method chaining.
        """
        if downloads:
            self._fg.pubDate(self._get_rss_pubdate(downloads[0]))  # type: ignore

        for download in downloads:
            fe = self._fg.add_entry(order="append")  # type: ignore

            # A mirrored episode's page or file address can change when the
            # show moves hosts, and podcast apps take a new GUID for a new
            # episode, so it publishes its ID, which its upstream GUID decides.
            if self._feed.source_type == SourceType.PODCAST:
                fe.guid(download.id, permalink=False)  # type: ignore
            else:
                fe.guid(download.source_url, permalink=True)  # type: ignore
            title = _xml_text(download.title)
            fe.title(title)  # type: ignore
            fe.podcast.itunes_title(title)  # type: ignore

            description = _xml_text(download.description or "") or title

            # A mirrored show's notes are HTML. feedgen writes content alone as
            # the description in CDATA, byte for byte as the show wrote it;
            # CDATA cannot hold "]]>", so notes holding it are escaped instead.
            # itunes:summary is plain text, so a mirror publishes none.
            if self._feed.source_type != SourceType.PODCAST:
                fe.podcast.itunes_summary(description)  # type: ignore
                fe.description(description)  # type: ignore
            elif "]]>" in description:
                fe.description(description)  # type: ignore
            else:
                fe.content(description, type="CDATA")  # type: ignore

            # Prefer hosted per-episode thumbnail when thumbnail_ext is present; fall back to remote URL
            if download.thumbnail_ext:
                thumbnail_url = self._paths.image_url(
                    download.feed_id, download.id, download.thumbnail_ext
                )
                fe.podcast.itunes_image(thumbnail_url)  # type: ignore
            elif download.remote_thumbnail_url:
                try:
                    fe.podcast.itunes_image(download.remote_thumbnail_url)  # type: ignore
                except ValueError:
                    logger.warning(
                        "Skipping invalid thumbnail URL for download.",
                        extra={
                            "feed_id": download.feed_id,
                            "download_id": download.id,
                            "thumbnail_url": download.remote_thumbnail_url,
                        },
                    )

            media_url = self._paths.media_file_url(
                download.feed_id, download.id, download.ext
            )
            fe.enclosure(  # type: ignore
                url=media_url,
                length=download.filesize or 0,
                type=download.mime_type,
            )
            fe.link(href=download.source_url, rel="alternate")  # type: ignore
            fe.published(self._get_rss_pubdate(download))  # type: ignore
            fe.source(  # type: ignore
                url=self._link,
                title=self._title,
            )
            fe.podcast.itunes_duration(self._format_duration(download.duration))  # type: ignore
            fe.podcast.itunes_episode_type(download.episode_type.value)  # type: ignore
            # feedgen writes neither number when given None.
            fe.podcast.itunes_season(download.season)  # type: ignore
            fe.podcast.itunes_episode(download.episode_number)  # type: ignore

            if download.chapters:
                fe.podcast.chapters(  # type: ignore
                    url=self._paths.chapters_url(
                        download.feed_id,
                        download.id,
                        chapters_digest(download.chapters),
                    ),
                    type=CHAPTERS_TYPE,
                )

            # Add transcript if available: anypod's own once it has one, with
            # each cue's speaker, otherwise the source's captions.
            if transcript_kind(download) == TranscriptKind.ANYPOD:
                fe.podcast.transcript(  # type: ignore
                    url=self._paths.anypod_transcript_url(
                        download.feed_id, download.id
                    ),
                    type="text/vtt",
                    language=self._feed.language,
                )
            elif download.transcript_lang and download.transcript_ext:
                transcript_url = self._paths.transcript_url(
                    download.feed_id,
                    download.id,
                    download.transcript_lang,
                    download.transcript_ext,
                )
                transcript_type = mimetypes.guess_type(
                    f"file.{download.transcript_ext}"
                )[0]
                fe.podcast.transcript(  # type: ignore
                    url=transcript_url,
                    type=transcript_type,
                    language=download.transcript_lang,
                )

        return self

    def _format_duration(self, seconds: int) -> str:
        """Convert seconds to HH:MM:SS format for iTunes duration.

        Args:
            seconds: Duration in seconds.

        Returns:
            Duration in HH:MM:SS format.
        """
        mins, sec = divmod(seconds, 60)
        hr, mins = divmod(mins, 60)
        return f"{int(hr):02d}:{int(mins):02d}:{int(sec):02d}"

    def xml(self) -> bytes:
        """Generate RSS XML output.

        Returns:
            RSS feed as XML bytes in UTF-8 encoding.
        """
        return self._fg.rss_str(pretty=True)  # type: ignore
