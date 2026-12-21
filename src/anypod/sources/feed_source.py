"""The interface every source of a feed's episodes implements."""

from datetime import datetime
from pathlib import Path
from typing import Protocol

from ..chapters.description import CreatorChapter
from ..config import FeedConfig
from ..db.types import Download, Feed, SourceType, TranscriptSource
from .types import DownloadedMedia, SourceFetch


class FeedSource(Protocol):
    """Where a feed's episodes come from: its listing, their metadata and their files.

    A source takes the feed's config and rows and reads from them whatever
    it needs to reach the source, along with any server setting it was
    built with. Every failure to reach the source is a
    :class:`~anypod.exceptions.SourceError`, and a
    :class:`~anypod.exceptions.SourceFetchError` when the fetch itself
    failed rather than reading what it returned.

    Finding which source a feed's ``url`` belongs to is
    :class:`~anypod.sources.SourceSelector`'s job, and reading a URL someone
    submits to a feed is yt-dlp's alone, so neither is part of a source.
    """

    async def fetch_feed(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        source_type: SourceType,
        resolved_url: str | None,
    ) -> Feed:
        """Fetch what the source says about the podcast itself, without its episodes.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration; its ``url`` is the source.
            source_type: The source type discovery found.
            resolved_url: The URL discovery found to list from.

        Returns:
            The feed's metadata as the source gives it, with the show's page
            as its ``link``, which must never be a secret.
        """
        ...

    async def download_feed_image(
        self, feed: Feed, feed_config: FeedConfig
    ) -> str | None:
        """Download the podcast's own artwork into the feed's image.

        Args:
            feed: The feed, with its source resolved.
            feed_config: The feed's configuration.

        Returns:
            The image's extension, or None when the source gave none.
        """
        ...

    async def list_episodes(
        self, feed: Feed, feed_config: FeedConfig, cursor: datetime
    ) -> SourceFetch:
        """List the feed's episodes since the sync cursor, and what the source showed.

        Args:
            feed: The feed, with its source resolved.
            feed_config: The feed's configuration.
            cursor: The sync cursor; episodes uploaded before its day are not taken.

        Returns:
            The episodes taken, and every entry the listing showed.
        """
        ...

    async def refresh_episode(
        self, feed_config: FeedConfig, download: Download
    ) -> Download | None:
        """Fetch the metadata of an episode anypod already has, as the source gives it now.

        Args:
            feed_config: The feed's configuration.
            download: The episode as anypod has it.

        Returns:
            The episode as the source gives it now, or None when the source no
            longer has it.
        """
        ...

    async def download_media(
        self, feed_config: FeedConfig, download: Download, target_dir: Path
    ) -> DownloadedMedia:
        """Download an episode's media into ``target_dir``, and its thumbnail into place.

        Args:
            feed_config: The feed's configuration.
            download: The episode.
            target_dir: An empty directory of this download's own.

        Returns:
            The media file and what the source printed.
        """
        ...

    async def download_thumbnail(
        self, feed_config: FeedConfig, download: Download
    ) -> None:
        """Download an episode's thumbnail into place, without its media.

        Args:
            feed_config: The feed's configuration.
            download: The episode.
        """
        ...

    async def download_transcript(
        self,
        feed_config: FeedConfig,
        download: Download,
        transcript_lang: str,
        transcript_source: TranscriptSource,
    ) -> str | None:
        """Download the source's own transcript of an episode into place.

        Args:
            feed_config: The feed's configuration.
            download: The episode.
            transcript_lang: The transcript's language code.
            transcript_source: Which of the source's transcripts to take.

        Returns:
            The transcript's extension, or None when there was none to take.
        """
        ...

    async def fetch_chapters(
        self, feed_config: FeedConfig, download: Download
    ) -> list[CreatorChapter] | None:
        """Fetch the creator's chapters of an episode that the source publishes apart from its description.

        Args:
            feed_config: The feed's configuration.
            download: The episode, with its duration.

        Returns:
            The chapters in order, the first at 0 and each before the
            episode ends, or None when the source publishes none for the
            episode, so the description's stand.
        """
        ...
