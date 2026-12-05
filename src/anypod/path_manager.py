"""Helpers for resolving file system paths and URLs."""

import logging
from pathlib import Path
import uuid

import aiofiles.os

from .exceptions import FileOperationError

logger = logging.getLogger(__name__)

_STAGING_ROOT = "attempts"


class PathManager:
    """Centralized management of file system paths and URLs for all feeds.

    Provides a single source of truth for both file system location and URL
    construction for feeds and their media files. Ensures consistent 1:1 mapping
    between network paths and file paths based on feed_id and download_id.

    Automatically manages media and tmp subdirectories within the base data directory.

    Attributes:
        _base_data_dir: Root directory for all application data.
        _base_url: Base URL for constructing feed and media URLs.
    """

    def __init__(self, base_data_dir: Path, base_url: str):
        self._base_data_dir = Path(base_data_dir).resolve()
        self._base_url = base_url.rstrip("/")

    @property
    def base_data_dir(self) -> Path:
        """Return the directory used for permanent downloads."""
        return self._base_data_dir / "media"

    @property
    def base_tmp_dir(self) -> Path:
        """Return the directory used for temporary downloads."""
        return self._base_data_dir / "tmp"

    @property
    def preview_captures_dir(self) -> Path:
        """Return the directory holding the source captures previews replay.

        Its name starts with a dot, which no feed ID can, so it never meets a
        feed's own directory under tmp.
        """
        return self.base_tmp_dir / ".preview"

    @property
    def base_images_dir(self) -> Path:
        """Return the directory used for image files."""
        return self._base_data_dir / "images"

    @property
    def base_transcripts_dir(self) -> Path:
        """Return the directory used for transcript files."""
        return self._base_data_dir / "transcripts"

    @property
    def base_raw_transcripts_dir(self) -> Path:
        """Return the directory of anypod's raw transcripts, one directory per feed."""
        return self._base_data_dir / "raw_transcripts"

    @property
    def models_dir(self) -> Path:
        """Return the directory the speech models are downloaded to."""
        return self._base_data_dir / "models"

    @property
    def transcription_tmp_dir(self) -> Path:
        """Return the directory transcription keeps an episode's decoded audio in."""
        return self.base_tmp_dir / ".transcription"

    @property
    def transcript_index_path(self) -> Path:
        """Return the file of the search index over every transcript."""
        return self._base_data_dir / "transcript_index.db"

    @property
    def base_clips_dir(self) -> Path:
        """Return the directory holding clips' media files and thumbnails."""
        return self._base_data_dir / "clips"

    def clip_file_path(self, feed_id: str, clip_id: str, ext: str) -> Path:
        """Return the path of one of a clip's files: its media or its thumbnail.

        Clips sit under their feed's directory, so purging the feed deletes
        them with the rest of its files. The directory is not created.

        Args:
            feed_id: The feed the clip was cut from.
            clip_id: The clip identifier.
            ext: File extension without the leading dot.

        Returns:
            The file's path.
        """
        return self.base_clips_dir / feed_id / f"{clip_id}.{ext}"

    def clip_url(self, clip_id: str, ext: str | None) -> str:
        """Return the URL of a clip's page, or of one of its files.

        Args:
            clip_id: The clip identifier.
            ext: The file's extension, or None for the page.

        Returns:
            The URL.
        """
        url = f"{self._base_url}/clips/{clip_id}"
        return url if ext is None else f"{url}.{ext}"

    @property
    def base_feeds_dir(self) -> Path:
        """Return the directory used for persisted RSS XML files."""
        return self._base_data_dir / "feeds"

    @property
    def base_url(self) -> str:
        """Return the base URL for feed and media links."""
        return self._base_url

    async def db_dir(self) -> Path:
        """Return the directory containing the database file.

        Creates the directory if it doesn't exist.

        Returns:
            Path to the database directory.

        Raises:
            FileOperationError: If the directory cannot be created.
        """
        path = self._base_data_dir / "db"
        try:
            await aiofiles.os.makedirs(path, exist_ok=True)
        except OSError as e:
            raise FileOperationError(
                "Failed to create database directory.",
                file_name=str(path),
            ) from e
        return path

    async def feed_data_dir(self, feed_id: str) -> Path:
        """Return the directory for a feed's downloaded files.

        Creates the directory if it doesn't exist.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Path to the feed's data directory.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
            FileOperationError: If the directory cannot be created.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        path = self.base_data_dir / feed_id
        try:
            await aiofiles.os.makedirs(path, exist_ok=True)
        except OSError as e:
            raise FileOperationError(
                "Failed to create feed data directory.",
                file_name=str(path),
            ) from e
        return path

    async def feed_tmp_dir(self, feed_id: str) -> Path:
        """Return the temporary directory for a feed.

        Creates the directory if it doesn't exist.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Path to the feed's temporary directory.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
            FileOperationError: If the directory cannot be created.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        path = self.base_tmp_dir / feed_id
        try:
            await aiofiles.os.makedirs(path, exist_ok=True)
        except OSError as e:
            raise FileOperationError(
                "Failed to create feed temporary directory.",
                file_name=str(path),
            ) from e
        return path

    async def feed_images_dir(self, feed_id: str) -> Path:
        """Return the directory for a feed's image files.

        Creates the directory if it doesn't exist.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Path to the feed's images directory.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
            FileOperationError: If the directory cannot be created.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        path = self.base_images_dir / feed_id
        try:
            await aiofiles.os.makedirs(path, exist_ok=True)
        except OSError as e:
            raise FileOperationError(
                "Failed to create feed images directory.",
                file_name=str(path),
            ) from e
        return path

    async def download_images_dir(self, feed_id: str) -> Path:
        """Return the directory for a feed's per-download image files.

        Creates the directory if it doesn't exist. This directory contains
        images associated with individual downloads for the given feed.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Path to the feed's downloads images directory.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
            FileOperationError: If the directory cannot be created.
        """
        # feed_images_dir performs validation and creation of the base feed image dir
        feed_dir = await self.feed_images_dir(feed_id)
        downloads_dir = feed_dir / "downloads"
        try:
            await aiofiles.os.makedirs(downloads_dir, exist_ok=True)
        except OSError as e:
            raise FileOperationError(
                "Failed to create downloads images directory.",
                file_name=str(downloads_dir),
            ) from e
        return downloads_dir

    async def tmp_file(self, feed_id: str) -> Path:
        """Return a temporary file path for a feed.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Path to a temporary file within the feed's tmp directory.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
            FileOperationError: If the directory cannot be created.
        """
        tmp_dir = await self.feed_tmp_dir(feed_id)
        return tmp_dir / f"tmp_{uuid.uuid4().hex}"

    async def new_staging_dir(self, feed_id: str, download_id: str) -> Path:
        """Create a new, empty directory to download and convert one download in.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download.

        Returns:
            Path to the new directory, within the feed's tmp directory.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
            FileOperationError: If the directory cannot be created.
        """
        path = (
            await self.feed_tmp_dir(feed_id)
            / _STAGING_ROOT
            / f"{download_id}.{uuid.uuid4().hex[:8]}"
        )
        try:
            await aiofiles.os.makedirs(path)
        except OSError as e:
            raise FileOperationError(
                "Failed to create staging directory.", file_name=str(path)
            ) from e
        return path

    async def staging_roots(self) -> list[Path]:
        """Return each feed's directory of staging directories, where one exists.

        Returns:
            One directory per feed, including feeds no longer configured.
        """
        if not await aiofiles.os.path.isdir(self.base_tmp_dir):
            return []
        return [
            root
            for name in await aiofiles.os.listdir(self.base_tmp_dir)
            if await aiofiles.os.path.isdir(
                root := self.base_tmp_dir / name / _STAGING_ROOT
            )
        ]

    async def feed_transcripts_dir(self, feed_id: str) -> Path:
        """Return the directory for a feed's transcript files.

        Creates the directory if it doesn't exist.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Path to the feed's transcripts directory.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
            FileOperationError: If the directory cannot be created.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        path = self.base_transcripts_dir / feed_id
        try:
            await aiofiles.os.makedirs(path, exist_ok=True)
        except OSError as e:
            raise FileOperationError(
                "Failed to create feed transcripts directory.",
                file_name=str(path),
            ) from e
        return path

    async def transcript_path(
        self, feed_id: str, download_id: str, lang: str, ext: str
    ) -> Path:
        """Return the full file system path for a transcript file.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download.
            lang: Language code (e.g., "en").
            ext: File extension without the leading dot (e.g., "vtt").

        Returns:
            Complete path to the transcript file on disk. Its directory is not
            created, so a read of a file that is not there creates nothing.

        Raises:
            ValueError: If feed_id, download_id, or lang is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")
        if not download_id or not download_id.strip():
            raise ValueError("download_id cannot be empty or whitespace-only")
        if not lang or not lang.strip():
            raise ValueError("lang cannot be empty or whitespace-only")

        return self.base_transcripts_dir / feed_id / f"{download_id}.{lang}.{ext}"

    def transcript_url(
        self, feed_id: str, download_id: str, lang: str, ext: str
    ) -> str:
        """Return the HTTP URL for a transcript file.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download.
            lang: Language code (e.g., "en").
            ext: File extension without the leading dot (e.g., "vtt").

        Returns:
            Complete URL for accessing the transcript file via HTTP.

        Raises:
            ValueError: If feed_id, download_id, or lang is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")
        if not download_id or not download_id.strip():
            raise ValueError("download_id cannot be empty or whitespace-only")
        if not lang or not lang.strip():
            raise ValueError("lang cannot be empty or whitespace-only")

        return f"{self._base_url}/transcripts/{feed_id}/{download_id}.{lang}.{ext}"

    def raw_transcript_path(self, feed_id: str, download_id: str) -> Path:
        """Return the path of anypod's raw transcript of a download.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download.

        Returns:
            The file's path. Its directory is not created.

        Raises:
            ValueError: If feed_id or download_id is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")
        if not download_id or not download_id.strip():
            raise ValueError("download_id cannot be empty or whitespace-only")
        return self.base_raw_transcripts_dir / feed_id / f"{download_id}.json"

    def anypod_transcript_url(self, feed_id: str, download_id: str) -> str:
        """Return the HTTP URL of anypod's own transcript of a download, as WebVTT.

        The download ID is a path segment of its own, so no ID, whatever dots
        it holds, makes a URL that the route for a source's captions,
        ``{download_id}.{lang}.{ext}``, also matches.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download.

        Returns:
            Complete URL of the transcript.

        Raises:
            ValueError: If feed_id or download_id is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")
        if not download_id or not download_id.strip():
            raise ValueError("download_id cannot be empty or whitespace-only")
        return f"{self._base_url}/transcripts/{feed_id}/{download_id}/anypod.vtt"

    def chapters_url(self, feed_id: str, download_id: str, digest: str) -> str:
        """Return the HTTP URL of one version of a download's chapters file.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download.
            digest: The digest of the chapters it serves, so the URL changes
                whenever they do.

        Returns:
            Complete URL of the chapters file.

        Raises:
            ValueError: If feed_id or download_id is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")
        if not download_id or not download_id.strip():
            raise ValueError("download_id cannot be empty or whitespace-only")
        return f"{self._base_url}/chapters/{feed_id}/{download_id}/{digest}.json"

    def feed_url(self, feed_id: str) -> str:
        """Return the full URL for a feed's RSS XML.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Complete URL to the RSS feed XML file.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        return f"{self._base_url}/feeds/{feed_id}.xml"

    def feed_media_url(self, feed_id: str) -> str:
        """Return the base URL for a feed's media files.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Base URL for accessing the feed's media files.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        return f"{self._base_url}/media/{feed_id}/"

    async def feed_xml_path(self, feed_id: str) -> Path:
        """Return the full file system path for a feed's RSS XML file.

        Creates the directory if it doesn't exist.

        Args:
            feed_id: Unique identifier for the feed.

        Returns:
            Complete path to the RSS XML file on disk.

        Raises:
            ValueError: If feed_id is empty or whitespace-only.
            FileOperationError: If the directory cannot be created.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        feeds_dir = self.base_feeds_dir
        try:
            await aiofiles.os.makedirs(feeds_dir, exist_ok=True)
        except OSError as e:
            raise FileOperationError(
                "Failed to create feeds directory.",
                file_name=str(feeds_dir),
            ) from e

        return feeds_dir / f"{feed_id}.xml"

    async def media_file_path(self, feed_id: str, download_id: str, ext: str) -> Path:
        """Return the full file system path for a specific downloaded media file.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download.
            ext: File extension without the leading dot.

        Returns:
            Complete path to the media file on disk. Its directory is not
            created, so a read of a file that is not there creates nothing.

        Raises:
            ValueError: If feed_id or download_id is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")
        if not download_id or not download_id.strip():
            raise ValueError("download_id cannot be empty or whitespace-only")

        return self.base_data_dir / feed_id / f"{download_id}.{ext}"

    def media_file_url(self, feed_id: str, download_id: str, ext: str) -> str:
        """Return the HTTP URL for a specific downloaded media file.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download.
            ext: File extension without the leading dot.

        Returns:
            Complete URL for accessing the media file via HTTP.

        Raises:
            ValueError: If feed_id or download_id is empty or whitespace-only.
        """
        if not download_id or not download_id.strip():
            raise ValueError("download_id cannot be empty or whitespace-only")

        return f"{self.feed_media_url(feed_id)}{download_id}.{ext}"

    def image_url(self, feed_id: str, download_id: str | None, ext: str) -> str:
        """Return the HTTP URL for an image file.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download, or None for feed-level images.
            ext: File extension without the leading dot.

        Returns:
            Complete URL for accessing the image file via HTTP.

        Raises:
            ValueError: If feed_id is empty or whitespace-only, or if download_id is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        if download_id is not None and (not download_id or not download_id.strip()):
            raise ValueError("download_id cannot be empty or whitespace-only")

        if download_id is None:
            # Feed-level image
            return f"{self._base_url}/images/{feed_id}.{ext}"
        else:
            # Download-level image
            return f"{self._base_url}/images/{feed_id}/{download_id}.{ext}"

    async def image_path(self, feed_id: str, download_id: str | None, ext: str) -> Path:
        """Return the full file system path for an image file.

        Args:
            feed_id: Unique identifier for the feed.
            download_id: Unique identifier for the download, or None for feed-level images.
            ext: File extension without the leading dot.

        Returns:
            Complete path to the image file on disk. Its directory is not
            created, so a read of a file that is not there creates nothing.

        Raises:
            ValueError: If feed_id is empty or whitespace-only, or if download_id is empty or whitespace-only.
        """
        if not feed_id or not feed_id.strip():
            raise ValueError("feed_id cannot be empty or whitespace-only")

        if download_id is not None and (not download_id or not download_id.strip()):
            raise ValueError("download_id cannot be empty or whitespace-only")

        feed_dir = self.base_images_dir / feed_id
        if download_id is None:
            return feed_dir / f"{feed_id}.{ext}"
        return feed_dir / "downloads" / f"{download_id}.{ext}"
