"""File system management for Anypod downloads.

This module provides the FileManager class for managing download files
on the filesystem, including file deletion, existence checks, and stream access
operations. Notably does not handle file creation, as that is done by yt-dlp.
"""

from collections.abc import AsyncIterator
import logging
from pathlib import Path
import shutil

import aiofiles
import aiofiles.os

from .exceptions import FileOperationError
from .path_manager import PathManager

logger = logging.getLogger(__name__)


class FileManager:
    """Manage download files on the filesystem.

    This class provides an abstraction layer for file operations,
    handling the organization and management of downloaded media files
    in feed-specific subdirectories.

    Attributes:
        _paths: PathManager instance for coordinating file paths and URLs.
    """

    def __init__(self, paths: PathManager):
        self._paths = paths
        logger.debug(
            "FileManager initialized.",
            extra={"base_download_path": str(self._paths.base_data_dir)},
        )

    async def delete_download_file(self, feed: str, download_id: str, ext: str) -> None:
        """Deletes a download file from the filesystem.

        Args:
            feed: The name of the feed.
            download_id: The unique identifier for the download.
            ext: File extension without the leading dot.

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file.
            FileOperationError: If an OS-level error occurs during file deletion, or if feed/download identifiers are invalid.
        """
        try:
            file_path = await self._paths.media_file_path(feed, download_id, ext)
        except ValueError as e:
            raise FileOperationError(
                "Invalid feed or download identifier.",
                feed_id=feed,
                download_id=download_id,
            ) from e
        log_params = {
            "feed_id": feed,
            "file_path": str(file_path),
        }
        logger.debug("Attempting to delete download file.", extra=log_params)

        if not await aiofiles.os.path.isfile(file_path):
            raise FileNotFoundError(f"Download file not found: {file_path}")
        else:
            try:
                await aiofiles.os.remove(file_path)
                logger.debug("File unlinked successfully.", extra=log_params)
            except OSError as e:
                raise FileOperationError(
                    "Failed to delete download file.",
                    file_name=f"{download_id}.{ext}",
                ) from e

    async def new_staging_dir(self, feed_id: str, download_id: str) -> Path:
        """Create an empty directory to download and convert one download in.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.

        Returns:
            The new directory, under the data directory's tmp.

        Raises:
            FileOperationError: If the directory cannot be created or the
                identifiers are invalid.
        """
        try:
            return await self._paths.new_staging_dir(feed_id, download_id)
        except ValueError as e:
            raise FileOperationError(
                "Invalid feed or download identifier.",
                feed_id=feed_id,
                download_id=download_id,
            ) from e

    async def delete_staging_dir(self, staging_dir: Path) -> None:
        """Delete a staging directory and anything left in it.

        Args:
            staging_dir: A directory from ``new_staging_dir``.
        """
        await aiofiles.os.wrap(shutil.rmtree)(staging_dir, ignore_errors=True)

    async def delete_abandoned_staging_dirs(self) -> int:
        """Delete every staging directory, left by downloads that never finished.

        Only call this while no download is running, such as at startup
        before any run is accepted.

        Returns:
            How many feeds had staging directories to delete.
        """
        roots = await self._paths.staging_roots()
        for root in roots:
            await aiofiles.os.wrap(shutil.rmtree)(root, ignore_errors=True)
        return len(roots)

    async def delete_feed_files(self, feed_id: str) -> int:
        """Delete every file a feed has: media, artwork, transcripts, clips, temporary files and RSS.

        Args:
            feed_id: The feed whose files to delete.

        Returns:
            How many files were deleted.

        Raises:
            FileOperationError: If the feed identifier could name a directory
                outside the feed's own, or deleting fails.
        """
        if feed_id in ("", ".", "..") or "/" in feed_id:
            raise FileOperationError("Invalid feed identifier.", feed_id=feed_id)
        directories = [
            self._paths.base_data_dir / feed_id,
            self._paths.base_images_dir / feed_id,
            self._paths.base_transcripts_dir / feed_id,
            self._paths.base_clips_dir / feed_id,
            self._paths.base_raw_transcripts_dir / feed_id,
            self._paths.base_tmp_dir / feed_id,
        ]
        rss = self._paths.base_feeds_dir / f"{feed_id}.xml"

        def delete() -> int:
            deleted = 0
            for directory in directories:
                if directory.is_dir():
                    deleted += sum(1 for path in directory.rglob("*") if path.is_file())
                    shutil.rmtree(directory)
            if rss.is_file():
                rss.unlink()
                deleted += 1
            return deleted

        try:
            deleted = await aiofiles.os.wrap(delete)()
        except OSError as e:
            raise FileOperationError(
                "Failed to delete the feed's files.", feed_id=feed_id
            ) from e
        logger.info(
            "Deleted every file of the feed.",
            extra={"feed_id": feed_id, "files_deleted": deleted},
        )
        return deleted

    async def publish_download_file(
        self, feed: str, download_id: str, staged_file: Path
    ) -> Path:
        """Move a finished media file into the feed's served directory.

        The move replaces a served file of the same name atomically, so the
        file is never missing while it is replaced.

        Args:
            feed: The feed identifier.
            download_id: The download identifier.
            staged_file: The finished file, on the same filesystem as the data directory.

        Returns:
            The path the file is now served from.

        Raises:
            FileOperationError: If the identifiers are invalid or the move fails.
        """
        ext = staged_file.suffix.lstrip(".")
        try:
            served = await self._paths.media_file_path(feed, download_id, ext)
        except ValueError as e:
            raise FileOperationError(
                "Invalid feed or download identifier.",
                feed_id=feed,
                download_id=download_id,
            ) from e
        try:
            await aiofiles.os.makedirs(served.parent, exist_ok=True)
            await aiofiles.os.replace(staged_file, served)
        except OSError as e:
            raise FileOperationError(
                "Failed to move downloaded media into place.",
                feed_id=feed,
                download_id=download_id,
                file_name=str(served),
            ) from e
        return served

    async def get_download_file_path(
        self, feed: str, download_id: str, ext: str
    ) -> Path:
        """Get the file path for a download file.

        Args:
            feed: The name of the feed (subdirectory).
            download_id: The unique identifier for the download.
            ext: File extension without the leading dot.

        Returns:
            Path to the download file.

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file, or if the path is invalid.
            FileOperationError: If an OS-level error occurs.
        """
        try:
            file_path = await self._paths.media_file_path(feed, download_id, ext)
        except ValueError as e:
            raise FileNotFoundError(
                "Invalid feed or download identifier.",
            ) from e

        log_params = {
            "feed_id": feed,
            "file_path": str(file_path),
        }
        logger.debug("Getting download file path.", extra=log_params)

        try:
            exists = await aiofiles.os.path.isfile(file_path)
        except OSError as e:
            raise FileOperationError(
                "Failed to check if download file exists.",
                file_name=str(file_path),
            ) from e

        if not exists:
            raise FileNotFoundError(
                f"Download file not found or is not a file: {file_path}"
            )
        return file_path

    async def download_exists(self, feed: str, download_id: str, ext: str) -> bool:
        """Checks if a specific download file exists.

        Args:
            feed: The name of the feed (subdirectory).
            download_id: The unique identifier for the download.
            ext: File extension without the leading dot.

        Returns:
            True if the file exists and is a file, False otherwise.

        Raises:
            FileOperationError: If an OS-level error occurs during the file existence check, or if feed/download identifiers are invalid.
        """
        try:
            await self.get_download_file_path(feed, download_id, ext)
            return True
        except FileNotFoundError:
            return False

    async def get_download_stream(
        self, feed: str, download_id: str, ext: str
    ) -> AsyncIterator[bytes]:
        """Opens and returns a binary read stream for a download file.

        Args:
            feed: The name of the feed (subdirectory).
            download_id: The unique identifier for the download.
            ext: File extension without the leading dot.

        Returns:
            An async iterator yielding bytes from the download file.

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file.
            FileOperationError: If an OS-level error occurs while trying to open the file, or if feed/download identifiers are invalid.
        """
        file_path = await self.get_download_file_path(feed, download_id, ext)
        logger.debug(
            "Attempting to get download stream.",
            extra={"feed_id": feed, "file_path": str(file_path)},
        )
        return self._stream_file_chunks(file_path, feed, download_id, ext)

    async def _stream_file_chunks(
        self, file_path: Path, feed: str, download_id: str, ext: str
    ) -> AsyncIterator[bytes]:
        """Internal method to stream file chunks.

        This is separated so that validation happens before the iterator is returned.
        """
        try:
            async with aiofiles.open(file_path, mode="rb") as file:
                async for chunk in file:
                    yield chunk
        except OSError as e:
            raise FileOperationError(
                "Failed to open download file for reading.",
                feed_id=feed,
                download_id=download_id,
                file_name=f"{download_id}.{ext}",
            ) from e

    async def get_image_path(
        self, feed_id: str, download_id: str | None, ext: str
    ) -> Path:
        """Get the file path for an image file.

        Args:
            feed_id: The name of the feed.
            download_id: The unique identifier for the download, or None for feed-level images.
            ext: File extension without the leading dot.

        Returns:
            Path to the image file.

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file, or if the path is invalid.
            FileOperationError: If an OS-level error occurs.
        """
        try:
            file_path = await self._paths.image_path(feed_id, download_id, ext)
        except ValueError as e:
            raise FileNotFoundError(
                "Invalid feed or download identifier.",
            ) from e

        log_params = {
            "feed_id": feed_id,
            "download_id": download_id,
            "file_path": str(file_path),
        }
        logger.debug("Getting image file path.", extra=log_params)

        try:
            exists = await aiofiles.os.path.isfile(file_path)
        except OSError as e:
            raise FileOperationError(
                "Failed to check if image file exists.",
                file_name=str(file_path),
            ) from e

        if not exists:
            raise FileNotFoundError(
                f"Image file not found or is not a file: {file_path}"
            )
        return file_path

    async def image_exists(
        self, feed_id: str, download_id: str | None, ext: str
    ) -> bool:
        """Check if an image file exists.

        Args:
            feed_id: The name of the feed.
            download_id: The unique identifier for the download, or None for feed-level images.
            ext: File extension without the leading dot.

        Returns:
            True if the file exists and is a file, False otherwise.

        Raises:
            FileOperationError: If an OS-level error occurs during the file existence check, or if feed/download identifiers are invalid.
        """
        try:
            await self.get_image_path(feed_id, download_id, ext)
            return True
        except FileNotFoundError:
            return False

    async def delete_image(
        self, feed_id: str, download_id: str | None, ext: str
    ) -> None:
        """Delete an image file from the filesystem.

        Args:
            feed_id: The name of the feed.
            download_id: The unique identifier for the download, or None for feed-level images.
            ext: File extension without the leading dot.

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file.
            FileOperationError: If an OS-level error occurs during file deletion, or if feed/download identifiers are invalid.
        """
        try:
            file_path = await self._paths.image_path(feed_id, download_id, ext)
        except ValueError as e:
            raise FileOperationError(
                "Invalid feed or download identifier.",
                feed_id=feed_id,
                download_id=download_id,
            ) from e

        log_params = {
            "feed_id": feed_id,
            "download_id": download_id,
            "image_ext": ext,
            "file_path": str(file_path),
        }
        logger.debug("Attempting to delete image file.", extra=log_params)

        if not await aiofiles.os.path.isfile(file_path):
            raise FileNotFoundError(f"Image file not found: {file_path}")
        else:
            try:
                await aiofiles.os.remove(file_path)
                logger.debug("Image file deleted successfully.", extra=log_params)
            except OSError as e:
                raise FileOperationError(
                    "Failed to delete image file.",
                    feed_id=feed_id,
                    download_id=download_id,
                    file_name=f"{download_id or feed_id}.{ext}",
                ) from e

    async def get_transcript_path(
        self, feed_id: str, download_id: str, lang: str, ext: str
    ) -> Path:
        """Get the file path for a transcript file.

        Args:
            feed_id: The name of the feed.
            download_id: The unique identifier for the download.
            lang: Language code (e.g., "en").
            ext: File extension without the leading dot (e.g., "vtt").

        Returns:
            Path to the transcript file.

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file, or if the path is invalid.
            FileOperationError: If an OS-level error occurs.
        """
        try:
            file_path = await self._paths.transcript_path(
                feed_id, download_id, lang, ext
            )
        except ValueError as e:
            raise FileNotFoundError(
                "Invalid feed or download identifier.",
            ) from e

        log_params = {
            "feed_id": feed_id,
            "download_id": download_id,
            "file_path": str(file_path),
        }
        logger.debug("Getting transcript file path.", extra=log_params)

        try:
            exists = await aiofiles.os.path.isfile(file_path)
        except OSError as e:
            raise FileOperationError(
                "Failed to check if transcript file exists.",
                file_name=str(file_path),
            ) from e

        if not exists:
            raise FileNotFoundError(
                f"Transcript file not found or is not a file: {file_path}"
            )
        return file_path

    async def transcript_exists(
        self, feed_id: str, download_id: str, lang: str, ext: str
    ) -> bool:
        """Check if a transcript file exists.

        Args:
            feed_id: The name of the feed.
            download_id: The unique identifier for the download.
            lang: Language code (e.g., "en").
            ext: File extension without the leading dot (e.g., "vtt").

        Returns:
            True if the file exists and is a file, False otherwise.

        Raises:
            FileOperationError: If an OS-level error occurs during the file existence check.
        """
        try:
            await self.get_transcript_path(feed_id, download_id, lang, ext)
            return True
        except FileNotFoundError:
            return False

    async def delete_transcript(
        self, feed_id: str, download_id: str, lang: str, ext: str
    ) -> None:
        """Delete a transcript file from the filesystem.

        Args:
            feed_id: The name of the feed.
            download_id: The unique identifier for the download.
            lang: Language code (e.g., "en").
            ext: File extension without the leading dot (e.g., "vtt").

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file.
            FileOperationError: If an OS-level error occurs during file deletion, or if feed/download identifiers are invalid.
        """
        try:
            file_path = await self._paths.transcript_path(
                feed_id, download_id, lang, ext
            )
        except ValueError as e:
            raise FileOperationError(
                "Invalid feed or download identifier.",
                feed_id=feed_id,
                download_id=download_id,
            ) from e

        log_params = {
            "feed_id": feed_id,
            "download_id": download_id,
            "transcript_lang": lang,
            "transcript_ext": ext,
            "file_path": str(file_path),
        }
        logger.debug("Attempting to delete transcript file.", extra=log_params)

        if not await aiofiles.os.path.isfile(file_path):
            raise FileNotFoundError(f"Transcript file not found: {file_path}")
        else:
            try:
                await aiofiles.os.remove(file_path)
                logger.debug("Transcript file deleted successfully.", extra=log_params)
            except OSError as e:
                raise FileOperationError(
                    "Failed to delete transcript file.",
                    feed_id=feed_id,
                    download_id=download_id,
                    file_name=f"{download_id}.{lang}.{ext}",
                ) from e

    async def delete_raw_transcript(self, feed_id: str, download_id: str) -> None:
        """Delete anypod's raw transcript of a download.

        Args:
            feed_id: The name of the feed.
            download_id: The unique identifier for the download.

        Raises:
            FileNotFoundError: If the download has no raw transcript.
            FileOperationError: If an OS-level error occurs during file deletion, or if feed/download identifiers are invalid.
        """
        try:
            file_path = self._paths.raw_transcript_path(feed_id, download_id)
        except ValueError as e:
            raise FileOperationError(
                "Invalid feed or download identifier.",
                feed_id=feed_id,
                download_id=download_id,
            ) from e
        if not await aiofiles.os.path.isfile(file_path):
            raise FileNotFoundError(f"Raw transcript not found: {file_path}")
        try:
            await aiofiles.os.remove(file_path)
        except OSError as e:
            raise FileOperationError(
                "Failed to delete raw transcript.",
                feed_id=feed_id,
                download_id=download_id,
                file_name=file_path.name,
            ) from e
        logger.debug(
            "Raw transcript deleted.",
            extra={"feed_id": feed_id, "download_id": download_id},
        )

    async def get_feed_xml_path(self, feed_id: str) -> Path:
        """Get the file path for a feed's RSS XML file.

        Args:
            feed_id: The unique identifier for the feed.

        Returns:
            Path to the RSS XML file.

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file, or if the path is invalid.
            FileOperationError: If an OS-level error occurs.
        """
        try:
            file_path = await self._paths.feed_xml_path(feed_id)
        except ValueError as e:
            raise FileNotFoundError(
                "Invalid feed identifier.",
            ) from e

        logger.debug(
            "Getting feed XML file path.",
            extra={"feed_id": feed_id, "file_path": str(file_path)},
        )

        try:
            exists = await aiofiles.os.path.isfile(file_path)
        except OSError as e:
            raise FileOperationError(
                "Failed to check if feed XML exists.",
                file_name=str(file_path),
            ) from e

        if not exists:
            raise FileNotFoundError(f"Feed XML not found or is not a file: {file_path}")
        return file_path

    async def feed_xml_exists(self, feed_id: str) -> bool:
        """Check if a feed's RSS XML file exists.

        Args:
            feed_id: The unique identifier for the feed.

        Returns:
            True if the XML file exists and is a file, False otherwise.

        Raises:
            FileOperationError: If an OS-level error occurs during the file existence check.
        """
        try:
            await self.get_feed_xml_path(feed_id)
            return True
        except FileNotFoundError:
            return False

    async def delete_feed_xml(self, feed_id: str) -> None:
        """Delete a feed's RSS XML file from the filesystem.

        Args:
            feed_id: The unique identifier for the feed.

        Raises:
            FileNotFoundError: If the file does not exist or is not a regular file.
            FileOperationError: If an OS-level error occurs during file deletion or if the feed identifier is invalid.
        """
        try:
            file_path = await self._paths.feed_xml_path(feed_id)
        except ValueError as e:
            raise FileOperationError("Invalid feed identifier.", feed_id=feed_id) from e

        log_params = {"feed_id": feed_id, "file_path": str(file_path)}
        logger.debug("Attempting to delete feed XML.", extra=log_params)

        if not await aiofiles.os.path.isfile(file_path):
            raise FileNotFoundError(f"Feed XML not found: {file_path}")
        try:
            await aiofiles.os.remove(file_path)
        except OSError as e:
            raise FileOperationError(
                "Failed to delete feed XML file.", feed_id=feed_id
            ) from e
        else:
            logger.debug("Feed XML deleted successfully.", extra=log_params)
