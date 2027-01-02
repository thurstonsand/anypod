"""Handles the downloading of media files for queued items.

This module defines the Downloader class, which is responsible for processing
downloads marked as 'queued' in the database. It fetches media from each feed's
source, uses the FileManager to handle file storage, and the DownloadDatabase
to update download statuses and metadata.
"""

from collections.abc import Awaitable
from dataclasses import replace
from datetime import UTC, datetime
import logging
import mimetypes
from pathlib import Path
import time
from typing import Any

import aiofiles.os

from ..config import FeedConfig
from ..db.download_db import DownloadDatabase
from ..db.types import (
    Download,
    DownloadStatus,
    Feed,
    RunPhase,
    SourceType,
    TranscriptSource,
)
from ..exceptions import (
    DatabaseOperationError,
    DownloadError,
    DownloadNotFoundError,
    DownloadStatusChangedError,
    FFmpegError,
    FFProbeError,
    FileOperationError,
    MediaProcessingError,
    SourceFetchError,
)
from ..ffmpeg import FFmpeg
from ..ffprobe import FFProbe
from ..file_manager import FileManager
from ..media_processor import MediaProcessor
from ..metrics import MetricEvent, ended_by, error_field
from ..sources import FeedSource, SourceSelector
from .run_tracker import RunTracker
from .types import ArtifactDownloadResult, DownloadArtifact, StagedMedia

logger = logging.getLogger(__name__)

# Video MP4-family containers that support soft mov_text subtitle streams.
# Audio-only containers (e.g., m4a, mp3, opus) are intentionally excluded.
EMBEDDABLE_SUBTITLE_EXTENSIONS = frozenset({"mp4", "m4v", "mov"})


def _attempt_output(error: BaseException) -> str | None:
    """Return what the source, ffmpeg or the hook printed for a failed attempt.

    Args:
        error: The attempt's failure, whose cause chain carries the output.

    Returns:
        The output of the first failure in the chain that has some, or None.
    """
    current: BaseException | None = error
    while current is not None:
        if (
            isinstance(current, SourceFetchError | MediaProcessingError)
            and current.logs
        ):
            return current.logs
        current = current.__cause__
    return None


class Downloader:
    """Orchestrate the download process for media items.

    The Downloader retrieves queued download items, fetches each from its
    feed's source, handles file system operations via FileManager (including
    temporary file management and moving to final storage), and updates the
    database via DownloadDatabase upon success or failure.

    Attributes:
        download_db: Database manager for download record operations.
        file_manager: File manager for file system operations.
        _sources: Chooses the source each feed's media comes from.
        _ffprobe: FFProbe helper for inspecting media duration.
        _ffmpeg: FFmpeg helper for embedding subtitles into video containers.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        file_manager: FileManager,
        sources: SourceSelector,
        ffprobe: FFProbe,
        ffmpeg: FFmpeg,
        media_processor: MediaProcessor,
    ):
        self.download_db = download_db
        self.file_manager = file_manager
        self._sources = sources
        self._ffprobe = ffprobe
        self._ffmpeg = ffmpeg
        self._media_processor = media_processor
        logger.debug("Downloader initialized.")

    async def _probe_download_duration(
        self, download: Download, downloaded_file_path: Path
    ) -> int | None:
        """Return actual duration for the downloaded media when possible."""
        log_params = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "downloaded_file_path": str(downloaded_file_path),
        }
        try:
            duration = await self._ffprobe.get_duration_seconds_from_file(
                downloaded_file_path
            )
        except (FFProbeError, FileNotFoundError) as e:
            logger.warning(
                "Unable to probe duration via ffprobe; keeping metadata value.",
                extra=log_params,
                exc_info=e,
            )
            return None

        if duration <= 0:
            logger.warning(
                "ffprobe reported non-positive duration; keeping metadata value.",
                extra={**log_params, "probed_duration": duration},
            )
            return None

        return duration

    async def _handle_download_success(self, staged: StagedMedia) -> str | None:
        """Serve a finished media file and mark the download DOWNLOADED.

        The file is moved into the served directory, replacing a served file of
        the same name, and the download is then marked DOWNLOADED from the
        status it was read in: QUEUED, or DOWNLOADED for a re-download.

        Args:
            staged: The finished media.

        Returns:
            The extension of the file the download served before, when the new
            file is at another path; it stays on disk until the caller deletes it.

        Raises:
            DownloadStatusChangedError: If the download changed status while it
                was fetched; the fetched file is discarded and the row left alone.
            DownloadError: If file operations or the database update fail.
        """
        download, staged_file = staged.download, staged.media_path
        seconds_taken = round(staged.seconds)
        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "staged_file": str(staged_file),
        }
        logger.debug("Download successful, processing file.", extra=log_params)

        try:
            file_stat = await aiofiles.os.stat(staged_file)
        except OSError as e:
            raise DownloadError(
                message="Failed to stat downloaded file.",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e

        duration_seconds = await self._probe_download_duration(download, staged_file)

        try:
            has_thumb = await self.file_manager.image_exists(
                download.feed_id, download.id, "jpg"
            )
            served_file = await self.file_manager.publish_download_file(
                download.feed_id, download.id, staged_file
            )
        except FileOperationError as e:
            raise DownloadError(
                message="Failed to put the downloaded file in place.",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e

        ext = served_file.suffix.lstrip(".")
        try:
            await self.download_db.mark_as_downloaded(
                download.feed_id,
                download.id,
                ext=ext,
                mime_type=mimetypes.guess_type(served_file.name)[0]
                or "application/octet-stream",
                filesize=file_stat.st_size,
                duration=duration_seconds
                if duration_seconds is not None
                else download.duration,
                download_logs=staged.logs,
                thumbnail_ext="jpg" if has_thumb else None,
                from_status=download.status,
                seconds_taken=seconds_taken,
                queue_transcription=staged.feed_config.transcribe,
                run_id=staged.run_id,
            )
        except DownloadStatusChangedError:
            logger.info(
                "Download changed status while it was fetched; discarding the file.",
                extra=log_params,
            )
            await self.delete_media_file(download.feed_id, download.id, ext)
            raise
        except (DownloadNotFoundError, DatabaseOperationError) as e:
            # A file at the recorded path stays: it is this download's own,
            # newly fetched. One at another path would be served by nothing.
            if ext != download.ext:
                await self.delete_media_file(download.feed_id, download.id, ext)
            raise DownloadError(
                message="Failed to update database record to DOWNLOADED.",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e

        # anypod's transcript of earlier media, if any, no longer fits.
        try:
            await self.file_manager.delete_raw_transcript(download.feed_id, download.id)
        except FileNotFoundError:
            pass
        except FileOperationError as e:
            logger.warning(
                "Failed to delete the raw transcript of the replaced media.",
                extra=log_params,
                exc_info=e,
            )

        superseded_ext = download.ext if download.ext != ext else None
        download.status = DownloadStatus.DOWNLOADED
        download.ext = ext
        download.thumbnail_ext = "jpg" if has_thumb else None
        logger.info(
            "Successfully downloaded media.",
            extra={
                **log_params,
                "event": MetricEvent.MEDIA_DOWNLOAD,
                "outcome": "ok",
                "seconds": seconds_taken,
                "bytes": file_stat.st_size,
                "media_seconds": duration_seconds
                if duration_seconds is not None
                else download.duration,
                "ext": ext,
                "downloaded_file_path": str(served_file),
            },
        )
        return superseded_ext

    async def delete_media_file(self, feed_id: str, download_id: str, ext: str) -> None:
        """Delete one served media file of a download, if it exists.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            ext: The file's extension.
        """
        try:
            await self.file_manager.delete_download_file(feed_id, download_id, ext)
        except FileNotFoundError:
            return
        except FileOperationError as e:
            logger.warning(
                "Failed to delete a media file of the download.",
                extra={"feed_id": feed_id, "download_id": download_id, "ext": ext},
                exc_info=e,
            )

    async def _handle_download_failure(
        self,
        download: Download,
        feed_config: FeedConfig,
        error: Exception,
        run_id: str | None,
    ) -> bool:
        """Handle failures during the download process for a single item.

        Logs the error and bumps the download's retry count. A re-download of
        a DOWNLOADED download leaves the row as it is, so the episode it
        already has stays in the feed; only its failure is recorded.

        Args:
            download: The Download object that failed, as read before it was fetched.
            feed_config: The configuration for the feed.
            error: The exception that occurred.
            run_id: The run that made the attempt, if any.

        Returns:
            False if the download changed status while it was fetched, such as
            by being removed, so the failure is not its own; True otherwise.
        """
        log_params = {"feed_id": download.feed_id, "download_id": download.id}
        logger.error(
            "Could not complete download.",
            exc_info=error,
            extra={
                **log_params,
                "event": MetricEvent.MEDIA_DOWNLOAD,
                "outcome": "failed",
                "error": error_field(error),
            },
        )
        output = _attempt_output(error)
        if download.status == DownloadStatus.DOWNLOADED:
            try:
                await self.download_db.record_failed_redownload(
                    download, str(error), output, run_id
                )
            except DatabaseOperationError as e:
                logger.error(
                    "Failed to record the failed re-download.",
                    exc_info=e,
                    extra=log_params,
                )
            return True
        try:
            await self.download_db.bump_retries(
                feed_id=download.feed_id,
                download_id=download.id,
                error_message=str(error),
                max_allowed_errors=feed_config.max_errors,
                from_status=download.status,
                output=output,
                run_id=run_id,
            )
        except DownloadStatusChangedError:
            logger.info(
                "Download changed status while it was fetched; its failure is not recorded.",
                extra=log_params,
            )
            return False
        except (DownloadNotFoundError, DatabaseOperationError) as e:
            logger.error("Failed to bump retries.", exc_info=e, extra=log_params)
        return True

    async def _persist_download_logs(self, download: Download, logs: str) -> None:
        """Persist what the source printed for a failed fetch on the download.

        A failed re-download of a DOWNLOADED download keeps the logs of the
        file it still serves.
        """
        if download.status == DownloadStatus.DOWNLOADED:
            return
        log_params = {"feed_id": download.feed_id, "download_id": download.id}
        try:
            await self.download_db.set_download_logs(
                feed_id=download.feed_id,
                download_id=download.id,
                logs=logs,
            )
        except DownloadNotFoundError as e:
            logger.warning(
                "Download disappeared before logs could be stored.",
                extra=log_params,
                exc_info=e,
            )
        except DatabaseOperationError as e:
            logger.warning(
                "Failed to store the source's logs for download.",
                extra=log_params,
                exc_info=e,
            )

    async def _download_thumbnail_artifact(
        self,
        source: FeedSource,
        feed_config: FeedConfig,
        download: Download,
        log_params: dict[str, Any],
    ) -> bool:
        """Download thumbnail and persist to database.

        Args:
            source: The feed's source.
            feed_config: The configuration for the download's feed.
            download: The Download object to fetch thumbnail for.
            log_params: Logging context dictionary.

        Returns:
            True if thumbnail was successfully downloaded and persisted.

        Raises:
            DownloadError: If database update fails.
        """
        logger.debug("Downloading thumbnail.", extra=log_params)

        try:
            await source.download_thumbnail(feed_config, download)
        except SourceFetchError as e:
            logger.warning(
                "Thumbnail download failed via the source.",
                extra=log_params,
                exc_info=e,
            )
            return False

        try:
            has_thumb = await self.file_manager.image_exists(
                download.feed_id, download.id, "jpg"
            )
        except FileOperationError as e:
            raise DownloadError(
                message="Failed to verify thumbnail file exists.",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e

        if not has_thumb:
            logger.warning(
                "Thumbnail file not found after download.",
                extra=log_params,
            )
            return False

        try:
            await self.download_db.set_thumbnail_extension(
                download.feed_id, download.id, "jpg"
            )
        except (DownloadNotFoundError, DatabaseOperationError) as e:
            raise DownloadError(
                message="Failed to update thumbnail extension in database.",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e

        logger.info("Thumbnail artifact downloaded.", extra=log_params)
        return True

    async def _embed_subtitles_if_supported(
        self,
        download: Download,
        transcript_lang: str,
        transcript_ext: str,
        log_params: dict[str, Any],
    ) -> int | None:
        """Embed subtitles into a video MP4 container when applicable.

        Best-effort: skips audio-only/non-MP4 containers and logs warnings
        without raising if the media file is missing or ffmpeg fails.

        Args:
            download: The Download whose media file may be remuxed.
            transcript_lang: Language code of the downloaded transcript.
            transcript_ext: File extension of the downloaded transcript.
            log_params: Logging context dictionary.

        Returns:
            Updated media filesize in bytes if subtitles were embedded, None otherwise.
        """
        if download.ext.lower() not in EMBEDDABLE_SUBTITLE_EXTENSIONS:
            return None

        try:
            media_path = await self.file_manager.get_download_file_path(
                download.feed_id, download.id, download.ext
            )
            subtitle_path = await self.file_manager.get_transcript_path(
                download.feed_id, download.id, transcript_lang.lower(), transcript_ext
            )
        except (FileNotFoundError, FileOperationError) as e:
            logger.warning(
                "Skipping subtitle embedding; media or transcript file unavailable.",
                extra=log_params,
                exc_info=e,
            )
            return None

        try:
            await self._ffmpeg.embed_subtitles(
                media_path=media_path,
                subtitle_path=subtitle_path,
                lang=transcript_lang,
            )
        except FFmpegError as e:
            logger.warning(
                "Failed to embed subtitles into media container; keeping original file.",
                extra=log_params,
                exc_info=e,
            )
            return None

        try:
            file_stat = await aiofiles.os.stat(media_path)
        except OSError as e:
            logger.warning(
                "Failed to stat media file after subtitle embedding.",
                extra=log_params,
                exc_info=e,
            )
            return None

        logger.debug(
            "Embedded subtitles into media container.",
            extra={**log_params, "new_filesize": file_stat.st_size},
        )
        return file_stat.st_size

    async def _download_transcript_artifact(
        self,
        source: FeedSource,
        feed_config: FeedConfig,
        download: Download,
        transcript_lang: str,
        transcript_source: TranscriptSource,
        log_params: dict[str, Any],
    ) -> bool:
        """Download transcript, embed into video MP4 if supported, and persist to database.

        Args:
            source: The feed's source.
            feed_config: The configuration for the download's feed.
            download: The Download object to fetch transcript for.
            transcript_lang: Language code for transcripts.
            transcript_source: Source type (creator or auto-generated).
            log_params: Logging context dictionary.

        Returns:
            True if transcript was successfully downloaded and persisted.

        Raises:
            DownloadError: If database update fails.
        """
        logger.debug(
            "Downloading transcript.",
            extra={**log_params, "transcript_lang": transcript_lang},
        )

        try:
            transcript_ext = await source.download_transcript(
                feed_config, download, transcript_lang, transcript_source
            )
        except SourceFetchError as e:
            logger.warning(
                "Transcript download failed via the source.",
                extra=log_params,
                exc_info=e,
            )
            return False

        if transcript_ext is None:
            logger.warning(
                "Transcript file not found after download attempt.",
                extra=log_params,
            )
            return False

        updated_filesize = await self._embed_subtitles_if_supported(
            download=download,
            transcript_lang=transcript_lang,
            transcript_ext=transcript_ext,
            log_params=log_params,
        )

        try:
            await self.download_db.set_transcript_metadata(
                feed_id=download.feed_id,
                download_id=download.id,
                transcript_ext=transcript_ext,
                transcript_lang=transcript_lang,
                transcript_source=transcript_source,
                filesize=updated_filesize,
            )
        except (DownloadNotFoundError, DatabaseOperationError) as e:
            raise DownloadError(
                message="Failed to update transcript metadata in database.",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e

        download.transcript_ext = transcript_ext
        download.transcript_lang = transcript_lang
        download.transcript_source = transcript_source
        if updated_filesize is not None:
            download.filesize = updated_filesize

        logger.info(
            "Transcript artifact downloaded.",
            extra={**log_params, "transcript_ext": transcript_ext},
        )
        return True

    async def refresh_artifacts(
        self,
        download: Download,
        feed: Feed,
        feed_config: FeedConfig,
        thumbnail_url_changed: bool,
        transcript_metadata_changed: bool,
        force_transcript: bool = False,
    ) -> tuple[bool | None, bool | None]:
        """Refresh artifacts based on metadata changes.

        Determines which artifacts need refresh based on metadata change flags
        and download state, then downloads them via download_artifacts.

        Thumbnail is refreshed if:
        - thumbnail_url_changed is True, OR
        - download.thumbnail_ext is None AND download.remote_thumbnail_url exists

        Transcript is refreshed if:
        - (force_transcript OR transcript_metadata_changed) AND
        - feed_config.transcript_lang is set AND
        - download.transcript_source is CREATOR or AUTO

        Args:
            download: The Download object to refresh artifacts for.
            feed: The download's feed.
            feed_config: The feed configuration.
            thumbnail_url_changed: Whether the thumbnail URL changed during metadata refresh.
            transcript_metadata_changed: Whether transcript metadata changed during refresh.
            force_transcript: Force transcript re-download even if metadata unchanged.

        Returns:
            Tuple of (thumbnail_result, transcript_result) where
            each result is True (success), False (failed), or None (not attempted).
        """
        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
        }

        artifacts = DownloadArtifact.NONE

        should_refresh_thumbnail = thumbnail_url_changed or (
            download.thumbnail_ext is None and download.remote_thumbnail_url is not None
        )
        if should_refresh_thumbnail:
            artifacts |= DownloadArtifact.THUMBNAIL
            logger.info(
                "Thumbnail refresh needed.",
                extra={
                    **log_params,
                    "url_changed": thumbnail_url_changed,
                    "missing_thumbnail": download.thumbnail_ext is None,
                },
            )

        should_refresh_transcript = force_transcript or transcript_metadata_changed
        can_download_transcript = (
            feed_config.transcript_lang is not None
            and download.transcript_source
            in [TranscriptSource.CREATOR, TranscriptSource.AUTO]
        )
        if should_refresh_transcript and can_download_transcript:
            artifacts |= DownloadArtifact.TRANSCRIPT
            logger.info(
                "Transcript refresh needed.",
                extra={
                    **log_params,
                    "force_refresh": force_transcript,
                    "metadata_changed": transcript_metadata_changed,
                },
            )

        if artifacts == DownloadArtifact.NONE:
            return None, None

        result = await self.download_artifacts(download, feed, feed_config, artifacts)

        return result.thumbnail_downloaded, result.transcript_downloaded

    async def download_artifacts(
        self,
        download: Download,
        feed: Feed,
        feed_config: FeedConfig,
        artifacts: DownloadArtifact,
    ) -> ArtifactDownloadResult:
        """Download a download's thumbnail or captions, without its media.

        Each is stored on the download, whose status does not change.

        Args:
            download: The Download object to process.
            feed: The download's feed, whose source the artifacts come from.
            feed_config: The configuration for the feed.
            artifacts: Which artifacts to download.

        Returns:
            ArtifactDownloadResult with success/failure for each requested artifact.
        """
        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "artifacts": str(artifacts),
        }
        logger.debug("Downloading artifacts.", extra=log_params)

        source = self._sources.for_feed(feed)
        result = ArtifactDownloadResult()

        if DownloadArtifact.THUMBNAIL in artifacts:
            try:
                result.thumbnail_downloaded = await self._download_thumbnail_artifact(
                    source, feed_config, download, log_params
                )
            except DownloadError as e:
                result.thumbnail_downloaded = False
                result.errors.append(e)

        if DownloadArtifact.TRANSCRIPT in artifacts:
            if feed_config.transcript_lang and download.transcript_source in [
                TranscriptSource.CREATOR,
                TranscriptSource.AUTO,
            ]:
                try:
                    result.transcript_downloaded = (
                        await self._download_transcript_artifact(
                            source,
                            feed_config,
                            download,
                            feed_config.transcript_lang,
                            download.transcript_source,
                            log_params,
                        )
                    )
                except DownloadError as e:
                    result.transcript_downloaded = False
                    result.errors.append(e)
            else:
                result.transcript_downloaded = None
                logger.debug(
                    "Transcript artifact skipped (not configured or no source).",
                    extra=log_params,
                )

        return result

    async def get_ready_downloads(
        self, feed_id: str, feed_config: FeedConfig
    ) -> list[Download]:
        """Return the feed's queued downloads whose download_delay has passed.

        Args:
            feed_id: The feed whose queued downloads to return.
            feed_config: The feed's configuration, for its download_delay.

        Returns:
            The queued downloads ready to download, newest first.

        Raises:
            DownloadError: If fetching queued downloads from the database fails.
        """
        log_params: dict[str, Any] = {"feed_id": feed_id, "feed_url": feed_config.url}
        try:
            queued_downloads = await self.download_db.get_downloads_by_status(
                DownloadStatus.QUEUED,
                feed_id,
            )
        except DatabaseOperationError as e:
            raise DownloadError(
                message="Failed to fetch queued downloads from database.",
                feed_id=feed_id,
            ) from e

        if feed_config.download_delay is None:
            return queued_downloads

        now = datetime.now(UTC)
        ready_downloads = [
            dl
            for dl in queued_downloads
            if dl.published + feed_config.download_delay <= now
        ]
        deferred_count = len(queued_downloads) - len(ready_downloads)
        if deferred_count > 0:
            logger.debug(
                "Deferred downloads due to download_delay.",
                extra={
                    **log_params,
                    "deferred_count": deferred_count,
                    "download_delay": str(feed_config.download_delay),
                },
            )
        return ready_downloads

    async def _fetch(
        self,
        download: Download,
        feed: Feed,
        feed_config: FeedConfig,
        directory: Path,
        run_id: str | None,
    ) -> StagedMedia:
        """Fetch a download's media into its staging directory, and its thumbnail into place.

        Raises:
            DownloadError: If the source could not deliver the media.
        """
        started = time.monotonic()
        try:
            fetched = await self._sources.for_feed(feed).download_media(
                feed_config, download, directory
            )
        except SourceFetchError as e:
            await self._persist_download_logs(download, e.logs or "")
            raise DownloadError(
                message="Failed to download media to file.",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e
        return StagedMedia(
            download=download,
            feed=feed,
            feed_config=feed_config,
            directory=directory,
            media_path=fetched.file_path,
            logs=fetched.logs,
            seconds=time.monotonic() - started,
            run_id=run_id,
        )

    async def _conversion_failed(
        self, staged: StagedMedia, error: MediaProcessingError
    ) -> DownloadError:
        """Keep what a failed conversion printed, and return the failure to raise."""
        download = staged.download
        await self._persist_download_logs(
            download, f"{staged.logs}\n\n{error.logs}" if error.logs else staged.logs
        )
        return DownloadError(
            message=str(error), feed_id=download.feed_id, download_id=download.id
        )

    async def _convert(self, staged: StagedMedia) -> StagedMedia:
        """Process staged media as its feed's conversion preset says.

        Raises:
            MediaProcessingError: If the conversion failed.
        """
        download = staged.download
        try:
            thumbnail = await self.file_manager.get_image_path(
                download.feed_id, download.id, "jpg"
            )
        except FileNotFoundError, FileOperationError:
            thumbnail = None
        started = time.monotonic()
        processed = await self._media_processor.process(
            feed_id=download.feed_id,
            download_id=download.id,
            source_url=download.source_url,
            media_path=staged.media_path,
            preset=staged.feed_config.media_conversion,
            embed_thumbnail=staged.feed_config.effective_embed_thumbnail,
            thumbnail_path=thumbnail,
            keep_delivered_audio=staged.feed.source_type == SourceType.PODCAST,
        )
        return replace(
            staged,
            media_path=processed.file_path,
            logs="\n\n".join(part for part in (staged.logs, processed.logs) if part),
            seconds=staged.seconds + time.monotonic() - started,
        )

    async def _publish(self, staged: StagedMedia) -> ArtifactDownloadResult:
        """Serve finished media, mark it DOWNLOADED, and fetch its captions.

        Raises:
            DownloadStatusChangedError: If the download changed status since it
                was read; the media is discarded.
            DownloadError: If the media could not be put in place or recorded.
        """
        superseded = await self._handle_download_success(staged)
        result = await self.download_artifacts(
            staged.download,
            staged.feed,
            staged.feed_config,
            DownloadArtifact.TRANSCRIPT,
        )
        result.media_downloaded = True
        result.thumbnail_downloaded = staged.download.thumbnail_ext is not None
        result.superseded_media_ext = superseded
        return result

    async def _recorded[T](
        self,
        download: Download,
        feed_config: FeedConfig,
        run_id: str | None,
        work: Awaitable[T],
    ) -> T | None:
        """Do part of a download's work, recording a failure on the download.

        Args:
            download: The download, as read before the work.
            feed_config: The configuration for the download's feed.
            run_id: The run that fetched the download, if any.
            work: The work.

        Returns:
            What the work returned, or None if the download changed status
            meanwhile, in which case it is left alone.

        Raises:
            DownloadError: If the work failed, once the failure is recorded.
        """
        metric = {
            "event": MetricEvent.MEDIA_DOWNLOAD,
            "feed_id": download.feed_id,
            "download_id": download.id,
        }
        try:
            return await work
        except DownloadStatusChangedError:
            logger.info(
                "Download changed status while it was fetched; it is left alone.",
                extra={**metric, "outcome": "dropped"},
            )
            return None
        except DownloadError as e:
            if not await self._handle_download_failure(
                download, feed_config, e, run_id
            ):
                return None
            raise
        except BaseException as e:
            level, ended = ended_by(e)
            logger.log(level, "Download did not finish.", extra={**metric, **ended})
            raise

    async def download_one(
        self,
        download: Download,
        feed: Feed,
        feed_config: FeedConfig,
        run: RunTracker | None,
    ) -> ArtifactDownloadResult | StagedMedia | None:
        """Download one download's media, thumbnail and transcript.

        The download is QUEUED, or DOWNLOADED to fetch it again in place. A
        failure of a queued download bumps its retry count, which moves it to
        ERROR once it reaches the feed's max_errors; a failed re-download
        leaves its row as it was. The failure is then raised.

        The media is fetched and converted in a staging directory and moved
        into place only once it is finished, so the file it replaces stays
        served throughout. Media whose conversion can take hours is returned
        unconverted, for ``convert_staged`` and ``finish_staged`` to finish.

        Args:
            download: The download, as read just before it is fetched.
            feed: The download's feed.
            feed_config: The configuration for the download's feed.
            run: The run downloading it, if any. It is in ``convert`` while
                the media converts, and stays there when the conversion fails,
                so the error it records next says so.

        Returns:
            The artifacts fetched, once it is downloaded; the staged media, whose
            directory the caller deletes, when its conversion is slow; None if
            the download changed status while it was fetched, such as by being
            removed, in which case it is left alone.

        Raises:
            DownloadError: If the media could not be downloaded.
        """
        run_id = run.run_id if run is not None else None

        async def work() -> ArtifactDownloadResult | StagedMedia:
            try:
                directory = await self.file_manager.new_staging_dir(
                    download.feed_id, download.id
                )
            except FileOperationError as e:
                raise DownloadError(
                    message="Failed to create a staging directory.",
                    feed_id=download.feed_id,
                    download_id=download.id,
                ) from e
            handed_over = False
            try:
                staged = await self._fetch(
                    download, feed, feed_config, directory, run_id
                )
                if run is not None:
                    await run.enter_phase(RunPhase.CONVERT)
                try:
                    handed_over = await self._media_processor.is_slow(
                        feed_id=download.feed_id,
                        download_id=download.id,
                        media_path=staged.media_path,
                        preset=feed_config.media_conversion,
                    )
                    if handed_over:
                        return staged
                    staged = await self._convert(staged)
                except MediaProcessingError as e:
                    raise await self._conversion_failed(staged, e) from e
                if run is not None:
                    await run.enter_phase(RunPhase.DOWNLOAD)
                return await self._publish(staged)
            finally:
                if not handed_over:
                    await self.file_manager.delete_staging_dir(directory)

        return await self._recorded(download, feed_config, run_id, work())

    async def _current(self, staged: StagedMedia) -> Download:
        """Read a staged download again, requiring the status it was fetched in.

        Raises:
            DownloadStatusChangedError: If it has another status or is gone.
        """
        download = staged.download
        try:
            current = await self.download_db.get_download_by_id(
                download.feed_id, download.id
            )
            actual = current.status.value
        except DownloadNotFoundError:
            current, actual = None, "deleted"
        if current is None or current.status != download.status:
            raise DownloadStatusChangedError(
                "Download changed status while its media waited or converted.",
                feed_id=download.feed_id,
                download_id=download.id,
                expected=download.status.value,
                actual=actual,
            )
        return current

    async def convert_staged(self, staged: StagedMedia) -> StagedMedia:
        """Convert media ``download_one`` left unconverted, recording nothing.

        Media whose download changed status since it was fetched is returned
        unconverted, since ``finish_staged`` discards it.

        Args:
            staged: The media.

        Returns:
            The converted media.

        Raises:
            MediaProcessingError: If the conversion failed.
        """
        try:
            await self._current(staged)
        except DownloadStatusChangedError:
            return staged
        return await self._convert(staged)

    async def finish_staged(
        self, staged: StagedMedia, failure: MediaProcessingError | None
    ) -> ArtifactDownloadResult | None:
        """Serve media ``convert_staged`` converted, or record that it could not.

        The caller holds the feed lock, since a run may be refreshing the
        download's row. A failure is recorded as ``download_one`` records one.

        Args:
            staged: The media, converted unless that failed.
            failure: Why it could not be converted, or None when it was.

        Returns:
            The artifacts fetched, or None if the download changed status since
            it was fetched, in which case its media and thumbnail are discarded.

        Raises:
            DownloadError: If the conversion failed, or the media could not be
                put in place or recorded.
        """

        async def work() -> ArtifactDownloadResult:
            try:
                current = replace(staged, download=await self._current(staged))
            except DownloadStatusChangedError:
                await self._delete_thumbnail(staged.download)
                raise
            if failure is not None:
                raise await self._conversion_failed(current, failure) from failure
            return await self._publish(current)

        return await self._recorded(
            staged.download, staged.feed_config, staged.run_id, work()
        )

    async def _delete_thumbnail(self, download: Download) -> None:
        """Delete the thumbnail fetched with media that is discarded, if any.

        Its row does not name it until the media is published, so whatever
        removed the download left it in place.
        """
        try:
            await self.file_manager.delete_image(download.feed_id, download.id, "jpg")
        except FileNotFoundError:
            return
        except FileOperationError as e:
            logger.warning(
                "Failed to delete the thumbnail of discarded media.",
                extra={"feed_id": download.feed_id, "download_id": download.id},
                exc_info=e,
            )

    async def discard_staged(self, staged: StagedMedia) -> None:
        """Delete staged media's directory and everything in it.

        Args:
            staged: The media, which nothing uses any more.
        """
        await self.file_manager.delete_staging_dir(staged.directory)
