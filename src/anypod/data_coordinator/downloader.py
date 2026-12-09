"""Handles the downloading of media files for queued items.

This module defines the Downloader class, which is responsible for processing
downloads marked as 'queued' in the database. It interacts with the YtdlpWrapper
to fetch media, the FileManager to handle file storage, and the DownloadDatabase
to update download statuses and metadata.
"""

from datetime import UTC, datetime
import logging
import mimetypes
from pathlib import Path
import time
from typing import Any

import aiofiles.os

from ..config import FeedConfig
from ..db.download_db import DownloadDatabase
from ..db.types import Download, DownloadStatus, RunPhase, TranscriptSource
from ..exceptions import (
    DatabaseOperationError,
    DownloadError,
    DownloadNotFoundError,
    DownloadStatusChangedError,
    FFmpegError,
    FFProbeError,
    FileOperationError,
    MediaProcessingError,
    YtdlpApiError,
)
from ..ffmpeg import FFmpeg
from ..ffprobe import FFProbe
from ..file_manager import FileManager
from ..media_processor import MediaProcessor
from ..metrics import MetricEvent, ended_by, error_field
from ..ytdlp_wrapper import YtdlpWrapper
from .run_tracker import RunTracker
from .types import ArtifactDownloadResult, DownloadArtifact

logger = logging.getLogger(__name__)

# Video MP4-family containers that support soft mov_text subtitle streams.
# Audio-only containers (e.g., m4a, mp3, opus) are intentionally excluded.
EMBEDDABLE_SUBTITLE_EXTENSIONS = frozenset({"mp4", "m4v", "mov"})


def _attempt_output(error: BaseException) -> str | None:
    """Return what yt-dlp, ffmpeg or the hook printed for a failed attempt.

    Args:
        error: The attempt's failure, whose cause chain carries the output.

    Returns:
        The output of the first failure in the chain that has some, or None.
    """
    current: BaseException | None = error
    while current is not None:
        if isinstance(current, YtdlpApiError | MediaProcessingError) and current.logs:
            return current.logs
        current = current.__cause__
    return None


class Downloader:
    """Orchestrate the download process for media items.

    The Downloader retrieves queued download items, manages the download process
    using YtdlpWrapper, handles file system operations via FileManager (including
    temporary file management and moving to final storage), and updates the
    database via DownloadDatabase upon success or failure.

    Attributes:
        download_db: Database manager for download record operations.
        file_manager: File manager for file system operations.
        ytdlp_wrapper: Wrapper for yt-dlp media download operations.
        _ffprobe: FFProbe helper for inspecting media duration.
        _ffmpeg: FFmpeg helper for embedding subtitles into video containers.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        file_manager: FileManager,
        ytdlp_wrapper: YtdlpWrapper,
        ffprobe: FFProbe,
        ffmpeg: FFmpeg,
        media_processor: MediaProcessor,
    ):
        self.download_db = download_db
        self.file_manager = file_manager
        self.ytdlp_wrapper = ytdlp_wrapper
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

    async def _handle_download_success(
        self,
        download: Download,
        staged_file: Path,
        logs: str,
        seconds_taken: int,
        transcribe: bool,
        run_id: str | None,
    ) -> str | None:
        """Serve a finished media file and mark the download DOWNLOADED.

        The file is moved into the served directory, replacing a served file of
        the same name, and the download is then marked DOWNLOADED from the
        status it was read in: QUEUED, or DOWNLOADED for a re-download.

        Args:
            download: The download, as read just before it was fetched.
            staged_file: The finished media file in the download's staging directory.
            logs: yt-dlp execution logs.
            seconds_taken: How long the attempt took, conversion included.
            transcribe: Whether its feed transcribes, so the new media joins
                the transcription queue.
            run_id: The run downloading it, if any.

        Returns:
            The extension of the file the download served before, when the new
            file is at another path; it stays on disk until the caller deletes it.

        Raises:
            DownloadStatusChangedError: If the download changed status while it
                was fetched; the fetched file is discarded and the row left alone.
            DownloadError: If file operations or the database update fail.
        """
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
                download_logs=logs,
                thumbnail_ext="jpg" if has_thumb else None,
                from_status=download.status,
                seconds_taken=seconds_taken,
                queue_transcription=transcribe,
                run_id=run_id,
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
        """Persist a failed fetch's yt-dlp logs on the download.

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
                "Failed to store yt-dlp logs for download.",
                extra=log_params,
                exc_info=e,
            )

    async def _download_thumbnail_artifact(
        self,
        download: Download,
        yt_args: list[str],
        cookies_path: Path | None,
        log_params: dict[str, Any],
    ) -> bool:
        """Download thumbnail and persist to database.

        Args:
            download: The Download object to fetch thumbnail for.
            yt_args: User-configured yt-dlp command-line arguments.
            cookies_path: Path to cookies.txt file for authentication.
            log_params: Logging context dictionary.

        Returns:
            True if thumbnail was successfully downloaded and persisted.

        Raises:
            DownloadError: If database update fails.
        """
        logger.debug("Downloading thumbnail.", extra=log_params)

        try:
            await self.ytdlp_wrapper.download_media_thumbnail(
                download, yt_args, cookies_path
            )
        except YtdlpApiError as e:
            logger.warning(
                "Thumbnail download failed via yt-dlp.",
                extra=log_params,
                exc_info=e,
            )
            return False

        # Verify thumbnail file was created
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
        download: Download,
        transcript_lang: str,
        transcript_source: TranscriptSource,
        cookies_path: Path | None,
        log_params: dict[str, Any],
    ) -> bool:
        """Download transcript, embed into video MP4 if supported, and persist to database.

        Args:
            download: The Download object to fetch transcript for.
            transcript_lang: Language code for transcripts.
            transcript_source: Source type (creator or auto-generated).
            cookies_path: Path to cookies.txt file for authentication.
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
            transcript_ext = await self.ytdlp_wrapper.download_transcript_only(
                download=download,
                transcript_lang=transcript_lang,
                transcript_source=transcript_source,
                cookies_path=cookies_path,
            )
        except YtdlpApiError as e:
            logger.warning(
                "Transcript download failed via yt-dlp.",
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
        feed_config: FeedConfig,
        thumbnail_url_changed: bool,
        transcript_metadata_changed: bool,
        force_transcript: bool = False,
        cookies_path: Path | None = None,
    ) -> tuple[Download, bool | None, bool | None]:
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
            feed_config: The feed configuration.
            thumbnail_url_changed: Whether the thumbnail URL changed during metadata refresh.
            transcript_metadata_changed: Whether transcript metadata changed during refresh.
            force_transcript: Force transcript re-download even if metadata unchanged.
            cookies_path: Path to cookies.txt file for yt-dlp authentication.

        Returns:
            Tuple of (updated_download, thumbnail_result, transcript_result) where
            each result is True (success), False (failed), or None (not attempted).

        Raises:
            DownloadError: If database re-fetch fails after artifact download.
        """
        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
        }

        # Determine which artifacts to refresh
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

        # Nothing to refresh
        if artifacts == DownloadArtifact.NONE:
            return download, None, None

        # Download the artifacts
        result = await self.download_artifacts(
            download, feed_config, artifacts, cookies_path, None
        )

        # Re-fetch download from DB if any artifact was downloaded
        updated_download = download
        if result.thumbnail_downloaded or result.transcript_downloaded:
            try:
                updated_download = await self.download_db.get_download_by_id(
                    download.feed_id, download.id
                )
            except (DownloadNotFoundError, DatabaseOperationError) as e:
                raise DownloadError(
                    message="Failed to re-fetch download after artifact refresh.",
                    feed_id=download.feed_id,
                    download_id=download.id,
                ) from e

        return (
            updated_download,
            result.thumbnail_downloaded,
            result.transcript_downloaded,
        )

    async def download_artifacts(
        self,
        download: Download,
        feed_config: FeedConfig,
        artifacts: DownloadArtifact,
        cookies_path: Path | None,
        run: RunTracker | None,
    ) -> ArtifactDownloadResult:
        """Download selected artifacts for a download.

        When downloading MEDIA (with ALL or MEDIA flag), this method handles
        the complete download lifecycle including status transitions. For
        THUMBNAIL or TRANSCRIPT only downloads, only the specific artifact
        is downloaded and persisted without changing download status.

        Args:
            download: The Download object to process.
            feed_config: The configuration for the feed.
            artifacts: Which artifacts to download.
            cookies_path: Path to cookies.txt file for yt-dlp authentication.
            run: The run downloading them, if any. It is in ``convert`` while
                the media converts, and stays there when the conversion fails,
                so the error it records next says so.

        Returns:
            ArtifactDownloadResult with success/failure for each requested artifact.

        Raises:
            DownloadStatusChangedError: If the download left QUEUED while its
                media was fetched; the fetched file is discarded.
            DownloadError: If a critical error occurs (e.g., database failure).
        """
        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "artifacts": str(artifacts),
        }
        logger.debug("Downloading artifacts.", extra=log_params)

        result = ArtifactDownloadResult()

        # Handle MEDIA download (yt-dlp bundles thumbnail download with media)
        if DownloadArtifact.MEDIA in artifacts:
            try:
                staging_dir = await self.file_manager.new_staging_dir(
                    download.feed_id, download.id
                )
            except FileOperationError as e:
                raise DownloadError(
                    message="Failed to create a staging directory.",
                    feed_id=download.feed_id,
                    download_id=download.id,
                ) from e
            # The media is downloaded and converted in the staging directory
            # and moved into place only once it is finished, so the file it
            # replaces stays served throughout.
            started = time.monotonic()
            try:
                try:
                    downloaded_media = await self.ytdlp_wrapper.download_media_to_file(
                        download,
                        feed_config.yt_args,
                        staging_dir,
                        cookies_path=cookies_path,
                        media_conversion=feed_config.media_conversion,
                        prefer_audio=feed_config.prefer_audio,
                    )
                except YtdlpApiError as e:
                    await self._persist_download_logs(download, e.logs or "")
                    logger.warning(
                        "Media artifact download failed.",
                        extra=log_params,
                        exc_info=e,
                    )
                    media_error = DownloadError(
                        message="Failed to download media to file.",
                        feed_id=download.feed_id,
                        download_id=download.id,
                    )
                    media_error.__cause__ = e
                    return ArtifactDownloadResult(
                        media_downloaded=False,
                        thumbnail_downloaded=False
                        if DownloadArtifact.THUMBNAIL in artifacts
                        else None,
                        transcript_downloaded=False
                        if DownloadArtifact.TRANSCRIPT in artifacts
                        else None,
                        errors=[media_error],
                    )

                final_media_path = downloaded_media.file_path
                combined_logs = downloaded_media.logs

                thumb_path: Path | None = None
                try:
                    thumb_path = await self.file_manager.get_image_path(
                        download.feed_id, download.id, "jpg"
                    )
                except FileNotFoundError, FileOperationError:
                    thumb_path = None

                if run is not None:
                    await run.enter_phase(RunPhase.CONVERT)
                try:
                    processed = await self._media_processor.process(
                        feed_id=download.feed_id,
                        download_id=download.id,
                        source_url=download.source_url,
                        media_path=downloaded_media.file_path,
                        preset=feed_config.media_conversion,
                        embed_thumbnail=feed_config.effective_embed_thumbnail,
                        thumbnail_path=thumb_path,
                    )
                except MediaProcessingError as e:
                    failure_logs = (
                        f"{combined_logs}\n\n{e.logs}" if e.logs else combined_logs
                    )
                    await self._persist_download_logs(download, failure_logs)
                    logger.warning(
                        "Post-download media processing failed.",
                        extra={
                            **log_params,
                            "preset": feed_config.media_conversion.value,
                        },
                        exc_info=e,
                    )
                    processing_error = DownloadError(
                        message=str(e),
                        feed_id=download.feed_id,
                        download_id=download.id,
                    )
                    processing_error.__cause__ = e
                    return ArtifactDownloadResult(
                        media_downloaded=False,
                        thumbnail_downloaded=False,
                        transcript_downloaded=False,
                        errors=[processing_error],
                    )

                if run is not None:
                    await run.enter_phase(RunPhase.DOWNLOAD)
                final_media_path = processed.file_path
                if processed.logs:
                    combined_logs = (
                        f"{combined_logs}\n\n{processed.logs}"
                        if combined_logs
                        else processed.logs
                    )

                result.superseded_media_ext = await self._handle_download_success(
                    download,
                    final_media_path,
                    combined_logs,
                    round(time.monotonic() - started),
                    feed_config.transcribe,
                    run.run_id if run is not None else None,
                )
                logger.debug(
                    "Media artifact downloaded successfully.", extra=log_params
                )

                result.media_downloaded = True
                if DownloadArtifact.THUMBNAIL in artifacts:
                    result.thumbnail_downloaded = download.thumbnail_ext is not None
            finally:
                await self.file_manager.delete_staging_dir(staging_dir)

        # Handle standalone THUMBNAIL download (MEDIA already fetches the thumbnail)
        if (
            DownloadArtifact.THUMBNAIL in artifacts
            and DownloadArtifact.MEDIA not in artifacts
        ):
            try:
                result.thumbnail_downloaded = await self._download_thumbnail_artifact(
                    download, feed_config.yt_args, cookies_path, log_params
                )
            except DownloadError as e:
                result.thumbnail_downloaded = False
                result.errors.append(e)

        # Handle TRANSCRIPT download (runs for both ALL and standalone TRANSCRIPT)
        if DownloadArtifact.TRANSCRIPT in artifacts:
            # Transcript download requires transcript_lang and transcript_source
            if feed_config.transcript_lang and download.transcript_source in [
                TranscriptSource.CREATOR,
                TranscriptSource.AUTO,
            ]:
                try:
                    result.transcript_downloaded = (
                        await self._download_transcript_artifact(
                            download,
                            feed_config.transcript_lang,
                            download.transcript_source,
                            cookies_path,
                            log_params,
                        )
                    )
                except DownloadError as e:
                    result.transcript_downloaded = False
                    result.errors.append(e)
            else:
                # Transcript download not applicable (no lang configured or no source)
                result.transcript_downloaded = None
                logger.debug(
                    "Transcript artifact skipped (not configured or no source).",
                    extra=log_params,
                )

        return result

    async def get_ready_downloads(
        self, feed_id: str, feed_config: FeedConfig, limit: int = -1
    ) -> list[Download]:
        """Return the feed's queued downloads whose download_delay has passed.

        Args:
            feed_id: The feed whose queued downloads to return.
            feed_config: The feed's configuration, for its download_delay.
            limit: The maximum number of queued downloads to consider; -1 for all.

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
                limit,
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

    async def download_one(
        self,
        download: Download,
        feed_config: FeedConfig,
        cookies_path: Path | None,
        run: RunTracker | None,
    ) -> ArtifactDownloadResult | None:
        """Download one download's media, thumbnail and transcript.

        The download is QUEUED, or DOWNLOADED to fetch it again in place. A
        failure of a queued download bumps its retry count, which moves it to
        ERROR once it reaches the feed's max_errors; a failed re-download
        leaves its row as it was. The failure is then raised.

        Args:
            download: The download, as read just before it is fetched.
            feed_config: The configuration for the download's feed.
            cookies_path: Path to cookies.txt file for yt-dlp authentication.
            run: The run downloading it, if any; see ``download_artifacts``.

        Returns:
            The artifacts fetched, once it is downloaded; None if it changed
            status while it was fetched, such as by being removed, in which
            case it is left alone.

        Raises:
            DownloadError: If the media could not be downloaded.
        """
        metric = {
            "event": MetricEvent.MEDIA_DOWNLOAD,
            "feed_id": download.feed_id,
            "download_id": download.id,
        }
        run_id = run.run_id if run is not None else None
        try:
            result = await self.download_artifacts(
                download, feed_config, DownloadArtifact.ALL, cookies_path, run
            )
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

        if result.media_downloaded:
            return result

        error = (
            result.errors[0]
            if result.errors
            else DownloadError(
                "Unknown error",
                feed_id=download.feed_id,
                download_id=download.id,
            )
        )
        if not await self._handle_download_failure(
            download, feed_config, error, run_id
        ):
            return None
        if isinstance(error, DownloadError):
            raise error
        raise DownloadError(
            message="Failed to download media.",
            feed_id=download.feed_id,
            download_id=download.id,
        ) from error

    async def download_queued(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        cookies_path: Path | None = None,
        limit: int = -1,
    ) -> tuple[int, int]:
        """Download every ready queued download of a feed.

        This writes no RSS, so a media file a download superseded is deleted
        at once.

        Args:
            feed_id: The unique identifier for the feed whose queued items are to be processed.
            feed_config: The configuration object for the feed, containing yt-dlp arguments
                         and max error count.
            cookies_path: Path to cookies.txt file for yt-dlp authentication.
            limit: The maximum number of queued items to process. If -1 (default),
                   processes all queued items for the feed.

        Returns:
            A tuple (success_count, failure_count).

        Raises:
            DownloadError: If fetching queued items from the database fails.
        """
        log_params: dict[str, Any] = {"feed_id": feed_id, "feed_url": feed_config.url}
        ready_downloads = await self.get_ready_downloads(feed_id, feed_config, limit)
        if not ready_downloads:
            logger.debug("No downloads ready for processing.", extra=log_params)
            return 0, 0

        success_count = 0
        failure_count = 0
        for download in ready_downloads:
            try:
                downloaded = await self.download_one(
                    download, feed_config, cookies_path, None
                )
            except DownloadError:
                failure_count += 1
                continue
            if downloaded is None:
                continue
            success_count += 1
            if downloaded.superseded_media_ext is not None:
                await self.delete_media_file(
                    feed_id, download.id, downloaded.superseded_media_ext
                )

        logger.debug(
            "Finished processing queued downloads.",
            extra={
                **log_params,
                "success_count": success_count,
                "failure_count": failure_count,
            },
        )
        return success_count, failure_count
