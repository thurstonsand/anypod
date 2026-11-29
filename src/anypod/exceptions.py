"""Custom exceptions for the Anypod application.

This module defines all custom exception classes used throughout the
application, organized by functional area and providing structured
error information for better debugging and error handling.
"""

from typing import Any, Literal


class AnypodError(Exception):
    """Base class for application-specific errors."""


class ConfigLoadError(AnypodError):
    """Raised when a configuration file fails to load.

    Attributes:
        config_file: Path to the configuration file that failed to load.
    """

    def __init__(
        self,
        message: str,
        config_file: str | None = None,
    ):
        super().__init__(message)
        self.config_file = config_file


class DataCoordinatorError(AnypodError):
    """Base class for errors originating from the DataCoordinator."""


class DatabaseOperationError(DataCoordinatorError):
    """Raised when a database operation fails within the DataCoordinator.

    Attributes:
        feed_id: The feed identifier associated with the error.
        download_id: The download identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        download_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id


class NotFoundError(DataCoordinatorError):
    """Raised when a database record is not found.

    Generic base exception for record not found errors that can be
    caught and re-raised as more specific exceptions by database classes.
    """

    def __init__(self, message: str):
        super().__init__(message)


class DownloadNotFoundError(NotFoundError):
    """Raised when a specific download is not found when expected.

    Attributes:
        feed_id: The feed identifier associated with the error.
        download_id: The download identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        download_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id


class FeedNotFoundError(NotFoundError):
    """Raised when a specific feed is not found when expected.

    Attributes:
        feed_id: The feed identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id


class RunNotFoundError(NotFoundError):
    """Raised when a specific run is not found when expected.

    Attributes:
        run_id: The run identifier associated with the error.
    """

    def __init__(self, message: str, run_id: str):
        super().__init__(message)
        self.run_id = run_id


class FileOperationError(DataCoordinatorError):
    """Raised when a file operation fails within the DataCoordinator.

    Attributes:
        feed_id: The feed identifier associated with the error.
        download_id: The download identifier associated with the error.
        file_name: The file name associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        download_id: str | None = None,
        file_name: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id
        self.file_name = file_name


class EnqueueError(DataCoordinatorError):
    """Raised when an error occurs during the enqueue process.

    Attributes:
        feed_id: The feed identifier associated with the error.
        feed_url: The feed URL associated with the error.
        download_id: The download identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        feed_url: str | None = None,
        download_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.feed_url = feed_url
        self.download_id = download_id


class DownloadError(DataCoordinatorError):
    """Raised when an error occurs during the download process.

    Attributes:
        feed_id: The feed identifier associated with the error.
        download_id: The download identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        download_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id


class PruneError(DataCoordinatorError):
    """Raised when an error occurs during the pruning process.

    Attributes:
        feed_id: The feed identifier associated with the error.
        download_id: The download identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        download_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id


class CoordinatorExecutionError(DataCoordinatorError):
    """Raised when an error occurs during the coordinator process.

    This exception is used for errors that occur during feed processing
    setup and coordination, before or during phase execution.

    Attributes:
        feed_id: The feed identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id


class YtdlpError(AnypodError):
    """Base class for yt-dlp errors."""


class YtdlpDataError(YtdlpError):
    """Raised when yt-dlp data extraction fails."""


class YtdlpDownloadFilteredOutError(YtdlpDataError):
    """Raised when yt-dlp filters out an item during processing.

    Attributes:
        feed_id: The associated feed identifier, when available.
        download_id: The filtered download identifier, when available.
    """

    def __init__(
        self,
        message: str,
        *,
        feed_id: str | None = None,
        download_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id


class YtdlpFieldMissingError(YtdlpDataError):
    """Raised when a required field is missing from yt-dlp data.

    Attributes:
        field_name: The name of the missing field.
    """

    def __init__(
        self,
        field_name: str,
    ):
        super().__init__("Field is required")
        self.field_name = field_name


class YtdlpFieldInvalidError(YtdlpDataError):
    """Raised when a field has an invalid type.

    Attributes:
        field_name: The name of the field with invalid type.
        expected_type: The expected type(s) as a string.
        actual_type: The actual type as a string.
        actual_value: The actual value that caused the error.
    """

    def __init__(
        self,
        field_name: str,
        expected_type: type | tuple[type, ...],
        actual_value: Any,
    ):
        super().__init__("Invalid type for field.")
        self.field_name = field_name
        self.actual_value = actual_value
        self.actual_type = str(type(actual_value).__name__)

        if isinstance(expected_type, tuple):
            self.expected_type = ", ".join(t.__name__ for t in expected_type)
        else:
            self.expected_type = expected_type.__name__


class YtdlpApiError(YtdlpError):
    """Raised when yt-dlp API calls fail.

    Attributes:
        feed_id: The feed identifier associated with the error.
        download_id: The download identifier associated with the error.
        url: The URL associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        download_id: str | None = None,
        url: str | None = None,
        logs: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id
        self.url = url
        self.logs = logs


class RSSGenerationError(AnypodError):
    """Raised when an error occurs during RSS feed generation.

    Attributes:
        feed_id: The feed identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        download_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id


class StateReconciliationError(AnypodError):
    """Raised when state reconciliation fails.

    Attributes:
        feed_id: The feed identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id


class ImageDownloadError(AnypodError):
    """Raised when image download operations fail.

    Attributes:
        feed_id: The feed identifier associated with the error.
        url: The image URL associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        url: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.url = url


class SchedulerError(AnypodError):
    """Base class for scheduler-related errors.

    Attributes:
        feed_id: The feed identifier associated with the error.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id


class ManualSubmissionError(AnypodError):
    """Raised when a manual submission fails validation."""

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        url: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.url = url


class ManualSubmissionUnavailableError(ManualSubmissionError):
    """Raised when manual submission points to unavailable content."""


class ManualSubmissionUnsupportedURLError(ManualSubmissionError):
    """Raised when manual submission URL cannot be processed."""


class FFProbeError(AnypodError):
    """Raised when ffprobe execution fails.

    Attributes:
        stderr: Raw stderr output from the ffprobe subprocess.
        args: Arguments used to invoke ffprobe (excluding the executable name).
    """

    def __init__(self, message: str, stderr: str | None = None):
        super().__init__(message)
        self.stderr = stderr


class FFmpegError(AnypodError):
    """Raised when ffmpeg execution fails.

    Attributes:
        stderr: Raw stderr output from the ffmpeg subprocess.
    """

    def __init__(self, message: str, stderr: str | None = None):
        super().__init__(message)
        self.stderr = stderr


class MediaProcessingError(DataCoordinatorError):
    """Raised when post-download media conversion or custom hook execution fails.

    Attributes:
        feed_id: The feed identifier associated with the error.
        download_id: The download identifier associated with the error.
        logs: Captured stdout/stderr output from ffmpeg or the custom hook script.
    """

    def __init__(
        self,
        message: str,
        feed_id: str | None = None,
        download_id: str | None = None,
        logs: str | None = None,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id
        self.logs = logs


class YouTubeTranscriptError(AnypodError):
    """Raised when fetching a transcript from the YouTube Transcript API fails.

    Attributes:
        video_id: The YouTube video ID associated with the error.
        lang: The language code requested for the transcript.
    """

    def __init__(
        self,
        message: str,
        video_id: str | None = None,
        lang: str | None = None,
    ):
        super().__init__(message)
        self.video_id = video_id
        self.lang = lang


class YouTubeTranscriptUnavailableError(YouTubeTranscriptError):
    """Raised when transcript is unavailable for a video (disabled, age-restricted, etc.)."""

    def __init__(
        self,
        video_id: str | None = None,
        lang: str | None = None,
    ):
        super().__init__(
            message="Transcript unavailable for video.",
            video_id=video_id,
            lang=lang,
        )


class FeedNotConfiguredError(AnypodError):
    """Raised when an operation names a feed the configuration does not define.

    Attributes:
        feed_id: The feed identifier that is not configured.
    """

    def __init__(self, message: str, feed_id: str):
        super().__init__(message)
        self.feed_id = feed_id


class FeedDisabledError(AnypodError):
    """Raised when an operation needs an enabled feed and the feed is disabled.

    Attributes:
        feed_id: The disabled feed's identifier.
    """

    def __init__(self, message: str, feed_id: str):
        super().__init__(message)
        self.feed_id = feed_id


class FeedNotManualError(AnypodError):
    """Raised when an operation that only manual feeds support targets a scheduled feed.

    Attributes:
        feed_id: The scheduled feed's identifier.
    """

    def __init__(self, message: str, feed_id: str):
        super().__init__(message)
        self.feed_id = feed_id


class DownloadStatusError(AnypodError):
    """Raised when a download is not in the status an operation requires.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier.
        status: The download's current status value.
    """

    def __init__(self, message: str, feed_id: str, download_id: str, status: str):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id
        self.status = status


class UnsupportedDownloadFieldsError(AnypodError):
    """Raised when a request names download fields that do not exist.

    Attributes:
        fields: The unsupported field names, sorted.
    """

    def __init__(self, message: str, fields: list[str]):
        super().__init__(message)
        self.fields = fields


class DownloadFileDeletionError(AnypodError):
    """Raised when deleting one of a download's files fails.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier.
        artifact: Which file failed to delete.
    """

    def __init__(
        self,
        message: str,
        feed_id: str,
        download_id: str,
        artifact: Literal["media", "thumbnail", "transcript"],
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id
        self.artifact = artifact
