"""Custom exceptions for the Anypod application.

This module defines all custom exception classes used throughout the
application, organized by functional area and providing structured
error information for better debugging and error handling.
"""

from typing import Any


class AnypodError(Exception):
    """Base class for application-specific errors."""


def describe_error(error: BaseException) -> str:
    """Describe an error and the errors that caused it in one line.

    Args:
        error: The error to describe.

    Returns:
        Each message in the cause chain, outermost first, joined by ": ",
        as one sentence.
    """
    messages: list[str] = []
    current: BaseException | None = error
    while current is not None:
        message = (str(current).strip() or type(current).__name__).rstrip(".")
        if message not in messages:
            messages.append(message)
        current = current.__cause__
    return ": ".join(messages) + "."


class TranscriptReadError(AnypodError):
    """Raised when a download's transcript file exists but cannot be read.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier.
    """

    def __init__(self, message: str, feed_id: str, download_id: str):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id


class TranscriptChangedError(AnypodError):
    """Raised when an edit of a transcript is committed after the transcript changed under it.

    The episode was transcribed again, or removed, while the edit was open,
    so its fixes and names belong to words and labels that are gone; or a
    speaker the edit joins a label to was deleted meanwhile, by another
    episode's redo. Nothing of the edit is written.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier.
    """

    def __init__(self, message: str, feed_id: str, download_id: str):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id


class EditorReplyIncompleteError(AnypodError):
    """Raised when the editor's closing reply did not finish.

    The provider cut it off at its length limit or held it back with its
    content filter, so the run did not end of the model's own accord.
    """


class EditorRefusedError(AnypodError):
    """Raised when the provider's content filter ended the model's response with nothing to use.

    Its message is the provider's reason, on one line.
    """

    def __init__(self, message: str, response: list[Any]):
        super().__init__(message)
        # Private, so the log, which shows an exception's public attributes,
        # does not repeat what the event's detail holds.
        self._response = response

    @property
    def response(self) -> list[Any]:
        """The response the filter ended, as Pydantic AI serialises it, without the model's encrypted reasoning."""
        return self._response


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


class DownloadStatusChangedError(DataCoordinatorError):
    """Raised when a download is not in the status a transition expects.

    Another operation changed the download in the meantime, such as a
    removal while it was being downloaded; the transition is not applied.

    Attributes:
        feed_id: The feed identifier.
        download_id: The download identifier.
        expected: The status the transition expected.
        actual: The status the download is in.
    """

    def __init__(
        self,
        message: str,
        feed_id: str,
        download_id: str,
        expected: str,
        actual: str,
    ):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_id = download_id
        self.expected = expected
        self.actual = actual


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


class ConfigRevisionNotFoundError(NotFoundError):
    """Raised when a config revision was never recorded.

    Attributes:
        revision: The revision that was not found.
    """

    def __init__(self, message: str, revision: str):
        super().__init__(message)
        self.revision = revision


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


class SourceError(AnypodError):
    """Base class for failures of a feed's source."""


class SourceFetchError(SourceError):
    """Raised when a source fails to fetch what it was asked for.

    Attributes:
        feed_id: The feed identifier associated with the error.
        download_id: The download identifier associated with the error.
        url: The URL associated with the error.
        logs: What the source printed while it tried, if anything.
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


class YtdlpError(SourceError):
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


class YtdlpApiError(YtdlpError, SourceFetchError):
    """Raised when yt-dlp API calls fail."""


class YtdlpProcessError(YtdlpApiError):
    """Raised when a yt-dlp process fails as a whole, rather than on some entries.

    Attributes:
        exit_status: The status yt-dlp exited with, or None when a signal
            killed it.
    """

    def __init__(
        self,
        message: str,
        exit_status: int | None,
        url: str | None,
        logs: str,
    ):
        super().__init__(message, url=url, logs=logs)
        self.exit_status = exit_status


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


class OperationRefusedError(AnypodError):
    """Raised when a valid request asks for something Anypod will not do.

    The message is written for the caller: it says what failed and, where
    there is one, the request that would succeed.
    """


class UnknownFeedError(OperationRefusedError):
    """Raised when a request names a feed that does not exist.

    Attributes:
        feed_id: The feed identifier that was not found.
    """

    def __init__(self, message: str, feed_id: str):
        super().__init__(message)
        self.feed_id = feed_id


class UnknownDownloadError(OperationRefusedError):
    """Raised when a request names downloads a feed does not have.

    Attributes:
        feed_id: The feed identifier.
        download_ids: The download identifiers that were not found.
    """

    def __init__(self, message: str, feed_id: str, download_ids: list[str]):
        super().__init__(message)
        self.feed_id = feed_id
        self.download_ids = download_ids


class UnknownRunError(OperationRefusedError):
    """Raised when a request names a run that does not exist.

    Attributes:
        run_id: The run identifier that was not found.
    """

    def __init__(self, message: str, run_id: str):
        super().__init__(message)
        self.run_id = run_id


class UnknownClipError(OperationRefusedError):
    """Raised when a request names a clip that does not exist.

    Attributes:
        clip_id: The clip identifier that was not found.
    """

    def __init__(self, message: str, clip_id: str):
        super().__init__(message)
        self.clip_id = clip_id


class UnknownRevisionError(OperationRefusedError):
    """Raised when a request names a config revision that was never recorded.

    Attributes:
        revision: The revision that was not found.
    """

    def __init__(self, message: str, revision: str):
        super().__init__(message)
        self.revision = revision


class InvalidArgumentsError(AnypodError):
    """Raised when a request's arguments are malformed or out of range.

    The message is written for the caller: it names the argument, the value
    sent, and the form or range expected.
    """
