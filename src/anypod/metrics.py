"""The names of anypod's metric events.

A metric event is a log record that counts or times one thing an operator
watches, such as an HTTP request, a yt-dlp call or a transcription. Its
``event`` field holds one of these names, so a query selects it by name
rather than by its sentence. Every metric event goes to the normal log and,
when ``metrics_file`` is set, to that file too (see ``logging_config``).
``docs/metrics.md`` lists each one with its fields.
"""

import asyncio
from enum import StrEnum
import logging

from .exceptions import describe_error

_ERROR_CHARS = 300


class MetricEvent(StrEnum):
    """The name in a metric event's ``event`` field."""

    HTTP_REQUEST = "http_request"
    TOOL_CALL = "tool_call"
    YTDLP_CALL = "ytdlp_call"
    RUN_QUEUED = "run_queued"
    RUN_STARTED = "run_started"
    RUN_FINISHED = "run_finished"
    MEDIA_DOWNLOAD = "media_download"
    MEDIA_CONVERSION = "media_conversion"
    RSS_GENERATION = "rss_generation"
    EPISODE_RELEASE = "episode_release"
    TRANSCRIPTION = "transcription"
    SPEECH_MODELS_DOWNLOAD = "speech_models_download"
    TRANSCRIPT_EDIT = "transcript_edit"
    EDITOR_PART = "editor_part"
    SPELLING_REVIEW = "spelling_review"
    WEB_SEARCH = "web_search"
    CHAPTERS_WRITE = "chapters_write"
    CLIP_RENDER = "clip_render"
    SEARCH_INDEX_SYNC = "search_index_sync"
    CONFIG_CHANGE = "config_change"
    SCHEDULED_JOB = "scheduled_job"
    RETENTION_SWEEP = "retention_sweep"
    BOOT_APPLY = "boot_apply"
    STARTUP = "startup"
    SHUTDOWN = "shutdown"


def error_field(error: BaseException | str) -> str:
    """Return what failed as a metric event's ``error`` field.

    Args:
        error: The error, or a sentence saying what failed.

    Returns:
        The error and its causes on one line, cut at 300 characters, since
        an error can carry a whole yt-dlp or ffmpeg output.
    """
    text = error if isinstance(error, str) else describe_error(error)
    return " ".join(text.split())[:_ERROR_CHARS]


def ended_by(error: BaseException) -> tuple[int, dict[str, object]]:
    """Return the level and fields of a metric event whose operation raised.

    Every operation with a metric event logs it on every exit: one the
    shutdown cancelled is ``interrupted``, at INFO; one that failed is
    ``failed``, at WARNING, with its ``error``.

    Args:
        error: What ended the operation.

    Returns:
        The level to log at, and the event's ``outcome`` and ``error``.
    """
    if isinstance(error, asyncio.CancelledError):
        return logging.INFO, {"outcome": "interrupted"}
    return logging.WARNING, {"outcome": "failed", "error": error_field(error)}
