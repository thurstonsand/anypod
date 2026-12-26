"""Logging configuration and custom formatters for Anypod.

This module provides custom logging formatters, filters, and configuration
setup for the Anypod application, supporting both human-readable and JSON
output formats with enhanced error information and context tracking.
"""

from collections.abc import Mapping
from contextvars import ContextVar
import json
import logging
from logging.config import dictConfig
from pathlib import Path
import sys
from typing import Any, Literal

from pythonjsonlogger.core import LogData
from pythonjsonlogger.json import JsonFormatter

from .metrics import MetricEvent

_original_log_record_factory = logging.getLogRecordFactory()


def custom_record_factory(*args: Any, **kwargs: Any) -> logging.LogRecord:
    """Create a custom log record with enhanced exception information.

    Extends the default log record with custom exception attributes and
    semantic trace information for better error reporting.

    Args:
        *args: Arguments passed to the original log record factory.
        **kwargs: Keyword arguments passed to the original log record factory.

    Returns:
        Enhanced LogRecord with additional exception information.
    """
    record = _original_log_record_factory(*args, **kwargs)

    if record.exc_info and record.exc_info[1]:
        exception_instance = record.exc_info[1]

        collected_attrs: dict[str, Any] = {}
        semantic_chain_messages: list[str] = []

        current_exc: BaseException | None = exception_instance
        while current_exc:
            for name, val in vars(current_exc).items():
                if not name.startswith("_") and name not in collected_attrs:
                    collected_attrs[name] = val

            semantic_chain_messages.append(str(current_exc))

            current_exc = current_exc.__cause__ or (
                None if current_exc.__suppress_context__ else current_exc.__context__
            )

        # Only set if there are actual values
        if collected_attrs:
            record.exc_custom_attrs = collected_attrs
        if semantic_chain_messages:
            record.semantic_trace = semantic_chain_messages

    return record


_run_context: ContextVar[dict[str, str] | None] = ContextVar(
    "run_context", default=None
)


def set_run_context(run_id: str, feed_id: str) -> None:
    """Name the run the current async context works for.

    Every log record made in this context afterwards carries the run's
    ``run_id`` and ``feed_id``, unless it names its own (see RunContextFilter).

    Args:
        run_id: The run's identifier.
        feed_id: The feed the run operates on.
    """
    _run_context.set({"run_id": run_id, "feed_id": feed_id})


class ColorMessageFilter(logging.Filter):
    """A logging filter that removes uvicorn's color_message field."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Remove color_message field from the log record.

        Args:
            record: The log record to modify.

        Returns:
            Always True to allow the record to be processed.
        """
        if hasattr(record, "color_message"):
            delattr(record, "color_message")
        return True


class RunContextFilter(logging.Filter):
    """A logging filter that gives each record the run its context works for.

    A record that names its own ``run_id`` or ``feed_id`` keeps it.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        """Add the context's ``run_id`` and ``feed_id`` to the record.

        Args:
            record: The log record to modify.

        Returns:
            Always True to allow the record to be processed.
        """
        for key, value in (_run_context.get() or {}).items():
            if not hasattr(record, key):
                setattr(record, key, value)
        return True


class MetricEventFilter(logging.Filter):
    """A logging filter that passes only metric events.

    ``MetricEvent`` is the allowlist: a record passes when its ``event``
    field is one of its names, and nothing else reaches the metrics file.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        """Return whether the record is a metric event.

        Args:
            record: The log record.

        Returns:
            True when the record's ``event`` is a ``MetricEvent``.
        """
        return isinstance(getattr(record, "event", None), MetricEvent)


_should_include_stacktrace: bool = False


class HumanReadableExtrasFormatter(logging.Formatter):
    """A custom formatter for human-readable logs with extra fields.

    Includes a base human-readable format and dynamically appends any 'extra'
    fields passed to the logger. Also includes the context_id if set and
    provides enhanced exception formatting with semantic trace information.

    Attributes:
        Standard logging.Formatter attributes plus custom formatting logic.
    """

    def __init__(
        self,
        fmt: str | None = None,
        datefmt: str | None = None,
        style: Literal["%", "{", "$"] = "%",
        validate: bool = True,
        *,
        defaults: Mapping[str, Any] | None = None,
    ):
        super().__init__(fmt, datefmt, style, validate, defaults=defaults)

    def format(self, record: logging.LogRecord) -> str:
        """Format a log record with human-readable output and extra fields.

        Creates a formatted log message that includes timestamp, level, logger name,
        context ID, extra fields, and the main message, with enhanced exception
        formatting when available.

        Args:
            record: The log record to format.

        Returns:
            Formatted log message string.
        """
        prefix_parts: list[str] = []
        prefix_parts.append(self.formatTime(record, self.datefmt))
        prefix_parts.append(record.levelname)
        prefix_parts.append(f"[{record.name}]")

        log_string_parts: list[str] = [" ".join(prefix_parts)]

        standard_attrs = {
            "args",
            "asctime",
            "created",
            "exc_info",
            "exc_text",
            "filename",
            "funcName",
            "levelname",
            "levelno",
            "lineno",
            "module",
            "msecs",
            "message",
            "msg",
            "name",
            "pathname",
            "process",
            "processName",
            "relativeCreated",
            "stack_info",
            "thread",
            "threadName",
            "taskName",
            "exc_custom_attrs",
            "semantic_trace",
        }

        # Combine exc_custom_attrs and other extras from record.__dict__
        combined_extras: dict[str, Any] = {}
        exc_custom_attributes = getattr(record, "exc_custom_attrs", None)
        if isinstance(exc_custom_attributes, dict):
            combined_extras.update(exc_custom_attributes)  # type: ignore

        for key, value in record.__dict__.items():
            if key not in standard_attrs and not key.startswith("_"):
                # Overwrites if key was in exc_custom_attrs
                combined_extras[key] = value

        extra_kv_pairs: list[str] = []
        if combined_extras:
            for key, value in combined_extras.items():
                try:
                    if isinstance(value, dict | list | tuple):
                        formatted_value = json.dumps(
                            value, sort_keys=True, separators=(", ", ":")
                        )
                    else:
                        formatted_value = str(value)  # type: ignore
                    extra_kv_pairs.append(f"{key}:{formatted_value}")
                except TypeError:
                    extra_kv_pairs.append(
                        f"{key}=[Unserializable Value: {type(value)}]"  # type: ignore
                    )

        if extra_kv_pairs:
            log_string_parts.append(" ".join(extra_kv_pairs))

        main_message = record.getMessage()
        if main_message:
            log_string_parts.append(f"- {main_message}")
        else:
            log_string_parts.append("-")

        final_log_string = " ".join(filter(None, log_string_parts))

        if record.exc_info:
            if _should_include_stacktrace:
                if not record.exc_text:
                    record.exc_text = self.formatException(record.exc_info)
                if record.exc_text:
                    final_log_string += "\n" + record.exc_text
            else:  # Stack trace suppressed, print semantic_trace if available
                semantic_trace_list: list[str] | None = getattr(
                    record, "semantic_trace", None
                )
                if semantic_trace_list:
                    final_log_string += "\n"
                    for i, msg in enumerate(semantic_trace_list):
                        if i == 0:
                            final_log_string += f"Error: {msg}"
                        else:
                            final_log_string += f"\n  Caused by: {msg}"

        if record.stack_info:
            final_log_string += "\n" + self.formatStack(record.stack_info)

        return final_log_string


class CustomJsonFormatter(JsonFormatter):
    """A custom JSON formatter that respects stacktrace settings and includes semantic trace.

    Extends the default JsonFormatter to conditionally include exception information
    based on the global _should_include_stacktrace setting and properly handle
    semantic_trace and exc_custom_attrs fields. Each line carries its time as
    ``timestamp``, in RFC 3339 and UTC, and its ``level`` and ``logger``.
    """

    def add_fields(
        self,
        log_data: LogData,
        record: logging.LogRecord,
        message_dict: dict[str, Any],
    ) -> None:
        """Add fields to the log record, respecting stacktrace settings.

        Args:
            log_data: The dictionary that will be logged as JSON.
            record: The original LogRecord.
            message_dict: Additional message fields.
        """
        super().add_fields(log_data, record, message_dict)

        # Always include semantic_trace if available
        semantic_trace = getattr(record, "semantic_trace", None)
        if semantic_trace:
            log_data["semantic_trace"] = semantic_trace

        # Always include exc_custom_attrs if available
        exc_custom_attrs = getattr(record, "exc_custom_attrs", None)
        if exc_custom_attrs:
            log_data["exc_custom_attrs"] = exc_custom_attrs

        # Only include exc_info if stacktrace should be included
        if record.exc_info and not _should_include_stacktrace:
            # Remove exc_info from the log record to suppress the stacktrace
            log_data.pop("exc_info", None)
            log_data.pop("exc_text", None)


class MetricsFileFormatter(CustomJsonFormatter):
    """The JSON formatter of the metrics file, which leaves out exceptions.

    A metric event that reports a failure names it in its own ``error``
    field. The exception behind it can carry a whole yt-dlp or ffmpeg output
    in its attributes, which stays in the normal log.
    """

    def add_fields(
        self,
        log_data: LogData,
        record: logging.LogRecord,
        message_dict: dict[str, Any],
    ) -> None:
        """Add the record's fields, without its exception or stack.

        Args:
            log_data: The dictionary that will be logged as JSON.
            record: The original LogRecord.
            message_dict: Additional message fields.
        """
        super().add_fields(log_data, record, message_dict)
        for key in (
            "exc_info",
            "exc_text",
            "stack_info",
            "semantic_trace",
            "exc_custom_attrs",
        ):
            log_data.pop(key, None)


METRICS_FILE_MAX_BYTES = 64 * 1024 * 1024
METRICS_FILE_BACKUPS = 8

_JSON_FORMAT = {
    "format": "%(levelname)s %(name)s %(message)s",
    "rename_fields": {"levelname": "level", "name": "logger"},
    "timestamp": True,
}

LOGGING_CONFIG: dict[str, Any] = {
    "version": 1,
    "disable_existing_loggers": False,
    "filters": {
        "run_context_filter": {
            "()": RunContextFilter,
        },
        "metric_event_filter": {
            "()": MetricEventFilter,
        },
        "color_message_filter": {
            "()": ColorMessageFilter,
        },
    },
    "formatters": {
        "human_readable_formatter": {
            "()": HumanReadableExtrasFormatter,
            "datefmt": "%Y-%m-%d %H:%M:%S",
        },
        "json_formatter": {"()": CustomJsonFormatter, **_JSON_FORMAT},
        "metrics_file_formatter": {"()": MetricsFileFormatter, **_JSON_FORMAT},
    },
    "handlers": {
        "console_handler": {
            "class": "logging.StreamHandler",
            "formatter": "human_readable_formatter",
            "stream": "ext://sys.stdout",
            "filters": ["run_context_filter"],
        },
    },
    "loggers": {
        "anypod": {
            "handlers": ["console_handler"],
            "level": "INFO",
            "propagate": False,
        },
        "uvicorn.access": {
            "handlers": ["console_handler"],
            "level": "INFO",
            "propagate": False,
            "filters": ["color_message_filter"],
        },
        "uvicorn.error": {
            "handlers": ["console_handler"],
            "level": "INFO",
            "propagate": False,
            "filters": ["color_message_filter"],
        },
    },
    "root": {
        "handlers": ["console_handler"],
        "level": "WARNING",  # Default for libraries, etc.
    },
}


def setup_logging(
    log_format_type: Literal["human", "json"],
    app_log_level_name: str,
    include_stacktrace: bool,
    metrics_file: Path | None,
) -> None:
    """Configure logging for the application based on provided settings.

    Sets up the logging system with the specified format, log level, and
    stacktrace inclusion preferences. Configures both custom formatters
    and the overall logging hierarchy. Metric events are INFO records, so
    anypod's loggers pass INFO on whatever the level, and the log on stdout
    keeps to the level; the metrics file takes every metric event.

    Args:
        log_format_type: Format for logs ('human' or 'json').
        app_log_level_name: Logging level name (e.g., 'INFO', 'DEBUG').
        include_stacktrace: Whether to include full stack traces in error logs.
        metrics_file: A file every metric event is also appended to, as JSON
            lines, rotated by size; None writes no file.
    """
    global _should_include_stacktrace
    _should_include_stacktrace = include_stacktrace

    logging.setLogRecordFactory(custom_record_factory)

    log_level_upper = app_log_level_name.upper()
    log_level_val = getattr(logging, log_level_upper, None)
    if not isinstance(log_level_val, int):
        print(
            f"Warning: Invalid LOG_LEVEL '{app_log_level_name}'. Defaulting to INFO.",
            file=sys.stderr,
        )
        log_level_upper, log_level_val = "INFO", logging.INFO
    LOGGING_CONFIG["handlers"]["console_handler"]["level"] = log_level_upper
    LOGGING_CONFIG["loggers"]["anypod"]["level"] = min(log_level_val, logging.INFO)

    actual_log_format = log_format_type.lower()
    if actual_log_format == "json":
        LOGGING_CONFIG["handlers"]["console_handler"]["formatter"] = "json_formatter"
    elif actual_log_format == "human":
        LOGGING_CONFIG["handlers"]["console_handler"]["formatter"] = (
            "human_readable_formatter"
        )

    LOGGING_CONFIG["handlers"].pop("metrics_file_handler", None)
    LOGGING_CONFIG["loggers"]["anypod"]["handlers"] = ["console_handler"]
    if metrics_file is not None:
        LOGGING_CONFIG["handlers"]["metrics_file_handler"] = {
            "class": "logging.handlers.RotatingFileHandler",
            "formatter": "metrics_file_formatter",
            "filename": str(metrics_file),
            "maxBytes": METRICS_FILE_MAX_BYTES,
            "backupCount": METRICS_FILE_BACKUPS,
            "encoding": "utf-8",
            "filters": ["run_context_filter", "metric_event_filter"],
        }
        LOGGING_CONFIG["loggers"]["anypod"]["handlers"].append("metrics_file_handler")

    dictConfig(LOGGING_CONFIG)
