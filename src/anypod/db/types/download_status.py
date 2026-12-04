"""Download status lifecycle values."""

from enum import StrEnum


class DownloadStatus(StrEnum):
    """Represent the status of a download in the processing lifecycle.

    Indicates the current state of a download item as it progresses through
    the system from discovery to completion or archival.
    """

    UPCOMING = "UPCOMING"
    QUEUED = "QUEUED"
    DOWNLOADED = "DOWNLOADED"
    ERROR = "ERROR"
    SKIPPED = "SKIPPED"
    ARCHIVED = "ARCHIVED"


class ShownStatus(StrEnum):
    """A download's status as the admin API and MCP tools show and count it.

    Each stored status shows as itself, except a DOWNLOADED download its feed
    holds out of the RSS until its processing is done, which shows as
    PROCESSING. Nothing stores PROCESSING; ``DownloadDatabase`` derives it.
    """

    UPCOMING = "UPCOMING"
    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    DOWNLOADED = "DOWNLOADED"
    ERROR = "ERROR"
    SKIPPED = "SKIPPED"
    ARCHIVED = "ARCHIVED"
