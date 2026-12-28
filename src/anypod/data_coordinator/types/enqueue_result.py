"""Result of fetching a feed's source and enqueueing its new entries."""

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class EnqueueResult:
    """What one enqueue pass found and queued.

    Attributes:
        seen: Entries the listing of the source showed for the fetched range.
        queued: Downloads newly set to QUEUED.
        sync_time: The new sync cursor: when the fetch started, or earlier when
            an entry failed in a way that can pass, so the next sync lists it.
    """

    seen: int
    queued: int
    sync_time: datetime
