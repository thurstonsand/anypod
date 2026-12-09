"""The feeds and downloads the admin API and MCP tests are seeded with."""

from datetime import UTC, datetime

from anypod.config import FeedConfig
from anypod.db.types import Download, DownloadStatus

SCHEDULED = "the-vergecast"
MANUAL = "picks"
DISABLED = "paused"
RETIRED = "old-show"
CURSOR = datetime(2026, 11, 20, tzinfo=UTC)


RUNNING_NOTE = "This run is still going."


def queued_note(running_id: str) -> str:
    """Return the note a run queued behind the running run ``running_id`` carries."""
    return f"Not started: runs go one at a time, and {running_id} is running now."


def make_download(
    download_id: str,
    status: DownloadStatus,
    title: str,
    published: datetime,
    feed_id: str = SCHEDULED,
) -> Download:
    """Build a download of one of the seeded feeds."""
    return Download(
        feed_id=feed_id,
        id=download_id,
        source_url=f"https://example.com/{download_id}",
        title=title,
        published=published,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1000,
        duration=60,
        status=status,
    )


def seeded_feed_configs() -> dict[str, FeedConfig]:
    """Return the feeds in the config: scheduled, manual and disabled."""
    return {
        SCHEDULED: FeedConfig.model_validate(
            {"url": "https://example.com/vergecast", "schedule": "0 * * * *"}
        ),
        MANUAL: FeedConfig.model_validate(
            {"schedule": "manual", "metadata": {"title": "Picks"}}
        ),
        DISABLED: FeedConfig.model_validate(
            {
                "url": "https://example.com/paused",
                "schedule": "0 3 * * *",
                "enabled": False,
            }
        ),
    }


SEEDED_DOWNLOADS = (
    make_download(
        "ep1",
        DownloadStatus.DOWNLOADED,
        "Episode One",
        datetime(2026, 11, 1, tzinfo=UTC),
    ),
    make_download(
        "ep2",
        DownloadStatus.ERROR,
        "Episode Two",
        datetime(2026, 11, 5, 23, tzinfo=UTC),
    ),
    make_download(
        "ep3",
        DownloadStatus.DOWNLOADED,
        "Bonus Three",
        datetime(2026, 11, 6, tzinfo=UTC),
    ),
)
