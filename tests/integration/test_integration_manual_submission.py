"""Integration tests for adding downloads by URL end-to-end.

Each submission is made with ``wait`` at its maximum, and the import run it
starts is read again through ``GET /admin/runs/{run_id}`` until it finishes.
"""

from datetime import UTC, datetime

from helpers.runs import RUN_WAIT_SECONDS, finished_run
from helpers.test_client import ClientProtocol as TestClient
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.config.types import FeedMetadataOverrides
from anypod.db import DownloadDatabase, FeedDatabase
from anypod.db.types import DownloadStatus, Feed, RunKind, RunStatus, SourceType
from anypod.path_manager import PathManager

MANUAL_FEED_ID = "manual_test_feed"


@pytest.fixture
def manual_feed_config() -> FeedConfig:
    """Create a manual feed configuration for testing."""
    return FeedConfig(
        url=None,
        schedule="manual",  # type: ignore[arg-type]
        metadata=FeedMetadataOverrides(
            title="Manual Test Feed",
            description="Feed for testing manual submissions",
        ),
    )


@pytest_asyncio.fixture
async def manual_feed_setup(
    feed_db: FeedDatabase,
) -> Feed:
    """Set up a manual feed in the database."""
    feed = Feed(
        id=MANUAL_FEED_ID,
        is_enabled=True,
        source_type=SourceType.MANUAL,
        source_url=None,
        resolved_url=None,
        last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        title="Manual Test Feed",
        description="Feed for testing manual submissions",
    )
    await feed_db.upsert_feed(feed)
    return feed


@pytest.fixture
def manual_admin_app(
    admin_test_app: TestClient,
    feed_configs: dict[str, FeedConfig],
    manual_feed_config: FeedConfig,
) -> TestClient:
    """Admin TestClient configured with the manual feed entry."""
    feed_configs[MANUAL_FEED_ID] = manual_feed_config
    return admin_test_app


# --- Integration Tests ---


@pytest.mark.asyncio
async def test_manual_submission_full_flow(
    manual_admin_app: TestClient,
    manual_feed_setup: Feed,
    download_db: DownloadDatabase,
    path_manager: PathManager,
) -> None:
    """Submit URL, download media, verify files and database state."""
    # Use a real YouTube video (short test video)
    test_url = "https://www.youtube.com/watch?v=jNQXAC9IVRw"

    # Submit the URL
    resp = manual_admin_app.post(
        f"/admin/feeds/{MANUAL_FEED_ID}/downloads",
        params={"wait": RUN_WAIT_SECONDS},
        json={"url": test_url},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["feed_id"] == MANUAL_FEED_ID
    assert body["kind"] == RunKind.IMPORT.value
    assert body["new"] is True
    run = finished_run(manual_admin_app, body)
    assert run["status"] == RunStatus.SUCCEEDED.value
    assert run["errors"] == []
    assert run["counts"]["queued"] == 1
    assert run["counts"]["downloaded"] == 1

    download_id = body["download_id"]
    download = await download_db.get_download_by_id(MANUAL_FEED_ID, download_id)
    assert download.status == DownloadStatus.DOWNLOADED

    # Verify media file exists
    media_path = await path_manager.media_file_path(
        MANUAL_FEED_ID, download_id, download.ext
    )
    assert media_path.exists()

    # Verify RSS feed was generated
    rss_path = await path_manager.feed_xml_path(MANUAL_FEED_ID)
    assert rss_path.exists()


@pytest.mark.asyncio
async def test_manual_submission_scheduled_feed_accepts(
    manual_admin_app: TestClient,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """Submitting to a scheduled feed adds and downloads the URL like a manual feed."""
    scheduled_feed_id = "scheduled_feed"
    feed_configs[scheduled_feed_id] = FeedConfig(
        url="https://www.youtube.com/@example",
        schedule="0 3 * * *",  # type: ignore[arg-type]
    )
    await feed_db.upsert_feed(
        Feed(
            id=scheduled_feed_id,
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url="https://www.youtube.com/@example",
            last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
            title="Scheduled Feed",
        )
    )

    resp = manual_admin_app.post(
        f"/admin/feeds/{scheduled_feed_id}/downloads",
        params={"wait": RUN_WAIT_SECONDS},
        json={"url": "https://www.youtube.com/watch?v=jNQXAC9IVRw"},
    )

    assert resp.status_code == 200
    body = resp.json()
    assert body["feed_id"] == scheduled_feed_id
    assert body["new"] is True
    run = finished_run(manual_admin_app, body)
    assert run["status"] == RunStatus.SUCCEEDED.value
    download = await download_db.get_download_by_id(
        scheduled_feed_id, body["download_id"]
    )
    assert download.status == DownloadStatus.DOWNLOADED


def test_manual_submission_invalid_url(
    manual_admin_app: TestClient,
    manual_feed_setup: Feed,
) -> None:
    """Submitting unsupported URL returns 409."""
    # Use a URL that yt-dlp cannot handle
    resp = manual_admin_app.post(
        f"/admin/feeds/{MANUAL_FEED_ID}/downloads",
        json={"url": "https://not-a-video-site.com/invalid"},
    )
    assert resp.status_code == 409
    assert "error" in resp.json()


@pytest.mark.asyncio
async def test_manual_submission_remove_flow(
    manual_admin_app: TestClient,
    manual_feed_setup: Feed,
    download_db: DownloadDatabase,
    path_manager: PathManager,
) -> None:
    """Submit, download, verify, remove, and confirm cleanup for manual feed."""
    test_url = "https://www.youtube.com/watch?v=jNQXAC9IVRw"

    # Submit download request and wait for the import run to download it
    submit_resp = manual_admin_app.post(
        f"/admin/feeds/{MANUAL_FEED_ID}/downloads",
        params={"wait": RUN_WAIT_SECONDS},
        json={"url": test_url},
    )
    assert submit_resp.status_code == 200
    submit_run = finished_run(manual_admin_app, submit_resp.json())
    assert submit_run["status"] == RunStatus.SUCCEEDED.value
    download_id = submit_resp.json()["download_id"]

    download = await download_db.get_download_by_id(MANUAL_FEED_ID, download_id)
    assert download.status == DownloadStatus.DOWNLOADED

    media_path = await path_manager.media_file_path(
        MANUAL_FEED_ID, download_id, download.ext
    )
    assert media_path.exists()

    # Remove the download via admin endpoint
    delete_resp = manual_admin_app.delete(
        f"/admin/feeds/{MANUAL_FEED_ID}/downloads/{download_id}",
        params={"reason": "Integration test removal."},
    )
    assert delete_resp.status_code == 200
    [removed] = delete_resp.json()["downloads"]
    assert removed["download_id"] == download_id
    assert removed["status"] == DownloadStatus.SKIPPED.value
    assert removed["previous_status"] == DownloadStatus.DOWNLOADED.value
    assert "media" in removed["deleted_files"]

    # Record stays, skipped, so later syncs do not fetch it again
    skipped = await download_db.get_download_by_id(MANUAL_FEED_ID, download_id)
    assert skipped.status == DownloadStatus.SKIPPED

    # Media file should be deleted
    assert not media_path.exists()

    # RSS should be regenerated and present
    rss_path = await path_manager.feed_xml_path(MANUAL_FEED_ID)
    assert rss_path.exists()
