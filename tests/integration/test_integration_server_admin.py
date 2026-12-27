"""Integration tests for the admin HTTP server with real dependencies.

Endpoints that start a run are called with ``wait`` at its maximum, and the
run is read again through ``GET /admin/runs/{run_id}`` until it finishes.
"""

from datetime import UTC, datetime, timedelta

from helpers.downloads import seed_download
from helpers.runs import RUN_WAIT_SECONDS, finished_run
from helpers.test_client import ClientProtocol as TestClient
import pytest

from anypod.config import FeedConfig
from anypod.config.types import FeedMetadataOverrides
from anypod.db import DownloadDatabase, FeedDatabase
from anypod.db.types import (
    Download,
    DownloadStatus,
    Feed,
    RunKind,
    RunStatus,
    RunTrigger,
    SourceType,
)

# admin_test_app fixture provided by tests/integration/conftest.py

ME_AT_THE_ZOO_URL = "https://www.youtube.com/watch?v=jNQXAC9IVRw"
ME_AT_THE_ZOO_VIDEO_ID = "jNQXAC9IVRw"


async def _create_single_video_feed(
    feed_db: FeedDatabase,
    feed_configs: dict[str, FeedConfig],
    feed_id: str,
    last_successful_sync: datetime,
) -> None:
    """Configure and store a scheduled feed whose source is one YouTube video."""
    feed_configs[feed_id] = FeedConfig(
        url=ME_AT_THE_ZOO_URL,
        schedule="0 3 * * *",  # type: ignore[arg-type]
    )
    await feed_db.upsert_feed(
        Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.SINGLE_VIDEO,
            source_url=ME_AT_THE_ZOO_URL,
            last_successful_sync=last_successful_sync,
            title=f"Feed {feed_id}",
        )
    )


async def _create_manual_feed(
    feed_db: FeedDatabase,
    feed_configs: dict[str, FeedConfig],
    feed_id: str,
) -> None:
    """Configure and store a manual feed."""
    feed_configs[feed_id] = FeedConfig(
        url=None,
        schedule="manual",  # type: ignore[arg-type]
        metadata=FeedMetadataOverrides(title="Manual Feed"),
    )
    await feed_db.upsert_feed(
        Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.MANUAL,
            source_url=None,
            last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
            title="Manual Feed",
        )
    )


# --- POST /admin/feeds/{feed_id}/sync ---


@pytest.mark.asyncio
async def test_admin_sync_feed_happy_path(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """Syncs the feed, downloads its new entry, and records the run."""
    feed_id = "int_admin_sync"
    await _create_single_video_feed(
        feed_db, feed_configs, feed_id, datetime(2024, 1, 1, tzinfo=UTC)
    )

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/sync", params={"wait": RUN_WAIT_SECONDS}
    )

    assert resp.status_code == 200
    data = finished_run(admin_test_app, resp.json())
    assert data["feed_id"] == feed_id
    assert data["kind"] == RunKind.SYNC.value
    assert data["trigger"] == RunTrigger.API.value
    assert data["status"] == RunStatus.SUCCEEDED.value
    assert data["errors"] == []
    assert data["counts"]["queued"] == 1
    assert data["counts"]["downloaded"] == 1

    stored = await download_db.get_download_by_id(feed_id, ME_AT_THE_ZOO_VIDEO_ID)
    assert stored.status == DownloadStatus.DOWNLOADED

    run_resp = admin_test_app.get(f"/admin/runs/{data['run_id']}")
    assert run_resp.status_code == 200
    assert run_resp.json()["status"] == RunStatus.SUCCEEDED.value


@pytest.mark.asyncio
async def test_admin_sync_feed_since_rewinds_cursor(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """A sync with since fetches from the rewound cursor and then moves it forward."""
    feed_id = "int_admin_sync_since"
    original_sync_time = datetime(2024, 6, 15, 12, 0, 0, tzinfo=UTC)
    rewound_sync_time = datetime(2024, 1, 1, tzinfo=UTC)
    await _create_single_video_feed(feed_db, feed_configs, feed_id, original_sync_time)

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/sync",
        params={"wait": RUN_WAIT_SECONDS},
        json={"since": rewound_sync_time.date().isoformat()},
    )

    assert resp.status_code == 200
    data = finished_run(admin_test_app, resp.json())
    assert data["status"] == RunStatus.SUCCEEDED.value
    assert datetime.fromisoformat(data["sync_cursor"]["before"]) == rewound_sync_time
    cursor_after = datetime.fromisoformat(data["sync_cursor"]["after"])
    assert cursor_after > original_sync_time

    updated_feed = await feed_db.get_feed_by_id(feed_id)
    assert updated_feed.last_successful_sync == cursor_after
    assert updated_feed.consecutive_failures == 0


# --- POST /admin/feeds/{feed_id}/retry ---


@pytest.mark.asyncio
async def test_admin_retry_happy_path(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    feed_configs: dict[str, FeedConfig],
    subtests: pytest.Subtests,
) -> None:
    """Requeues all ERROR items for a feed and reports the count.

    The feed's download_delay keeps the requeued downloads waiting, so the
    retry run only requeues them and downloads nothing.
    """
    feed_id = "int_admin_retry"
    feed_configs[feed_id] = FeedConfig(
        url="https://example.com/channel",
        schedule="0 3 * * *",  # type: ignore[arg-type]
        download_delay=timedelta(weeks=1),
    )
    await feed_db.upsert_feed(
        Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.CHANNEL,
            source_url="https://example.com/channel",
            last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
            title="Retry Feed",
        )
    )
    published = datetime.now(UTC)
    # Add downloads: two ERROR, one SKIPPED
    await seed_download(
        download_db,
        Download(
            feed_id=feed_id,
            id="err1",
            source_url="u",
            title="t",
            published=published,
            ext="mp4",
            mime_type="video/mp4",
            filesize=1,
            duration=1,
            status=DownloadStatus.ERROR,
            retries=2,
            last_error="boom",
        ),
    )
    await seed_download(
        download_db,
        Download(
            feed_id=feed_id,
            id="err2",
            source_url="u",
            title="t",
            published=published - timedelta(minutes=1),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1,
            duration=1,
            status=DownloadStatus.ERROR,
            retries=1,
            last_error="boom",
        ),
    )
    await seed_download(
        download_db,
        Download(
            feed_id=feed_id,
            id="skip1",
            source_url="u",
            title="t",
            published=published - timedelta(minutes=2),
            ext="mp4",
            mime_type="video/mp4",
            filesize=1,
            duration=1,
            status=DownloadStatus.SKIPPED,
        ),
    )

    # Invoke admin endpoint
    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/retry", params={"wait": RUN_WAIT_SECONDS}
    )
    assert resp.status_code == 200
    data = finished_run(admin_test_app, resp.json())
    assert data["feed_id"] == feed_id
    assert data["kind"] == RunKind.RETRY.value
    assert data["status"] == RunStatus.SUCCEEDED.value
    assert data["counts"]["queued"] == 2
    assert data["counts"]["downloaded"] == 0

    # Verify DB state for affected rows
    for dlid in ("err1", "err2"):
        with subtests.test(msg=dlid):
            row = await download_db.get_download_by_id(feed_id, dlid)
            assert row.status == DownloadStatus.QUEUED
            assert row.retries == 0
            assert row.last_error is None
    skipped = await download_db.get_download_by_id(feed_id, "skip1")
    assert skipped.status == DownloadStatus.SKIPPED

    # Idempotent: re-run yields 0
    resp2 = admin_test_app.post(
        f"/admin/feeds/{feed_id}/retry", params={"wait": RUN_WAIT_SECONDS}
    )
    assert resp2.status_code == 200
    assert finished_run(admin_test_app, resp2.json())["counts"]["queued"] == 0


# --- POST /admin/feeds/{feed_id}/downloads ---


@pytest.mark.asyncio
async def test_add_download_endpoint_downloads(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    feed_configs: dict[str, FeedConfig],
):
    """Adding a URL stores the download and downloads it in the import run."""
    feed_id = "manual"
    await _create_manual_feed(feed_db, feed_configs, feed_id)

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/downloads",
        params={"wait": RUN_WAIT_SECONDS},
        json={"url": ME_AT_THE_ZOO_URL},
    )

    assert resp.status_code == 200
    body = resp.json()
    assert body["new"] is True
    run = finished_run(admin_test_app, body)
    assert run["kind"] == RunKind.IMPORT.value
    assert run["status"] == RunStatus.SUCCEEDED.value
    stored = await download_db.get_download_by_id(feed_id, body["download_id"])
    assert stored.status == DownloadStatus.DOWNLOADED


@pytest.mark.asyncio
async def test_add_download_of_a_failed_download_changes_nothing_until_retried(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    download_db: DownloadDatabase,
    feed_configs: dict[str, FeedConfig],
):
    """Adding a failed download's URL again leaves it as it is; retrying it downloads it."""
    feed_id = "manual"
    await _create_manual_feed(feed_db, feed_configs, feed_id)

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/downloads",
        params={"wait": RUN_WAIT_SECONDS},
        json={"url": ME_AT_THE_ZOO_URL},
    )
    assert resp.status_code == 200
    run = finished_run(admin_test_app, resp.json())
    assert run["status"] == RunStatus.SUCCEEDED.value
    download_id = resp.json()["download_id"]

    downloaded = await download_db.get_download_by_id(feed_id, download_id)
    await seed_download(
        download_db,
        downloaded.model_copy(
            update={"status": DownloadStatus.ERROR, "last_error": "Simulated failure"}
        ),
    )
    errored = await download_db.get_download_by_id(feed_id, download_id)

    resp2 = admin_test_app.post(
        f"/admin/feeds/{feed_id}/downloads",
        params={"wait": RUN_WAIT_SECONDS},
        json={"url": ME_AT_THE_ZOO_URL},
    )
    assert resp2.status_code == 200
    body = resp2.json()
    assert body["download_id"] == download_id
    assert body["new"] is False
    run = finished_run(admin_test_app, body)
    assert run["status"] == RunStatus.SUCCEEDED.value
    assert run["counts"]["queued"] == 0
    assert run["counts"]["downloaded"] == 0
    assert await download_db.get_download_by_id(feed_id, download_id) == errored

    resp3 = admin_test_app.post(
        f"/admin/feeds/{feed_id}/retry",
        params={"wait": RUN_WAIT_SECONDS},
        json={"download_ids": [download_id]},
    )
    assert resp3.status_code == 200
    run = finished_run(admin_test_app, resp3.json())
    assert run["kind"] == RunKind.RETRY.value
    assert run["status"] == RunStatus.SUCCEEDED.value
    assert run["counts"]["queued"] == 1
    assert run["counts"]["downloaded"] == 1

    stored = await download_db.get_download_by_id(feed_id, download_id)
    assert stored.status == DownloadStatus.DOWNLOADED
    assert stored.last_error is None
