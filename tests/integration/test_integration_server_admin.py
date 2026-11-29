"""Integration tests for the admin HTTP server with real dependencies.

Endpoints that start a run are called with ``wait`` at its maximum, and the
run is read again through ``GET /admin/runs/{run_id}`` until it finishes.
"""

from datetime import UTC, datetime, timedelta
from typing import Any

from helpers.downloads import seed_download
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

RUN_WAIT_SECONDS = 50
ME_AT_THE_ZOO_URL = "https://www.youtube.com/watch?v=jNQXAC9IVRw"
ME_AT_THE_ZOO_VIDEO_ID = "jNQXAC9IVRw"
RUN_POLLS = 6


def _finished_run(client: TestClient, run: dict[str, Any]) -> dict[str, Any]:
    """Return a run once it finishes, reading it again while it is still going.

    Args:
        client: The admin test client.
        run: The run as an endpoint returned it.

    Returns:
        The finished run.
    """
    for _ in range(RUN_POLLS):
        if run["status"] not in (RunStatus.QUEUED.value, RunStatus.RUNNING.value):
            return run
        resp = client.get(
            f"/admin/runs/{run['run_id']}", params={"wait": RUN_WAIT_SECONDS}
        )
        assert resp.status_code == 200
        run = resp.json()
    pytest.fail(f"Run {run['run_id']} did not finish; it is {run['status']}.")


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
    data = _finished_run(admin_test_app, resp.json())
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
    data = _finished_run(admin_test_app, resp.json())
    assert data["status"] == RunStatus.SUCCEEDED.value
    assert datetime.fromisoformat(data["sync_cursor"]["before"]) == rewound_sync_time
    cursor_after = datetime.fromisoformat(data["sync_cursor"]["after"])
    assert cursor_after > original_sync_time

    updated_feed = await feed_db.get_feed_by_id(feed_id)
    assert updated_feed.last_successful_sync == cursor_after
    assert updated_feed.consecutive_failures == 0


@pytest.mark.asyncio
async def test_admin_sync_feed_since_after_cursor_refused(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """409 when since would move the sync cursor forward; the cursor is unchanged."""
    feed_id = "int_admin_sync_since_forward"
    original_sync_time = datetime(2024, 1, 1, tzinfo=UTC)
    await _create_single_video_feed(feed_db, feed_configs, feed_id, original_sync_time)

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/sync",
        json={"since": (original_sync_time + timedelta(days=30)).date().isoformat()},
    )

    assert resp.status_code == 409
    assert "error" in resp.json()
    updated_feed = await feed_db.get_feed_by_id(feed_id)
    assert updated_feed.last_successful_sync == original_sync_time


@pytest.mark.asyncio
async def test_admin_sync_feed_not_in_database(
    admin_test_app: TestClient,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """409 when the feed is configured but not yet set up in the database."""
    feed_configs["int_admin_sync_no_row"] = FeedConfig(
        url=ME_AT_THE_ZOO_URL,
        schedule="0 3 * * *",  # type: ignore[arg-type]
    )

    resp = admin_test_app.post("/admin/feeds/int_admin_sync_no_row/sync")

    assert resp.status_code == 409
    assert "error" in resp.json()


def test_admin_sync_feed_not_configured(
    admin_test_app: TestClient,
) -> None:
    """404 when feed not in configuration."""
    resp = admin_test_app.post("/admin/feeds/unconfigured_feed/sync")

    assert resp.status_code == 404
    assert "error" in resp.json()


@pytest.mark.asyncio
async def test_admin_sync_feed_disabled(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """409 when feed is disabled."""
    feed_id = "int_admin_sync_disabled"
    feed_configs[feed_id] = FeedConfig(
        enabled=False,
        url=ME_AT_THE_ZOO_URL,
        schedule="0 3 * * *",  # type: ignore[arg-type]
    )
    await feed_db.upsert_feed(
        Feed(
            id=feed_id,
            is_enabled=False,
            source_type=SourceType.SINGLE_VIDEO,
            source_url=ME_AT_THE_ZOO_URL,
            last_successful_sync=datetime(2024, 1, 1, tzinfo=UTC),
        )
    )

    resp = admin_test_app.post(f"/admin/feeds/{feed_id}/sync")

    assert resp.status_code == 409
    assert "error" in resp.json()


@pytest.mark.asyncio
async def test_admin_sync_feed_wait_out_of_range(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """422 when wait is above its maximum, before any run starts."""
    feed_id = "int_admin_sync_wait"
    await _create_single_video_feed(
        feed_db, feed_configs, feed_id, datetime(2024, 1, 1, tzinfo=UTC)
    )

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/sync", params={"wait": RUN_WAIT_SECONDS + 1}
    )

    assert resp.status_code == 422
    assert "error" in resp.json()
    runs_resp = admin_test_app.get("/admin/runs", params={"feed_id": feed_id})
    assert runs_resp.status_code == 200
    assert runs_resp.json()["runs"] == []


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
    data = _finished_run(admin_test_app, resp.json())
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
    assert _finished_run(admin_test_app, resp2.json())["counts"]["queued"] == 0


def test_admin_retry_feed_not_found(
    admin_test_app: TestClient,
    feed_configs: dict[str, FeedConfig],
) -> None:
    """404 when feed is not configured."""
    resp = admin_test_app.post("/admin/feeds/missing/retry")

    assert resp.status_code == 404
    assert "error" in resp.json()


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
    run = _finished_run(admin_test_app, body)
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
    run = _finished_run(admin_test_app, resp.json())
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
    run = _finished_run(admin_test_app, body)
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
    run = _finished_run(admin_test_app, resp3.json())
    assert run["kind"] == RunKind.RETRY.value
    assert run["status"] == RunStatus.SUCCEEDED.value
    assert run["counts"]["queued"] == 1
    assert run["counts"]["downloaded"] == 1

    stored = await download_db.get_download_by_id(feed_id, download_id)
    assert stored.status == DownloadStatus.DOWNLOADED
    assert stored.last_error is None


def test_add_download_feed_not_in_database(
    admin_test_app: TestClient,
    feed_configs: dict[str, FeedConfig],
):
    """Adding to a feed not persisted in DB returns 409."""
    feed_id = "manual"
    feed_configs[feed_id] = FeedConfig(
        url=None,
        schedule="manual",  # type: ignore[arg-type]
        metadata=FeedMetadataOverrides(title="Manual Feed"),
    )

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/downloads",
        json={"url": ME_AT_THE_ZOO_URL},
    )

    assert resp.status_code == 409
    assert "error" in resp.json()


@pytest.mark.asyncio
async def test_add_download_empty_url_validation(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    feed_configs: dict[str, FeedConfig],
):
    """Empty URL in request body fails validation."""
    feed_id = "manual"
    await _create_manual_feed(feed_db, feed_configs, feed_id)

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/downloads",
        json={"url": ""},
    )

    assert resp.status_code == 422  # Pydantic validation error
    assert "error" in resp.json()


@pytest.mark.asyncio
async def test_add_download_missing_url_field(
    admin_test_app: TestClient,
    feed_db: FeedDatabase,
    feed_configs: dict[str, FeedConfig],
):
    """Missing URL field in request body fails validation."""
    feed_id = "manual"
    await _create_manual_feed(feed_db, feed_configs, feed_id)

    resp = admin_test_app.post(
        f"/admin/feeds/{feed_id}/downloads",
        json={},
    )

    assert resp.status_code == 422  # Pydantic validation error
    assert "error" in resp.json()
