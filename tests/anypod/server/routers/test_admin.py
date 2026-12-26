# pyright: reportPrivateUsage=false

"""Tests for the admin API through HTTP, over a real database and run manager."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
import re
import sqlite3
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from fastapi import FastAPI
from helpers.admin_seed import (
    CURSOR,
    DISABLED,
    MANUAL,
    RETIRED,
    RUNNING_NOTE,
    SCHEDULED,
    make_download,
    queued_note,
    seeded_feed_configs,
)
from helpers.downloads import seed_download
from helpers.transcripts import captions, store_captions
import httpx
import pytest
import pytest_asyncio
from sqlalchemy import update
from sqlmodel import col
import yaml

from anypod.config import AppSettings, ConfigStore, FeedConfig
from anypod.config.config import load_settings_from_text
from anypod.config.types import (
    Editor,
    EditorModel,
    EditorProvider,
    FeedMetadataOverrides,
)
from anypod.data_coordinator import RunTracker
from anypod.data_coordinator.types import Refresh
from anypod.db import DownloadDatabase, FeedDatabase, events
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Chapter,
    Download,
    DownloadStatus,
    Feed,
    RunPhase,
    SourceType,
)
from anypod.exceptions import ManualSubmissionUnsupportedURLError
from anypod.path_manager import PathManager
from anypod.run_manager import RunManager
from anypod.transcripts import TranscriptIndex


@pytest_asyncio.fixture
async def client(admin_app: FastAPI) -> AsyncGenerator[httpx.AsyncClient]:
    """An HTTP client for the admin API, running in the test's event loop."""
    transport = httpx.ASGITransport(app=admin_app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://anypod.test/admin"
    ) as http:
        yield http


# --- Errors shared by every endpoint ---


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "path", "known_feeds"),
    [
        ("POST", "/feeds/vergecast/sync", f"{DISABLED}, {MANUAL}, {SCHEDULED}"),
        (
            "GET",
            "/feeds/vergecast/downloads",
            f"{RETIRED}, {DISABLED}, {MANUAL}, {SCHEDULED}",
        ),
    ],
)
async def test_unknown_feed_lists_the_feed_ids(
    client: httpx.AsyncClient, method: str, path: str, known_feeds: str
) -> None:
    """A run needs a configured feed; a read also accepts a retired one."""
    response = await client.request(method, path)

    assert response.status_code == 404
    assert response.json() == {"error": f'No feed "vergecast". Feeds: {known_feeds}.'}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "path", "kwargs", "sentence"),
    [
        (
            "GET",
            f"/feeds/{SCHEDULED}/downloads",
            {"params": {"limit": 500}},
            "limit is 500; the maximum is 100.",
        ),
        (
            "POST",
            f"/feeds/{SCHEDULED}/sync",
            {"params": {"wait": 51}},
            "wait is 51; the maximum is 50.",
        ),
        (
            "POST",
            f"/feeds/{SCHEDULED}/sync",
            {"json": {"since": "11/05/2026"}},
            'since is "11/05/2026"; expected a date such as 2026-11-05.',
        ),
        (
            "POST",
            f"/feeds/{SCHEDULED}/sync",
            {"json": {"sinse": "2026-11-05"}},
            "sinse is not a parameter of this call. Parameters: since.",
        ),
        (
            "POST",
            f"/feeds/{SCHEDULED}/refresh-metadata",
            {"json": {"what": ["chapters"]}},
            "download_ids is required. Parameters: download_ids, what.",
        ),
        (
            "POST",
            f"/feeds/{SCHEDULED}/retry",
            {"json": {"download_ids": []}},
            "download_ids has 0 items; the minimum is 1. Omit it to retry every "
            "download in ERROR.",
        ),
        (
            "GET",
            "/guide",
            {"params": {"topic": "history"}},
            'topic is "history"; expected one of filters, patreon, sources, config or clips.',
        ),
        (
            "GET",
            "/runs",
            {"params": {"since": "yesterday"}},
            'since is "yesterday"; expected a date such as 2026-11-05 or a date-time '
            "such as 2026-11-05T14:00:00Z.",
        ),
    ],
)
async def test_invalid_arguments_are_refused_in_anypods_words(
    client: httpx.AsyncClient,
    coordinator: MagicMock,
    method: str,
    path: str,
    kwargs: dict[str, Any],
    sentence: str,
) -> None:
    """Every invalid argument is refused with a sentence naming the fix, before any run."""
    response = await client.request(method, path, **kwargs)

    assert response.status_code == 422
    assert response.json() == {"error": sentence}
    assert not coordinator.mock_calls


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", f"/feeds/{SCHEDULED}/refresh"),
        ("POST", f"/feeds/{SCHEDULED}/reset-sync"),
        ("POST", f"/feeds/{SCHEDULED}/requeue"),
        ("POST", f"/feeds/{SCHEDULED}/downloads/ep2/requeue"),
        ("POST", f"/feeds/{SCHEDULED}/downloads/ep1/refresh-metadata"),
    ],
)
async def test_replaced_paths_are_gone(
    client: httpx.AsyncClient, method: str, path: str
) -> None:
    """The paths the reshaped endpoints replace are removed, not aliased."""
    response = await client.request(method, path)

    assert response.status_code in (404, 405)


# --- Status and feeds ---


@pytest.mark.asyncio
async def test_status_reports_server_and_every_feed(client: httpx.AsyncClient) -> None:
    """Status names every feed with its state and download counts."""
    response = await client.get("/status")

    assert response.status_code == 200
    body = response.json()
    assert body["version"] == version("anypod")
    assert body["yt_dlp_version"] == "2026.11.01"
    assert body["yt_dlp_parser_version"] == version("yt-dlp")
    assert body["guide"] == (
        "read_guide explains how to change feeds, write filters and diagnose "
        "episodes with these tools."
    )
    assert body["running"] is None
    assert body["queued_runs"] == 0
    assert body["editor"] == {"model": None, "failed": [], "error": None}
    feeds = {feed["feed_id"]: feed for feed in body["feeds"]}
    assert {feed_id: feed["state"] for feed_id, feed in feeds.items()} == {
        SCHEDULED: "active",
        MANUAL: "active",
        DISABLED: "disabled",
        RETIRED: "retired",
    }
    assert feeds[SCHEDULED]["schedule"] == "0 * * * *"
    assert feeds[MANUAL]["schedule"] == "manual"
    assert feeds[RETIRED]["schedule"] is None
    assert feeds[SCHEDULED]["source_type"] == "playlist"
    assert feeds[SCHEDULED]["downloads"] == {
        "upcoming": 0,
        "queued": 0,
        "processing": 0,
        "downloaded": 2,
        "error": 1,
        "skipped": 0,
        "archived": 0,
    }
    assert feeds[SCHEDULED]["last_run"] is None


@pytest.mark.asyncio
async def test_status_lists_what_the_editor_failed_on_until_it_is_asked_again(
    client: httpx.AsyncClient, core: SqlalchemyCore, config_store: ConfigStore
) -> None:
    """``editor`` lists the DOWNLOADED episodes of transcribing feeds whose edit or chapters failed, with the newest standing failure's error."""
    config_store.settings.editor = Editor(
        model=EditorModel(EditorProvider.OPENAI, "gpt-x")
    )
    feed_db, download_db = FeedDatabase(core), DownloadDatabase(core)
    scheduled = await feed_db.get_feed_by_id(SCHEDULED)
    await feed_db.upsert_feed(scheduled.model_copy(update={"transcribe": True}))

    def transcribed(download_id: str, status: DownloadStatus, feed_id: str) -> Download:
        return make_download(
            download_id, status, download_id, CURSOR, feed_id
        ).model_copy(update={"transcribed_at": CURSOR, "chapters_queued_at": CURSOR})

    ep1 = transcribed("ep1", DownloadStatus.DOWNLOADED, SCHEDULED)
    ep2 = transcribed("ep2", DownloadStatus.ERROR, SCHEDULED)
    ep3 = transcribed("ep3", DownloadStatus.DOWNLOADED, SCHEDULED)
    picked = transcribed("pick", DownloadStatus.DOWNLOADED, MANUAL)
    for download in (ep1, ep2, ep3, picked):
        await seed_download(download_db, download)
    # Edited after it failed, as an earlier release's retry at the next start did.
    await seed_download(
        download_db,
        transcribed("ep4", DownloadStatus.DOWNLOADED, SCHEDULED).model_copy(
            update={
                "edit_failed_at": CURSOR + timedelta(minutes=1),
                "edited_at": CURSOR + timedelta(minutes=2),
            }
        ),
    )
    assert await download_db.fail_edit(
        ep3, events.transcript_edit_failed(ep3, "openai:gpt-x", "older.", None)
    )
    assert await download_db.write_chapters(
        ep1,
        [],
        failed=True,
        event=events.chapters_failed(ep1, "openai:gpt-x", "newer.", None, 0),
    )
    assert await download_db.fail_edit(
        ep2, events.transcript_edit_failed(ep2, "openai:gpt-x", "not downloaded.", None)
    )
    assert await download_db.fail_edit(
        picked,
        events.transcript_edit_failed(
            picked, "openai:gpt-x", "not transcribing.", None
        ),
    )

    both = (await client.get("/status")).json()["editor"]
    await download_db.queue_chapters(SCHEDULED, ["ep1"])
    one = (await client.get("/status")).json()["editor"]
    await download_db.queue_edits(SCHEDULED, ["ep3"])
    none = (await client.get("/status")).json()["editor"]

    assert both == {
        "model": "openai:gpt-x",
        "failed": [{"feed_id": SCHEDULED, "download_ids": ["ep1", "ep3"]}],
        "error": "newer.",
    }
    assert one == {
        "model": "openai:gpt-x",
        "failed": [{"feed_id": SCHEDULED, "download_ids": ["ep3"]}],
        "error": "older.",
    }
    assert none == {"model": "openai:gpt-x", "failed": [], "error": None}


@pytest.mark.asyncio
async def test_feeds_and_status_show_the_running_run_and_last_finished_run(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """While a run works it is the running run; once finished it is the feed's last run."""
    gate = asyncio.Event()

    async def sync(*_args: Any) -> None:
        await gate.wait()

    coordinator.sync.side_effect = sync
    run_id = (await client.post(f"/feeds/{SCHEDULED}/sync")).json()["run_id"]
    await client.post(f"/feeds/{MANUAL}/retry")

    async with asyncio.timeout(5):
        while (status := (await client.get("/status")).json())["running"] is None:
            await asyncio.sleep(0.01)
    gate.set()
    await client.get(f"/runs/{run_id}", params={"wait": 5})
    feeds = {f["feed_id"]: f for f in (await client.get("/feeds")).json()["feeds"]}

    assert status["running"]["run_id"] == run_id
    assert status["queued_runs"] == 1
    assert feeds[SCHEDULED]["last_run"]["run_id"] == run_id
    assert feeds[SCHEDULED]["last_run"]["status"] == "succeeded"


# --- Sync, and following a run ---


@pytest.mark.asyncio
async def test_run_queues_behind_another_reports_progress_and_finishes(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """A second run waits queued while the first reports its phase and download."""
    gate = asyncio.Event()

    async def sync(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, since: datetime | None
    ) -> None:
        await run.enter_phase(RunPhase.ENQUEUE)
        await run.count(seen=12, queued=1)
        await run.enter_phase(RunPhase.DOWNLOAD)
        await run.start_download(
            make_download("ep9", DownloadStatus.QUEUED, "Episode Nine", CURSOR)
        )
        await gate.wait()
        await run.count(downloaded=1)
        await run.end_download()

    coordinator.sync.side_effect = sync

    first = (await client.post(f"/feeds/{SCHEDULED}/sync")).json()
    second = (await client.post(f"/feeds/{SCHEDULED}/sync")).json()
    async with asyncio.timeout(5):
        while (progress := (await client.get(f"/runs/{first['run_id']}")).json())[
            "current"
        ] is None:
            await asyncio.sleep(0.01)
    waiting = (await client.get(f"/runs/{second['run_id']}")).json()
    gate.set()
    finished = (
        await client.get(f"/runs/{second['run_id']}", params={"wait": 5})
    ).json()

    assert second["status"] == "queued"
    assert (first["kind"], first["trigger"]) == ("sync", "api")
    assert progress["status"] == "running"
    assert progress["note"] == RUNNING_NOTE
    assert progress["phase"] == "download"
    assert progress["current"]["download_id"] == "ep9"
    assert progress["current"]["title"] == "Episode Nine"
    assert progress["counts"] == {
        "seen": 12,
        "queued": 1,
        "downloaded": 0,
        "failed": 0,
        "archived": 0,
    }
    assert waiting["status"] == "queued"
    assert waiting["note"] == queued_note(first["run_id"])
    assert finished["status"] == "succeeded"
    assert finished["note"] is None
    assert finished["current"] is None
    assert finished["finished_at"] is not None


@pytest.mark.asyncio
async def test_a_run_queued_while_no_run_holds_the_slot_names_none(
    client: httpx.AsyncClient, run_manager: RunManager
) -> None:
    """A run waiting while a maintenance job holds the feed lock names no other run."""
    async with run_manager._feed_lock:
        queued = (await client.post(f"/feeds/{SCHEDULED}/sync")).json()
        waiting = (await client.get(f"/runs/{queued['run_id']}")).json()

    assert waiting["status"] == "queued"
    assert waiting["note"] == "Not started yet."


@pytest.mark.asyncio
async def test_sync_with_wait_returns_the_finished_run(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """A run that finishes within the wait comes back finished, with its errors."""

    async def sync(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, since: datetime | None
    ) -> None:
        await run.enter_phase(RunPhase.ENQUEUE)
        await run.record_error("The playlist does not exist.")

    coordinator.sync.side_effect = sync

    response = await client.post(f"/feeds/{SCHEDULED}/sync", params={"wait": 5})

    assert response.status_code == 200
    run = response.json()
    assert run["status"] == "failed"
    assert run["note"] is None
    assert run["errors"] == [
        {
            "phase": "enqueue",
            "download_id": None,
            "message": "The playlist does not exist.",
        }
    ]
    assert [(e["type"], e["summary"]) for e in run["events"]] == [
        (
            "run_finished",
            "Sync failed with 1 error: saw 0, queued 0, downloaded 0, failed 0, "
            "archived 0.",
        ),
        ("run_started", "Sync started, asked for by api."),
    ]


@pytest.mark.asyncio
async def test_a_run_still_going_carries_no_events(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """A run carries its events once it finishes, not before."""
    release = asyncio.Event()

    async def sync(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, since: datetime | None
    ) -> None:
        await release.wait()

    coordinator.sync.side_effect = sync

    started = (await client.post(f"/feeds/{SCHEDULED}/sync")).json()
    release.set()
    finished = (
        await client.get(f"/runs/{started['run_id']}", params={"wait": 5})
    ).json()

    assert started["events"] is None
    assert [e["type"] for e in finished["events"]] == ["run_finished", "run_started"]


@pytest.mark.asyncio
async def test_sync_since_moves_the_cursor_back_to_the_start_of_that_day(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """A sync with since rewinds to midnight UTC of that day."""
    response = await client.post(
        f"/feeds/{SCHEDULED}/sync", params={"wait": 5}, json={"since": "2026-11-05"}
    )

    assert response.status_code == 200
    assert coordinator.sync.call_args.args[3] == datetime(2026, 11, 5, tzinfo=UTC)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("feed_id", "since", "sentence"),
    [
        (
            SCHEDULED,
            "2026-11-21",
            "since is 2026-11-21, after the sync cursor 2026-11-20; since can only "
            "move the cursor back. Omit since to sync from the cursor.",
        ),
        (
            MANUAL,
            "2026-11-05",
            f'Feed "{MANUAL}" is manual and has no sync cursor. Omit since.',
        ),
    ],
)
async def test_sync_since_is_refused_when_it_cannot_move_the_cursor_back(
    client: httpx.AsyncClient,
    coordinator: MagicMock,
    feed_id: str,
    since: str,
    sentence: str,
) -> None:
    """A since after the cursor, or on a manual feed, is refused without a run."""
    response = await client.post(f"/feeds/{feed_id}/sync", json={"since": since})

    assert response.status_code == 409
    assert response.json() == {"error": sentence}
    assert not coordinator.sync.called


@pytest.mark.asyncio
async def test_disabled_feed_refuses_runs(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """A disabled feed is refused with how to enable it."""
    response = await client.post(f"/feeds/{DISABLED}/sync")

    assert response.status_code == 409
    assert response.json() == {
        "error": f'Feed "{DISABLED}" is disabled. Set enabled: true for it in '
        "feeds.yaml, then try again."
    }
    assert not coordinator.sync.called
    history = (await client.get("/events", params={"feed_id": DISABLED})).json()
    assert [(e["type"], e["detail"]) for e in history["events"]] == [
        (
            "request_rejected",
            {
                "operation": "sync_feed",
                "error": f'Feed "{DISABLED}" is disabled. Set enabled: true for it '
                "in feeds.yaml, then try again.",
            },
        )
    ]


@pytest.mark.asyncio
async def test_unknown_run_is_refused(client: httpx.AsyncClient) -> None:
    """An unknown run ID is refused by name."""
    response = await client.get("/runs/run_nope")

    assert response.status_code == 404
    assert response.json() == {"error": 'No run "run_nope".'}


# --- Retry and metadata refresh ---


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "retried"),
    [(None, None), ({"download_ids": ["ep1", "ep2", "ep1"]}, ["ep1", "ep2"])],
)
async def test_retry_runs_on_named_downloads_or_every_error(
    client: httpx.AsyncClient,
    coordinator: MagicMock,
    body: dict[str, Any] | None,
    retried: list[str] | None,
) -> None:
    """Without IDs a retry covers every download in ERROR; with IDs, those, once each."""
    response = await client.post(
        f"/feeds/{SCHEDULED}/retry", params={"wait": 5}, json=body
    )

    assert response.status_code == 200
    assert (response.json()["kind"], response.json()["status"]) == (
        "retry",
        "succeeded",
    )
    assert coordinator.retry.call_args.args[3] == retried


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["retry", "refresh-metadata"])
async def test_unknown_download_ids_are_refused_by_name(
    client: httpx.AsyncClient, coordinator: MagicMock, path: str
) -> None:
    """Every unknown download is named, and no run starts."""
    response = await client.post(
        f"/feeds/{SCHEDULED}/{path}", json={"download_ids": ["ep1", "nope", "gone"]}
    )

    assert response.status_code == 404
    assert response.json() == {
        "error": f'No downloads "nope", "gone" in feed "{SCHEDULED}".'
    }
    assert not coordinator.mock_calls


@pytest.mark.asyncio
async def test_refresh_metadata_runs_on_the_named_downloads(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """A refresh run gets the downloads and what to redo; metadata alone when unsaid."""
    asked = await client.post(
        f"/feeds/{SCHEDULED}/refresh-metadata",
        params={"wait": 5},
        json={"download_ids": ["ep3"], "what": ["transcript", "chapters"]},
    )
    asked_args = coordinator.refresh_metadata.call_args.args[3:]
    unsaid = await client.post(
        f"/feeds/{SCHEDULED}/refresh-metadata",
        params={"wait": 5},
        json={"download_ids": ["ep3"]},
    )

    assert asked.status_code == 200
    assert asked.json()["kind"] == "refresh_metadata"
    assert asked_args == (
        ["ep3"],
        frozenset({Refresh.TRANSCRIPT, Refresh.CHAPTERS}),
    )
    assert unsaid.status_code == 200
    assert coordinator.refresh_metadata.call_args.args[3:] == (
        ["ep3"],
        frozenset({Refresh.METADATA}),
    )


@pytest.mark.asyncio
async def test_refresh_metadata_refuses_an_edit_while_no_editor_is_set(
    client: httpx.AsyncClient, coordinator: MagicMock, config_store: ConfigStore
) -> None:
    """Asking for ``edit`` with no editor queues nothing at all; with one, the run gets it."""
    refused = await client.post(
        f"/feeds/{SCHEDULED}/refresh-metadata",
        json={"download_ids": None, "what": ["metadata", "edit"]},
    )
    config_store.settings.editor = Editor(
        model=EditorModel(EditorProvider.OPENAI, "gpt-x")
    )
    asked = await client.post(
        f"/feeds/{SCHEDULED}/refresh-metadata",
        params={"wait": 5},
        json={"download_ids": ["ep3"], "what": ["edit"]},
    )

    assert refused.status_code == 409
    assert refused.json() == {"error": "No `editor` is set, so nothing was queued."}
    assert asked.status_code == 200
    assert coordinator.refresh_metadata.await_count == 1
    assert coordinator.refresh_metadata.call_args.args[3:] == (
        ["ep3"],
        frozenset({Refresh.EDIT}),
    )


@pytest.mark.asyncio
async def test_refresh_metadata_of_null_downloads_runs_on_every_downloaded_one(
    client: httpx.AsyncClient, core: SqlalchemyCore, coordinator: MagicMock
) -> None:
    """``download_ids: null`` names the feed's downloads in DOWNLOADED, and no other."""
    download_db = DownloadDatabase(core)
    downloaded = {
        d.id
        for d in await download_db.get_downloads_by_status(
            DownloadStatus.DOWNLOADED, SCHEDULED
        )
    }

    response = await client.post(
        f"/feeds/{SCHEDULED}/refresh-metadata",
        params={"wait": 5},
        json={"download_ids": None, "what": ["chapters"]},
    )

    assert response.status_code == 200
    ids, what = coordinator.refresh_metadata.call_args.args[3:]
    assert downloaded and set(ids) == downloaded
    assert what == frozenset({Refresh.CHAPTERS})


# --- Adding a download by URL ---


@pytest.mark.asyncio
@pytest.mark.parametrize("feed_id", [SCHEDULED, MANUAL])
async def test_add_download_of_a_new_url_stores_it_and_runs_an_import(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    coordinator: MagicMock,
    submissions: MagicMock,
    feed_id: str,
) -> None:
    """A URL new to the feed, scheduled or manual, is stored queued and imported."""
    submissions.fetch_submission_download = AsyncMock(
        return_value=make_download(
            "ep7", DownloadStatus.QUEUED, "Episode Seven", CURSOR, feed_id=feed_id
        )
    )

    response = await client.post(
        f"/feeds/{feed_id}/downloads",
        params={"wait": 5},
        json={"url": "https://example.com/ep7"},
    )

    assert response.status_code == 200
    body = response.json()
    assert (body["kind"], body["status"]) == ("import", "succeeded")
    assert (body["download_id"], body["new"]) == ("ep7", True)
    assert coordinator.add_download.call_args.args[0] == feed_id
    stored = await DownloadDatabase(core).get_download_by_id(feed_id, "ep7")
    assert stored.status == DownloadStatus.QUEUED


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [DownloadStatus.SKIPPED, DownloadStatus.ERROR])
async def test_add_download_of_a_url_the_feed_has_changes_nothing(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    coordinator: MagicMock,
    submissions: MagicMock,
    status: DownloadStatus,
) -> None:
    """A URL the feed already has, in any status, ends the import with nothing changed."""
    download_db = DownloadDatabase(core)
    existing = make_download("ep8", status, "Removed Episode", CURSOR)
    await seed_download(download_db, existing)
    submissions.fetch_submission_download = AsyncMock(
        return_value=make_download("ep8", DownloadStatus.QUEUED, "Fresh Title", CURSOR)
    )

    response = await client.post(
        f"/feeds/{SCHEDULED}/downloads",
        params={"wait": 5},
        json={"url": "https://example.com/ep8"},
    )

    assert response.status_code == 200
    body = response.json()
    assert (body["kind"], body["status"], body["note"]) == ("import", "succeeded", None)
    assert (body["download_id"], body["new"]) == ("ep8", False)
    assert not coordinator.add_download.called
    stored = await download_db.get_download_by_id(SCHEDULED, "ep8")
    assert (stored.status, stored.title) == (status, "Removed Episode")


@pytest.mark.asyncio
async def test_two_imports_of_one_url_behind_a_busy_feed_report_new_once(
    client: httpx.AsyncClient, coordinator: MagicMock, submissions: MagicMock
) -> None:
    """Of two imports of one URL queued behind another run, only one is new."""
    gate = asyncio.Event()

    async def sync(*_args: Any) -> None:
        await gate.wait()

    coordinator.sync.side_effect = sync
    submissions.fetch_submission_download = AsyncMock(
        return_value=make_download(
            "ep7", DownloadStatus.QUEUED, "Episode Seven", CURSOR
        )
    )
    await client.post(f"/feeds/{SCHEDULED}/sync")

    responses = await asyncio.gather(
        *(
            client.post(
                f"/feeds/{SCHEDULED}/downloads",
                json={"url": "https://example.com/ep7"},
            )
            for _ in range(2)
        )
    )
    gate.set()

    assert sorted(r.json()["new"] for r in responses) == [False, True]


@pytest.mark.asyncio
async def test_add_download_refuses_a_url_yt_dlp_cannot_read(
    client: httpx.AsyncClient, coordinator: MagicMock, submissions: MagicMock
) -> None:
    """An unreadable URL is refused before any run is queued."""
    submissions.fetch_submission_download = AsyncMock(
        side_effect=ManualSubmissionUnsupportedURLError("unsupported", url="x")
    )

    response = await client.post(
        f"/feeds/{SCHEDULED}/downloads", json={"url": "https://example.com/nope"}
    )

    assert response.status_code == 409
    assert response.json() == {
        "error": "yt-dlp could not read https://example.com/nope. Check that it is "
        "the URL of one video or post and that it is public or covered by the "
        "cookies file."
    }
    assert (await client.get("/runs")).json() == {"runs": []}
    history = (await client.get("/events", params={"feed_id": SCHEDULED})).json()
    assert history == {
        "events": [
            {
                "at": history["events"][0]["at"],
                "type": "request_rejected",
                "feed_id": SCHEDULED,
                "download_id": None,
                "run_id": None,
                "title": None,
                "summary": "Refused add_download: yt-dlp could not read "
                "https://example.com/nope. Check that it is the URL of one video or "
                "post and that it is public or covered by the cookies file.",
                "detail": {
                    "operation": "add_download",
                    "error": "yt-dlp could not read https://example.com/nope. Check "
                    "that it is the URL of one video or post and that it is public or "
                    "covered by the cookies file.",
                },
            }
        ],
        "truncated": 0,
        "recorded_since": history["events"][0]["at"],
    }


@pytest.mark.asyncio
async def test_add_download_refuses_a_podcast_feed(
    client: httpx.AsyncClient, core: SqlalchemyCore, submissions: MagicMock
) -> None:
    """A podcast feed takes episodes only from its url, so no URL is read."""
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=SCHEDULED,
            is_enabled=True,
            source_type=SourceType.PODCAST,
            source_url=f"https://example.com/{SCHEDULED}",
            last_successful_sync=CURSOR,
        )
    )

    response = await client.post(
        f"/feeds/{SCHEDULED}/downloads",
        json={"url": "https://cdn.example.com/episode.mp3"},
    )

    assert response.status_code == 409
    assert response.json() == {
        "error": f'Feed "{SCHEDULED}" is a podcast feed: its episodes come only '
        "from its url."
    }
    submissions.fetch_submission_download.assert_not_called()
    assert (await client.get("/runs")).json() == {"runs": []}


# --- Reading and removing downloads ---


@pytest.mark.asyncio
async def test_list_downloads_filters_newest_first(client: httpx.AsyncClient) -> None:
    """Status, title and inclusive publish-day filters narrow the list."""
    response = await client.get(
        f"/feeds/{SCHEDULED}/downloads",
        params={
            "status": "downloaded",
            "published_after": "2026-11-01",
            "published_before": "2026-11-06",
        },
    )
    by_title = await client.get(
        f"/feeds/{SCHEDULED}/downloads", params={"q": "episode"}
    )
    unbounded = await client.get(
        f"/feeds/{SCHEDULED}/downloads", params={"published_before": "9999-12-31"}
    )

    assert response.status_code == 200
    body = response.json()
    assert [d["download_id"] for d in body["downloads"]] == ["ep3", "ep1"]
    assert (body["total"], body["truncated"]) == (2, None)
    assert [d["download_id"] for d in by_title.json()["downloads"]] == ["ep2", "ep1"]
    assert unbounded.json()["total"] == 3


@pytest.mark.asyncio
async def test_list_downloads_says_how_to_narrow_a_truncated_page(
    client: httpx.AsyncClient,
) -> None:
    """A page shorter than the match count says so."""
    response = await client.get(f"/feeds/{SCHEDULED}/downloads", params={"limit": 2})

    body = response.json()
    assert len(body["downloads"]) == 2
    assert body["total"] == 3
    assert body["truncated"] == (
        "3 downloads match and 2 are shown. Narrow by status, title or publish "
        "date to see the others."
    )


@pytest.mark.asyncio
async def test_get_download_returns_its_description_chapters_length_status_and_source(
    client: httpx.AsyncClient, core: SqlalchemyCore
) -> None:
    """A description is returned as stored, one the source left empty as null, and chapters with hours shown."""
    chapters = [
        Chapter(
            start=963.7,
            title="Politics vs. culture",
            ad=False,
            resumed=False,
            creator_start=960,
            creator_title="Politics vs. culture",
        ),
        Chapter(
            start=1191,
            title="Ad: Comcast Business",
            ad=True,
            resumed=False,
            creator_start=None,
            creator_title=None,
        ),
    ]
    async with core.session() as session:
        for download_id, values in (
            (
                "ep2",
                {
                    "description": "11:35 John Higgins, TVs",
                    "duration": 3734,
                    "chapters": chapters,
                },
            ),
            ("ep3", {"description": ""}),
        ):
            await session.execute(
                update(Download)
                .where(
                    col(Download.feed_id) == SCHEDULED,
                    col(Download.id) == download_id,
                )
                .values(**values)
            )
        await session.commit()

    described = await client.get(f"/feeds/{SCHEDULED}/downloads/ep2")
    empty = await client.get(f"/feeds/{SCHEDULED}/downloads/ep3")
    unknown = await client.get(f"/feeds/{SCHEDULED}/downloads/nope")

    assert described.json() == {
        "feed_id": SCHEDULED,
        "download_id": "ep2",
        "title": "Episode Two",
        "description": "11:35 John Higgins, TVs",
        "chapters": [
            {"start": "0:16:03", "title": "Politics vs. culture", "ad": False},
            {"start": "0:19:51", "title": "Ad: Comcast Business", "ad": True},
        ],
        "published": "2026-11-05T23:00:00Z",
        "duration": "1:02:14",
        "status": "ERROR",
        "transcript": "none",
        "source_url": "https://example.com/ep2",
    }
    assert empty.json()["description"] is None
    assert empty.json()["chapters"] == []
    assert unknown.status_code == 404


@pytest.mark.asyncio
async def test_remove_download_keeps_it_skipped_and_deletes_its_media(
    client: httpx.AsyncClient, coordinator: MagicMock, path_manager: PathManager
) -> None:
    """The row stays as SKIPPED, its media and transcript are deleted, and the RSS is rewritten."""
    media = await path_manager.media_file_path(SCHEDULED, "ep1", "mp4")
    media.parent.mkdir(parents=True, exist_ok=True)
    media.write_bytes(b"media")
    raw = path_manager.raw_transcript_path(SCHEDULED, "ep1")
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_text("{}")

    response = await client.delete(
        f"/feeds/{SCHEDULED}/downloads/ep1", params={"reason": "Duplicate of ep3."}
    )
    row = await client.get(f"/feeds/{SCHEDULED}/downloads/ep1")

    assert response.status_code == 200
    body = response.json()
    assert body["reason"] == "Duplicate of ep3."
    assert body["downloads"] == [
        {
            "download_id": "ep1",
            "title": "Episode One",
            "status": "SKIPPED",
            "previous_status": "DOWNLOADED",
            "deleted_files": ["media", "raw transcript"],
        }
    ]
    assert not media.exists()
    assert not raw.exists()
    assert row.json()["status"] == "SKIPPED"
    coordinator.regenerate_rss.assert_awaited_once_with(SCHEDULED)


@pytest.mark.asyncio
async def test_remove_download_of_an_unknown_download_is_refused_and_recorded(
    client: httpx.AsyncClient,
) -> None:
    """A refused removal on a known feed changes nothing and leaves request_rejected."""
    response = await client.delete(
        f"/feeds/{SCHEDULED}/downloads/nope", params={"reason": "Duplicate."}
    )
    history = (await client.get("/events", params={"feed_id": SCHEDULED})).json()

    assert response.status_code == 404
    assert [(e["type"], e["detail"]) for e in history["events"]] == [
        (
            "request_rejected",
            {"operation": "remove_downloads", "error": response.json()["error"]},
        )
    ]


@pytest.mark.asyncio
async def test_remove_download_requires_a_reason(client: httpx.AsyncClient) -> None:
    """A removal without a reason is refused."""
    response = await client.delete(f"/feeds/{SCHEDULED}/downloads/ep1")

    assert response.status_code == 422
    assert response.json() == {"error": "reason is required."}


# --- Transcripts ---


def _episode(
    download_id: str, published: datetime, source_url: str, feed_id: str = SCHEDULED
) -> Download:
    """Build a downloaded episode with its own source URL."""
    return make_download(
        download_id,
        DownloadStatus.DOWNLOADED,
        f"Episode {download_id}",
        published,
        feed_id,
    ).model_copy(update={"source_url": source_url})


@pytest_asyncio.fixture
async def transcribed(core: SqlalchemyCore, path_manager: PathManager) -> None:
    """Three episodes with captions: one says every word in one place.

    ``ep1`` says dairy, quota, trade and deal a minute apart each; ``yt``
    says them in one sentence, past the hour; ``x`` says dairy but no quota.
    """
    download_db = DownloadDatabase(core)
    await store_captions(
        download_db,
        path_manager,
        _episode("ep1", datetime(2026, 11, 1, tzinfo=UTC), "https://example.com/ep1"),
        captions(
            (0, 5, "We start with dairy."),
            (60, 65, "Then quotas came up."),
            (120, 125, "Finally the trade deal."),
            (180, 185, "Thanks for listening."),
        ),
    )
    await store_captions(
        download_db,
        path_manager,
        _episode(
            "yt",
            datetime(2026, 11, 10, 12, tzinfo=UTC),
            "https://www.youtube.com/watch?v=yt",
        ),
        captions(
            (3900, 3905, "Let me set the scene."),
            (3910, 3916, "The dairy quota was the sticking point of the trade deal."),
            (3916, 3920, "Nobody expected it."),
        ),
    )
    await store_captions(
        download_db,
        path_manager,
        _episode(
            "x1",
            datetime(2026, 11, 12, tzinfo=UTC),
            "https://x.com/dhh/status/1986415192780230665?s=46&t=Hx9ZqP2",
            feed_id=MANUAL,
        ),
        captions(
            (0, 6, "Tariffs on dairy imports went up again."),
            (6, 10, "Farmers are angry."),
        ),
    )


async def _found(client: httpx.AsyncClient, q: str, **params: Any) -> list[str]:
    """Search and return the matching download IDs, best first."""
    response = await client.get("/transcripts/search", params={"q": q, **params})
    assert response.status_code == 200, response.text
    return [e["download_id"] for e in response.json()["episodes"]]


@pytest.mark.asyncio
@pytest.mark.usefixtures("transcribed")
async def test_search_returns_the_episodes_that_say_every_word_best_first(
    client: httpx.AsyncClient,
) -> None:
    """An episode that says every word in one place outranks one that spreads them out."""
    response = await client.get(
        "/transcripts/search", params={"q": "dairy quota trade deal"}
    )

    assert response.status_code == 200
    body = response.json()
    assert [e["download_id"] for e in body["episodes"]] == ["yt", "ep1"]
    assert (body["total"], body["truncated"]) == (2, None)
    best = body["episodes"][0]
    assert (best["feed_id"], best["title"], best["published"]) == (
        SCHEDULED,
        "Episode yt",
        "2026-11-10T12:00:00Z",
    )
    assert best["passages"] == [
        {
            "start": "1:05:00",
            "end": "1:05:20",
            "speaker": None,
            "text": "Let me set the scene. The dairy quota was the sticking point "
            "of the trade deal. Nobody expected it.",
            "source_url_at_start": "https://www.youtube.com/watch?v=yt&t=3900s",
        }
    ]
    assert sorted(p["text"] for p in body["episodes"][1]["passages"]) == [
        "Finally the trade deal. Thanks for listening.",
        "We start with dairy. Then quotas came up.",
    ]
    assert {p["source_url_at_start"] for p in body["episodes"][1]["passages"]} == {None}


@pytest.mark.asyncio
@pytest.mark.usefixtures("transcribed")
async def test_search_matches_word_starts_phrases_alternatives_and_exclusions(
    client: httpx.AsyncClient,
) -> None:
    """A word matches longer words; a phrase keeps its order; OR and -word work."""
    assert await _found(client, "tariff") == ["x1"]
    assert await _found(client, "dairy -quota") == ["x1"]
    assert sorted(await _found(client, '"trade deal"')) == ["ep1", "yt"]
    assert await _found(client, '"deal trade"') == []
    assert await _found(client, '"quota was"') == ["yt"]
    assert sorted(await _found(client, "quota OR imports")) == ["ep1", "x1", "yt"]
    assert sorted(await _found(client, "dairy*: (quota)")) == ["ep1", "yt"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("transcribed")
async def test_search_returns_a_passage_holding_a_phrase_said_across_two_sentences(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """A phrase that runs from one sentence into the next is found and shown whole.

    The 40-second sentence fills the index's first chunk, so the phrase also
    runs across two chunks, neither of which holds it.
    """
    ep1 = await DownloadDatabase(core).get_download_by_id(SCHEDULED, "ep1")
    await store_captions(
        DownloadDatabase(core),
        path_manager,
        ep1,
        captions(
            (0, 40, "We talked about the open sea."),
            (40, 45, "Fid whatever was left came later."),
            (45, 50, "Nothing else."),
        ),
    )

    response = await client.get("/transcripts/search", params={"q": '"sea fid"'})

    assert response.status_code == 200
    [episode] = response.json()["episodes"]
    assert episode["download_id"] == "ep1"
    assert [(p["start"], p["text"]) for p in episode["passages"]] == [
        (
            "0:00",
            "We talked about the open sea. Fid whatever was left came later. "
            "Nothing else.",
        )
    ]


@pytest.mark.asyncio
@pytest.mark.usefixtures("transcribed")
async def test_search_narrows_by_feed_publish_day_and_speaker_and_says_how_many_match(
    client: httpx.AsyncClient,
) -> None:
    """Publish days are inclusive; captions name no speaker, so a speaker matches none."""
    capped = await client.get("/transcripts/search", params={"q": "dairy", "limit": 1})
    passage = (
        await client.get(
            "/transcripts/search", params={"q": "dairy", "feed_id": MANUAL}
        )
    ).json()["episodes"][0]["passages"][0]

    assert await _found(client, "dairy", feed_id=MANUAL) == ["x1"]
    assert await _found(client, "dairy", published_after="2026-11-11") == ["x1"]
    assert sorted(await _found(client, "dairy", published_before="2026-11-10")) == [
        "ep1",
        "yt",
    ]
    assert await _found(client, "dairy", speaker="nilay") == []
    assert (capped.json()["total"], capped.json()["truncated"]) == (
        3,
        "3 episodes match.",
    )
    assert len(capped.json()["episodes"]) == 1
    assert passage["source_url_at_start"] == (
        "https://x.com/dhh/status/1986415192780230665?s=46&t=0"
    )


@pytest.mark.asyncio
@pytest.mark.usefixtures("transcribed")
async def test_search_follows_a_transcript_that_changed_or_was_removed(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """A rewritten transcript is searched as it is now once synced, and a removed episode drops out at once."""
    assert "ep1" in await _found(client, "quota")
    ep1 = await DownloadDatabase(core).get_download_by_id(SCHEDULED, "ep1")
    await store_captions(
        DownloadDatabase(core),
        path_manager,
        ep1,
        captions((0, 5, "Now we only talk about cheese.")),
    )
    await transcript_index.sync()

    assert await _found(client, "cheese") == ["ep1"]
    assert await _found(client, "quota") == ["yt"]

    await client.delete(f"/feeds/{SCHEDULED}/downloads/ep1", params={"reason": "Gone."})

    assert await _found(client, "cheese") == []
    await transcript_index.sync()
    with closing(sqlite3.connect(path_manager.transcript_index_path)) as index:
        indexed = {row[0] for row in index.execute("SELECT download_id FROM episode")}
        orphans = [
            index.execute(
                f"SELECT count(*) FROM {table} "
                "WHERE episode_id NOT IN (SELECT id FROM episode)"
            ).fetchone()[0]
            for table in ("sentence", "chunk", "episode_speaker")
        ]
        [[chunks, chunk_texts, episodes, episode_texts]] = index.execute(
            "SELECT (SELECT count(*) FROM chunk), "
            "(SELECT count(*) FROM chunk_text_docsize), "
            "(SELECT count(*) FROM episode), "
            "(SELECT count(*) FROM episode_text_docsize)"
        )
    assert indexed == {"yt", "x1"}
    assert orphans == [0, 0, 0]
    assert (chunk_texts, episode_texts) == (chunks, episodes)


def _sentence(index: int, words: int) -> str:
    """Write a sentence of distinct words, numbered by its position."""
    return " ".join(f"s{index}w{i}" for i in range(words)) + "."


@pytest.mark.asyncio
async def test_read_transcript_returns_2000_words_and_reads_on_without_repeats(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """Sentences that start in the same second are never split between two reads."""
    ep1 = await DownloadDatabase(core).get_download_by_id(SCHEDULED, "ep1")
    cues = [(i * 10, i * 10 + 10, _sentence(i, 100)) for i in range(19)]
    # Two sentences in second 190: 1,950 words fit, 2,010 do not.
    cues += [(190, 190.4, _sentence(19, 50)), (190.4, 191, _sentence(20, 60))]
    cues += [(200 + i * 10, 210 + i * 10, _sentence(21 + i, 100)) for i in range(5)]
    await store_captions(DownloadDatabase(core), path_manager, ep1, captions(*cues))
    path = f"/feeds/{SCHEDULED}/downloads/ep1/transcript"

    first = (await client.get(path)).json()
    rest = (await client.get(path, params={"start": first["next_start"]})).json()
    window = (await client.get(path, params={"start": "0:15", "end": "0:30"})).json()

    assert (first["title"], first["duration"], first["transcript"]) == (
        "Episode One",
        "1:00",
        "source",
    )
    assert first["speakers"] == []
    assert [s["start"] for s in first["sentences"]] == [
        f"{i * 10 // 60}:{i * 10 % 60:02}" for i in range(19)
    ]
    assert first["next_start"] == "3:10"
    assert [s["text"].split()[0] for s in rest["sentences"]] == [
        f"s{i}w0" for i in range(19, 26)
    ]
    assert rest["sentences"][0] == {
        "start": "3:10",
        "end": "3:10",
        "speaker": None,
        "text": _sentence(19, 50),
    }
    assert rest["next_start"] is None
    assert [(s["start"], s["end"]) for s in window["sentences"]] == [
        ("0:10", "0:20"),
        ("0:20", "0:30"),
    ]
    assert window["next_start"] is None


@pytest.mark.asyncio
async def test_read_transcript_returns_a_moment_over_the_word_limit_whole(
    client: httpx.AsyncClient, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """Sentences that all start at one moment and pass 2,000 words come back together.

    Captions whose cues all start at zero would otherwise return the same
    page from every ``next_start``.
    """
    ep1 = await DownloadDatabase(core).get_download_by_id(SCHEDULED, "ep1")
    cues = [(0, 0, _sentence(i, 100)) for i in range(25)]
    cues += [(10, 20, _sentence(25, 100)), (20, 30, _sentence(26, 100))]
    await store_captions(DownloadDatabase(core), path_manager, ep1, captions(*cues))
    path = f"/feeds/{SCHEDULED}/downloads/ep1/transcript"

    first = (await client.get(path)).json()
    rest = (await client.get(path, params={"start": first["next_start"]})).json()

    assert [s["text"].split()[0] for s in first["sentences"]] == [
        f"s{i}w0" for i in range(25)
    ]
    assert first["next_start"] == "0:10"
    assert [s["text"].split()[0] for s in rest["sentences"]] == ["s25w0", "s26w0"]
    assert rest["next_start"] is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("transcribed")
@pytest.mark.parametrize(
    ("download_id", "params", "status_code", "sentence"),
    [
        ("ep3", {}, 409, "This episode has no transcript."),
        ("nope", {}, 404, f'No download "nope" in feed "{SCHEDULED}".'),
        (
            "ep1",
            {"start": "75"},
            422,
            'start is "75"; expected a time such as 1:13:30 or 4:05.',
        ),
        (
            "ep1",
            {"start": "1:00", "end": "0:30.5"},
            422,
            "end (0:30.5) is not after start (1:00); give a later end, or omit it.",
        ),
    ],
)
async def test_read_transcript_refuses_in_one_sentence(
    client: httpx.AsyncClient,
    download_id: str,
    params: dict[str, str],
    status_code: int,
    sentence: str,
) -> None:
    """An episode without a transcript, or a time in another form, is refused."""
    response = await client.get(
        f"/feeds/{SCHEDULED}/downloads/{download_id}/transcript", params=params
    )

    assert response.status_code == status_code
    assert response.json() == {"error": sentence}


@pytest.mark.asyncio
@pytest.mark.usefixtures("transcribed")
async def test_list_downloads_says_which_have_a_transcript(
    client: httpx.AsyncClient,
) -> None:
    """A download with stored captions has the source's transcript; one without has none."""
    response = await client.get(f"/feeds/{SCHEDULED}/downloads")

    assert {
        d["download_id"]: d["transcript"] for d in response.json()["downloads"]
    } == {
        "yt": "source",
        "ep3": "none",
        "ep2": "none",
        "ep1": "source",
    }


# --- Listing runs ---


@pytest.mark.asyncio
async def test_list_runs_filters_by_feed_and_kind_newest_first(
    client: httpx.AsyncClient,
) -> None:
    """Runs come back newest first, narrowed by every filter given."""
    sync = (await client.post(f"/feeds/{SCHEDULED}/sync", params={"wait": 5})).json()
    retry = (await client.post(f"/feeds/{SCHEDULED}/retry", params={"wait": 5})).json()
    other = (await client.post(f"/feeds/{MANUAL}/retry", params={"wait": 5})).json()

    every = (await client.get("/runs")).json()["runs"]
    retries = (
        await client.get("/runs", params={"feed_id": SCHEDULED, "kind": "retry"})
    ).json()["runs"]

    assert [r["run_id"] for r in every] == [
        other["run_id"],
        retry["run_id"],
        sync["run_id"],
    ]
    assert [r["run_id"] for r in retries] == [retry["run_id"]]


# --- Guide ---


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("params", "first_line"),
    [
        ({}, "# Operating anypod"),
        ({"topic": "filters"}, "# Filters in yt_args"),
        ({"topic": "patreon"}, "# Patreon feeds"),
        ({"topic": "sources"}, "# Sources"),
        ({"topic": "config"}, "# Config fields"),
    ],
)
async def test_guide_returns_the_main_guide_or_a_topic_as_markdown(
    client: httpx.AsyncClient, params: dict[str, str], first_line: str
) -> None:
    """Without a topic the guide is the main guide; each topic is its own page."""
    response = await client.get("/guide", params=params)

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/markdown; charset=utf-8"
    assert response.text.splitlines()[0] == first_line


@pytest.mark.asyncio
async def test_config_guide_describes_every_config_field_and_setting(
    client: httpx.AsyncClient,
) -> None:
    """The config topic carries the description of every field, and none is blank."""
    response = await client.get("/guide", params={"topic": "config"})

    fields = [
        *FeedConfig.model_fields.items(),
        *FeedMetadataOverrides.model_fields.items(),
        *(
            (name, field)
            for name, field in AppSettings.model_fields.items()
            if name != "feeds"
        ),
    ]
    undescribed = [
        name
        for name, field in fields
        if not field.description or field.description not in response.text
    ]
    assert undescribed == []
    lines = response.text.splitlines()
    assert (
        "- `max_errors` (default `3`): Attempts before a failing download is marked "
        "`ERROR` and left alone until retried."
    ) in lines
    assert "  - `metadata.title`: Podcast title" in lines


@pytest.mark.asyncio
async def test_config_guide_shows_each_default_in_a_form_the_config_accepts(
    client: httpx.AsyncClient,
) -> None:
    """A default the config topic shows, written back into feeds.yaml, is that default."""
    response = await client.get("/guide", params={"topic": "config"})

    shown = dict(
        re.findall(
            r"^- `(\w+)` \((?:`\w+`, )?default `([^`]+)`\)",
            response.text,
            re.MULTILINE,
        )
    )
    assert {"max_errors", "call_retention", "yt_dlp_update_freq"} <= set(shown)
    misread: list[str] = []
    for name, text in shown.items():
        value = yaml.safe_load(text)
        if name in FeedConfig.model_fields:
            field = FeedConfig.model_fields[name]
            config = FeedConfig.model_validate(
                {"url": "https://example.com/c", "schedule": "@daily", name: value}
            )
            read = getattr(config, name)
        else:
            field = AppSettings.model_fields[name]
            read = getattr(
                load_settings_from_text(f"{name}: {text}\nfeeds: {{}}\n"), name
            )
        if read != field.get_default(call_default_factory=True):
            misread.append(name)
    assert misread == []


# --- History ---


@pytest.mark.asyncio
async def test_events_filter_by_download_run_type_and_query_newest_first(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """GET /events narrows by every filter given and reports what the limit cut."""
    removed = await client.delete(
        f"/feeds/{SCHEDULED}/downloads/ep2", params={"reason": "A duplicate of ep1."}
    )
    sync = (await client.post(f"/feeds/{SCHEDULED}/sync", params={"wait": 5})).json()

    of_download = (await client.get("/events", params={"download_id": "ep2"})).json()
    of_run = (await client.get("/events", params={"run_id": sync["run_id"]})).json()
    by_type = (
        await client.get(
            "/events", params={"type": ["skipped", "run_started"], "limit": 1}
        )
    ).json()
    by_title = (await client.get("/events", params={"q": "episode two"})).json()

    assert removed.status_code == 200
    assert [(e["type"], e["detail"]) for e in of_download["events"]] == [
        ("skipped", {"reason": "A duplicate of ep1."})
    ]
    assert [e["type"] for e in of_run["events"]] == ["run_finished", "run_started"]
    assert [e["type"] for e in by_type["events"]] == ["run_started"]
    assert by_type["truncated"] == 1
    assert [e["download_id"] for e in by_title["events"]] == ["ep2"]


@pytest.mark.asyncio
async def test_events_and_calls_say_when_their_record_starts_whatever_the_filters(
    client: httpx.AsyncClient,
) -> None:
    """recorded_since is the oldest event or call held, and null before there is one."""
    no_calls_yet = (await client.get("/calls")).json()
    before = (await client.get("/events")).json()
    await client.delete(
        f"/feeds/{SCHEDULED}/downloads/ep2", params={"reason": "A duplicate of ep1."}
    )
    await client.post(f"/feeds/{SCHEDULED}/sync", params={"wait": 5})

    everything = (await client.get("/events")).json()
    of_nothing = (await client.get("/events", params={"type": "feed_purged"})).json()
    calls = (await client.get("/calls", params={"name": "GET /status"})).json()
    all_calls = (await client.get("/calls")).json()

    assert (before["recorded_since"], no_calls_yet["recorded_since"]) == (None, None)
    oldest_event = everything["events"][-1]
    assert oldest_event["type"] == "skipped"
    assert of_nothing["events"] == []
    assert of_nothing["recorded_since"] == oldest_event["at"]
    assert everything["recorded_since"] == oldest_event["at"]
    assert calls["calls"] == []
    assert calls["recorded_since"] == all_calls["calls"][-1]["at"]
    assert all_calls["calls"][-1]["name"] == "GET /calls"


@pytest.mark.asyncio
async def test_events_until_a_date_includes_that_whole_day(
    client: httpx.AsyncClient,
) -> None:
    """A date as until means the end of that day, so it includes today."""
    await client.delete(
        f"/feeds/{SCHEDULED}/downloads/ep2", params={"reason": "A duplicate of ep1."}
    )
    today = datetime.now(UTC).date()

    through_today = (
        await client.get("/events", params={"until": today.isoformat()})
    ).json()
    before_today = (
        await client.get(
            "/events",
            params={
                "until": datetime.combine(today, datetime.min.time(), UTC).isoformat()
            },
        )
    ).json()

    assert [e["type"] for e in through_today["events"]] == ["skipped"]
    assert before_today["events"] == []


@pytest.mark.parametrize(
    "feed_configs",
    [
        seeded_feed_configs()
        | {
            "fresh": FeedConfig.model_validate(
                {"url": "https://example.com/fresh", "schedule": "0 * * * *"}
            )
        }
    ],
)
@pytest.mark.asyncio
async def test_events_of_a_configured_feed_not_yet_set_up_are_readable(
    client: httpx.AsyncClient,
) -> None:
    """A feed in the config with no database row still has its refusals readable."""
    refused = await client.post("/feeds/fresh/sync")
    history = (await client.get("/events", params={"feed_id": "fresh"})).json()

    assert refused.status_code == 409
    assert [(e["type"], e["detail"]["operation"]) for e in history["events"]] == [
        ("request_rejected", "sync_feed")
    ]
