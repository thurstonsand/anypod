# pyright: reportPrivateUsage=false

"""Tests for the config and feed writes through the admin API and the MCP tools.

The config file, database, reconciler, run manager, scheduler and applier
are real. Only what reaches the network is faked: yt-dlp's feed discovery
and metadata, artwork downloads, and the work a sync does.
"""

import asyncio
from collections.abc import AsyncGenerator, Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from fastapi import FastAPI
from helpers.alembic import run_migrations
from helpers.downloads import seed_download
from helpers.sources import no_podcast_source
from helpers.transcription import idle_transcription_queue
import httpx
import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
import mcp_types as types
import pytest
import pytest_asyncio
from starlette.routing import Route

from anypod.clips import ClipLibrary
from anypod.config import ConfigStore, FeedConfig
from anypod.config.types import Editor, EditorModel, EditorProvider
from anypod.config_applier import ConfigApplier
from anypod.data_coordinator import DataCoordinator, Downloader, RunTracker
from anypod.db import (
    CallDatabase,
    ClipDatabase,
    ConfigRevisionDatabase,
    DownloadDatabase,
    EventDatabase,
    FeedDatabase,
    LayerDatabase,
    RunDatabase,
)
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import Download, DownloadStatus, Feed, SourceType
from anypod.editor import models as editor_models
from anypod.exceptions import RSSGenerationError, YtdlpApiError
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.file_manager import FileManager
from anypod.image_downloader import ImageDownloader
from anypod.manual_submission_service import ManualSubmissionService
from anypod.operations import Operations
from anypod.path_manager import PathManager
from anypod.run_manager import RunManager
from anypod.schedule import FeedScheduler
from anypod.server.errors import register_admin_error_handlers
from anypod.server.mcp import MCP_PATH, McpServer
from anypod.server.routers import admin, static
from anypod.sources import SourceSelector
from anypod.state_reconciler import StateReconciler
from anypod.transcripts import TranscriptIndex, TranscriptStore
from anypod.ytdlp_wrapper import YtdlpSource, YtdlpWrapper

CONFIG = """\
# Feeds anypod follows. Keep this comment.
defaults:
    max_errors: 3

feeds:
    # The Verge's weekly show
    vergecast:
        url: "https://example.com/vergecast"
        schedule: "0 * * * *"
        keep_last: 5 # trimmed for disk space

    picks:
        schedule: manual
        metadata:
            title: "Picks"
            category: "Arts > Books"
"""

BROKEN_URL = "https://example.com/broken"


def _fetched_feed(feed_id: str, source_url: str) -> Feed:
    return Feed(
        id=feed_id,
        is_enabled=True,
        source_type=SourceType.PLAYLIST,
        source_url=source_url,
        resolved_url=source_url,
        last_successful_sync=datetime(2005, 1, 1, tzinfo=UTC),
        title=f"Title of {feed_id}",
    )


@pytest.fixture
def unreachable() -> set[str]:
    """Feed URLs yt-dlp cannot read now, besides BROKEN_URL; a test edits it."""
    return set()


@pytest.fixture
def ytdlp_wrapper(unreachable: set[str]) -> MagicMock:
    """yt-dlp, answering for every feed URL except BROKEN_URL and the unreachable."""

    def check(feed_id: str, url: str) -> None:
        if url == BROKEN_URL or url in unreachable:
            raise YtdlpApiError("The source could not be listed.", feed_id=feed_id)

    async def discover(feed_id: str, url: str, cookies: Path | None) -> Any:
        check(feed_id, url)
        return SourceType.PLAYLIST, url

    async def fetch(*, feed_id: str, source_url: str, **_: Any) -> Feed:
        check(feed_id, source_url)
        return _fetched_feed(feed_id, source_url)

    wrapper = MagicMock(spec=YtdlpWrapper)
    wrapper.discover_feed_properties = AsyncMock(side_effect=discover)
    wrapper.fetch_playlist_metadata = AsyncMock(side_effect=fetch)
    wrapper.yt_dlp_version = AsyncMock(return_value="2026.11.01")
    return wrapper


@pytest.fixture
def env() -> dict[str, str]:
    """Environment variables the server boots with, beyond CONFIG_FILE."""
    return {}


@pytest.fixture
def config_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env: dict[str, str]
) -> Path:
    """feeds.yaml in a directory of its own, as the deployment mounts it."""
    path = tmp_path / "config" / "feeds.yaml"
    path.parent.mkdir()
    path.write_text(CONFIG, encoding="utf-8")
    monkeypatch.setenv("CONFIG_FILE", str(path))
    for name in ("LOG_LEVEL", "BASE_URL", "SERVER_PORT"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return path


@pytest.fixture
def coordinator() -> MagicMock:
    """The work of syncs, which records the config each sync ran with."""
    coordinator = MagicMock(spec=DataCoordinator)
    coordinator.synced_with = []

    async def sync(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, since: Any
    ) -> None:
        coordinator.synced_with.append((feed_id, feed_config))

    coordinator.sync = AsyncMock(side_effect=sync)
    return coordinator


class Server:
    """The pieces of a running server a test looks at."""

    def __init__(
        self,
        admin: httpx.AsyncClient,
        public: httpx.AsyncClient,
        store: ConfigStore,
        scheduler: FeedScheduler,
        applier: ConfigApplier,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        path_manager: PathManager,
        mcp_http: httpx2.AsyncClient,
    ) -> None:
        self.admin = admin
        self.public = public
        self.store = store
        self.scheduler = scheduler
        self.applier = applier
        self.feed_db = feed_db
        self.download_db = download_db
        self.path_manager = path_manager
        self._mcp_http = mcp_http

    def mcp(self) -> Client:
        """Return an MCP client for the server's MCP endpoint."""
        return Client(
            streamable_http_client(
                f"http://anypod.test{MCP_PATH}",
                http_client=self._mcp_http,
                terminate_on_close=False,
            ),
            mode="legacy",
        )


@pytest_asyncio.fixture
async def server(
    tmp_path: Path,
    config_path: Path,
    ytdlp_wrapper: MagicMock,
    coordinator: MagicMock,
) -> AsyncGenerator[Server]:
    """A server booted from CONFIG, with one downloaded episode and RSS for vergecast."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    store = ConfigStore.load()
    feed_db, download_db, run_db = (
        FeedDatabase(core),
        DownloadDatabase(core),
        RunDatabase(core),
    )
    revision_db = ConfigRevisionDatabase(core)
    path_manager = PathManager(tmp_path / "data", "http://anypod.test")
    file_manager = FileManager(path_manager)
    image_downloader = MagicMock(spec=ImageDownloader)
    image_downloader.download_feed_image_from_source = AsyncMock(return_value=None)
    image_downloader.download_feed_image_direct = AsyncMock(return_value=None)
    sources = SourceSelector(YtdlpSource(ytdlp_wrapper, None), no_podcast_source())
    reconciler = StateReconciler(
        file_manager,
        image_downloader,
        feed_db,
        download_db,
        sources,
        MagicMock(spec=Downloader),
        store,
    )
    feed_lock = asyncio.Semaphore(1)
    event_db = EventDatabase(core)
    run_manager = RunManager(run_db, event_db, coordinator, store, feed_lock)
    scheduler = FeedScheduler(store, run_manager, feed_lock)
    applier = ConfigApplier(
        store,
        revision_db,
        run_manager,
        run_db,
        feed_db,
        event_db,
        file_manager,
        reconciler,
        scheduler,
        coordinator,
    )
    await applier.record_boot()
    await applier.apply_boot()

    await seed_download(
        download_db,
        Download(
            feed_id="vergecast",
            id="ep1",
            source_url="https://example.com/ep1",
            title="Episode One",
            published=datetime(2026, 11, 1, tzinfo=UTC),
            ext="mp4",
            mime_type="video/mp4",
            filesize=4,
            duration=60,
            status=DownloadStatus.DOWNLOADED,
        ),
    )
    media = await path_manager.media_file_path("vergecast", "ep1", "mp4")
    media.parent.mkdir(parents=True, exist_ok=True)
    media.write_bytes(b"mp4!")
    (await path_manager.feed_xml_path("vergecast")).write_text("<rss>vergecast</rss>")

    app = FastAPI()
    app.include_router(admin.router)
    app.include_router(static.router)
    register_admin_error_handlers(app)
    app.state.file_manager = file_manager
    app.state.feed_database = feed_db
    app.state.download_database = download_db
    app.state.operations = Operations.create(
        config_store=store,
        feed_db=feed_db,
        download_db=download_db,
        run_db=run_db,
        event_db=event_db,
        call_db=CallDatabase(core),
        revision_db=revision_db,
        file_manager=file_manager,
        path_manager=path_manager,
        data_coordinator=coordinator,
        run_manager=run_manager,
        scheduler=scheduler,
        config_applier=applier,
        manual_submission_service=MagicMock(spec=ManualSubmissionService),
        ytdlp_wrapper=ytdlp_wrapper,
        sources=sources,
        transcript_store=TranscriptStore(path_manager, LayerDatabase(core)),
        transcript_index=TranscriptIndex(
            path_manager.transcript_index_path,
            TranscriptStore(path_manager, LayerDatabase(core)),
            download_db,
        ),
        layer_db=LayerDatabase(core),
        clip_db=ClipDatabase(core),
        clip_library=ClipLibrary(
            ClipDatabase(core),
            download_db,
            FeedDatabase(core),
            TranscriptStore(path_manager, LayerDatabase(core)),
            path_manager,
            FFmpeg(),
            FFProbe(),
        ),
        ffprobe=FFProbe(),
        transcription_queue=idle_transcription_queue(
            download_db, LayerDatabase(core), path_manager
        ),
        cookies_path=None,
    )
    mcp = McpServer(app.state.operations)
    app.router.routes.append(Route(MCP_PATH, endpoint=mcp.asgi_app))
    mcp_started, mcp_stop = asyncio.Event(), asyncio.Event()

    # mcp.run() enters a task group, which must exit in the task it was
    # entered in; fixture setup and teardown may run in different tasks.
    async def serve_mcp() -> None:
        async with mcp.run():
            mcp_started.set()
            await mcp_stop.wait()

    mcp_task = asyncio.create_task(serve_mcp())
    await mcp_started.wait()
    transport = httpx.ASGITransport(app=app)
    async with (
        httpx.AsyncClient(
            transport=transport, base_url="http://anypod.test/admin"
        ) as admin_client,
        httpx.AsyncClient(
            transport=transport, base_url="http://anypod.test"
        ) as public_client,
        httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as mcp_http,
    ):
        yield Server(
            admin_client,
            public_client,
            store,
            scheduler,
            applier,
            feed_db,
            download_db,
            path_manager,
            mcp_http,
        )
    mcp_stop.set()
    await mcp_task
    await run_manager.shutdown()
    await core.close()


def _states(status: dict[str, Any]) -> dict[str, str]:
    return {feed["feed_id"]: feed["state"] for feed in status["feeds"]}


def _save_like_an_editor(path: Path, text: str) -> None:
    """Write a new file and rename it over the old one, as vim and sed -i do."""
    temp = path.with_name(f".{path.name}.swp")
    temp.write_text(text, encoding="utf-8")
    temp.replace(path)


# --- Boot ---


@pytest.mark.asyncio
async def test_boot_applies_every_feed_and_schedules_its_boot_sync(
    server: Server,
) -> None:
    """Each configured feed gets a boot apply run; a scheduled feed's first sync is boot."""
    runs = (await server.admin.get("/runs", params={"kind": "apply"})).json()["runs"]
    revisions = (await server.admin.get("/config/revisions")).json()["revisions"]
    await server.applier.record_boot()
    after_restart = (await server.admin.get("/config/revisions")).json()["revisions"]

    assert sorted((r["feed_id"], r["trigger"], r["status"]) for r in runs) == [
        ("picks", "boot", "succeeded"),
        ("vergecast", "boot", "succeeded"),
    ]
    assert server.scheduler.get_scheduled_feed_ids() == ["vergecast"]
    assert server.scheduler._first_runs == {"vergecast": "boot"}
    assert [r["source"] for r in revisions] == ["boot"]
    assert len(after_restart) == 1


# --- Changing a feed ---


@pytest.mark.asyncio
async def test_get_feed_returns_the_effective_config_in_the_forms_the_file_takes(
    server: Server,
) -> None:
    """Values whose types are not plain JSON, such as a category, come back as config text."""
    response = await server.admin.get("/feeds/picks")

    assert response.status_code == 200
    feed = response.json()
    assert feed["config"]["schedule"] == "manual"
    assert feed["config"]["metadata"]["category"] == ["Arts > Books"]
    assert "enabled" in feed["from_defaults"]


@pytest.mark.asyncio
async def test_patch_changes_one_line_applies_it_and_the_next_sync_uses_it(
    server: Server, config_path: Path, coordinator: MagicMock
) -> None:
    """keep_last changes on its own line, the apply run succeeds, and a sync reads it."""
    response = await server.admin.patch(
        "/feeds/vergecast",
        params={"wait": 5},
        json={"set": {"keep_last": 9}, "reason": "keep more episodes"},
    )
    sync = await server.admin.post("/feeds/vergecast/sync", params={"wait": 5})

    assert response.status_code == 200
    body = response.json()
    assert config_path.read_text(encoding="utf-8") == CONFIG.replace(
        "keep_last: 5 #", "keep_last: 9 #"
    )
    assert body["diff"] == (
        "--- a/feeds.yaml\n"
        "+++ b/feeds.yaml\n"
        "@@ -7,7 +7,7 @@\n"
        "     vergecast:\n"
        '         url: "https://example.com/vergecast"\n'
        '         schedule: "0 * * * *"\n'
        "-        keep_last: 5 # trimmed for disk space\n"
        "+        keep_last: 9 # trimmed for disk space\n"
        " \n"
        "     picks:\n"
        "         schedule: manual\n"
    )
    assert body["previous_revision"] != body["revision"]
    assert body["revision"] == server.store.revision
    assert body["warnings"] == []
    assert (body["run"]["kind"], body["run"]["trigger"], body["run"]["status"]) == (
        "apply",
        "api",
        "succeeded",
    )
    assert body["run"]["config_revision"] == body["revision"]
    assert [
        (e["summary"], e["detail"])
        for e in body["run"]["events"]
        if e["type"] == "config_applied"
    ] == [
        (
            "Config took effect (api); changed: keep_last.",
            {
                "revision": body["revision"],
                "changed_keys": ["keep_last"],
                "source": "api",
            },
        )
    ]
    assert sync.json()["status"] == "succeeded"
    assert coordinator.synced_with[-1][1].keep_last == 9


@pytest.mark.asyncio
async def test_applies_queued_behind_a_sync_record_what_each_put_in_effect(
    server: Server, coordinator: MagicMock
) -> None:
    """Two writes waiting on a sync: the first apply puts both in effect, the second nothing."""
    gate = asyncio.Event()

    async def sync(*_: Any) -> None:
        await gate.wait()

    coordinator.sync.side_effect = sync
    syncing = (await server.admin.post("/feeds/vergecast/sync")).json()
    first = await server.admin.patch(
        "/feeds/vergecast", json={"set": {"metadata.title": "The Vergecast"}}
    )
    second = await server.admin.patch(
        "/feeds/vergecast", json={"set": {"keep_last": 9}}
    )
    gate.set()
    await server.admin.get(f"/runs/{syncing['run_id']}", params={"wait": 5})
    applied = [
        (
            await server.admin.get(
                f"/runs/{write.json()['run']['run_id']}", params={"wait": 5}
            )
        ).json()["events"]
        for write in (first, second)
    ]

    assert [
        [e["detail"] for e in events if e["type"] == "config_applied"]
        for events in applied
    ] == [
        [
            {
                "revision": second.json()["revision"],
                "changed_keys": ["keep_last", "metadata.title"],
                "source": "api",
            }
        ],
        [
            {
                "revision": second.json()["revision"],
                "changed_keys": [],
                "source": "api",
            }
        ],
    ]


@pytest.mark.asyncio
async def test_a_url_change_resets_the_cursor_and_records_why(server: Server) -> None:
    """The apply that resets the cursor for a new url records the move and its cause."""
    await server.feed_db.mark_sync_success(
        "vergecast", datetime(2026, 11, 20, tzinfo=UTC), None
    )

    response = await server.admin.patch(
        "/feeds/vergecast",
        params={"wait": 5},
        json={"set": {"url": "https://example.com/vergecast-new"}},
    )

    run = response.json()["run"]
    assert [(e["type"], e["detail"]) for e in run["events"]] == [
        ("run_finished", run["events"][0]["detail"]),
        (
            "config_applied",
            {
                "revision": response.json()["revision"],
                "changed_keys": ["url"],
                "source": "api",
            },
        ),
        (
            "cursor_moved",
            {
                "from": "2026-11-20T00:00:00+00:00",
                "to": "2005-01-01T00:00:00+00:00",
                "cause": "url_changed",
            },
        ),
        ("run_started", run["events"][-1]["detail"]),
    ]
    assert run["events"][2]["summary"] == (
        "Sync cursor reset from 2026-11-20 to 2005-01-01 because the feed's url "
        "changed, so the next sync reconsiders entries uploaded on or after "
        "2005-01-01."
    )


@pytest.mark.asyncio
async def test_a_metadata_change_rewrites_the_rss_of_a_manual_feed(
    server: Server, coordinator: MagicMock
) -> None:
    """A manual feed never syncs on its own, so the apply rewrites its RSS."""
    response = await server.admin.patch(
        "/feeds/picks",
        params={"wait": 5},
        json={"set": {"metadata.title": "Picks Weekly"}},
    )

    assert response.json()["run"]["status"] == "succeeded"
    coordinator.regenerate_rss.assert_awaited_once_with("picks")


@pytest.mark.asyncio
async def test_resending_a_write_whose_rss_rewrite_failed_rewrites_it(
    server: Server, coordinator: MagicMock
) -> None:
    """The row was updated before the RSS failed, so the retry finds it unchanged and still rewrites."""
    coordinator.regenerate_rss.side_effect = [RSSGenerationError("disk full"), None]
    edit = {"set": {"metadata.title": "Picks Weekly"}}

    failed = await server.admin.patch("/feeds/picks", params={"wait": 5}, json=edit)
    retried = await server.admin.patch("/feeds/picks", params={"wait": 5}, json=edit)

    assert failed.json()["run"]["status"] == "failed"
    assert retried.json()["run"]["status"] == "succeeded"
    assert coordinator.regenerate_rss.await_count == 2
    assert _states((await server.admin.get("/status")).json())["picks"] == "active"


@pytest.mark.asyncio
async def test_put_adds_a_feed_with_its_comment_and_schedules_it(
    server: Server, config_path: Path
) -> None:
    """A new feed's block is written as given, set up, and given a scheduled job."""
    block = '# Added by the API\nurl: "https://example.com/decoder"\nschedule: "0 6 * * *"\nkeep_last: 3\n'

    response = await server.admin.put(
        "/feeds/decoder", params={"wait": 5}, json={"yaml": block}
    )
    status = (await server.admin.get("/status")).json()
    feed = (await server.admin.get("/feeds/decoder")).json()

    assert response.status_code == 200
    assert config_path.read_text(encoding="utf-8").endswith(
        '\n    decoder:\n        # Added by the API\n        url: "https://example.com/decoder"\n'
        '        schedule: "0 6 * * *"\n        keep_last: 3\n'
    )
    assert response.json()["run"]["status"] == "succeeded"
    assert _states(status)["decoder"] == "active"
    assert "decoder" in server.scheduler.get_scheduled_feed_ids()
    assert server.scheduler._first_runs["decoder"] == "api"
    assert feed["yaml"] == block
    assert feed["config"]["keep_last"] == 3
    assert feed["config"]["schedule"] == "0 6 * * *"
    assert feed["config"]["max_errors"] == 3
    assert "max_errors" in feed["from_defaults"]
    assert feed["title"] == "Title of decoder"
    assert [run["kind"] for run in feed["recent_runs"]] == ["apply"]


@pytest.mark.asyncio
async def test_put_with_config_writes_the_object_as_the_block(
    server: Server, config_path: Path
) -> None:
    """A config object becomes the feed's block, replacing its comments."""
    response = await server.admin.put(
        "/feeds/vergecast",
        params={"wait": 5},
        json={
            "config": {"url": "https://example.com/vergecast", "schedule": "0 2 * * *"}
        },
    )

    assert response.status_code == 200
    assert (
        "    vergecast:\n        url: https://example.com/vergecast\n        schedule: 0 2 * * *\n\n"
        in config_path.read_text(encoding="utf-8")
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "path", "body", "sentence"),
    [
        (
            "PATCH",
            "/feeds/vergecast",
            {"set": {"keep_last": 0}},
            "feeds.vergecast.keep_last is 0; the minimum is 1.",
        ),
        (
            "PATCH",
            "/feeds/vergecast",
            {"set": {"kep_last": 9}},
            "kep_last is not a feed setting. Settings: enabled, url, yt_args, "
            "schedule, keep_last, since, max_errors, transcript_lang, "
            "transcript_source_priority, transcribe, remember_spellings, editor, "
            "download_delay, "
            "media_conversion, "
            "embed_thumbnail, metadata.",
        ),
        (
            "PATCH",
            "/feeds/vergecast",
            {},
            "The edit is empty. Send set, unset or yaml.",
        ),
        (
            "PUT",
            "/feeds/vergecast",
            {"yaml": "keep_last: 2\n", "config": {"keep_last": 2}},
            "Send exactly one of yaml and config.",
        ),
        (
            "PATCH",
            "/config",
            {"section": "settings", "set": {"log_levle": "DEBUG"}},
            None,
        ),
    ],
)
async def test_invalid_edits_are_refused_in_anypods_words(
    server: Server,
    config_path: Path,
    method: str,
    path: str,
    body: dict[str, Any],
    sentence: str | None,
) -> None:
    """An edit that would not validate names the field and leaves the file alone."""
    response = await server.admin.request(method, path, json=body)

    assert response.status_code == 422
    if sentence is not None:
        assert response.json() == {"error": sentence}
    else:
        assert response.json()["error"].startswith(
            "log_levle is not a server setting. Settings: "
        )
    assert config_path.read_text(encoding="utf-8") == CONFIG


# --- Retiring, restoring and purging a feed ---


@pytest.mark.asyncio
async def test_retire_keeps_downloads_and_rss_and_adding_the_block_back_restores_it(
    server: Server, config_path: Path
) -> None:
    """A retired feed stops syncing but is still served; its block back restores it."""
    removed = await server.admin.delete(
        "/feeds/vergecast", params={"reason": "taking a break", "wait": 5}
    )
    retired_text = config_path.read_text(encoding="utf-8")
    retired_status = (await server.admin.get("/status")).json()
    rss = await server.public.get("/feeds/vergecast.xml")
    media = await server.public.get("/media/vergecast/ep1.mp4")
    episode = await server.download_db.get_download_by_id("vergecast", "ep1")
    retired_scheduled = server.scheduler.is_scheduled("vergecast")

    restored = await server.admin.patch(
        "/feeds/vergecast",
        params={"wait": 5},
        json={"set": {"url": "https://example.com/vergecast", "schedule": "0 * * * *"}},
    )
    restored_status = (await server.admin.get("/status")).json()

    assert removed.status_code == 200
    assert "vergecast:" not in retired_text
    assert "# The Verge's weekly show" in retired_text
    assert removed.json()["purged"] is None
    assert removed.json()["run"]["status"] == "succeeded"
    assert [e["type"] for e in removed.json()["run"]["events"]] == [
        "run_finished",
        "feed_retired",
        "run_started",
    ]
    assert _states(retired_status)["vergecast"] == "retired"
    assert (rss.status_code, rss.text) == (200, "<rss>vergecast</rss>")
    assert (media.status_code, media.content) == (200, b"mp4!")
    assert episode.status == DownloadStatus.DOWNLOADED
    assert retired_scheduled is False
    assert restored.json()["run"]["status"] == "succeeded"
    assert [
        e["summary"]
        for e in restored.json()["run"]["events"]
        if e["type"] == "config_applied"
    ] == ["Config took effect (api) for a feed that had no config in effect."]
    assert _states(restored_status)["vergecast"] == "active"
    assert server.scheduler.is_scheduled("vergecast")
    assert (
        await server.download_db.get_download_by_id("vergecast", "ep1")
    ).status == DownloadStatus.DOWNLOADED


@pytest.mark.asyncio
async def test_removing_a_paused_feed_records_its_retirement(server: Server) -> None:
    """A feed paused with enabled: false and then removed is retired in its history."""
    await server.admin.patch(
        "/feeds/vergecast", params={"wait": 5}, json={"set": {"enabled": False}}
    )

    removed = await server.admin.delete("/feeds/vergecast", params={"wait": 5})

    assert [e["type"] for e in removed.json()["run"]["events"]] == [
        "run_finished",
        "feed_retired",
        "run_started",
    ]


@pytest.mark.asyncio
async def test_a_removal_queued_behind_another_apply_is_recorded_once(
    server: Server, coordinator: MagicMock
) -> None:
    """An apply that already finds the feed gone retires it; the removal's own apply adds nothing."""
    gate = asyncio.Event()

    async def sync(*_: Any) -> None:
        await gate.wait()

    coordinator.sync.side_effect = sync
    syncing = (await server.admin.post("/feeds/vergecast/sync")).json()
    await server.admin.patch("/feeds/vergecast", json={"set": {"keep_last": 9}})
    removed = await server.admin.delete("/feeds/vergecast")
    gate.set()
    await server.admin.get(f"/runs/{syncing['run_id']}", params={"wait": 5})
    await server.admin.get(
        f"/runs/{removed.json()['run']['run_id']}", params={"wait": 5}
    )

    history = (
        await server.admin.get(
            "/events", params={"feed_id": "vergecast", "type": "feed_retired"}
        )
    ).json()
    assert len(history["events"]) == 1


@pytest.mark.asyncio
async def test_purge_deletes_a_feed_for_good_and_works_once_retired(
    server: Server, config_path: Path
) -> None:
    """Retiring twice is refused; purging the retired feed deletes everything of it."""
    await server.admin.delete("/feeds/vergecast", params={"wait": 5})
    again = await server.admin.delete("/feeds/vergecast")
    revision_before_purge = server.store.revision

    purged = await server.admin.delete(
        "/feeds/vergecast", params={"purge": "true", "wait": 5}
    )
    status = (await server.admin.get("/status")).json()
    rss = await server.public.get("/feeds/vergecast.xml")
    feed = await server.admin.get("/feeds/vergecast")
    history = (await server.admin.get("/events", params={"limit": 200})).json()

    assert again.status_code == 409
    assert again.json() == {
        "error": 'Feed "vergecast" is already retired: it is not in feeds.yaml. '
        "Remove it with purge to delete its data for good."
    }
    assert purged.status_code == 200
    body = purged.json()
    assert (body["revision"], body["previous_revision"], body["diff"]) == (
        revision_before_purge,
        revision_before_purge,
        "",
    )
    assert body["purged"] == {"downloads": 1, "files": 2}
    assert body["run"]["status"] == "succeeded"
    assert [
        (e["type"], e["run_id"], e["detail"])
        for e in history["events"]
        if e["feed_id"] == "vergecast"
    ] == [
        ("run_finished", body["run"]["run_id"], history["events"][0]["detail"]),
        ("feed_purged", body["run"]["run_id"], {"downloads": 1, "files": 2}),
    ]
    assert "vergecast" not in _states(status)
    assert rss.status_code == 404
    assert feed.status_code == 404
    assert not (server.path_manager.base_data_dir / "vergecast").exists()


@pytest.mark.asyncio
async def test_a_purged_feeds_remaining_events_are_read_by_its_feed_id(
    server: Server,
) -> None:
    """Only feed_purged outlives a purge; a feed ID nothing knows is still refused."""
    await server.admin.delete("/feeds/vergecast", params={"purge": "true", "wait": 5})

    history = await server.admin.get("/events", params={"feed_id": "vergecast"})
    async with server.mcp() as client:
        by_mcp = await client.call_tool("get_history", {"feed_id": "vergecast"})
    mistyped = await server.admin.get("/events", params={"feed_id": "vergecst"})

    assert history.status_code == 200
    assert "feed_purged" in [e["type"] for e in history.json()["events"]]
    assert by_mcp.structured_content["events"] == history.json()["events"]
    assert mistyped.status_code == 404
    assert mistyped.json() == {"error": 'No feed "vergecst". Feeds: picks.'}


@pytest.mark.asyncio
async def test_purge_of_a_configured_feed_retires_and_deletes_it_in_one_call(
    server: Server, config_path: Path
) -> None:
    """Purge on a feed still in the file removes its block and its data."""
    response = await server.admin.delete(
        "/feeds/vergecast", params={"purge": "true", "wait": 5}
    )

    assert response.status_code == 200
    assert response.json()["purged"] == {"downloads": 1, "files": 2}
    assert "vergecast:" not in config_path.read_text(encoding="utf-8")
    assert "vergecast" not in _states((await server.admin.get("/status")).json())


# --- Apply failures ---


VERGECAST_URL = "https://example.com/vergecast"


async def _feed_status(server: Server, feed_id: str) -> dict[str, Any]:
    status = (await server.admin.get("/status")).json()
    return {feed["feed_id"]: feed for feed in status["feeds"]}[feed_id]


async def _event_types(server: Server, run_id: str) -> list[str]:
    history = (await server.admin.get("/events", params={"limit": 200})).json()
    return [e["type"] for e in reversed(history["events"]) if e["run_id"] == run_id]


@pytest_asyncio.fixture
async def failed_boot(server: Server, unreachable: set[str]) -> None:
    """A boot while vergecast's source cannot be read."""
    unreachable.add(VERGECAST_URL)
    await server.applier.apply_boot()


@pytest.mark.asyncio
@pytest.mark.usefixtures("failed_boot")
async def test_a_boot_whose_source_fails_leaves_the_feed_scheduled(
    server: Server,
) -> None:
    """The feed shows apply_failed and keeps its job, so its schedule retries it."""
    vergecast = await _feed_status(server, "vergecast")

    assert (vergecast["state"], vergecast["error"]) == (
        "apply_failed",
        "The source could not be listed.",
    )
    assert server.scheduler.is_scheduled("vergecast")


@pytest.mark.asyncio
@pytest.mark.usefixtures("failed_boot")
async def test_a_scheduled_run_applies_then_syncs_once_the_source_works(
    server: Server, unreachable: set[str], coordinator: MagicMock
) -> None:
    """The run takes the config, writes config_applied, and goes on to sync."""
    unreachable.clear()
    syncs_before = len(coordinator.synced_with)

    run = await server.scheduler._sync_feed("vergecast")

    assert (run.kind, run.status) == ("sync", "succeeded")
    assert len(coordinator.synced_with) - syncs_before == 1
    assert await _event_types(server, run.id) == [
        "run_started",
        "config_applied",
        "run_finished",
    ]
    vergecast = await _feed_status(server, "vergecast")
    assert (vergecast["state"], vergecast["error"]) == ("active", None)
    assert server.scheduler.is_scheduled("vergecast")


@pytest.mark.asyncio
@pytest.mark.usefixtures("failed_boot")
async def test_a_run_while_the_source_still_fails_ends_failed_and_stays_scheduled(
    server: Server, coordinator: MagicMock
) -> None:
    """The run fails with the apply's error and does not sync on the untaken config."""
    syncs_before = len(coordinator.synced_with)

    run = await server.scheduler._sync_feed("vergecast")

    assert run.status == "failed"
    assert [error.message for error in run.errors] == [
        "The source could not be listed."
    ]
    assert len(coordinator.synced_with) == syncs_before
    assert "config_applied" not in await _event_types(server, run.id)
    assert (await _feed_status(server, "vergecast"))["state"] == "apply_failed"
    assert server.scheduler.is_scheduled("vergecast")


@pytest.mark.asyncio
@pytest.mark.parametrize("adapter", ["rest", "mcp"])
@pytest.mark.usefixtures("failed_boot")
async def test_sync_feed_on_an_apply_failed_feed_starts_a_run(
    server: Server, unreachable: set[str], adapter: str
) -> None:
    """sync_feed is not refused: its run applies the config, then syncs."""
    unreachable.clear()

    if adapter == "rest":
        run = (
            await server.admin.post("/feeds/vergecast/sync", params={"wait": 5})
        ).json()
    else:
        async with server.mcp() as client:
            result = await client.call_tool("sync_feed", {"feed_id": "vergecast"})
        run = result.structured_content

    assert (run["kind"], run["status"]) == ("sync", "succeeded")
    assert (await _feed_status(server, "vergecast"))["state"] == "active"


@pytest.mark.asyncio
async def test_sync_feed_sets_up_a_new_feed_whose_first_apply_failed(
    server: Server, unreachable: set[str]
) -> None:
    """A feed added while its source is down has no row; its sync applies and sets it up."""
    unreachable.add("https://example.com/decoder")
    added = await server.admin.patch(
        "/feeds/decoder",
        params={"wait": 5},
        json={"set": {"url": "https://example.com/decoder", "schedule": "0 6 * * *"}},
    )
    failed_state = (await _feed_status(server, "decoder"))["state"]
    unreachable.clear()

    sync = (await server.admin.post("/feeds/decoder/sync", params={"wait": 5})).json()

    assert added.json()["run"]["status"] == "failed"
    assert failed_state == "apply_failed"
    assert (sync["kind"], sync["status"]) == ("sync", "succeeded")
    decoder = await _feed_status(server, "decoder")
    assert (decoder["state"], decoder["title"]) == ("active", "Title of decoder")
    assert server.scheduler.is_scheduled("decoder")


@pytest.mark.asyncio
async def test_a_manual_feed_whose_apply_failed_is_applied_by_its_next_run(
    server: Server, coordinator: MagicMock
) -> None:
    """A manual feed has no schedule to retry it; a requested run applies it."""
    coordinator.regenerate_rss.side_effect = [RSSGenerationError("disk full"), None]
    failed = await server.admin.patch(
        "/feeds/picks",
        params={"wait": 5},
        json={"set": {"metadata.title": "Picks Weekly"}},
    )
    failed_state = (await _feed_status(server, "picks"))["state"]

    retry = (await server.admin.post("/feeds/picks/retry", params={"wait": 5})).json()

    assert failed.json()["run"]["status"] == "failed"
    assert failed_state == "apply_failed"
    assert (retry["kind"], retry["status"]) == ("retry", "succeeded")
    assert "config_applied" in await _event_types(server, retry["run_id"])
    assert coordinator.regenerate_rss.await_count == 2
    picks = await _feed_status(server, "picks")
    assert (picks["state"], picks["title"]) == ("active", "Picks Weekly")
    assert not server.scheduler.is_scheduled("picks")


@pytest.mark.asyncio
async def test_a_failed_apply_of_a_new_url_with_a_lower_keep_last_prunes_nothing(
    server: Server, coordinator: MagicMock
) -> None:
    """A sync on the untaken config would archive by keep_last 1 on the old source."""
    syncs_before = len(coordinator.synced_with)
    failed = await server.admin.patch(
        "/feeds/vergecast",
        params={"wait": 5},
        json={"set": {"url": BROKEN_URL, "keep_last": 1}},
    )
    sync = (await server.admin.post("/feeds/vergecast/sync", params={"wait": 5})).json()
    downloads = (await server.admin.get("/feeds/vergecast")).json()["downloads"]

    assert failed.json()["run"]["status"] == "failed"
    assert (sync["status"], len(coordinator.synced_with)) == ("failed", syncs_before)
    assert downloads["archived"] == 0
    assert (await _feed_status(server, "vergecast"))["state"] == "apply_failed"
    assert server.scheduler.is_scheduled("vergecast")


# --- The config as a whole ---


@pytest.mark.asyncio
async def test_get_config_reads_the_file_its_settings_and_earlier_revisions(
    server: Server,
) -> None:
    """The config names every setting, lists revisions, and reads an earlier one."""
    boot_revision = server.store.revision
    await server.admin.patch(
        "/feeds/vergecast",
        json={"set": {"keep_last": 9}, "reason": "keep more episodes"},
    )

    config = (await server.admin.get("/config")).json()
    raw = await server.admin.get("/config", headers={"Accept": "application/yaml"})
    earlier = (
        await server.admin.get("/config", params={"revision": boot_revision})
    ).json()
    unknown = await server.admin.get("/config", params={"revision": "abc123"})
    revisions = (await server.admin.get("/config/revisions")).json()

    assert config["revision"] == server.store.revision
    assert (config["status"], config["error"], config["writable"]) == ("ok", None, True)
    assert config["defaults"] == {"max_errors": 3}
    log_level = {s["name"]: s for s in config["settings"]}["log_level"]
    assert (log_level["source"], log_level["restart_required"]) == ("default", True)
    assert raw.headers["content-type"] == "application/yaml"
    assert raw.headers["etag"] == f'"{server.store.revision}"'
    assert raw.text == server.store.text
    assert (earlier["revision"], earlier["yaml"]) == (boot_revision, CONFIG)
    assert unknown.status_code == 404
    assert [(r["source"], r["reason"]) for r in revisions["revisions"]] == [
        ("api", "keep more episodes"),
        ("boot", None),
    ]
    assert [(r["source"], r["reason"]) for r in config["revisions"]] == [
        ("api", "keep more episodes"),
        ("boot", None),
    ]


@pytest.mark.asyncio
async def test_patch_defaults_applies_every_feed_they_reach(server: Server) -> None:
    """A default every feed inherits starts one apply run per feed."""
    response = await server.admin.patch(
        "/config",
        params={"wait": 5},
        json={"section": "defaults", "set": {"max_errors": 5}},
    )

    body = response.json()
    assert response.status_code == 200
    assert [(run["feed_id"], run["status"]) for run in body["runs"]] == [
        ("picks", "succeeded"),
        ("vergecast", "succeeded"),
    ]
    assert (body["restart_required"], body["shadowed_by_env"]) == ([], [])
    assert server.store.feeds["vergecast"].max_errors == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("env", [{"BASE_URL": "http://from-env.test"}])
async def test_patch_settings_reports_restart_required_and_env_shadowing(
    server: Server, config_path: Path
) -> None:
    """A server setting waits for a restart; one an env var sets has no effect."""
    response = await server.admin.patch(
        "/config",
        json={
            "section": "settings",
            "set": {"log_level": "DEBUG", "base_url": "http://from-yaml.test"},
        },
    )
    status = (await server.admin.get("/status")).json()

    body = response.json()
    assert response.status_code == 200
    assert body["runs"] == []
    assert body["restart_required"] == ["log_level"]
    assert body["shadowed_by_env"] == ["base_url"]
    assert status["config"]["restart_required"] == ["log_level"]
    assert config_path.read_text(encoding="utf-8") == CONFIG.replace(
        "comment.\ndefaults:",
        "comment.\nlog_level: DEBUG\nbase_url: http://from-yaml.test\n\ndefaults:",
    )


async def _null_history_retention(server: Server, interface: str) -> dict[str, Any]:
    """Write history_retention as null through one interface; return the result."""
    if interface == "patch":
        response = await server.admin.patch(
            "/config",
            json={"section": "settings", "set": {"history_retention": None}},
        )
        return response.json()
    if interface == "put":
        response = await server.admin.put(
            "/config",
            content=f"history_retention: null\n{server.store.text}".encode(),
            headers={"Content-Type": "application/yaml"},
        )
        return response.json()
    async with server.mcp() as client:
        result = await client.call_tool(
            "set_config",
            {
                "section": "settings",
                "reason": "Keep the history forever.",
                "set": {"history_retention": None},
            },
        )
    return result.structured_content


@pytest.mark.asyncio
@pytest.mark.parametrize("interface", ["patch", "put", "mcp"])
async def test_a_setting_written_as_null_reports_the_restart_it_needs(
    server: Server, interface: str
) -> None:
    """A null overrides a setting's default, so the write needs a restart."""
    result = await _null_history_retention(server, interface)
    status = (await server.admin.get("/status")).json()

    assert result["restart_required"] == ["history_retention"]
    assert status["config"]["restart_required"] == ["history_retention"]


@pytest.mark.asyncio
async def test_put_config_replaces_the_file_and_applies_what_changed(
    server: Server, config_path: Path
) -> None:
    """A whole-file replace applies the feeds it added, removed or changed."""
    text = CONFIG.replace("keep_last: 5", "keep_last: 2").replace(
        '    picks:\n        schedule: manual\n        metadata:\n            title: "Picks"\n'
        '            category: "Arts > Books"\n',
        "",
    )

    response = await server.admin.put(
        "/config",
        params={"wait": 5, "reason": "trim"},
        content=text.encode(),
        headers={"Content-Type": "application/yaml"},
    )

    assert response.status_code == 200
    assert config_path.read_text(encoding="utf-8") == text
    assert [(run["feed_id"], run["status"]) for run in response.json()["runs"]] == [
        ("picks", "succeeded"),
        ("vergecast", "succeeded"),
    ]
    assert _states((await server.admin.get("/status")).json())["picks"] == "retired"


# --- The file on disk ---


@pytest.mark.asyncio
async def test_hand_edits_apply_with_source_file_and_an_invalid_save_is_held_back(
    server: Server, config_path: Path
) -> None:
    """A valid save applies as a file revision; an invalid one keeps the last good config."""
    watch = asyncio.create_task(server.applier.watch(timedelta(milliseconds=10)))
    try:
        _save_like_an_editor(
            config_path, CONFIG.replace("keep_last: 5", "keep_last: 4")
        )
        # The revision is recorded before its apply run is created, so wait
        # for the run itself.
        async with asyncio.timeout(5):
            while (
                applied := (
                    await server.admin.get("/runs", params={"kind": "apply"})
                ).json()
            )["runs"][0]["trigger"] != "file":
                await asyncio.sleep(0.01)
        revision = (await server.admin.get("/config/revisions")).json()["revisions"][0]

        _save_like_an_editor(
            config_path, CONFIG.replace("keep_last: 5", "keep_last: x")
        )
        async with asyncio.timeout(5):
            while (status := (await server.admin.get("/status")).json())["config"][
                "status"
            ] != "invalid_on_disk":
                await asyncio.sleep(0.01)
        refused = await server.admin.patch(
            "/feeds/vergecast", json={"set": {"keep_last": 7}}
        )
        held_keep_last = server.store.feeds["vergecast"].keep_last

        _save_like_an_editor(
            config_path, CONFIG.replace("keep_last: 5", "keep_last: 6")
        )
        async with asyncio.timeout(5):
            while server.store.feeds["vergecast"].keep_last != 6:
                await asyncio.sleep(0.01)
        recovered = (await server.admin.get("/status")).json()
    finally:
        watch.cancel()

    newest = applied["runs"][0]
    assert (newest["feed_id"], newest["trigger"]) == ("vergecast", "file")
    assert revision["source"] == "file"
    assert (
        status["config"]["error"]
        == 'feeds.vergecast.keep_last is "x"; expected an integer.'
    )
    assert refused.status_code == 409
    assert held_keep_last == 4
    assert recovered["config"]["status"] == "ok"


@pytest.mark.asyncio
async def test_an_invalid_file_on_disk_blocks_edits_until_replaced_whole(
    server: Server, config_path: Path
) -> None:
    """While the file is invalid the last good config runs, edits are refused, and PUT fixes it."""
    config_path.write_text(CONFIG.replace("keep_last: 5", "keep_last: 0"))

    refused = await server.admin.patch(
        "/feeds/vergecast", json={"set": {"keep_last": 7}}
    )
    status = (await server.admin.get("/status")).json()
    replaced = await server.admin.put(
        "/config", content=CONFIG.replace("keep_last: 5", "keep_last: 7").encode()
    )
    recovered = (await server.admin.get("/status")).json()

    assert refused.status_code == 409
    assert refused.json()["error"].endswith(
        "feeds.vergecast.keep_last is 0; the minimum is 1. Fix the file, or replace it whole."
    )
    assert status["config"]["status"] == "invalid_on_disk"
    assert (
        status["config"]["error"] == "feeds.vergecast.keep_last is 0; the minimum is 1."
    )
    assert server.store.feeds["vergecast"].keep_last == 7
    assert replaced.status_code == 200
    assert (recovered["config"]["status"], recovered["config"]["error"]) == ("ok", None)


@pytest.mark.asyncio
async def test_a_read_only_config_directory_is_reported_and_refuses_writes(
    server: Server, config_path: Path, tmp_path: Path
) -> None:
    """A store that cannot rename into the directory says so and names the fix."""
    config_path.parent.chmod(0o555)
    try:
        if os.access(config_path.parent, os.W_OK):
            pytest.skip("permissions do not bind this user, such as root")
        store = ConfigStore.load()
    finally:
        config_path.parent.chmod(0o755)
    server.store._writable = store.writable

    status = (await server.admin.get("/status")).json()
    refused = await server.admin.patch(
        "/feeds/vergecast", json={"set": {"keep_last": 7}}
    )

    assert status["config"]["writable"] is False
    assert refused.status_code == 409
    assert refused.json() == {
        "error": f"anypod cannot replace {config_path}. It writes the config by "
        "renaming a new file into place, which needs the file's directory mounted "
        f"read-write, such as ./config:{config_path.parent}, rather than the file "
        "on its own."
    }


# --- The MCP tools ---


@pytest.mark.asyncio
async def test_the_config_tools_write_as_mcp_with_their_reason(
    server: Server, config_path: Path
) -> None:
    """Each write records source mcp and its reason; a null inside set is a value."""
    async with server.mcp() as client:
        feed = await client.call_tool("get_feed", {"feed_id": "vergecast"})
        changed = await client.call_tool(
            "set_feed",
            {
                "feed_id": "vergecast",
                "reason": "Keep every episode.",
                "set": {"keep_last": None},
                "yaml": None,
            },
        )
        defaults = await client.call_tool(
            "set_config",
            {
                "section": "defaults",
                "reason": "Allow more attempts.",
                "set": {"max_errors": 5},
            },
        )
        removed = await client.call_tool(
            "remove_feed",
            {"feed_id": "picks", "reason": "Not listened to.", "purge": True},
        )
        config = await client.call_tool("get_config", {})

    assert feed.structured_content["yaml"] == (
        'url: "https://example.com/vergecast"\nschedule: "0 * * * *"\n'
        "keep_last: 5 # trimmed for disk space\n"
    )
    assert "keep_last: null # trimmed for disk space" in config_path.read_text(
        encoding="utf-8"
    )
    assert server.store.feeds["vergecast"].keep_last is None
    assert (
        changed.structured_content["run"]["kind"],
        changed.structured_content["run"]["trigger"],
        changed.structured_content["run"]["status"],
    ) == ("apply", "mcp", "succeeded")
    assert [run["trigger"] for run in defaults.structured_content["runs"]] == [
        "mcp",
        "mcp",
    ]
    assert removed.structured_content["purged"] == {"downloads": 0, "files": 0}
    assert "picks" not in server.store.feeds
    assert [
        (r["source"], r["reason"]) for r in config.structured_content["revisions"]
    ] == [
        ("mcp", "Not listened to."),
        ("mcp", "Allow more attempts."),
        ("mcp", "Keep every episode."),
        ("boot", None),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "arguments", "outcome", "sentence"),
    [
        (
            "set_feed",
            {"feed_id": "vergecast", "set": {"keep_last": 9}},
            "invalid_arguments",
            "reason is required. Parameters: feed_id, reason, set, unset, yaml.",
        ),
        (
            "set_feed",
            {
                "feed_id": "vergecast",
                "reason": "Both forms.",
                "set": {"keep_last": 9},
                "yaml": "keep_last: 9\n",
            },
            "invalid_arguments",
            "yaml cannot be combined with set or unset. Send the whole block as "
            "yaml, or only set and unset.",
        ),
        (
            "set_config",
            {"section": "feeds", "reason": "Wrong section.", "set": {"a": 1}},
            "invalid_arguments",
            'section is "feeds"; expected one of defaults or settings.',
        ),
        (
            "get_config",
            {"revision": "abc123"},
            "refused",
            'No revision "abc123" of feeds.yaml is recorded. The config\'s '
            "revisions list the most recent ones.",
        ),
    ],
)
async def test_a_refused_config_tool_call_changes_nothing(
    server: Server,
    config_path: Path,
    name: str,
    arguments: dict[str, Any],
    outcome: str,
    sentence: str,
) -> None:
    """The caller gets anypod's sentence, and feeds.yaml is left as it was."""
    async with server.mcp() as client:
        result = await client.call_tool(name, arguments)
        calls = await client.call_tool("list_calls", {"name": name})

    assert result.is_error
    assert result.content == [types.TextContent(text=sentence)]
    [call] = calls.structured_content["calls"]
    assert (call["outcome"], call["error"]) == (outcome, sentence)
    assert config_path.read_text(encoding="utf-8") == CONFIG


class _FakeOpenAI(BaseHTTPRequestHandler):
    """Answers OpenAI's model lookup: gpt-6.2-sol exists, gpt-slow takes 2 s to say it does not, gpt-broke is refused for want of credit, nothing else exists.

    ``/v1/models`` lists gpt-6.2-sol and kimi-k3.1-pro, though asking for
    kimi-k3.1-pro alone answers 404, as OpenCode Zen does. Under ``/bare``
    there is no list.
    """

    def do_GET(self) -> None:
        """Answer ``GET /v1/models`` and ``GET /v1/models/{model}``."""
        if self.path == "/v1/models":
            self._answer(
                200,
                {
                    "object": "list",
                    "data": [
                        {"id": model, "object": "model", "created": 0, "owned_by": "x"}
                        for model in ("gpt-6.2-sol", "kimi-k3.1-pro")
                    ],
                },
            )
            return
        if self.path == "/bare/v1/models":
            self._answer(404, None)
            return
        if self.path == "/v1/models/gpt-slow":
            time.sleep(2)
        found = self.path == "/v1/models/gpt-6.2-sol"
        broke = self.path == "/v1/models/gpt-broke"
        body = (
            {"id": "gpt-6.2-sol", "object": "model", "created": 0, "owned_by": "x"}
            if found
            else {
                "error": {
                    "message": "You have no credits remaining."
                    if broke
                    else "No such model",
                    "type": "insufficient_quota" if broke else "invalid_request_error",
                }
            }
        )
        self._answer(200 if found else 429 if broke else 404, body)

    def _answer(self, status: int, body: dict[str, Any] | None) -> None:
        payload = b"" if body is None else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: Any) -> None:
        """Keep the test's output quiet."""


@pytest.fixture
def fake_openai() -> Iterator[str]:
    """OpenAI's API as far as checking a model goes, at the base URL returned."""
    http = ThreadingHTTPServer(("127.0.0.1", 0), _FakeOpenAI)
    thread = threading.Thread(target=http.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{http.server_address[1]}/v1"
    http.shutdown()
    http.server_close()
    thread.join()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("model", "reachable", "sentence"),
    [
        (
            "google:gemini-4-hydrogen",
            True,
            "This server has no key for google. It can use openai and anthropic.",
        ),
        ("openai:gpt-6.2-soll", True, "openai has no model named gpt-6.2-soll."),
        (
            "openai:gpt-6.2-sol",
            False,
            "openai did not confirm the model, so nothing was changed: "
            "Connection error: All connection attempts failed.",
        ),
        (
            "openai:gpt-slow",
            True,
            "openai did not confirm the model, so nothing was changed: "
            "it did not answer within 0.5 seconds.",
        ),
        (
            "openai:gpt-broke",
            True,
            "openai did not confirm the model, so nothing was changed: "
            "Error code: 429 - You have no credits remaining.",
        ),
    ],
)
async def test_set_config_refuses_an_editor_model_the_server_cannot_use(
    server: Server,
    config_path: Path,
    fake_openai: str,
    monkeypatch: pytest.MonkeyPatch,
    model: str,
    reachable: bool,
    sentence: str,
) -> None:
    """The provider is asked for the model before anything is written."""
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-test")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setenv(
        "OPENAI_BASE_URL", fake_openai if reachable else "http://127.0.0.1:9/v1"
    )
    monkeypatch.setattr(editor_models, "LOOKUP_SECONDS", 0.5)

    async with server.mcp() as client:
        result = await client.call_tool(
            "set_config",
            {
                "section": "settings",
                "reason": "Edit.",
                "set": {"editor": {"model": model}},
            },
        )

    assert result.is_error
    assert result.content == [types.TextContent(text=sentence)]
    assert config_path.read_text(encoding="utf-8") == CONFIG
    assert server.store.settings.editor is None


@pytest.mark.asyncio
async def test_set_config_puts_an_editor_model_the_provider_has_in_force_at_once(
    server: Server, fake_openai: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A model the provider answers with is written, and needs no restart."""
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.setenv("OPENAI_BASE_URL", fake_openai)

    async with server.mcp() as client:
        result = await client.call_tool(
            "set_config",
            {
                "section": "settings",
                "reason": "Edit transcripts.",
                "set": {"editor": {"model": "openai:gpt-6.2-sol"}},
            },
        )
    status = (await server.admin.get("/status")).json()

    assert not result.is_error
    assert server.store.settings.editor is not None
    assert str(server.store.settings.editor.model) == "openai:gpt-6.2-sol"
    assert status["config"]["restart_required"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("model", "base_path", "sentence"),
    [
        (
            "openai-compatible:kimi-k3.1-pro",
            None,
            "This server has no address and key for openai-compatible. "
            "It can use openai.",
        ),
        (
            "openai-compatible:kimi-k9",
            "/v1",
            "openai-compatible has no model named kimi-k9.",
        ),
        (
            "openai-compatible:kimi-k3.1-pro",
            "/bare/v1",
            "openai-compatible did not confirm the model, so nothing was changed: "
            "Error code: 404.",
        ),
    ],
)
async def test_set_config_refuses_an_openai_compatible_model_its_host_does_not_list(
    server: Server,
    config_path: Path,
    fake_openai: str,
    monkeypatch: pytest.MonkeyPatch,
    model: str,
    base_path: str | None,
    sentence: str,
) -> None:
    """The host's list of models decides; a host without one passes on its error."""
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "zen-test")
    if base_path is None:
        monkeypatch.delenv("OPENAI_COMPATIBLE_BASE_URL", raising=False)
    else:
        monkeypatch.setenv(
            "OPENAI_COMPATIBLE_BASE_URL", fake_openai.removesuffix("/v1") + base_path
        )

    async with server.mcp() as client:
        result = await client.call_tool(
            "set_config",
            {
                "section": "settings",
                "reason": "Edit.",
                "set": {"editor": {"model": model}},
            },
        )

    assert result.is_error
    assert result.content == [types.TextContent(text=sentence)]
    assert config_path.read_text(encoding="utf-8") == CONFIG


@pytest.mark.asyncio
async def test_set_config_puts_an_openai_compatible_model_its_host_lists_in_force(
    server: Server, fake_openai: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A model the host lists is written, though the host will not answer for it alone."""
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "zen-test")
    monkeypatch.setenv("OPENAI_COMPATIBLE_BASE_URL", fake_openai)

    async with server.mcp() as client:
        result = await client.call_tool(
            "set_config",
            {
                "section": "settings",
                "reason": "Edit on an open-weight model.",
                "set": {"editor": {"model": "openai-compatible:kimi-k3.1-pro"}},
            },
        )

    assert not result.is_error
    assert server.store.settings.editor is not None
    assert str(server.store.settings.editor.model) == "openai-compatible:kimi-k3.1-pro"


@pytest.mark.asyncio
async def test_set_config_checks_a_model_at_the_address_the_same_write_sets(
    server: Server, fake_openai: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The host is asked at the new address, not at the one in force."""
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "zen-test")
    monkeypatch.delenv("OPENAI_COMPATIBLE_BASE_URL", raising=False)

    async with server.mcp() as client:
        result = await client.call_tool(
            "set_config",
            {
                "section": "settings",
                "reason": "Edit on an open-weight model.",
                "set": {
                    "openai_compatible_base_url": fake_openai,
                    "editor": {"model": "openai-compatible:kimi-k3.1-pro"},
                },
            },
        )
    status = (await server.admin.get("/status")).json()

    assert not result.is_error
    assert server.store.settings.openai_compatible_base_url == fake_openai
    assert server.store.settings.editor is not None
    assert str(server.store.settings.editor.model) == "openai-compatible:kimi-k3.1-pro"
    assert status["config"]["restart_required"] == []


@pytest.mark.asyncio
async def test_a_feed_editor_is_checked_with_its_provider_and_replaces_the_servers(
    server: Server, fake_openai: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """set_feed asks the host for a new model, and the feed's episodes get it."""
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.setenv("OPENAI_BASE_URL", fake_openai)
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "zen-test")
    monkeypatch.setenv("OPENAI_COMPATIBLE_BASE_URL", fake_openai)

    async with server.mcp() as client:
        await client.call_tool(
            "set_config",
            {
                "section": "settings",
                "reason": "Edit transcripts.",
                "set": {"editor": {"model": "openai:gpt-6.2-sol"}},
            },
        )
        unknown = await client.call_tool(
            "set_feed",
            {
                "feed_id": "vergecast",
                "reason": "OpenAI refuses this show.",
                "set": {"editor.model": "openai-compatible:kimi-k9"},
            },
        )
        listed = await client.call_tool(
            "set_feed",
            {
                "feed_id": "vergecast",
                "reason": "OpenAI refuses this show.",
                "set": {"editor.model": "openai-compatible:kimi-k3.1-pro"},
            },
        )
        config = await client.call_tool("get_config", {})

    assert unknown.is_error
    assert unknown.content == [
        types.TextContent(text="openai-compatible has no model named kimi-k9.")
    ]
    assert not listed.is_error
    assert listed.structured_content["run"]["status"] == "succeeded"
    assert not config.is_error
    assert [
        str(editor.model)
        if (editor := server.store.settings.editor_for(feed_id))
        else None
        for feed_id in ("vergecast", "picks")
    ] == ["openai-compatible:kimi-k3.1-pro", "openai:gpt-6.2-sol"]


@pytest.mark.asyncio
async def test_a_feed_editor_without_the_servers_is_refused_by_hand_or_by_api(
    server: Server, config_path: Path
) -> None:
    """The server's editor turns the editor on; a feed's alone is not a valid config."""
    sentence = "A feed's `editor` replaces the server's, and this server has none."

    async with server.mcp() as client:
        refused = await client.call_tool(
            "set_feed",
            {
                "feed_id": "vergecast",
                "reason": "OpenAI refuses this show.",
                "set": {"editor.model": "openai-compatible:kimi-k3.1-pro"},
            },
        )
    config_path.write_text(
        CONFIG.replace(
            "keep_last: 5",
            "keep_last: 5\n        editor:\n            model: openai:gpt-6.2-sol",
        )
    )
    held = await server.admin.patch("/feeds/vergecast", json={"set": {"keep_last": 7}})
    status = (await server.admin.get("/status")).json()

    assert refused.is_error
    assert refused.content == [types.TextContent(text=sentence)]
    assert held.status_code == 409
    assert status["config"]["status"] == "invalid_on_disk"
    assert status["config"]["error"] == sentence
    assert server.store.feeds["vergecast"].editor is None


@pytest.mark.asyncio
async def test_a_feeds_reasoning_effort_is_set_and_unset_by_key(
    server: Server, config_path: Path, fake_openai: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """editor.reasoning_effort changes alone, is reported by that key, and takes only the six levels."""
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.setenv("OPENAI_BASE_URL", fake_openai)
    await server.admin.patch(
        "/config",
        json={
            "section": "settings",
            "set": {"editor": {"model": "openai:gpt-6.2-sol"}},
        },
    )

    await server.admin.patch(
        "/feeds/vergecast",
        params={"wait": 5},
        json={
            "set": {
                "editor.model": "openai:gpt-6.2-sol",
                "editor.reasoning_effort": "high",
            }
        },
    )
    raised = await server.admin.patch(
        "/feeds/vergecast",
        params={"wait": 5},
        json={"set": {"editor.reasoning_effort": "max"}},
    )
    raised_text = config_path.read_text(encoding="utf-8")
    refused = await server.admin.patch(
        "/feeds/vergecast", json={"set": {"editor.reasoning_effort": "extreme"}}
    )
    await server.admin.patch(
        "/feeds/vergecast", json={"unset": ["editor.reasoning_effort"]}
    )

    assert [
        e["detail"]["changed_keys"]
        for e in raised.json()["run"]["events"]
        if e["type"] == "config_applied"
    ] == [["editor.reasoning_effort"]]
    assert (
        "        keep_last: 5 # trimmed for disk space\n"
        "        editor:\n"
        "            model: openai:gpt-6.2-sol\n"
        "            reasoning_effort: max\n"
    ) in raised_text
    assert refused.status_code == 422
    assert refused.json() == {
        "error": 'feeds.vergecast.editor.reasoning_effort is "extreme"; expected one '
        "of minimal, low, medium, high, xhigh or max."
    }
    assert server.store.feeds["vergecast"].editor == Editor(
        model=EditorModel(EditorProvider.OPENAI, "gpt-6.2-sol")
    )
    assert "reasoning_effort" not in config_path.read_text(encoding="utf-8")
