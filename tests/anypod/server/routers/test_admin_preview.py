"""Tests for previews through the admin API and the MCP tool.

The config file, database and run manager are real, and so is yt-dlp: the
sanitized snapshots are served as live sources by a yt-dlp plugin, with
every other request sent to a dead proxy.
"""

import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC, datetime
import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

from fastapi import FastAPI
from helpers.admin_seed import CURSOR, make_download
from helpers.alembic import run_migrations
from helpers.downloads import seed_download
from helpers.snapshot_sources import (
    SNAPSHOT_DIR,
    SNAPSHOT_URLS,
    serve_snapshots,
    snapshot_ytdlp_wrapper,
)
from helpers.transcription import idle_transcription_queue
import httpx
import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
import pytest
import pytest_asyncio
from starlette.routing import Route

from anypod.clips import ClipLibrary
from anypod.config import ConfigStore
from anypod.config_applier import ConfigApplier
from anypod.data_coordinator import DataCoordinator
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
from anypod.db.types import (
    Download,
    DownloadStatus,
    Event,
    Feed,
    SourceType,
    TranscriptSource,
)
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.file_manager import FileManager
from anypod.manual_submission_service import ManualSubmissionService
from anypod.operations import Operations
from anypod.path_manager import PathManager
from anypod.podcast_feed import PodcastSource
from anypod.run_manager import RunManager
from anypod.schedule import FeedScheduler
from anypod.server.errors import register_admin_error_handlers
from anypod.server.mcp import MCP_PATH, McpServer
from anypod.server.routers import admin
from anypod.sources import SourceSelector
from anypod.transcripts import TranscriptIndex, TranscriptStore
from anypod.ytdlp_wrapper import YtdlpSource

YOUTUBE = SNAPSHOT_URLS["youtube"]
# The same snapshot under another URL, as a feed whose url changed sees it.
ELSEWHERE = f"{YOUTUBE}?from=elsewhere"
PODCAST = "https://feeds.example.com/show.xml"
UNREACHABLE = "https://feeds.example.com/down.xml"
PODCAST_RSS = b"""<?xml version="1.0"?>
<rss version="2.0"><channel><title>Show</title>
<item><guid>a</guid><title>A</title><pubDate>Mon, 14 Dec 2026 08:00:00 +0000</pubDate>
<enclosure url="https://cdn.example.com/a.mp3" type="audio/mpeg"/></item>
</channel></rss>"""


def _podcast_host(request: httpx.Request) -> httpx.Response:
    """Serve PODCAST as a podcast feed, fail at UNREACHABLE, and serve nothing else."""
    if str(request.url) == PODCAST:
        return httpx.Response(200, content=PODCAST_RSS)
    if str(request.url) == UNREACHABLE:
        return httpx.Response(503)
    return httpx.Response(404)


# The snapshot lists fa4l_jhT_zE (uploaded 2026-11-25, 5484 s) first and
# i5mxp19n7m8 (2026-11-28, 13221 s) second.
CONFIG = f"""\
feeds:
    # Two talks from a channel
    yt:
        url: "{YOUTUBE}"
        schedule: "0 * * * *"

    picks:
        schedule: manual
        metadata:
            title: "Picks"
"""

LONG_ONLY = '--match-filters "duration > 6000"'


def _download(
    download_id: str, status: DownloadStatus, published: datetime
) -> Download:
    return make_download(download_id, status, download_id, published, feed_id="yt")


SEEDED = [
    _download(
        "fa4l_jhT_zE", DownloadStatus.DOWNLOADED, datetime(2026, 11, 25, tzinfo=UTC)
    ),
    _download("older", DownloadStatus.DOWNLOADED, datetime(2026, 11, 10, tzinfo=UTC)),
    _download("archived-1", DownloadStatus.ARCHIVED, datetime(2026, 10, 1, tzinfo=UTC)),
    _download("archived-2", DownloadStatus.ARCHIVED, datetime(2026, 6, 1, tzinfo=UTC)),
]


@dataclass
class Server:
    """The pieces of a running server a test looks at."""

    admin: httpx.AsyncClient
    config_path: Path
    feed_db: FeedDatabase
    download_db: DownloadDatabase
    event_db: EventDatabase
    data_dir: Path
    mcp_http: httpx2.AsyncClient

    def mcp(self) -> Client:
        """Return an MCP client for the server's MCP endpoint."""
        return Client(
            streamable_http_client(
                f"http://anypod.test{MCP_PATH}",
                http_client=self.mcp_http,
                terminate_on_close=False,
            ),
            mode="legacy",
        )

    async def stored(
        self,
    ) -> tuple[str, list[Feed], list[Download], tuple[list[Event], int], list[Path]]:
        """Return everything a preview must leave as it was."""
        downloads, _ = await self.download_db.list_downloads(
            "yt",
            status=None,
            title_query=None,
            published_after=None,
            published_before=None,
            limit=100,
            offset=0,
            editor_on=False,
        )
        files = sorted(
            path
            for path in self.data_dir.rglob("*")
            if path.is_file() and ".preview" not in path.parts
        )
        return (
            self.config_path.read_text(),
            await self.feed_db.get_feeds(),
            [download for download, _ in downloads],
            await self.event_db.list_events(
                feed_id=None,
                download_id=None,
                run_id=None,
                query=None,
                types=None,
                since=None,
                until=None,
                limit=1000,
            ),
            files,
        )


@pytest_asyncio.fixture
async def server(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[Server]:
    """A server whose feed yt follows the YouTube snapshot, with stored downloads."""
    serve_snapshots(monkeypatch, SNAPSHOT_DIR)
    config_path = tmp_path / "config" / "feeds.yaml"
    config_path.parent.mkdir()
    config_path.write_text(CONFIG, encoding="utf-8")
    monkeypatch.setenv("CONFIG_FILE", str(config_path))
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    store = ConfigStore.load()
    feed_db, download_db, run_db, event_db = (
        FeedDatabase(core),
        DownloadDatabase(core),
        RunDatabase(core),
        EventDatabase(core),
    )
    await feed_db.upsert_feed(
        Feed(
            id="yt",
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url=YOUTUBE,
            resolved_url=YOUTUBE,
            last_successful_sync=CURSOR,
        )
    )
    for download in SEEDED:
        await seed_download(download_db, download.model_copy())
    path_manager = PathManager(tmp_path / "data", "http://anypod.test")
    media = await path_manager.media_file_path("yt", "fa4l_jhT_zE", "mp4")
    media.parent.mkdir(parents=True)
    media.write_bytes(b"mp4!")
    run_manager = RunManager(
        run_db, event_db, MagicMock(spec=DataCoordinator), store, asyncio.Semaphore(1)
    )
    file_manager = FileManager(path_manager)
    ytdlp_wrapper = snapshot_ytdlp_wrapper(path_manager)
    podcast_client = httpx.AsyncClient(transport=httpx.MockTransport(_podcast_host))
    sources = SourceSelector(
        YtdlpSource(ytdlp_wrapper, None),
        PodcastSource(
            podcast_client,
            path_manager,
            MagicMock(spec=FFProbe),
            MagicMock(spec=FFmpeg),
        ),
    )

    app = FastAPI()
    app.include_router(admin.router)
    register_admin_error_handlers(app)
    app.state.operations = Operations.create(
        config_store=store,
        feed_db=feed_db,
        download_db=download_db,
        run_db=run_db,
        call_db=CallDatabase(core),
        revision_db=ConfigRevisionDatabase(core),
        event_db=event_db,
        file_manager=file_manager,
        path_manager=path_manager,
        data_coordinator=MagicMock(spec=DataCoordinator),
        run_manager=run_manager,
        scheduler=MagicMock(spec=FeedScheduler),
        config_applier=MagicMock(spec=ConfigApplier),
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

    async def serve_mcp() -> None:
        async with mcp.run():
            mcp_started.set()
            await mcp_stop.wait()

    mcp_task = asyncio.create_task(serve_mcp())
    await mcp_started.wait()
    async with (
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://anypod.test/admin",
        ) as admin_client,
        httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app)) as mcp_http,
    ):
        yield Server(
            admin_client,
            config_path,
            feed_db,
            download_db,
            event_db,
            tmp_path / "data",
            mcp_http,
        )
    mcp_stop.set()
    await mcp_task
    await run_manager.shutdown()
    await podcast_client.aclose()
    await core.close()


async def _preview(
    server: Server, feed_id: str, wait: int = 30, **body: Any
) -> dict[str, Any]:
    response = await server.admin.post(
        f"/feeds/{feed_id}/preview", params={"wait": wait}, json=body
    )
    assert response.status_code == 200, response.text
    return response.json()


async def _captures(server: Server) -> list[dict[str, Any]]:
    response = await server.admin.get("/runs", params={"kind": "capture"})
    return response.json()["runs"]


@pytest.mark.asyncio
async def test_a_filter_edit_shows_what_it_selects_and_what_it_would_drop(
    server: Server,
) -> None:
    """The edit is tested against the source and the feed's downloads, and nothing is written."""
    before = await server.stored()

    preview = await _preview(server, "yt", set={"yt_args": LONG_ONLY})

    assert preview["status"] == "ready"
    assert preview["capture"]["entries"] == 2
    assert preview["summary"] == {"selected": 1, "rejected": {"filter": 1}}
    assert [
        (e["download_id"], e["decision"], e["rule"], e["existing_status"])
        for e in preview["entries"]
    ] == [
        ("fa4l_jhT_zE", "rejected", "filter", "DOWNLOADED"),
        ("i5mxp19n7m8", "selected", None, None),
    ]
    assert [e["duration"] for e in preview["entries"]] == [5484, 13221]
    assert preview["entries"][1]["format"]["vcodec"] not in (None, "none")
    assert preview["changes"] == {
        "would_add": ["i5mxp19n7m8"],
        "no_longer_selected": ["fa4l_jhT_zE"],
    }
    assert '+        yt_args: --match-filters "duration > 6000"\n' in preview["diff"]
    assert preview["config_effects"] == []
    assert preview["not_replayable"] == []
    assert await server.stored() == before


@pytest.mark.asyncio
async def test_a_capture_is_picked_up_reused_and_taken_again_when_asked(
    server: Server,
) -> None:
    """A call that finds no capture returns its run; later calls reuse it until recapture or a deeper limit."""
    before = await server.stored()

    first = await _preview(server, "yt", wait=0, limit=1)
    picked_up = await _preview(server, "yt", limit=1)
    reused = await _preview(server, "yt", limit=1, show="selected")
    recaptured = await _preview(server, "yt", wait=0, limit=1, recapture=True)
    after_recapture = await _preview(server, "yt", limit=1, recapture=True)
    deeper = await _preview(server, "yt", limit=2)
    shallower = await _preview(server, "yt", limit=1)

    assert first["status"] == "capturing"
    assert first["run"]["kind"] == "capture"
    assert first["run"]["note"] in ("Not started yet.", "This run is still going.")
    assert picked_up["status"] == "ready"
    assert picked_up["capture"]["limit"] == 1
    assert [e["download_id"] for e in picked_up["entries"]] == ["fa4l_jhT_zE"]
    assert reused["capture"]["captured_at"] == picked_up["capture"]["captured_at"]
    assert recaptured["status"] == "capturing"
    assert recaptured["run"]["run_id"] != first["run"]["run_id"]
    assert after_recapture["status"] == "ready"
    assert after_recapture["capture"]["captured_at"] > reused["capture"]["captured_at"]
    assert deeper["capture"]["limit"] == 2
    assert [e["download_id"] for e in deeper["entries"]] == [
        "fa4l_jhT_zE",
        "i5mxp19n7m8",
    ]
    assert shallower["capture"]["captured_at"] == deeper["capture"]["captured_at"]
    assert [e["download_id"] for e in shallower["entries"]] == ["fa4l_jhT_zE"]
    assert [run["status"] for run in await _captures(server)] == ["succeeded"] * 3
    assert await server.stored() == before


@pytest.mark.asyncio
async def test_a_capture_an_older_anypod_stored_is_taken_again(server: Server) -> None:
    """A capture record in an older form is replaced, not refused."""
    taken = await _preview(server, "yt")
    (record,) = server.data_dir.rglob("capture.json")
    older = json.loads(record.read_text())
    for entry in older["entries"]:
        del entry["duration"]
    record.write_text(json.dumps(older))

    again = await _preview(server, "yt")

    assert again["capture"]["captured_at"] > taken["capture"]["captured_at"]
    assert [e["duration"] for e in again["entries"]] == [5484, 13221]


@pytest.mark.asyncio
async def test_a_capture_killed_midway_is_not_kept_and_the_next_preview_captures_again(
    server: Server, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A capture whose yt-dlp dies after extracting the first item fails its run and stores nothing."""
    kill = tmp_path / "kill"
    kill.write_text("i5mxp19n7m8")
    monkeypatch.setenv("ANYPOD_SNAPSHOT_KILL", str(kill))

    killed = await server.admin.post("/feeds/yt/preview", params={"wait": 30}, json={})
    failed = await _captures(server)
    retried = await _preview(server, "yt")

    assert not kill.exists()
    assert killed.status_code == 409
    assert [run["status"] for run in failed] == ["failed"]
    assert failed[0]["errors"] != []
    assert retried["capture"]["entries"] == 2
    assert [run["status"] for run in await _captures(server)] == [
        "succeeded",
        "failed",
    ]


@pytest.mark.asyncio
async def test_a_capture_only_a_retry_can_fix_says_so(
    server: Server, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A capture killed partway can succeed again; one whose options yt-dlp refuses cannot."""
    kill = tmp_path / "kill"
    kill.write_text("i5mxp19n7m8")
    monkeypatch.setenv("ANYPOD_SNAPSHOT_KILL", str(kill))
    refused = {"yt_args": "--cookies-from-browser nosuchbrowser"}

    killed = await server.admin.post("/feeds/yt/preview", params={"wait": 30}, json={})
    unusable = await server.admin.post(
        "/feeds/yt/preview", params={"wait": 30}, json={"set": refused}
    )

    assert killed.status_code == 409
    assert killed.json()["error"].endswith("Call preview_feed again to retry it.")
    assert unusable.status_code == 409
    assert "nosuchbrowser" in unusable.json()["error"]
    assert "retry" not in unusable.json()["error"]


@pytest.mark.asyncio
async def test_a_filter_yt_dlp_cannot_parse_is_refused_with_its_message(
    server: Server,
) -> None:
    """A proposed filter yt-dlp fails on is an invalid edit, not a filter that rejects everything."""
    edit = {"set": {"yt_args": '--match-filters "vcodec &&& =="'}}

    response = await server.admin.post(
        "/feeds/yt/preview", params={"wait": 30}, json=edit
    )
    async with server.mcp() as client:
        result = await client.call_tool("preview_feed", {"feed_id": "yt", **edit})

    assert response.status_code == 422
    assert "Invalid filter part" in response.json()["error"]
    assert result.is_error


@pytest.mark.asyncio
async def test_a_download_limit_leaves_the_taken_entry_its_format(
    server: Server,
) -> None:
    """A download limit that a rejected entry ahead does not use up still shows the format."""
    limited = await _preview(
        server, "yt", set={"yt_args": f"--max-downloads 1 {LONG_ONLY}"}
    )

    assert [e["download_id"] for e in limited["entries"]] == [
        "fa4l_jhT_zE",
        "i5mxp19n7m8",
    ]
    assert limited["entries"][0]["format"] is None
    assert limited["entries"][1]["format"]["vcodec"] not in (None, "none")


@pytest.mark.asyncio
async def test_no_edit_tests_the_current_config_and_changes_lists_nothing(
    server: Server,
) -> None:
    """With no edit there is no diff, and show=changes has nothing to show."""
    current = await _preview(server, "yt")
    changes = await _preview(server, "yt", show="changes")
    edited = await _preview(server, "yt", show="changes", set={"yt_args": LONG_ONLY})

    assert current["summary"] == {"selected": 2, "rejected": {}}
    assert current["diff"] == ""
    assert changes["entries"] == []
    assert [e["download_id"] for e in edited["entries"]] == ["fa4l_jhT_zE"]


@pytest.mark.asyncio
async def test_since_ends_the_listing_where_a_sync_would_stop(server: Server) -> None:
    """The source lists its Nov 25 video first, so since=Nov 26 ends the listing before the Nov 28 one."""
    preview = await _preview(server, "yt", set={"since": "2026-11-26"})

    assert [(e["download_id"], e["rule"]) for e in preview["entries"]] == [
        ("fa4l_jhT_zE", "before_since"),
        ("i5mxp19n7m8", "not_reached"),
    ]
    assert preview["stopped"] == {
        "download_id": "fa4l_jhT_zE",
        "title": preview["entries"][0]["title"],
        "upload_date": "2026-11-25",
    }
    assert preview["summary"] == {
        "selected": 0,
        "rejected": {"before_since": 1, "not_reached": 1},
    }


@pytest.mark.asyncio
async def test_a_feed_that_does_not_exist_yet_is_previewed_from_its_edit(
    server: Server,
) -> None:
    """A new feed is discovered and captured, and its diff adds its block."""
    before = await server.stored()

    preview = await _preview(
        server,
        "talks",
        set={"url": ELSEWHERE, "schedule": "0 3 * * *", "keep_last": 1},
    )

    assert preview["capture"]["source_url"] == ELSEWHERE
    assert preview["summary"] == {"selected": 1, "rejected": {"beyond_keep_last": 1}}
    assert preview["changes"] == {
        "would_add": ["fa4l_jhT_zE"],
        "no_longer_selected": [],
    }
    assert "+    talks:\n" in preview["diff"]
    assert await server.stored() == before


@pytest.mark.asyncio
async def test_an_item_the_source_refuses_is_listed_where_the_source_lists_it(
    server: Server,
) -> None:
    """Each item the capture holds is counted and listed in source order, refused ones included."""
    preview = await _preview(
        server,
        "yt",
        set={"url": "https://www.patreon.com/anypod-snapshot/patreon_newest"},
        limit=10,
    )

    assert preview["capture"]["entries"] == len(preview["entries"])
    assert {e["duration"] for e in preview["entries"]} == {None}
    assert [(e["download_id"], e["rule"]) for e in preview["entries"]] == [
        ("176337435-1", "duplicate"),
        ("176337435", None),
        ("176338089", None),
        ("176098860-1", "duplicate"),
        ("176098860", None),
        ("176099457", None),
        ("176033611", "unavailable"),
        ("175536248", "unavailable"),
        ("175269493", None),
        ("175268657-1", "duplicate"),
        ("175268657", None),
        ("175206263", "unavailable"),
        ("175236166", "unavailable"),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("edit", "effects"),
    [
        (
            {"since": "2026-11-15"},
            [
                "`since` is set to 2026-11-15: 1 download will be archived at the "
                "next sync"
            ],
        ),
        (
            {"keep_last": 10},
            [
                "`keep_last` is set to 10: 2 archived downloads will be restored",
                "`keep_last` is set to 10: the sync cursor resets, so the next sync "
                "reconsiders every entry",
            ],
        ),
        (
            {"keep_last": 1},
            ["`keep_last` is set to 1: 1 download will be archived at the next sync"],
        ),
        (
            {"url": ELSEWHERE},
            [
                "`url` changes: the sync cursor resets, so the next sync "
                "reconsiders every entry"
            ],
        ),
    ],
)
async def test_config_effects_name_what_a_write_would_do_beyond_the_file(
    server: Server, edit: dict[str, Any], effects: list[str]
) -> None:
    """Retention changes count the downloads restored or archived; a new url resets the cursor."""
    preview = await _preview(server, "yt", set=edit)

    assert preview["config_effects"] == effects


_PRIORITY = [TranscriptSource.CREATOR, TranscriptSource.AUTO]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored_lang", "transcribed", "edit", "effects"),
    [
        (
            None,
            [],
            {"transcript_lang": "en"},
            [
                "`transcript_lang` is set to en: transcripts will be fetched for 2 downloads"
            ],
        ),
        (
            "en",
            ["fa4l_jhT_zE"],
            {"yt_args": LONG_ONLY},
            ["`transcript_lang` is removed: 1 stored transcript will be deleted"],
        ),
        ("en", [], {"yt_args": LONG_ONLY}, []),
        (
            "en",
            ["fa4l_jhT_zE"],
            {"transcript_lang": "de"},
            ["`transcript_lang` changes to de: 2 transcripts will be fetched again"],
        ),
        (
            "en",
            ["fa4l_jhT_zE"],
            {"transcript_lang": "en", "transcript_source_priority": ["auto"]},
            [
                "`transcript_source_priority` changes: 2 transcripts will be "
                "fetched again"
            ],
        ),
        ("en", ["fa4l_jhT_zE"], {"transcript_lang": "en"}, []),
    ],
)
async def test_config_effects_count_the_transcripts_a_write_would_change(
    server: Server,
    stored_lang: str | None,
    transcribed: list[str],
    edit: dict[str, Any],
    effects: list[str],
) -> None:
    """Each transcript change counts the DOWNLOADED downloads it touches, and says nothing when there are none."""
    feed = await server.feed_db.get_feed_by_id("yt")
    await server.feed_db.upsert_feed(
        feed.model_copy(
            update={
                "transcript_lang": stored_lang,
                "transcript_source_priority": _PRIORITY if stored_lang else None,
            }
        )
    )
    for download_id in transcribed:
        await server.download_db.set_transcript_metadata(
            "yt", download_id, "vtt", stored_lang, TranscriptSource.CREATOR
        )

    preview = await _preview(server, "yt", set=edit)

    assert preview["config_effects"] == effects


@pytest.mark.asyncio
async def test_an_option_that_changes_what_the_source_returns_is_not_replayable(
    server: Server,
) -> None:
    """A capture cannot test a new extractor argument until it is taken again with it."""
    edit = {"yt_args": "--extractor-args youtube:player_client=web"}

    await _preview(server, "yt")
    replayed = await _preview(server, "yt", set=edit)
    recaptured = await _preview(server, "yt", set=edit, recapture=True)

    assert replayed["not_replayable"] == ["--extractor-args youtube:player_client=web"]
    assert recaptured["not_replayable"] == []


@pytest.mark.asyncio
async def test_a_metadata_rewrite_before_a_filter_is_not_replayable(
    server: Server,
) -> None:
    """A filter on a field a pre_process rewrite changes cannot be replayed; a rewrite after filtering, or one with no filter, can."""
    rewrite = "--replace-in-metadata title .+ PREVIEW"
    later = '--parse-metadata "after_filter:%(title)s:%(artist)s"'

    filtered = await _preview(
        server, "yt", set={"yt_args": f"{rewrite} {later} --match-title PREVIEW"}
    )
    unfiltered = await _preview(server, "yt", set={"yt_args": rewrite})

    assert filtered["not_replayable"] == [rewrite]
    assert unfiltered["not_replayable"] == []


@pytest.mark.asyncio
async def test_a_filter_on_a_field_a_capture_holds_differently_is_not_replayable(
    server: Server,
) -> None:
    """A field the lean capture drops, or one the listing sets, is not what a sync tests."""
    dropped = '--match-filters "subtitles"'
    counted = '--match-filters "n_entries > 1"'
    plain = '--match-filters "duration > 1"'

    preview = await _preview(
        server, "yt", set={"yt_args": f"{dropped} {counted} {plain}"}
    )

    assert preview["not_replayable"] == [
        "--match-filters subtitles",
        "--match-filters 'n_entries > 1'",
    ]


@pytest.mark.asyncio
async def test_stopping_after_failed_items_is_not_replayable(server: Server) -> None:
    """A capture holds no failed items to count toward --skip-playlist-after-errors."""
    preview = await _preview(
        server, "yt", set={"yt_args": "--skip-playlist-after-errors 1"}
    )

    assert preview["not_replayable"] == ["--skip-playlist-after-errors 1"]


@pytest.mark.asyncio
async def test_options_a_replay_cannot_run_are_listed_and_leave_their_files_alone(
    server: Server, tmp_path: Path
) -> None:
    """A download archive, a feed's own cookies jar, the cache, written files and commands, also from a config file, stay untouched."""
    archive, jar, marker = (
        tmp_path / "archive.txt",
        tmp_path / "jar.txt",
        tmp_path / "ran",
    )
    cached = tmp_path / "cache" / "youtube-sigfuncs" / "kept.json"
    jar.write_text("# Netscape HTTP Cookie File\n")
    cached.parent.mkdir(parents=True)
    cached.write_text("{}")
    config = tmp_path / "yt-dlp.conf"
    config.write_text(f'--exec "pre_process:touch {marker}"\n')
    yt_args = (
        f"--download-archive {archive} --force-write-archive --cookies {jar} "
        "--no-simulate --write-info-json --write-thumbnail "
        f'--exec "pre_process:touch {marker}" '
        f"--cache-dir {tmp_path / 'cache'} --rm-cache-dir "
        f"--config-locations {config}"
    )

    def written() -> list[Path]:
        # yt-dlp writes where it runs, and names each file after its entry.
        return [
            path
            for path in Path.cwd().iterdir()
            if "fa4l_jhT_zE" in path.name or "i5mxp19n7m8" in path.name
        ]

    await _preview(server, "yt")
    preview = await _preview(server, "yt", set={"yt_args": yt_args})

    assert preview["summary"] == {"selected": 2, "rejected": {}}
    assert preview["not_replayable"] == [
        f"--cookies {jar}",
        f"--download-archive {archive}",
        "--force-write-archive",
        "--no-simulate",
        f"--exec 'pre_process:touch {marker}'",
        "--rm-cache-dir",
        f"--config-locations {config}",
    ]
    assert not archive.exists()
    assert jar.read_text() == "# Netscape HTTP Cookie File\n"
    assert written() == []
    assert not marker.exists()
    assert cached.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("feed_id", "body", "status", "error"),
    [
        ("talks", {}, 404, 'No feed "talks". Feeds: picks, yt.'),
        (
            "picks",
            {},
            409,
            'Feed "picks" is manual: no sync lists its source, so there is '
            "nothing to preview. Set a schedule to preview its source.",
        ),
        (
            "picks",
            {"set": {"url": YOUTUBE}},
            409,
            'Feed "picks" is manual: no sync lists its source, so there is '
            "nothing to preview. Set a schedule to preview its source.",
        ),
    ],
)
async def test_a_preview_needs_a_feed_with_a_source(
    server: Server, feed_id: str, body: dict[str, Any], status: int, error: str
) -> None:
    """An unknown feed with no edit, and a manual feed with or without a url, are refused."""
    response = await server.admin.post(f"/feeds/{feed_id}/preview", json=body)

    assert response.status_code == status
    assert response.json() == {"error": error}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [{"set": {"url": PODCAST}}, {"set": {"url": PODCAST, "yt_args": LONG_ONLY}}],
)
async def test_a_preview_of_a_url_not_applied_yet_refuses_a_podcast_feed(
    server: Server, body: dict[str, Any]
) -> None:
    """A url that discovery would find is a podcast feed is refused before any capture."""
    before = await server.stored()

    response = await server.admin.post("/feeds/yt/preview", json=body)

    assert response.status_code == 409
    assert response.json() == {
        "error": 'Feed "yt" is a podcast feed, which preview_feed cannot test yet.'
    }
    assert await _captures(server) == []
    assert await server.stored() == before


@pytest.mark.asyncio
async def test_a_preview_of_a_url_that_cannot_be_fetched_is_refused(
    server: Server,
) -> None:
    """A url discovery cannot fetch is refused as a failed capture, and none is started."""
    response = await server.admin.post(
        "/feeds/yt/preview", json={"set": {"url": UNREACHABLE}}
    )

    assert response.status_code == 409
    assert response.json() == {
        "error": f"The capture of {UNREACHABLE} failed: The podcast feed answered "
        "HTTP 503. Call preview_feed again to retry it."
    }
    assert await _captures(server) == []


@pytest.mark.asyncio
async def test_a_preview_of_a_feed_whose_row_says_podcast_is_refused(
    server: Server,
) -> None:
    """The row's source type decides for the url it was found at, with no request."""
    await server.feed_db.upsert_feed(
        Feed(
            id="yt",
            is_enabled=True,
            source_type=SourceType.PODCAST,
            source_url=YOUTUBE,
            last_successful_sync=CURSOR,
        )
    )

    response = await server.admin.post("/feeds/yt/preview", json={})

    assert response.status_code == 409
    assert response.json() == {
        "error": 'Feed "yt" is a podcast feed, which preview_feed cannot test yet.'
    }
    assert await _captures(server) == []


@pytest.mark.asyncio
async def test_preview_feed_tool_returns_the_preview(server: Server) -> None:
    """The MCP tool holds for the capture and returns the same preview."""
    async with server.mcp() as client:
        result = await client.call_tool(
            "preview_feed",
            {"feed_id": "yt", "set": {"yt_args": LONG_ONLY}},
        )

    # The client checks the result against the tool's outputSchema.
    assert result.structured_content is not None
    assert result.structured_content["status"] == "ready"
    assert [
        (e["download_id"], e["rule"], e["existing_status"])
        for e in result.structured_content["entries"]
    ] == [("fa4l_jhT_zE", "filter", "DOWNLOADED"), ("i5mxp19n7m8", None, None)]
    assert result.structured_content["entries"][1]["format"]["ext"] is not None
