# pyright: reportPrivateUsage=false

"""Tests for the MCP server through the SDK's own client, over the real admin app.

Set ANYPOD_UPDATE_SNAPSHOTS=1 to rewrite the committed tools/list snapshot
after an intended change to the agent surface.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime
import json
import os
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from fastapi import FastAPI
from helpers.admin_seed import CURSOR, MANUAL, SCHEDULED, make_download, running_note
from helpers.transcripts import captions, store_captions
import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
import mcp_types as types
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.data_coordinator import RunTracker
from anypod.db import DownloadDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import DownloadStatus
from anypod.exceptions import RSSGenerationError
from anypod.path_manager import PathManager
from anypod.server.mcp import surface

SNAPSHOT = Path(__file__).parent / "snapshots" / "tools_list.json"
GUIDE_FILE = (
    Path(__file__).parents[4]
    / "src"
    / "anypod"
    / "server"
    / "mcp"
    / "guide"
    / "main.md"
)
URL = "http://anypod.test/admin/mcp"
HEADERS = {
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
}

type Connect = Callable[[], Client]


@pytest_asyncio.fixture
async def http(admin_app: FastAPI) -> AsyncGenerator[httpx2.AsyncClient]:
    """An HTTP client for the admin app, with the app's lifespan running."""
    started, stop = asyncio.Event(), asyncio.Event()

    # The lifespan enters a task group, which must exit in the task it was
    # entered in; fixture setup and teardown may run in different tasks.
    async def serve() -> None:
        async with admin_app.router.lifespan_context(admin_app):
            started.set()
            await stop.wait()

    lifespan = asyncio.create_task(serve())
    await started.wait()
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=admin_app)
    ) as client:
        yield client
    stop.set()
    await lifespan


@pytest.fixture(params=["legacy", "auto"])
def connect(request: pytest.FixtureRequest, http: httpx2.AsyncClient) -> Connect:
    """Builds an MCP client, on the initialize handshake or on 2026-07-28."""
    return lambda: Client(
        streamable_http_client(URL, http_client=http, terminate_on_close=False),
        mode=request.param,
    )


async def _rpc(
    http: httpx2.AsyncClient,
    method: str,
    params: dict[str, Any],
    headers: dict[str, str] | None = None,
) -> httpx2.Response:
    """Post one JSON-RPC request to the MCP endpoint, as a 2025-11-25 client."""
    return await http.post(
        URL,
        headers={**HEADERS, "MCP-Protocol-Version": "2025-11-25", **(headers or {})},
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
    )


async def _calls(http: httpx2.AsyncClient, **params: Any) -> dict[str, Any]:
    """Read the recorded calls through the admin API."""
    response = await http.get("http://anypod.test/admin/calls", params=params)
    return response.json()


@pytest.mark.asyncio
async def test_server_text_and_tools_list_match_the_committed_snapshot(
    http: httpx2.AsyncClient,
) -> None:
    """Any change to the server's description or instructions, or to a tool, is a diff."""
    initialize = await _rpc(
        http,
        "initialize",
        {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "snapshot", "version": "1"},
        },
    )
    tools = await _rpc(http, "tools/list", {})
    listed = {
        "description": initialize.json()["result"]["serverInfo"]["description"],
        "instructions": initialize.json()["result"]["instructions"],
        "tools": tools.json()["result"]["tools"],
    }

    if os.environ.get("ANYPOD_UPDATE_SNAPSHOTS"):
        SNAPSHOT.write_text(json.dumps(listed, indent=2, ensure_ascii=False) + "\n")
    assert listed == json.loads(SNAPSHOT.read_text())


@pytest.mark.asyncio
async def test_read_guide_returns_the_packaged_guide_as_markdown_text(
    connect: Connect, http: httpx2.AsyncClient
) -> None:
    """The guide is the text content as Markdown, and the structured content's guide.

    The main guide is the packaged file; a topic is the same text REST serves.
    """
    async with connect() as client:
        main = await client.call_tool("read_guide", {})
        config = await client.call_tool("read_guide", {"topic": "config"})
        unknown = await client.call_tool("read_guide", {"topic": "history"})
    rest = await http.get("http://anypod.test/admin/guide", params={"topic": "config"})

    assert main.content == [types.TextContent(text=GUIDE_FILE.read_text())]
    assert main.structured_content == {"guide": GUIDE_FILE.read_text()}
    assert config.content == [types.TextContent(text=rest.text)]
    assert unknown.is_error


@pytest.mark.asyncio
async def test_search_finds_a_passage_and_read_continues_from_it(
    connect: Connect, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """A passage's start is a time read_transcript takes; a time in another form is refused."""
    episode = make_download(
        "ep1",
        DownloadStatus.DOWNLOADED,
        "Episode One",
        datetime(2026, 11, 1, tzinfo=UTC),
    ).model_copy(update={"source_url": "https://youtu.be/ep1"})
    await store_captions(
        DownloadDatabase(core),
        path_manager,
        episode,
        captions(
            (3600, 3640, "We open with the news."),
            (3700, 3705, "Under a budget cap you invest a certain amount."),
            (3705, 3710, "And the wind tunnel time is shared."),
        ),
    )

    async with connect() as client:
        found = await client.call_tool("search_transcripts", {"query": "budget cap"})
        passage = found.structured_content["episodes"][0]["passages"][0]
        read = await client.call_tool(
            "read_transcript",
            {"feed_id": SCHEDULED, "download_id": "ep1", "start": passage["start"]},
        )
        refused = await client.call_tool(
            "read_transcript",
            {"feed_id": SCHEDULED, "download_id": "ep1", "start": "3700"},
        )

    assert passage == {
        "start": "1:01:40",
        "end": "1:01:50",
        "speaker": None,
        "text": "Under a budget cap you invest a certain amount. And the wind "
        "tunnel time is shared.",
        "source_url_at_start": "https://youtu.be/ep1?t=3700",
    }
    assert read.content == [types.TextContent(text=json.dumps(read.structured_content))]
    assert [s["start"] for s in read.structured_content["sentences"]] == [
        "1:01:40",
        "1:01:45",
    ]
    assert read.structured_content["next_start"] is None
    assert refused.is_error
    assert refused.content == [
        types.TextContent(
            text='start is "3700"; expected a time such as 1:13:30 or 4:05.'
        )
    ]


@pytest.mark.asyncio
async def test_name_speaker_takes_a_null_name_but_not_a_missing_one(
    connect: Connect, core: SqlalchemyCore, path_manager: PathManager
) -> None:
    """A null name reaches the operation, which refuses captions; leaving it out is refused first."""
    await store_captions(
        DownloadDatabase(core),
        path_manager,
        make_download(
            "ep1",
            DownloadStatus.DOWNLOADED,
            "Episode One",
            datetime(2026, 11, 1, tzinfo=UTC),
        ),
        captions((0, 5, "Hello there.")),
    )
    arguments = {"feed_id": SCHEDULED, "download_id": "ep1", "speaker": "Speaker 1"}

    async with connect() as client:
        unnamed = await client.call_tool("name_speaker", {**arguments, "name": None})
        missing = await client.call_tool("name_speaker", arguments)

    assert unnamed.is_error
    assert unnamed.content == [
        types.TextContent(
            text="This episode's transcript is the source's captions, which name "
            "no speakers."
        )
    ]
    assert missing.is_error
    assert missing.content != unnamed.content


@pytest.mark.asyncio
async def test_session_syncs_lists_removes_and_retries(
    connect: Connect, http: httpx2.AsyncClient, coordinator: MagicMock
) -> None:
    """A session reads status, runs a sync, removes and restores a download, and reads why."""
    async with connect() as client:
        status = await client.call_tool("get_status", {})
        sync = await client.call_tool("sync_feed", {"feed_id": SCHEDULED})
        run = await client.call_tool(
            "get_run", {"run_id": sync.structured_content["run_id"]}
        )
        listed = await client.call_tool(
            "list_downloads", {"feed_id": SCHEDULED, "status": "DOWNLOADED"}
        )
        removed = await client.call_tool(
            "remove_downloads",
            {"feed_id": SCHEDULED, "download_ids": ["ep1"], "reason": "Duplicate."},
        )
        retried = await client.call_tool(
            "retry_downloads", {"feed_id": SCHEDULED, "download_ids": ["ep1"]}
        )
        still_skipped = await client.call_tool(
            "list_downloads", {"feed_id": SCHEDULED, "status": "SKIPPED"}
        )
        history = await client.call_tool(
            "get_history",
            {"feed_id": SCHEDULED, "download_id": "ep1", "types": ["skipped"]},
        )

    assert [feed["feed_id"] for feed in status.structured_content["feeds"]] == [
        "old-show",
        "paused",
        "picks",
        "the-vergecast",
    ]
    assert sync.structured_content["kind"] == "sync"
    assert sync.structured_content["trigger"] == "mcp"
    assert sync.structured_content["status"] == "succeeded"
    assert run.structured_content["run_id"] == sync.structured_content["run_id"]
    assert [e["type"] for e in run.structured_content["events"]] == [
        "run_finished",
        "run_started",
    ]
    assert [d["download_id"] for d in listed.structured_content["downloads"]] == [
        "ep3",
        "ep1",
    ]
    assert removed.structured_content["downloads"][0]["previous_status"] == (
        "DOWNLOADED"
    )
    assert removed.structured_content["reason"] == "Duplicate."
    assert retried.structured_content["kind"] == "retry"
    assert [
        d["download_id"] for d in still_skipped.structured_content["downloads"]
    ] == ["ep1"]
    assert [
        (e["type"], e["download_id"], e["summary"])
        for e in history.structured_content["events"]
    ] == [("skipped", "ep1", "Removed from the feed: Duplicate.")]
    assert history.structured_content["truncated"] == 0
    coordinator.retry.assert_awaited_once()
    assert coordinator.retry.await_args.args[3] == ["ep1"]
    [text] = sync.content
    assert isinstance(text, types.TextContent)
    assert json.loads(text.text) == sync.structured_content


@pytest.mark.asyncio
async def test_a_removal_whose_rss_rewrite_fails_deletes_no_file(
    connect: Connect, coordinator: MagicMock, path_manager: PathManager
) -> None:
    """The published RSS still links the media, so the media stays on disk."""
    media = await path_manager.media_file_path(SCHEDULED, "ep1", "mp4")
    media.parent.mkdir(parents=True, exist_ok=True)
    media.write_bytes(b"media")
    coordinator.regenerate_rss.side_effect = RSSGenerationError("Disk full.")

    async with connect() as client:
        removed = await client.call_tool(
            "remove_downloads",
            {"feed_id": SCHEDULED, "download_ids": ["ep1"], "reason": "Duplicate."},
        )

    assert removed.is_error
    assert media.read_bytes() == b"media"


@pytest.mark.asyncio
async def test_a_run_still_going_after_the_hold_returns_with_a_note(
    http: httpx2.AsyncClient,
    connect: Connect,
    coordinator: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A sync returns once the hold passes, and get_run follows it to the end."""
    monkeypatch.setattr(surface, "HOLD_SECONDS", 0.2)
    gate = asyncio.Event()

    async def slow_sync(
        feed_id: str, feed_config: FeedConfig, run: RunTracker, since: object
    ) -> None:
        await gate.wait()

    coordinator.sync = AsyncMock(side_effect=slow_sync)

    async with connect() as client:
        started = await client.call_tool("sync_feed", {"feed_id": SCHEDULED})
        run_id = started.structured_content["run_id"]
        still_going = await client.call_tool("get_run", {"run_id": run_id})
        gate.set()
        finished = await client.call_tool("get_run", {"run_id": run_id})

    assert started.structured_content["status"] == "running"
    assert started.structured_content["note"] == running_note(run_id)
    assert still_going.structured_content["status"] == "running"
    assert finished.structured_content["status"] == "succeeded"
    assert finished.structured_content["note"] is None


@pytest.mark.asyncio
async def test_add_download_starts_an_import_by_mcp(
    connect: Connect, submissions: MagicMock
) -> None:
    """Adding a URL returns the import run with the download it resolved to."""
    submissions.fetch_submission_download = AsyncMock(
        return_value=make_download(
            "ep7", DownloadStatus.QUEUED, "Episode Seven", CURSOR, feed_id=MANUAL
        )
    )

    async with connect() as client:
        added = await client.call_tool(
            "add_download", {"feed_id": MANUAL, "url": "https://example.com/ep7"}
        )

    assert added.structured_content["kind"] == "import"
    assert added.structured_content["trigger"] == "mcp"
    assert (
        added.structured_content["download_id"],
        added.structured_content["new"],
    ) == (
        "ep7",
        True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "arguments", "outcome", "sentence"),
    [
        (
            "list_downloads",
            {"feed_id": SCHEDULED, "limit": "many"},
            "invalid_arguments",
            'limit is "many"; expected an integer.',
        ),
        (
            "list_downloads",
            {"feed_id": SCHEDULED, "limit": "20"},
            "invalid_arguments",
            'limit is "20"; expected an integer.',
        ),
        (
            "list_downloads",
            {"feed_id": SCHEDULED, "limit": 500},
            "invalid_arguments",
            "limit is 500; the maximum is 100.",
        ),
        (
            "sync_feed",
            {"feed": SCHEDULED, "sinse": "2026-11-05"},
            "invalid_arguments",
            "feed and sinse are not parameters of this call. feed_id is required. "
            "Parameters: feed_id, since.",
        ),
        (
            "sync_feed",
            {"feed_id": None},
            "invalid_arguments",
            "feed_id is null; expected a string.",
        ),
        (
            "get_statuss",
            {},
            "invalid_arguments",
            'No tool "get_statuss". Tools: read_guide, get_status, get_feed, '
            "list_downloads, get_download, search_transcripts, read_transcript, "
            "create_clip, "
            "list_clips, remove_clip, name_speaker, fix_spelling, list_spellings, "
            "remove_spelling, get_history, get_config, get_run, "
            "preview_feed, set_feed, set_config, remove_feed, sync_feed, "
            "add_download, retry_downloads, refresh_metadata, remove_downloads, "
            "list_calls.",
        ),
        (
            "sync_feed",
            {"feed_id": SCHEDULED, "since": "11/05/2026"},
            "invalid_arguments",
            'since is "11/05/2026"; expected a date such as 2026-11-05.',
        ),
        (
            "refresh_metadata",
            {"feed_id": SCHEDULED, "download_ids": []},
            "invalid_arguments",
            "download_ids has 0 items; the minimum is 1.",
        ),
        (
            "sync_feed",
            {"feed_id": "vergecast"},
            "refused",
            'No feed "vergecast". Feeds: paused, picks, the-vergecast.',
        ),
        (
            "get_run",
            {"run_id": "run_missing"},
            "refused",
            'No run "run_missing".',
        ),
    ],
)
async def test_a_call_that_fails_returns_one_sentence_and_is_recorded(
    connect: Connect,
    http: httpx2.AsyncClient,
    coordinator: MagicMock,
    name: str,
    arguments: dict[str, Any],
    outcome: str,
    sentence: str,
) -> None:
    """The client gets anypod's sentence as an error result; list_calls shows it."""
    async with connect() as client:
        result = await client.call_tool(name, arguments)
        calls = await client.call_tool("list_calls", {"outcome": outcome})

    assert result.is_error
    assert result.content == [types.TextContent(text=sentence)]
    [call] = calls.structured_content["calls"]
    assert (call["interface"], call["name"], call["arguments"]) == (
        "mcp",
        name,
        arguments,
    )
    assert (call["outcome"], call["error"]) == (outcome, sentence)
    assert not coordinator.mock_calls


@pytest.mark.asyncio
async def test_a_call_the_sdk_refuses_before_the_tool_runs_is_answered_and_recorded(
    http: httpx2.AsyncClient,
) -> None:
    """Arguments sent as a JSON string are answered and recorded.

    They never reach a tool; the caller still gets anypod's sentence.
    """
    response = await _rpc(
        http,
        "tools/call",
        {"name": "list_downloads", "arguments": '{"feed_id": "picks"}'},
    )

    calls = await _calls(http, interface="mcp")
    sentence = 'arguments is "{\\"feed_id\\": \\"picks\\"}"; expected an object.'
    assert response.json()["result"] == {
        "content": [{"type": "text", "text": sentence}],
        "isError": True,
    }
    [call] = calls["calls"]
    assert (call["name"], call["arguments"], call["outcome"], call["error"]) == (
        "list_downloads",
        {"arguments": '{"feed_id": "picks"}'},
        "invalid_arguments",
        sentence,
    )


@pytest.mark.asyncio
async def test_a_null_argument_counts_as_omitting_it(
    connect: Connect, coordinator: MagicMock
) -> None:
    """A host that sends null for an unset optional argument gets its default."""
    async with connect() as client:
        retried = await client.call_tool(
            "retry_downloads", {"feed_id": SCHEDULED, "download_ids": None}
        )
        refreshed = await client.call_tool(
            "refresh_metadata",
            {"feed_id": SCHEDULED, "download_ids": ["ep1"], "what": None},
        )
        listed = await client.call_tool("list_calls", {"limit": None})

    assert (retried.is_error, refreshed.is_error, listed.is_error) == (
        False,
        False,
        False,
    )
    assert coordinator.retry.await_args.args[3] is None
    assert refreshed.structured_content["kind"] == "refresh_metadata"
    assert [call["arguments"] for call in listed.structured_content["calls"]] == [
        {"feed_id": SCHEDULED, "download_ids": ["ep1"], "what": None},
        {"feed_id": SCHEDULED, "download_ids": None},
    ]


@pytest.mark.asyncio
async def test_refresh_metadata_takes_null_downloads_but_not_none_at_all(
    connect: Connect, coordinator: MagicMock
) -> None:
    """A whole feed is asked for with ``download_ids: null``, never by leaving it out."""
    async with connect() as client:
        whole = await client.call_tool(
            "refresh_metadata",
            {"feed_id": SCHEDULED, "download_ids": None, "what": ["chapters"]},
        )
        omitted = await client.call_tool(
            "refresh_metadata", {"feed_id": SCHEDULED, "what": ["chapters"]}
        )

    assert (whole.is_error, omitted.is_error) == (False, True)
    assert coordinator.refresh_metadata.await_count == 1


@pytest.mark.asyncio
async def test_a_call_succeeds_under_any_host_and_origin_without_a_session(
    http: httpx2.AsyncClient,
) -> None:
    """A call with a public Host and Origin succeeds without initialize.

    Behind a reverse proxy the Host and Origin are the public ones, and the
    server keeps no session.
    """
    response = await _rpc(
        http,
        "tools/call",
        {"name": "get_status", "arguments": {}},
        headers={
            "Host": "anypod.example.net",
            "Origin": "https://agents.example.org",
            "User-Agent": "proxied-agent/1.0",
        },
    )

    calls = await _calls(http, name="get_status")
    assert response.status_code == 200
    assert "mcp-session-id" not in response.headers
    assert response.json()["result"]["isError"] is False
    [call] = calls["calls"]
    assert (call["client"], call["outcome"]) == ("proxied-agent/1.0", "ok")


@pytest.mark.asyncio
async def test_the_transport_requests_are_not_recorded_as_admin_calls(
    connect: Connect, http: httpx2.AsyncClient
) -> None:
    """Only the tool calls of a session are recorded, not its HTTP requests."""
    async with connect() as client:
        await client.list_tools()
        await client.call_tool("get_status", {})

    calls = await _calls(http)
    assert [call["name"] for call in calls["calls"]] == ["get_status"]
