# pyright: reportPrivateUsage=false

"""Tests that every admin API request is recorded and listed by GET /calls."""

from collections.abc import AsyncGenerator
from unittest.mock import MagicMock

import anyio
from fastapi import FastAPI
from helpers.admin_seed import SCHEDULED
import httpx
import pytest
import pytest_asyncio
from starlette.types import Message, Scope


@pytest_asyncio.fixture
async def client(admin_app: FastAPI) -> AsyncGenerator[httpx.AsyncClient]:
    """An HTTP client for the admin app, identifying itself as a test agent."""
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=admin_app, raise_app_exceptions=False),
        base_url="http://anypod.test/admin",
        headers={"User-Agent": "test-agent/1.0"},
    ) as http:
        yield http


@pytest.mark.asyncio
async def test_every_admin_request_is_recorded_with_its_outcome(
    client: httpx.AsyncClient, coordinator: MagicMock
) -> None:
    """Requests FastAPI refuses before any route code runs are recorded too."""
    sync = await client.post(
        f"/feeds/{SCHEDULED}/sync", params={"wait": 5}, json={"since": "2026-11-01"}
    )
    await client.get(f"/feeds/{SCHEDULED}/downloads", params={"limit": "many"})
    await client.post(f"/feeds/{SCHEDULED}/sync", json={"sinse": "2026-11-05"})
    await client.post("/feeds/vergecast/sync")
    await client.get("/feeds/vergecast/bogus")
    coordinator.regenerate_rss.side_effect = RuntimeError("disk on fire")
    await client.delete(f"/feeds/{SCHEDULED}/downloads/ep1", params={"reason": "x"})

    calls = (await client.get("/calls", params={"interface": "api"})).json()["calls"]

    assert [
        (call["name"], call["arguments"], call["outcome"], call["error"])
        for call in reversed(calls)
    ] == [
        (
            "POST /feeds/{feed_id}/sync",
            {"feed_id": SCHEDULED, "wait": "5", "since": "2026-11-01"},
            "ok",
            None,
        ),
        (
            "GET /feeds/{feed_id}/downloads",
            {"feed_id": SCHEDULED, "limit": "many"},
            "invalid_arguments",
            'limit is "many"; expected an integer.',
        ),
        (
            "POST /feeds/{feed_id}/sync",
            {"feed_id": SCHEDULED, "sinse": "2026-11-05"},
            "invalid_arguments",
            "sinse is not a parameter of this call. Parameters: since.",
        ),
        (
            "POST /feeds/{feed_id}/sync",
            {"feed_id": "vergecast"},
            "refused",
            'No feed "vergecast". Feeds: paused, picks, the-vergecast.',
        ),
        ("GET /feeds/vergecast/bogus", {}, "invalid_arguments", "Not Found"),
        (
            "DELETE /feeds/{feed_id}/downloads/{download_id}",
            {"feed_id": SCHEDULED, "download_id": "ep1", "reason": "x"},
            "error",
            "anypod failed unexpectedly; its log has the details.",
        ),
    ]
    assert calls[-1]["run_id"] == sync.json()["run_id"]
    assert calls[-1]["client"] == "test-agent/1.0"
    assert calls[-1]["interface"] == "api"


@pytest.mark.asyncio
async def test_list_calls_summarizes_every_match_beyond_the_limit(
    client: httpx.AsyncClient,
) -> None:
    """The summary counts every matching call, not only the ones returned."""
    for limit in (500, 500, 300, 5):
        await client.get(f"/feeds/{SCHEDULED}/downloads", params={"limit": limit})
    await client.post("/feeds/vergecast/sync")

    listed = (
        await client.get(
            "/calls", params={"name": "GET /feeds/{feed_id}/downloads", "limit": 2}
        )
    ).json()

    assert [call["arguments"]["limit"] for call in listed["calls"]] == ["5", "300"]
    assert listed["truncated"] == (
        "4 calls match and 2 are shown. Narrow by name, outcome or since to see "
        "the others."
    )
    assert listed["summary"] == [
        {
            "name": "GET /feeds/{feed_id}/downloads",
            "calls": 4,
            "by_outcome": {"ok": 1, "invalid_arguments": 3},
            "top_errors": [
                {"error": "limit is 500; the maximum is 100.", "count": 2},
                {"error": "limit is 300; the maximum is 100.", "count": 1},
            ],
        }
    ]


@pytest.mark.asyncio
async def test_arguments_are_stored_as_sent_with_long_strings_cut(
    client: httpx.AsyncClient,
) -> None:
    """A blank value is kept, and a string over 2,000 characters is cut to 2,000."""
    await client.delete(f"/feeds/{SCHEDULED}/downloads/ep1", params={"reason": ""})
    await client.delete(
        f"/feeds/{SCHEDULED}/downloads/missing", params={"reason": "y" * 2500}
    )

    calls = (await client.get("/calls")).json()["calls"]
    assert [call["arguments"]["reason"] for call in calls] == ["y" * 2000, ""]


@pytest.mark.asyncio
async def test_a_path_value_wins_over_the_query_and_the_query_over_the_body(
    client: httpx.AsyncClient,
) -> None:
    """A name sent in several places is recorded with one value, by precedence."""
    await client.post(
        f"/feeds/{SCHEDULED}/sync",
        params={"feed_id": "from-query", "since": "2026-11-02"},
        json={"feed_id": "from-body", "since": "2026-11-01", "only_body": True},
    )

    [call] = (await client.get("/calls")).json()["calls"]
    assert call["arguments"] == {
        "feed_id": SCHEDULED,
        "since": "2026-11-02",
        "only_body": True,
    }


async def _serve(app: FastAPI, method: str, path: str, chunks: list[bytes]) -> int:
    """Serve one request straight over ASGI, sending its body in these chunks.

    Once the chunks are sent, receiving again waits forever, as a client that
    sent no more would. Returns the response status.
    """
    messages: list[Message] = [
        {"type": "http.request", "body": chunk, "more_body": i < len(chunks) - 1}
        for i, chunk in enumerate(chunks)
    ]
    status = 0

    async def receive() -> Message:
        if messages:
            return messages.pop(0)
        await anyio.sleep_forever()
        raise AssertionError("unreachable")

    async def send(message: Message) -> None:
        nonlocal status
        if message["type"] == "http.response.start":
            status = message["status"]

    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "root_path": "",
        "query_string": b"",
        "headers": [(b"host", b"anypod.test"), (b"content-type", b"application/json")],
        "client": ("127.0.0.1", 1),
        "server": ("anypod.test", 80),
    }
    with anyio.fail_after(5):
        await app(scope, receive, send)
    return status


@pytest.mark.asyncio
async def test_the_recorder_reads_the_body_only_as_the_route_does(
    admin_app: FastAPI, client: httpx.AsyncClient
) -> None:
    """A GET is answered without waiting for a body, and a route sees the body sent."""
    status_code = await _serve(admin_app, "GET", "/admin/status", [])
    sync_code = await _serve(
        admin_app,
        "POST",
        f"/admin/feeds/{SCHEDULED}/sync",
        [b'{"since": "2026-', b'11-01"}'],
    )

    calls = (await client.get("/calls")).json()["calls"]
    assert (status_code, sync_code) == (200, 200)
    assert [(call["name"], call["arguments"]) for call in reversed(calls)] == [
        ("GET /status", {}),
        ("POST /feeds/{feed_id}/sync", {"feed_id": SCHEDULED, "since": "2026-11-01"}),
    ]
