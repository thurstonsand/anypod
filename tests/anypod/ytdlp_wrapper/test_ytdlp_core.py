# pyright: reportPrivateUsage=false
"""Tests for low-level yt-dlp subprocess handling."""

import asyncio
from collections.abc import Callable
import contextlib
import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from anypod.exceptions import YtdlpApiError, YtdlpProcessError
from anypod.ytdlp_wrapper.core import YtdlpArgs, YtdlpCore
from anypod.ytdlp_wrapper.core.core import _listing_lines


@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_raises_on_dns_resolution_error(
    mock_create_subprocess_exec: AsyncMock,
):
    """DNS failures make playlist metadata unreliable and should fail the sync."""
    mock_proc = MagicMock()
    mock_proc.returncode = 1
    mock_proc.communicate = AsyncMock(
        return_value=(
            b"",
            b"ERROR: Unable to download webpage: <urlopen error "
            b"[Errno -3] Temporary failure in name resolution>",
        )
    )
    mock_proc.wait = AsyncMock()
    mock_create_subprocess_exec.return_value = mock_proc

    with pytest.raises(YtdlpApiError):
        await YtdlpCore.extract_downloads_info(
            YtdlpArgs(), "https://youtube.com/playlist?list=test"
        )


@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_ignores_non_network_ytdlp_errors(
    mock_create_subprocess_exec: AsyncMock,
):
    """Non-network yt-dlp errors remain ignored for partial/filtered playlist cases."""
    mock_proc = MagicMock()
    mock_proc.returncode = 101
    mock_proc.communicate = AsyncMock(
        return_value=(
            b"",
            b"ERROR: [youtube] abc123: Video unavailable. This video is private",
        )
    )
    mock_proc.wait = AsyncMock()
    mock_create_subprocess_exec.return_value = mock_proc

    result = await YtdlpCore.extract_downloads_info(
        YtdlpArgs(), "https://youtube.com/playlist?list=test"
    )

    assert result.payload.entries == []
    assert result.payload.observed == []


@pytest.mark.parametrize(
    ("returncode", "stderr"),
    [
        (1, b"ERROR: Unable to download webpage: HTTP Error 403: Forbidden"),
        (1, b"Traceback (most recent call last):\nKeyError: 'contents'"),
        (2, b"yt-dlp: error: no such option: --bogus"),
        (-9, b""),
        (1, b"ERROR: [youtube:tab] UCchannel/videos: HTTP Error 429"),
        (
            1,
            b"ERROR: [youtube] abc123: This video is private\n"
            b"ERROR: [youtube:tab] PLlist page 2: HTTP Error 403: Forbidden",
        ),
        (
            1,
            b"ERROR: [youtube] abc123: This video is private\n"
            b'ERROR: Skipping the remaining entries in playlist "c" since 1 items failed',
        ),
        (1, b"ERROR: Unsupported URL: https://example.com"),
    ],
    ids=[
        "refused",
        "crash",
        "usage",
        "killed",
        "youtube_tab",
        "youtube_page_after_an_entry_error",
        "gave_up_after_entry_errors",
        "unsupported_source",
    ],
)
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_raises_when_yt_dlp_fails_as_a_whole(
    mock_create_subprocess_exec: AsyncMock, returncode: int, stderr: bytes
):
    """A listing that failed outright is no empty listing, or the sync cursor would pass unseen videos."""
    mock_proc = MagicMock()
    mock_proc.returncode = returncode
    mock_proc.communicate = AsyncMock(return_value=(b"", stderr))
    mock_proc.wait = AsyncMock()
    mock_create_subprocess_exec.return_value = mock_proc

    with pytest.raises(YtdlpProcessError):
        await YtdlpCore.extract_downloads_info(YtdlpArgs(), "https://example.com")


@pytest.mark.parametrize("returncode", [1, 101])
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_raises_when_the_source_blocks_entries(
    mock_create_subprocess_exec: AsyncMock, returncode: int
):
    """A bot check names a video, but the video is fine and must be listed again."""
    mock_proc = MagicMock()
    mock_proc.returncode = returncode
    mock_proc.communicate = AsyncMock(
        return_value=(
            b"",
            "ERROR: [youtube] abc123: Sign in to confirm you\u2019re not a bot.".encode(),
        )
    )
    mock_proc.wait = AsyncMock()
    mock_create_subprocess_exec.return_value = mock_proc

    with pytest.raises(YtdlpApiError):
        await YtdlpCore.extract_downloads_info(YtdlpArgs(), "https://example.com")


@pytest.mark.parametrize(
    ("call", "returncode", "stderr", "outcome", "blocked"),
    [
        ("listing", 0, b"", "ok", None),
        (
            "listing",
            1,
            b"ERROR: [youtube] abc123: Video unavailable. This video is private",
            "partial",
            None,
        ),
        (
            "listing",
            1,
            "ERROR: [youtube] abc123: Sign in to confirm you\u2019re not a bot.".encode(),
            "partial",
            "bot_check",
        ),
        (
            "download",
            1,
            b"ERROR: [youtube] abc123: Unable to download webpage: HTTP Error 429: Too Many Requests",
            "failed",
            "rate_limit",
        ),
        (
            "download",
            1,
            b"ERROR: [youtube] abc123: This video is not available yet. Try again later.",
            "failed",
            None,
        ),
        ("download", 0, b"", "ok", None),
        ("listing", 101, b"", "ok", None),
        ("download", 101, b"", "failed", None),
    ],
)
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_each_ytdlp_call_logs_its_outcome_and_whether_the_source_blocked_it(
    mock_create_subprocess_exec: AsyncMock,
    metric_events: Callable[[], tuple[list[dict[str, Any]], list[dict[str, Any]]]],
    call: str,
    returncode: int,
    stderr: bytes,
    outcome: str,
    blocked: str | None,
):
    """A bot check or rate limit shows on the call's metric event, whatever its exit.

    The event names the URL's host, not the URL, whose query can carry anything.
    """
    mock_proc = MagicMock()
    mock_proc.returncode = returncode
    mock_proc.communicate = AsyncMock(return_value=(b"", stderr))
    mock_create_subprocess_exec.return_value = mock_proc
    url = "https://www.youtube.com/watch?v=abc123&signature=sentinel"

    with contextlib.suppress(YtdlpApiError):
        if call == "listing":
            await YtdlpCore.extract_downloads_info(YtdlpArgs(), url)
        else:
            await YtdlpCore.download(YtdlpArgs(), url)

    _, in_file = metric_events()
    [event] = [e for e in in_file if e["event"] == "ytdlp_call"]
    assert (
        event["kind"],
        event["host"],
        event["outcome"],
        event["blocked"],
        event["exit_code"],
    ) == (call, "www.youtube.com", outcome, blocked, returncode)
    assert "sentinel" not in json.dumps(in_file)


@pytest.mark.parametrize(
    "bad_observation",
    [
        '{"id": 42}',
        '{"id": "b", "upload_date": "20260230"}',
        '{"id": "b", "upload_date": 20260101}',
        '{"id": "b", "title": ["a"]}',
        '{"id": "b", "playlist_id": 7}',
        '["b"]',
    ],
)
def test_listing_lines_drops_a_malformed_observation_and_keeps_the_selection(
    bad_observation: str,
):
    """An observation the history cannot read is dropped; selected entries stay."""
    tag = "anypod-test "
    stdout = "\n".join(
        [
            f'{tag}{{"id": "a", "upload_date": "20260101", "playlist_id": "PL"}}',
            f"{tag}{bad_observation}",
            '{"id": "a", "upload_date": "20260101"}',
        ]
    )

    selected, observed = _listing_lines(stdout, tag)

    assert [info.required("id", str) for info in selected] == ["a"]
    assert [info.required("id", str) for info in observed] == ["a"]


@pytest.mark.parametrize(
    ("returncode", "stderr", "truncated"),
    [
        (0, "Incomplete data received. Giving up after 3 retries", True),
        (101, "Incomplete data received. Giving up after 3 retries", False),
        (0, "Incomplete data received. Retrying (1/3)...", False),
    ],
    ids=["gave_up", "reached_the_cursor", "recovered"],
)
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_a_listing_youtube_stopped_answering_is_truncated(
    mock_create_subprocess_exec: AsyncMock,
    returncode: int,
    stderr: str,
    truncated: bool,
):
    """All yt-dlp gives is a warning, which anypod must ask for."""
    mock_proc = MagicMock()
    mock_proc.returncode = returncode
    mock_proc.communicate = AsyncMock(
        return_value=(b'{"id": "a"}', f"WARNING: [youtube:tab] {stderr}\n".encode())
    )
    mock_create_subprocess_exec.return_value = mock_proc

    listing = (
        await YtdlpCore.extract_downloads_info(YtdlpArgs(), "https://example.com")
    ).payload

    assert "--no-warnings" not in mock_create_subprocess_exec.call_args[0]
    assert (len(listing.entries), listing.truncated) == (1, truncated)


async def test_cancelled_download_stops_yt_dlp_and_everything_it_started(
    caplog: pytest.LogCaptureFixture,
):
    """Cancelling a download kills yt-dlp, even when it runs under a launcher.

    The call still logs its metric event, as interrupted.

    Under pytest yt-dlp runs as ``uv run yt-dlp``, so the process anypod
    starts is uv and yt-dlp is its child. A local server that never answers
    holds yt-dlp mid-download; yt-dlp closing its connection shows it died.
    """
    connected = asyncio.Event()
    disconnected = asyncio.Event()

    async def hold(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        connected.set()
        while await reader.read(1024):
            pass
        disconnected.set()
        writer.close()

    server = await asyncio.start_server(hold, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        download = asyncio.create_task(
            YtdlpCore.download(YtdlpArgs(), f"http://127.0.0.1:{port}/episode.mp4")
        )
        async with asyncio.timeout(30):
            await connected.wait()

        download.cancel()
        with pytest.raises(asyncio.CancelledError):
            await download

        async with asyncio.timeout(5):
            await disconnected.wait()

    [event] = [
        vars(r) for r in caplog.records if getattr(r, "event", None) == "ytdlp_call"
    ]
    assert (event["kind"], event["outcome"]) == ("download", "interrupted")


class _EntryRejectedError(Exception):
    pass


async def test_an_entry_callback_error_reaches_the_caller_and_stops_yt_dlp(
    tmp_path: Path,
):
    """An exception from on_entry while yt-dlp still runs is the one raised.

    The info JSON's first entry is printed at once; its second points at a
    local server that never answers. The callback rejects the first entry
    only once yt-dlp is waiting on that server, so yt-dlp is still running.
    """
    connected = asyncio.Event()
    disconnected = asyncio.Event()

    async def hold(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        connected.set()
        while await reader.read(1024):
            pass
        disconnected.set()
        writer.close()

    server = await asyncio.start_server(hold, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    info_json = tmp_path / "listing.info.json"
    info_json.write_text(
        json.dumps(
            {
                "_type": "playlist",
                "id": "listing",
                "title": "Listing",
                "extractor": "generic",
                "extractor_key": "Generic",
                "entries": [
                    {
                        "id": "first",
                        "title": "First",
                        "url": f"http://127.0.0.1:{port}/first.mp4",
                        "ext": "mp4",
                        "extractor": "generic",
                        "extractor_key": "Generic",
                        "webpage_url": f"http://127.0.0.1:{port}/first.mp4",
                    },
                    {
                        "_type": "url",
                        "url": f"http://127.0.0.1:{port}/second.mp4",
                        "ie_key": "Generic",
                    },
                ],
            }
        )
    )

    async def reject(entry: dict[str, Any]) -> None:
        await connected.wait()
        raise _EntryRejectedError(entry["id"])

    async with server:
        with pytest.raises(_EntryRejectedError):
            async with asyncio.timeout(30):
                await YtdlpCore.process_info_json(
                    YtdlpArgs().no_clean_info_json().load_info_json(info_json), reject
                )

        async with asyncio.timeout(5):
            await disconnected.wait()
