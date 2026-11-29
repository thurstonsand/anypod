# pyright: reportPrivateUsage=false
"""Tests for low-level yt-dlp subprocess handling."""

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from anypod.exceptions import YtdlpApiError
from anypod.ytdlp_wrapper.core import YtdlpArgs, YtdlpCore


@pytest.mark.asyncio
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_raises_on_dns_resolution_error(
    mock_create_subprocess_exec: AsyncMock,
    tmp_path: Path,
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
            YtdlpArgs(),
            "https://youtube.com/playlist?list=test",
            tmp_path / "observed.jsonl",
        )


@pytest.mark.asyncio
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_ignores_non_network_ytdlp_errors(
    mock_create_subprocess_exec: AsyncMock,
    tmp_path: Path,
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
        YtdlpArgs(),
        "https://youtube.com/playlist?list=test",
        tmp_path / "observed.jsonl",
    )

    assert result.payload.entries == []
    assert result.payload.observed == []


@pytest.mark.asyncio
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_ignores_generic_non_network_ytdlp_errors(
    mock_create_subprocess_exec: AsyncMock,
    tmp_path: Path,
):
    """Generic non-network yt-dlp errors return an empty payload without raising."""
    mock_proc = MagicMock()
    mock_proc.returncode = 1
    mock_proc.communicate = AsyncMock(
        return_value=(b"", b"ERROR: Unsupported URL: https://example.com")
    )
    mock_proc.wait = AsyncMock()
    mock_create_subprocess_exec.return_value = mock_proc

    result = await YtdlpCore.extract_downloads_info(
        YtdlpArgs(), "https://example.com", tmp_path / "observed.jsonl"
    )

    assert result.payload.entries == []
    assert result.payload.observed == []
    assert result.payload.errors == {}


@pytest.mark.asyncio
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_reports_observed_entries_and_entry_errors(
    mock_create_subprocess_exec: AsyncMock,
    tmp_path: Path,
):
    """The listing holds what yt-dlp wrote before its filters, and each entry's error.

    yt-dlp writes every entry it reaches to the file named after
    ``--print-to-file``. Errors are keyed by the ID they name, whether an
    entry's or the listing's own, and only the first error of an ID is kept.
    """
    observed_file = tmp_path / "observed.jsonl"
    printed = {"id": "takenvid", "title": "Taken", "upload_date": "20261124"}
    stderr = "\n".join(
        [
            "ERROR: [youtube] privvid: Video unavailable. This video is private",
            "ERROR: [youtube] privvid: Sign in to confirm your age",
            "ERROR: [patreon] 176033611: You do not have access to this post",
            "ERROR: [youtube:tab] UCchannel: This channel does not have a shorts tab",
            "WARNING: [youtube] slowvid: Some formats are missing",
        ]
    )

    def write_observed(*cmd: Any, **_kwargs: Any) -> MagicMock:
        flag = cmd.index("--print-to-file")
        assert cmd[flag + 1].startswith("pre_process:")
        Path(cmd[flag + 2]).write_text(
            json.dumps({"id": "newvid", "upload_date": "20261125"})
            + "\n"
            + json.dumps({"id": "takenvid", "upload_date": "20261124"})
            + "\n"
        )
        proc = MagicMock()
        proc.returncode = 1
        proc.communicate = AsyncMock(
            return_value=(json.dumps(printed).encode(), stderr.encode())
        )
        proc.wait = AsyncMock()
        return proc

    mock_create_subprocess_exec.side_effect = write_observed

    result = await YtdlpCore.extract_downloads_info(
        YtdlpArgs(), "https://www.youtube.com/@test/videos", observed_file
    )

    assert [info.required("id", str) for info in result.payload.entries] == ["takenvid"]
    assert [info.required("id", str) for info in result.payload.observed] == [
        "newvid",
        "takenvid",
    ]
    assert result.payload.errors == {
        "privvid": "Video unavailable. This video is private",
        "176033611": "You do not have access to this post",
        "UCchannel": "This channel does not have a shorts tab",
    }
