# pyright: reportPrivateUsage=false
"""Tests for low-level yt-dlp subprocess handling."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from anypod.exceptions import YtdlpApiError
from anypod.ytdlp_wrapper.core import YtdlpArgs, YtdlpCore
from anypod.ytdlp_wrapper.core.core import _listing_lines


@pytest.mark.asyncio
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


@pytest.mark.asyncio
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


@pytest.mark.asyncio
@patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
async def test_extract_downloads_info_ignores_generic_non_network_ytdlp_errors(
    mock_create_subprocess_exec: AsyncMock,
):
    """Generic non-network yt-dlp errors return an empty payload without raising."""
    mock_proc = MagicMock()
    mock_proc.returncode = 1
    mock_proc.communicate = AsyncMock(
        return_value=(b"", b"ERROR: Unsupported URL: https://example.com")
    )
    mock_proc.wait = AsyncMock()
    mock_create_subprocess_exec.return_value = mock_proc

    result = await YtdlpCore.extract_downloads_info(YtdlpArgs(), "https://example.com")

    assert result.payload.entries == []
    assert result.payload.observed == []
    assert result.payload.errors == {}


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
