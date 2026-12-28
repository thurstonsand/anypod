"""Tests for YtdlpSource: which of the entries at an episode's URL is the episode."""

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest

from anypod.config import FeedConfig
from anypod.db.types import Download, DownloadStatus
from anypod.ytdlp_wrapper import YtdlpSource, YtdlpWrapper


def _entry(id: str, title: str) -> Download:
    return Download(
        feed_id="talk",
        id=id,
        source_url="https://example.com/post",
        title=title,
        published=datetime(2026, 11, 1, tzinfo=UTC),
        ext="mp4",
        mime_type="video/mp4",
        filesize=1,
        duration=60,
        status=DownloadStatus.QUEUED,
    )


@pytest.mark.parametrize(
    ("at_the_url", "title"),
    [
        ([], None),
        (["ep"], "ep now"),
        (["other"], None),
        (["other", "ep"], "ep now"),
        (["other", "another"], None),
    ],
)
async def test_refresh_finds_the_episode_among_the_entries_at_its_url(
    at_the_url: list[str], title: str | None
) -> None:
    """A post may hold several videos, and another video at the URL is never taken for the episode."""
    wrapper = MagicMock(spec=YtdlpWrapper)
    wrapper.fetch_new_downloads_metadata = AsyncMock(
        return_value=[_entry(id, f"{id} now") for id in at_the_url]
    )
    config = FeedConfig.model_validate(
        {"url": "https://example.com/talk", "schedule": "0 * * * *"}
    )

    fetched = await YtdlpSource(wrapper, None).refresh_episode(
        config, _entry("ep", "ep before")
    )

    assert (fetched.title if fetched else None) == title
    assert (
        wrapper.fetch_new_downloads_metadata.await_args.kwargs["source_url"]
        == "https://example.com/post"
    )
