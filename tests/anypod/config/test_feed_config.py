"""Tests for FeedConfig validation and field descriptions."""

from pydantic import BaseModel, ValidationError
import pytest

from anypod.config import AppSettings, FeedConfig


@pytest.mark.parametrize("model", [FeedConfig, AppSettings])
def test_every_field_has_a_description(model: type[BaseModel]):
    """Each config field carries the description get_feed and get_config show."""
    missing = [
        name for name, field in model.model_fields.items() if not field.description
    ]

    assert missing == []


@pytest.mark.parametrize(
    "yt_args",
    [
        "--break-match-filters 'upload_date>=20250101'",
        "--playlist-items 1-5",
        "-I 1:5",
        "--lazy-playlist",
        "--flat-playlist",
        "--dump-json",
        "-j",
        "--skip-download",
        "--no-download",
        "--paths /tmp",
        "--paths=/tmp",
        "-P /tmp",
        "--output '%(id)s.%(ext)s'",
        "-o%(id)s.%(ext)s",
        "-U",
        "--update",
        "-f best --flat-playlist",
        "--skip-downlo",
        "--playlist-item=1",
    ],
)
def test_yt_args_rejects_reserved_arguments(yt_args: str):
    """Arguments anypod passes to yt-dlp itself are refused in yt_args."""
    with pytest.raises(ValidationError):
        FeedConfig.model_validate(
            {"url": "https://x.test", "schedule": "@daily", "yt_args": yt_args}
        )


@pytest.mark.parametrize(
    ("yt_args", "expected"),
    [
        ("-f bestaudio", ["-f", "bestaudio"]),
        (
            "--match-filters \"vcodec & vcodec != 'none'\"",
            ["--match-filters", "vcodec & vcodec != 'none'"],
        ),
        (
            "-S res:720 --extractor-args youtube:player_client=web",
            ["-S", "res:720", "--extractor-args", "youtube:player_client=web"],
        ),
        ("--max-downloads 3", ["--max-downloads", "3"]),
    ],
)
def test_yt_args_accepts_other_arguments(yt_args: str, expected: list[str]):
    """Filters, format choice and extractor options pass validation."""
    feed = FeedConfig.model_validate(
        {"url": "https://x.test", "schedule": "@daily", "yt_args": yt_args}
    )

    assert feed.yt_args == expected
