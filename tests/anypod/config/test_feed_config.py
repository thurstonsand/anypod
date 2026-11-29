"""Tests for FeedConfig validation and field descriptions."""

from pydantic import BaseModel, ValidationError
import pytest
from yt_dlp.options import create_parser

from anypod.config import AppSettings, FeedConfig
from anypod.config.feed_config import YT_DLP_SHORT_FLAGS_WITH_VALUE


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
        "-qj",
        "-qPo",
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
        ("-fj", ["-fj"]),
        ("-qf bestaudio", ["-qf", "bestaudio"]),
    ],
)
def test_yt_args_accepts_other_arguments(yt_args: str, expected: list[str]):
    """Filters, format choice and extractor options pass validation."""
    feed = FeedConfig.model_validate(
        {"url": "https://x.test", "schedule": "@daily", "yt_args": yt_args}
    )

    assert feed.yt_args == expected


def test_short_flags_with_value_match_yt_dlp():
    """The validator's list of value-taking short flags is yt-dlp's own."""
    parser = create_parser()
    with_value = {
        flag[1]
        for flag, option in parser._short_opt.items()  # pyright: ignore[reportPrivateUsage]
        if option.takes_value()
    }

    assert with_value == set(YT_DLP_SHORT_FLAGS_WITH_VALUE)
