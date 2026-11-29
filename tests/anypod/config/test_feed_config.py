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
        "-wI5",
        "--lazy-playlist",
        "--flat-playlist",
        "--dump-json",
        "-j",
        "-qj",
        "--dump-single-json",
        "-J",
        "--print 'pre_process:{id}'",
        "-O 'pre_process:{id}'",
        "-O%(title)s",
        "--skip-download",
        "--no-download",
        "--paths /tmp",
        "--paths=/tmp",
        "-P /tmp",
        "-qP/tmp",
        "--output '%(id)s.%(ext)s'",
        "-o%(id)s.%(ext)s",
        "-qo '%(id)s.%(ext)s'",
        "--update",
        "-U",
        "-qU",
        "--update-to nightly",
        "-f best --flat-playlist",
        "--skip-downlo",
        "--playlist-item=1",
        "-f",
        "--version",
        "-f best --version",
    ],
)
def test_yt_args_rejects_reserved_arguments(yt_args: str):
    """Options anypod passes to yt-dlp itself, and arguments yt-dlp cannot parse, are refused.

    So is an option that makes yt-dlp print and exit, which must not exit anypod.
    """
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
        (
            '--postprocessor-args "-movflags +faststart"',
            ["--postprocessor-args", "-movflags +faststart"],
        ),
        (
            '--postprocessor-args "-output_ts_offset 1"',
            ["--postprocessor-args", "-output_ts_offset 1"],
        ),
        ("-f bv*+ba/b -S res,ext", ["-f", "bv*+ba/b", "-S", "res,ext"]),
        ("--no-update --no-lazy-playlist", ["--no-update", "--no-lazy-playlist"]),
    ],
)
def test_yt_args_accepts_other_arguments(yt_args: str, expected: list[str]):
    """Filters, format choice and extractor options pass validation."""
    feed = FeedConfig.model_validate(
        {"url": "https://x.test", "schedule": "@daily", "yt_args": yt_args}
    )

    assert feed.yt_args == expected


@pytest.mark.parametrize(
    "schedule",
    ["0 0 L * *", "0 0 1W * *", "0 0 ? * *", "0 0 * * 1#2", "61 * * * *"],
)
def test_schedule_the_scheduler_cannot_run_is_refused(schedule: str):
    """A schedule croniter reads but APScheduler rejects, or would misread, is invalid config."""
    with pytest.raises(ValidationError):
        FeedConfig.model_validate({"url": "https://x.test", "schedule": schedule})


@pytest.mark.parametrize(
    "schedule", ["0 3 * * *", "@daily", "*/15 * * * *", "30 */2 * * 1-5", "0 0 * * 7"]
)
def test_schedule_the_scheduler_runs_is_accepted(schedule: str):
    """Plain fields, ranges, lists, steps and shortcuts stay valid."""
    feed = FeedConfig.model_validate({"url": "https://x.test", "schedule": schedule})

    assert feed.schedule is not None
