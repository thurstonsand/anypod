"""Every filter recipe in the guide's filters topic selects what the guide says.

Each recipe is replayed, as preview_feed replays it, over a capture of a
sanitized snapshot served offline as a live source. The expected selections
are worked out from the snapshots' own fields, not from yt-dlp.
"""

from collections.abc import Awaitable, Callable
import json
from pathlib import Path
import re
from typing import Any

from helpers.snapshot_sources import (
    SNAPSHOT_DIR,
    SNAPSHOT_URLS,
    serve_snapshots,
    snapshot_ytdlp_wrapper,
)
import pytest

from anypod.config import FeedConfig
from anypod.db.types import RejectionRule, SourceType
from anypod.path_manager import PathManager
from anypod.preview import Capture, CaptureStore, Outcome, SourceCapturer, replay
from anypod.ytdlp_wrapper import YtdlpWrapper

_GUIDE = Path(__file__).parents[3] / "src" / "anypod" / "server" / "mcp" / "guide"
_RECIPES = (
    (_GUIDE / "filters.md").read_text().split("## Recipes\n", 1)[1].split("\n## ")[0]
)

VIDEO_ONLY = "--match-filters \"vcodec & vcodec != 'none'\""
TITLE_MATCHES = "--match-filters \"title ~= '(?i)^ep'\""
TITLE_DOES_NOT_MATCH = "--match-filters \"title !~= '(?i)audio'\""
LONGER_THAN_TEN_MINUTES = '--match-filters "duration >? 600"'


@pytest.fixture(autouse=True)
def snapshot_sources(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve the snapshots as live sources, with no network."""
    serve_snapshots(monkeypatch, SNAPSHOT_DIR)


@pytest.fixture
def ytdlp_wrapper(tmp_path: Path) -> YtdlpWrapper:
    """The production wrapper and handlers."""
    return snapshot_ytdlp_wrapper(PathManager(tmp_path / "data", "http://anypod.test"))


type Preview = Callable[[str, str | None], Awaitable[list[Outcome]]]


@pytest.fixture
def preview(ytdlp_wrapper: YtdlpWrapper, tmp_path: Path) -> Preview:
    """Replays a config over a capture of one snapshot, capturing each source once."""
    store = CaptureStore(tmp_path / "captures")
    captures: dict[str, Capture] = {}

    async def seen() -> None:
        """Ignore the capture's progress."""

    async def run(source: str, yt_args: str | None) -> list[Outcome]:
        """Replay ``yt_args`` over the capture of ``source``, capturing it once."""
        url = SNAPSHOT_URLS[source]
        if source not in captures:
            captures[source] = await SourceCapturer(ytdlp_wrapper, store, None).capture(
                "feed", url, (SourceType.PLAYLIST, url), [], 500, seen
            )
        fields: dict[str, object] = {"url": url, "schedule": "0 * * * *"}
        if yt_args is not None:
            fields["yt_args"] = yt_args
        config = FeedConfig.model_validate(fields)
        return (
            await replay(ytdlp_wrapper, store, captures[source], config, 500)
        ).outcomes

    return run


def _snapshot_entries(name: str) -> list[dict[str, Any]]:
    """Return a snapshot's entries as yt-dlp dumped them."""
    lines = (SNAPSHOT_DIR / f"{name}.jsonl").read_text().splitlines()
    return [json.loads(line) for line in lines]


def _snapshot_ids(name: str, keep: Callable[[dict[str, Any]], bool]) -> set[str]:
    """Return the IDs of a snapshot's entries whose own fields pass ``keep``."""
    return {entry["id"] for entry in _snapshot_entries(name) if keep(entry)}


def _selected(outcomes: list[Outcome]) -> list[str]:
    """Return the IDs of the entries the replay selected, in source order."""
    return [o.download_id for o in outcomes if o.rule is None]


def _titles(name: str) -> dict[str, str]:
    """Return each snapshot entry's title by ID, as the snapshot records it."""
    return {entry["id"]: entry["title"] for entry in _snapshot_entries(name)}


def test_every_recipe_tested_here_is_the_one_the_guide_gives() -> None:
    """A recipe changed in the guide fails here until its test is changed too."""
    tested = [VIDEO_ONLY, TITLE_MATCHES, TITLE_DOES_NOT_MATCH, LONGER_THAN_TEN_MINUTES]

    assert re.findall(r"^- [^:]+: `([^`]+)`", _RECIPES, re.MULTILINE) == tested


@pytest.mark.asyncio
async def test_video_only_keeps_the_87_video_posts_of_187_and_drops_audio_named_none(
    preview: Preview,
) -> None:
    """Video only: 87 of 187 on the Patreon capture; bare vcodec matches there.

    With -f bestaudio every YouTube entry's chosen format reports vcodec
    ``none``, which bare ``vcodec`` lets through and the recipe does not.
    """
    patreon = await preview("patreon", VIDEO_ONLY)
    bare = await preview("patreon", '--match-filters "vcodec"')
    youtube_bare = await preview("youtube", '-f bestaudio --match-filters "vcodec"')
    youtube_recipe = await preview("youtube", f"-f bestaudio {VIDEO_ONLY}")

    entries = [o for o in patreon if o.rule is not RejectionRule.UNAVAILABLE]
    assert (len(entries), len(_selected(patreon))) == (187, 87)
    assert _selected(bare) == _selected(patreon)
    assert set(_selected(patreon)) == _snapshot_ids(
        "patreon_lemonade_stand",
        lambda entry: entry.get("vcodec") not in (None, "none"),
    )
    assert _selected(youtube_bare) == ["fa4l_jhT_zE", "i5mxp19n7m8"]
    assert _selected(youtube_recipe) == []


@pytest.mark.asyncio
async def test_title_matches_keeps_only_titles_that_start_with_ep(
    preview: Preview,
) -> None:
    """Title matches a pattern: the entries taken are those whose title starts with ep."""
    plain = await preview("patreon", None)
    recipe = await preview("patreon", TITLE_MATCHES)

    titles = _titles("patreon_lemonade_stand")
    expected = [i for i in _selected(plain) if titles[i].lower().startswith("ep")]
    assert expected
    assert len(expected) < len(_selected(plain))
    assert _selected(recipe) == expected


@pytest.mark.asyncio
async def test_title_does_not_match_drops_every_title_with_audio_in_it(
    preview: Preview,
) -> None:
    """Title does not match: the entries taken are those without audio in the title."""
    plain = await preview("patreon", None)
    recipe = await preview("patreon", TITLE_DOES_NOT_MATCH)

    titles = _titles("patreon_lemonade_stand")
    expected = [i for i in _selected(plain) if "audio" not in titles[i].lower()]
    assert len(expected) < len(_selected(plain))
    assert _selected(recipe) == expected


@pytest.mark.asyncio
async def test_longer_than_ten_minutes_keeps_entries_with_no_duration_only_with_the_question_mark(
    preview: Preview,
) -> None:
    """Without the ?, a source that reports no duration, as Patreon, loses every entry.

    On X, one post runs 342 seconds and the other reports no duration: the
    recipe drops the short one and keeps the one with no duration. Both
    YouTube videos run longer than ten minutes, and both are kept.
    """
    patreon_plain = await preview("patreon", None)
    patreon_recipe = await preview("patreon", LONGER_THAN_TEN_MINUTES)
    patreon_strict = await preview("patreon", '--match-filters "duration > 600"')
    x_recipe = await preview("x", LONGER_THAN_TEN_MINUTES)
    x_strict = await preview("x", '--match-filters "duration > 600"')

    assert _selected(patreon_plain)
    assert _selected(patreon_recipe) == _selected(patreon_plain)
    assert _selected(patreon_strict) == []
    assert _selected(x_recipe) == ["1yoKMPVVEONxQ"]
    assert _selected(x_strict) == []
    youtube_recipe = await preview("youtube", LONGER_THAN_TEN_MINUTES)
    assert set(_selected(youtube_recipe)) == _snapshot_ids(
        "youtube_videos", lambda entry: entry["duration"] > 600
    )
    assert _selected(youtube_recipe)
