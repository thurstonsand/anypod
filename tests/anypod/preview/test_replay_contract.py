"""A replay of a capture selects what a sync of the same source selects.

Each sanitized snapshot is served as a live source by a yt-dlp plugin, so
both paths run the real yt-dlp offline: a sync lists it through
``fetch_new_downloads_metadata``, and a preview captures it once and
replays the same config over the capture.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
import json
from pathlib import Path
import shutil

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
from anypod.preview import Capture, CaptureStore, PreviewRule, SourceCapturer, replay
from anypod.ytdlp_wrapper import YtdlpWrapper
from anypod.ytdlp_wrapper.core.source_options import source_arguments


@dataclass(frozen=True)
class Case:
    """One config of the matrix."""

    name: str
    yt_args: str | None = None
    since: datetime | None = None
    keep_last: int | None = None
    cuts: bool = True


_AUDIO_POSTS_OUT = "--match-filters \"vcodec & vcodec != 'none'\""

# The YouTube snapshot lists its Nov 25 video before its Nov 28 one, so a
# since between them ends a sync's listing before it reaches the newer one,
# unless an earlier check, such as --dateafter, rejects the older one first.
_YOUTUBE = [
    Case("filter", '--match-filters "duration > 6000"'),
    Case("since", since=datetime(2026, 11, 26, tzinfo=UTC)),
    Case(
        "since after --dateafter",
        "--dateafter 20261126",
        since=datetime(2026, 11, 26, tzinfo=UTC),
    ),
    Case(
        "since ends after --dateafter",
        "--dateafter 20261126",
        since=datetime(2026, 11, 29, tzinfo=UTC),
    ),
    # A filter on a field the format choice sets passes on the chosen format,
    # not on the one a capture chose without the feed's -f.
    Case(
        "filter on the chosen format",
        '-f bestaudio --match-filters "vcodec=none"',
        cuts=False,
    ),
    Case("keep_last", keep_last=1),
    Case(
        "all",
        '--match-filters "duration > 6000"',
        datetime(2026, 11, 26, tzinfo=UTC),
        1,
    ),
]

_MATRIX: dict[str, tuple[str, list[Case]]] = {
    "patreon": (
        SNAPSHOT_URLS["patreon"],
        [
            Case("filter", _AUDIO_POSTS_OUT),
            Case("since", since=datetime(2026, 9, 1, tzinfo=UTC)),
            Case("keep_last", keep_last=7),
            Case("all", _AUDIO_POSTS_OUT, datetime(2026, 9, 1, tzinfo=UTC), 7),
        ],
    ),
    # The newest ten items of the same creator, listed as Patreon lists
    # them: by post URL alone, with no ID until each post is extracted.
    "patreon newest": (
        "https://www.patreon.com/anypod-snapshot/patreon_newest",
        [
            Case("filter", _AUDIO_POSTS_OUT),
            Case("since", since=datetime(2026, 11, 20, tzinfo=UTC)),
            Case("keep_last", keep_last=3),
        ],
    ),
    "youtube": (SNAPSHOT_URLS["youtube"], _YOUTUBE),
    "x": (
        SNAPSHOT_URLS["x"],
        [
            Case("filter", '--match-filters "duration"'),
            Case("since", since=datetime(2025, 12, 1, tzinfo=UTC)),
            Case("keep_last", keep_last=1),
            Case(
                "all",
                '--match-filters "duration"',
                datetime(2025, 12, 1, tzinfo=UTC),
                1,
            ),
        ],
    ),
    # A playlist that lists one video twice before the other, so keep_last=2
    # reaches only that one.
    "repeated": (
        "https://www.youtube.com/anypod-snapshot/youtube_repeated",
        [Case("keep_last", keep_last=2)],
    ),
    # A listing whose items carry no ID until each is extracted.
    "rss": (
        "https://www.youtube.com/anypod-snapshot/youtube_rss",
        [
            Case("since", since=datetime(2026, 11, 26, tzinfo=UTC)),
            Case("keep_last", keep_last=1),
        ],
    ),
    # A source whose extractor returns its videos as parts of one.
    "multi": (
        "https://www.youtube.com/anypod-snapshot/youtube_multi",
        [Case("since", since=datetime(2026, 11, 26, tzinfo=UTC))],
    ),
    # A post whose third attachment is older than since, then a newer post:
    # since alone ends the listing at that attachment, but keep_last=2 never
    # lists it, so the newer post is still reached.
    "nested": (
        "https://www.patreon.com/anypod-snapshot/patreon_nested",
        [
            Case("since", since=datetime(2026, 11, 1, tzinfo=UTC)),
            Case(
                "keep_last before since",
                since=datetime(2026, 11, 1, tzinfo=UTC),
                keep_last=2,
                cuts=False,
            ),
        ],
    ),
}


@pytest.fixture(autouse=True)
def snapshot_sources(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Serve the snapshots, and the sources built from them, with no network."""
    snapshots = tmp_path / "snapshots"
    shutil.copytree(SNAPSHOT_DIR, snapshots)
    videos = (SNAPSHOT_DIR / "youtube_videos.jsonl").read_text().splitlines()
    first = json.loads(videos[0])
    (snapshots / "youtube_repeated.jsonl").write_text(
        "\n".join([json.dumps(first), *videos]) + "\n"
    )
    for name in ("youtube_rss", "youtube_multi"):
        shutil.copy(snapshots / "youtube_videos.jsonl", snapshots / f"{name}.jsonl")
    posts = [
        json.loads(line)
        for line in (SNAPSHOT_DIR / "patreon_lemonade_stand.jsonl")
        .read_text()
        .splitlines()[:3]
    ]
    attachments, newer = posts[:2], posts[2]
    older = {
        **attachments[0],
        "id": f"{attachments[0]['id']}-old",
        "playlist_index": 3,
        "upload_date": "20261001",
        "timestamp": datetime(2026, 10, 1, tzinfo=UTC).timestamp(),
    }
    (snapshots / "patreon_nested.jsonl").write_text(
        "\n".join(json.dumps(e) for e in [*attachments, older, newer]) + "\n"
    )
    serve_snapshots(monkeypatch, snapshots)


@pytest.fixture
def ytdlp_wrapper(tmp_path: Path) -> YtdlpWrapper:
    """The production wrapper and handlers."""
    return snapshot_ytdlp_wrapper(PathManager(tmp_path / "data", "http://anypod.test"))


def _config(url: str, case: Case) -> FeedConfig:
    fields: dict[str, object] = {"url": url, "schedule": "0 * * * *"}
    if case.yt_args is not None:
        fields["yt_args"] = case.yt_args
    if case.since is not None:
        fields["since"] = case.since.date().isoformat()
    if case.keep_last is not None:
        fields["keep_last"] = case.keep_last
    return FeedConfig.model_validate(fields)


# Rules a replay gives an entry a sync's listing never shows: one whose own
# fields fail a filter before the stage at which a sync observes entries,
# one past keep_last, and one past where since ends the listing. The entry
# since ends it on is observed only when the listing lacks its upload date.
_UNSEEN_BY_A_SYNC = {
    RejectionRule.FILTER,
    RejectionRule.BEFORE_SINCE,
    PreviewRule.BEYOND_KEEP_LAST,
    PreviewRule.NOT_REACHED,
}


async def _capture(
    ytdlp_wrapper: YtdlpWrapper, store: CaptureStore, url: str
) -> Capture:
    async def seen() -> None:
        pass

    return await SourceCapturer(ytdlp_wrapper, store, None).capture(
        "feed", url, (SourceType.PLAYLIST, url), [], 500, seen
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("source", list(_MATRIX))
async def test_replay_decides_what_a_sync_decides(
    source: str, ytdlp_wrapper: YtdlpWrapper, tmp_path: Path
) -> None:
    """For every config in the matrix, the replay selects what the sync selects, for the same reasons."""
    url, cases = _MATRIX[source]
    store = CaptureStore(tmp_path / "captures")
    capture = await _capture(ytdlp_wrapper, store, url)

    selections: dict[str, tuple[list[str], list[str]]] = {}
    for case in [Case("plain"), *cases]:
        config = _config(url, case)
        synced = await ytdlp_wrapper.fetch_source(
            "feed",
            SourceType.PLAYLIST,
            url,
            None,
            config.yt_args,
            config.since,
            config.since,
            config.keep_last,
            None,
            None,
            None,
            prefer_audio=config.prefer_audio,
        )
        replayed = {
            outcome.download_id: outcome
            for outcome in (
                await replay(ytdlp_wrapper, store, capture, config, 500)
            ).outcomes
        }
        selections[case.name] = (
            list(dict.fromkeys(download.id for download in synced.downloads)),
            [download_id for download_id, o in replayed.items() if o.rule is None],
        )
        sync_rules = {
            sighting.download_id: sighting.rejection.rule
            if sighting.rejection
            else None
            for sighting in synced.sightings
        }
        assert {
            download_id: replayed[download_id].rule for download_id in sync_rules
        } == sync_rules, case.name
        assert {
            o.rule
            for download_id, o in replayed.items()
            if download_id not in sync_rules
        } <= _UNSEEN_BY_A_SYNC, case.name

    for name, (synced_ids, replayed_ids) in selections.items():
        assert replayed_ids == synced_ids, name
    # Each case cuts the selection, so a replay that ignored its rule would
    # differ from the sync above.
    plain = len(selections["plain"][0])
    assert all(len(selections[case.name][0]) < plain for case in cases if case.cuts)


@pytest.mark.asyncio
async def test_audio_posts_filter_keeps_87_of_187_patreon_entries(
    ytdlp_wrapper: YtdlpWrapper, tmp_path: Path
) -> None:
    """The Nov 28 incident's filter, replayed, keeps the 87 video posts."""
    url = SNAPSHOT_URLS["patreon"]
    store = CaptureStore(tmp_path / "captures")
    capture = await _capture(ytdlp_wrapper, store, url)

    replayed = await replay(
        ytdlp_wrapper,
        store,
        capture,
        _config(url, Case("filter", _AUDIO_POSTS_OUT)),
        500,
    )

    assert len(capture.entries) == 187
    assert sum(o.rule is None for o in replayed.outcomes) == 87


def _jar(path: Path, value: str) -> Path:
    path.write_text(
        "# Netscape HTTP Cookie File\n"
        f".youtube.com\tTRUE\t/\tTRUE\t2147483647\tanypod_jar\t{value}\n"
    )
    return path


@pytest.mark.asyncio
async def test_a_capture_reads_the_cookies_file_a_sync_reads(
    ytdlp_wrapper: YtdlpWrapper, tmp_path: Path
) -> None:
    """With the server's cookies file and a feed's own --cookies, both read the server's."""
    url = SNAPSHOT_URLS["youtube"]
    server_jar = _jar(tmp_path / "server.txt", "server")
    feed_jar = _jar(tmp_path / "feed.txt", "feed")
    config = _config(
        url,
        Case("cookies", f'--cookies {feed_jar} --match-filters "anypod_jar=server"'),
    )
    store = CaptureStore(tmp_path / "captures")

    synced = await ytdlp_wrapper.fetch_source(
        "feed",
        SourceType.PLAYLIST,
        url,
        None,
        config.yt_args,
        None,
        None,
        None,
        None,
        None,
        server_jar,
        prefer_audio=config.prefer_audio,
    )

    async def seen() -> None:
        pass

    capture = await SourceCapturer(ytdlp_wrapper, store, server_jar).capture(
        "feed",
        url,
        (SourceType.PLAYLIST, url),
        source_arguments(config.yt_args),
        500,
        seen,
    )
    replayed = await replay(ytdlp_wrapper, store, capture, config, 500)

    assert [download.id for download in synced.downloads] == [
        "fa4l_jhT_zE",
        "i5mxp19n7m8",
    ]
    assert [o.download_id for o in replayed.outcomes if o.rule is None] == [
        "fa4l_jhT_zE",
        "i5mxp19n7m8",
    ]
