"""Tests for the commands YtdlpWrapper gives yt-dlp, and what it makes of the files they leave.

What it makes of a listing is tested in ``test_ytdlp_wrapper.py``.
"""

from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from helpers.alembic import run_migrations
from helpers.database import lose_table
from helpers.downloads import make_episode
import pytest
import pytest_asyncio
from sqlalchemy import update

from anypod.config.types import MediaConversionPreset
from anypod.db.app_state_db import AppStateDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import AppState, Download, DownloadStatus, SourceType
from anypod.exceptions import FFmpegError, FFProbeError, YtdlpApiError
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.path_manager import PathManager
from anypod.ytdlp_wrapper import YtdlpWrapper
from anypod.ytdlp_wrapper.core import (
    SourceListing,
    YtdlpArgs,
    YtdlpCore,
    YtdlpInfo,
    YtdlpRunResult,
)
from anypod.ytdlp_wrapper.handlers import HandlerSelector

FEED_ID = "talk"
CHANNEL = "https://www.youtube.com/@talk"
VIDEOS = f"{CHANNEL}/videos"
VIDEO = "https://www.youtube.com/watch?v=ep"
NO_POT = "youtube:fetch_pot=never"
NO_AUTHCHECK = "youtubetab:skip=authcheck"


def episode(source_url: str = VIDEO, playlist_index: int | None = None) -> Download:
    """An episode of the feed."""
    return make_episode(
        FEED_ID,
        "ep",
        DownloadStatus.QUEUED,
        source_url=source_url,
        playlist_index=playlist_index,
    )


def values(command: list[str], option: str) -> list[str]:
    """Every value a command gives an option, in order."""
    return [value for name, value in pairwise(command) if name == option]


class Ytdlp:
    """A wrapper over a yt-dlp that keeps its commands and writes the files a test names.

    Attributes:
        commands: The arguments of each command, its URL last.
        leaves: The files a download writes.
        failure: Why a download fails, if it does.
        updates: The channels an update was tried from.
        ffmpeg: Converts an image by copying it.
        ffprobe: Reads every file as 61 seconds long.
    """

    def __init__(self, core: SqlalchemyCore, data_dir: Path) -> None:
        self.core = core
        self.paths = PathManager(data_dir, "http://anypod.test")
        self.commands: list[list[str]] = []
        self.leaves: dict[Path, bytes] = {}
        self.failure: YtdlpApiError | None = None
        self.updates: list[str] = []

        async def to_jpg(source: Path, target: Path) -> None:
            target.write_bytes(source.read_bytes())

        self.ffmpeg = MagicMock(spec=FFmpeg)
        self.ffmpeg.convert_image_to_jpg = AsyncMock(side_effect=to_jpg)
        self.ffprobe = MagicMock(spec=FFProbe)
        self.ffprobe.get_duration_seconds_from_file = AsyncMock(return_value=61)
        self.wrapper = self.configured()

    def configured(
        self,
        pot_provider_url: str | None = None,
        channel: str = "stable",
        update_freq: timedelta = timedelta(hours=12),
    ) -> YtdlpWrapper:
        """A wrapper with other settings."""
        return YtdlpWrapper(
            self.paths,
            pot_provider_url,
            AppStateDatabase(self.core),
            channel,
            update_freq,
            self.ffmpeg,
            self.ffprobe,
            HandlerSelector(self.ffprobe),
        )

    def _keep(self, args: YtdlpArgs, url: str) -> None:
        self.commands.append([*args.to_list()[3:], url])

    async def download(self, args: YtdlpArgs, url: str) -> str:
        """Write what the test named."""
        self._keep(args, url)
        if self.failure is not None:
            raise self.failure
        for file, content in self.leaves.items():
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(content)
        return "yt-dlp log"

    async def extract_playlist_info(
        self, args: YtdlpArgs, url: str
    ) -> YtdlpRunResult[YtdlpInfo]:
        """Give the metadata of a channel."""
        self._keep(args, url)
        info = {
            "id": "UC1",
            "title": "Talk",
            "_type": "playlist",
            "extractor": "youtube:tab",
            "webpage_url": VIDEOS,
            "epoch": 1767225600,
        }
        return YtdlpRunResult(payload=YtdlpInfo(info), logs=None)

    async def extract_downloads_info(
        self, args: YtdlpArgs, url: str
    ) -> YtdlpRunResult[SourceListing]:
        """List nothing."""
        self._keep(args, url)
        listing = SourceListing(
            entries=[], observed=[], errors={}, cancelled=False, truncated=False
        )
        return YtdlpRunResult(payload=listing, logs=None)

    async def update(self, channel: str) -> str:
        """Update yt-dlp."""
        self.updates.append(channel)
        if self.failure is not None:
            raise self.failure
        return ""

    async def version(self) -> str:
        """Give a version that each update raises."""
        return f"2026.12.{len(self.updates)}"

    async def media(
        self,
        target: Path,
        *,
        yt_args: list[str] | None = None,
        preset: MediaConversionPreset = MediaConversionPreset.OFF,
    ) -> tuple[Path, str]:
        """Download the episode's media."""
        target.mkdir(exist_ok=True)
        media = await self.wrapper.download_media_to_file(
            episode(), yt_args or [], target, media_conversion=preset
        )
        return media.file_path, media.logs

    async def feed_thumbnail(
        self, source_type: SourceType = SourceType.CHANNEL
    ) -> str | None:
        """Download the feed's thumbnail."""
        return await self.wrapper.download_feed_thumbnail(
            FEED_ID, source_type, CHANNEL, VIDEOS, ["--format", "best"]
        )


@pytest_asyncio.fixture
async def ytdlp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncGenerator[Ytdlp]:
    """A yt-dlp that has run no command yet, and was last updated long ago."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(tmp_path)
    async with core.session() as session:
        long_ago = datetime(2024, 1, 1, tzinfo=UTC)
        await session.execute(update(AppState).values(last_yt_dlp_update=long_ago))
        await session.commit()
    ytdlp = Ytdlp(core, tmp_path / "data")
    for name in (
        "download",
        "extract_playlist_info",
        "extract_downloads_info",
        "update",
        "version",
    ):
        monkeypatch.setattr(YtdlpCore, name, getattr(ytdlp, name))
    yield ytdlp
    await core.close()


# --- What every command has in common ---

type Operation = Callable[
    [YtdlpWrapper, str, list[str], Path | None, Path], Awaitable[object]
]


async def _discover(
    wrapper: YtdlpWrapper, url: str, _: list[str], cookies: Path | None, __: Path
) -> None:
    await wrapper.discover_feed_properties(FEED_ID, url, cookies)


async def _describe(
    wrapper: YtdlpWrapper, url: str, yt_args: list[str], cookies: Path | None, _: Path
) -> None:
    await wrapper.fetch_playlist_metadata(
        FEED_ID, SourceType.CHANNEL, url, None, yt_args, cookies
    )


async def _list(
    wrapper: YtdlpWrapper, url: str, yt_args: list[str], cookies: Path | None, _: Path
) -> None:
    await wrapper.fetch_new_downloads_metadata(
        FEED_ID, SourceType.CHANNEL, url, None, yt_args, cookies_path=cookies
    )


async def _feed_thumbnail(
    wrapper: YtdlpWrapper, url: str, yt_args: list[str], cookies: Path | None, _: Path
) -> None:
    await wrapper.download_feed_thumbnail(
        FEED_ID, SourceType.CHANNEL, url, None, yt_args, cookies
    )


async def _thumbnail(
    wrapper: YtdlpWrapper, url: str, yt_args: list[str], cookies: Path | None, _: Path
) -> None:
    await wrapper.download_media_thumbnail(episode(url), yt_args, cookies)


async def _media(
    wrapper: YtdlpWrapper,
    url: str,
    yt_args: list[str],
    cookies: Path | None,
    target: Path,
) -> None:
    await wrapper.download_media_to_file(episode(url), yt_args, target, cookies)


FOR_A_FEED: list[Operation] = [_describe, _list, _feed_thumbnail, _thumbnail, _media]


async def _command(
    ytdlp: Ytdlp,
    operation: Operation,
    tmp_path: Path,
    *,
    wrapper: YtdlpWrapper | None = None,
    url: str = CHANNEL,
    yt_args: list[str] | None = None,
    cookies: Path | None = None,
) -> list[str]:
    """The command an operation gives yt-dlp."""
    target = tmp_path / "staging"
    ytdlp.leaves = {target / "ep.mp4": b"media"}
    await operation(wrapper or ytdlp.wrapper, url, yt_args or [], cookies, target)
    [command] = ytdlp.commands
    assert command[-1] == url
    return command


@pytest.mark.parametrize("operation", [_discover, *FOR_A_FEED])
async def test_every_youtube_command_signs_in_when_there_are_cookies(
    ytdlp: Ytdlp, tmp_path: Path, operation: Operation
) -> None:
    """With cookies yt-dlp must not check them against the channel page, or it refuses."""
    cookies = tmp_path / "cookies.txt"

    command = await _command(ytdlp, operation, tmp_path, cookies=cookies)

    assert values(command, "--cookies") == [str(cookies)]
    assert values(command, "--extractor-args") == [NO_POT, NO_AUTHCHECK]


@pytest.mark.parametrize("operation", [_discover, *FOR_A_FEED])
async def test_every_command_is_told_where_tokens_come_from(
    ytdlp: Ytdlp, tmp_path: Path, operation: Operation
) -> None:
    """It signs in to nothing without cookies."""
    wrapper = ytdlp.configured(pot_provider_url="http://pot:4416")

    command = await _command(ytdlp, operation, tmp_path, wrapper=wrapper)

    assert values(command, "--extractor-args") == [
        "youtubepot-bgutilhttp:base_url=http://pot:4416"
    ]
    assert "--cookies" not in command


@pytest.mark.parametrize("operation", FOR_A_FEED)
async def test_every_command_for_a_feed_starts_with_its_own_arguments(
    ytdlp: Ytdlp, tmp_path: Path, operation: Operation
) -> None:
    """A feed that sets youtubetab arguments keeps them instead of anypod's."""
    own = ["--extractor-args", "youtubetab:approximate_date"]

    command = await _command(
        ytdlp, operation, tmp_path, yt_args=own, cookies=tmp_path / "cookies.txt"
    )

    assert command[:2] == own
    assert values(command, "--extractor-args") == [own[1], NO_POT]


@pytest.mark.parametrize("operation", FOR_A_FEED)
async def test_other_sites_are_given_the_cookies_alone(
    ytdlp: Ytdlp, tmp_path: Path, operation: Operation
) -> None:
    """The authentication check is YouTube's."""
    cookies = tmp_path / "cookies.txt"

    command = await _command(
        ytdlp, operation, tmp_path, url="https://example.com/talk", cookies=cookies
    )

    assert values(command, "--cookies") == [str(cookies)]
    assert values(command, "--extractor-args") == [NO_POT]


# --- A feed's metadata and thumbnail ---


async def test_a_feed_is_discovered_and_described_from_what_was_found(
    ytdlp: Ytdlp,
) -> None:
    """The metadata is read from the resolved URL, and the feed keeps both URLs."""
    found = await ytdlp.wrapper.discover_feed_properties(FEED_ID, CHANNEL)
    source_type, resolved_url = found
    feed = await ytdlp.wrapper.fetch_playlist_metadata(
        FEED_ID, source_type, CHANNEL, resolved_url, []
    )

    assert found == (SourceType.PLAYLIST, VIDEOS)
    assert feed.source_type == SourceType.PLAYLIST
    assert (feed.title, feed.source_url, feed.resolved_url) == ("Talk", CHANNEL, VIDEOS)
    assert [command[-1] for command in ytdlp.commands] == [CHANNEL, VIDEOS]


@pytest.mark.parametrize(
    ("source_type", "outputs", "images_as", "items"),
    [
        (
            SourceType.SINGLE_VIDEO,
            ["thumbnail:talk.%(ext)s"],
            "thumbnail",
            [],
        ),
        (
            SourceType.CHANNEL,
            ["pl_thumbnail:talk.%(ext)s", "thumbnail:"],
            "pl_thumbnail",
            [":0"],
        ),
    ],
)
async def test_a_feeds_thumbnail_is_the_videos_or_the_lists(
    ytdlp: Ytdlp,
    source_type: SourceType,
    outputs: list[str],
    images_as: str,
    items: list[str],
) -> None:
    """A list's own thumbnail is taken without those of its entries."""
    images = await ytdlp.paths.feed_images_dir(FEED_ID)
    ytdlp.leaves = {await ytdlp.paths.image_path(FEED_ID, None, "jpg"): b"image"}

    assert await ytdlp.feed_thumbnail(source_type) == "jpg"

    [command] = ytdlp.commands
    assert command[-1] == VIDEOS
    assert {"--skip-download", "--write-thumbnail"} <= set(command)
    assert values(command, "--convert-thumbnails") == ["jpg"]
    assert values(command, "--output") == outputs
    assert values(command, "--paths") == [
        f"temp:{await ytdlp.paths.feed_tmp_dir(FEED_ID)}",
        f"{images_as}:{images}",
    ]
    assert values(command, "--playlist-items") == items


@pytest.mark.parametrize("ext", ["png", "webp"])
@pytest.mark.parametrize("converts", [True, False])
async def test_a_feed_thumbnail_ytdlp_left_unconverted_is_converted(
    ytdlp: Ytdlp, ext: str, converts: bool
) -> None:
    """yt-dlp ignores the format asked for a list's thumbnail; one that cannot be converted is none."""
    left = await ytdlp.paths.image_path(FEED_ID, None, ext)
    jpg = await ytdlp.paths.image_path(FEED_ID, None, "jpg")
    ytdlp.leaves = {left: b"image"}
    if not converts:
        ytdlp.ffmpeg.convert_image_to_jpg.side_effect = FFmpegError("no")

    result = await ytdlp.feed_thumbnail()

    assert result == ("jpg" if converts else None)
    assert (left.exists(), jpg.exists()) == (not converts, converts)


async def test_a_feed_without_a_thumbnail_has_none(ytdlp: Ytdlp) -> None:
    """yt-dlp succeeds without writing one."""
    assert await ytdlp.feed_thumbnail() is None


# --- An episode's thumbnail and media ---


@pytest.mark.parametrize(
    ("url", "index", "items"),
    [(VIDEO, None, []), ("https://x.com/someone/status/1#2", 2, ["2"])],
    ids=["video", "second_video_of_a_post"],
)
async def test_an_episodes_thumbnail_is_fetched_without_its_media(
    ytdlp: Ytdlp, url: str, index: int | None, items: list[str]
) -> None:
    """Of a post with several videos, the thumbnail is the episode's own."""
    images = await ytdlp.paths.download_images_dir(FEED_ID)

    logs = await ytdlp.wrapper.download_media_thumbnail(episode(url, index), [])

    assert logs == "yt-dlp log"
    [command] = ytdlp.commands
    assert command[-1] == url
    assert {"--skip-download", "--write-thumbnail"} <= set(command)
    assert values(command, "--convert-thumbnails") == ["jpg"]
    assert values(command, "--output") == [
        "pl_thumbnail:ep.%(ext)s",
        "thumbnail:ep.%(ext)s",
    ]
    assert values(command, "--paths") == [
        f"temp:{await ytdlp.paths.feed_tmp_dir(FEED_ID)}",
        f"thumbnail:{images}",
        f"pl_thumbnail:{images}",
    ]
    assert values(command, "--playlist-items") == items


async def test_media_is_downloaded_into_the_directory_given(
    ytdlp: Ytdlp, tmp_path: Path
) -> None:
    """Partial files stay under it too, the thumbnail goes to the feed's images, and the file being served stays."""
    target = tmp_path / "staging"
    served = await ytdlp.paths.media_file_path(FEED_ID, "ep", "mp4")
    served.parent.mkdir(parents=True, exist_ok=True)
    served.write_bytes(b"old media")
    images = await ytdlp.paths.download_images_dir(FEED_ID)
    ytdlp.leaves = {target / "ep.mkv": b"media", target / "other.mkv": b"other"}

    assert await ytdlp.media(target) == (target / "ep.mkv", "yt-dlp log")

    assert served.read_bytes() == b"old media"
    ytdlp.ffprobe.get_duration_seconds_from_file.assert_awaited_once_with(
        target / "ep.mkv"
    )

    [command] = ytdlp.commands
    assert command[-1] == VIDEO
    assert "--write-thumbnail" in command
    assert "--skip-download" not in command
    assert values(command, "--convert-thumbnails") == ["jpg"]
    assert values(command, "--output") == [
        "ep.%(ext)s",
        "pl_thumbnail:ep.%(ext)s",
        "thumbnail:ep.%(ext)s",
    ]
    assert values(command, "--paths") == [
        f"temp:{target / 'partial'}",
        f"home:{target}",
        f"thumbnail:{images}",
        f"pl_thumbnail:{images}",
    ]


@pytest.mark.parametrize(
    ("yt_args", "preset", "asks_for"),
    [
        ([], MediaConversionPreset.OFF, None),
        ([], MediaConversionPreset.LIGHT, "avc1"),
        ([], MediaConversionPreset.OPTIMIZED, "av01"),
        (["-f", "worst"], MediaConversionPreset.LIGHT, None),
    ],
    ids=["off", "light", "optimized", "own_format"],
)
async def test_media_is_asked_for_in_the_format_the_preset_wants(
    ytdlp: Ytdlp,
    tmp_path: Path,
    yt_args: list[str],
    preset: MediaConversionPreset,
    asks_for: str | None,
) -> None:
    """A feed that names a format gets that one."""
    target = tmp_path / "staging"
    ytdlp.leaves = {target / "ep.mp4": b"media"}

    await ytdlp.media(target, yt_args=yt_args, preset=preset)

    [command] = ytdlp.commands
    formats = values(command, "--format")
    assert [asks_for in format.split("/")[0] for format in formats if asks_for] == (
        [True] if asks_for else []
    )
    assert len(formats) == (1 if asks_for else 0)
    assert command[: len(yt_args)] == yt_args


@pytest.mark.parametrize("why", ["unreadable", "no_length", "no_file", "a_directory"])
async def test_media_that_is_no_episode_fails(
    ytdlp: Ytdlp, tmp_path: Path, why: str
) -> None:
    """The error names the episode, and a corrupt file is deleted and its log kept."""
    target = tmp_path / "staging"
    corrupt = why in ("unreadable", "no_length")
    if corrupt:
        ytdlp.leaves = {target / "ep.mp4": b"media"}
    elif why == "a_directory":
        ytdlp.leaves = {target / "ep.parts" / "1": b"media"}
    probe = ytdlp.ffprobe.get_duration_seconds_from_file
    if why == "unreadable":
        probe.side_effect = FFProbeError("no")
    elif why == "no_length":
        probe.return_value = 0

    with pytest.raises(YtdlpApiError) as raised:
        await ytdlp.media(target)

    error = raised.value
    assert (error.feed_id, error.download_id, error.url) == (FEED_ID, "ep", VIDEO)
    assert error.logs == ("yt-dlp log" if corrupt else None)
    assert not (target / "ep.mp4").exists()


async def test_a_download_ytdlp_fails_is_its_own_error(
    ytdlp: Ytdlp, tmp_path: Path
) -> None:
    """Its log reaches whoever asked, for media and for thumbnails."""
    ytdlp.failure = YtdlpApiError("exit code 1", logs="why")

    with pytest.raises(YtdlpApiError) as media:
        await ytdlp.media(tmp_path / "staging")
    with pytest.raises(YtdlpApiError) as thumbnail:
        await ytdlp.wrapper.download_media_thumbnail(episode(), [])
    with pytest.raises(YtdlpApiError) as feed_thumbnail:
        await ytdlp.feed_thumbnail()

    for raised in (media, thumbnail, feed_thumbnail):
        assert raised.value is ytdlp.failure


# --- yt-dlp itself ---


async def test_ytdlp_is_updated_once_per_interval(ytdlp: Ytdlp) -> None:
    """The version is read again after an update, and not before."""
    wrapper = ytdlp.configured(channel=" nightly ")
    before = await wrapper.yt_dlp_version()

    updated = [await wrapper.update_yt_dlp(), await wrapper.update_yt_dlp()]

    assert updated == [True, False]
    assert ytdlp.updates == ["nightly"]
    after = await wrapper.yt_dlp_version()
    ytdlp.updates.append("by someone else")
    assert (before, after) == ("2026.12.0", "2026.12.1")
    assert await wrapper.yt_dlp_version() == after


@pytest.mark.parametrize(
    ("channel", "hours"),
    [("", 12), ("Disabled", 12), ("none", 12), ("off", 12), ("stable", 0)],
)
async def test_ytdlp_is_not_updated_when_updates_are_off(
    ytdlp: Ytdlp, channel: str, hours: int
) -> None:
    """Either setting turns them off, and neither uses up the interval."""
    off = ytdlp.configured(channel=channel, update_freq=timedelta(hours=hours))

    assert await off.update_yt_dlp() is False
    assert ytdlp.updates == []
    assert await ytdlp.wrapper.update_yt_dlp() is True


@pytest.mark.parametrize("why", ["update_fails", "database_fails"])
async def test_a_failed_update_stops_nothing(ytdlp: Ytdlp, why: str) -> None:
    """Syncs go on with the yt-dlp there is."""
    if why == "update_fails":
        ytdlp.failure = YtdlpApiError("no network")
    else:
        await lose_table(ytdlp.core, "appstate")

    assert await ytdlp.wrapper.update_yt_dlp() is False
    assert ytdlp.updates == (["stable"] if why == "update_fails" else [])


@pytest.mark.parametrize(
    ("url", "own"),
    [
        (CHANNEL, True),
        ("https://www.patreon.com/talk", True),
        ("https://x.com/someone/status/1", True),
        ("https://example.com/youtube.com", False),
    ],
)
def test_youtube_patreon_and_x_have_their_own_handlers(
    url: str, own: bool, tmp_path: Path
) -> None:
    """Any other site is checked for a podcast feed first."""
    ytdlp = Ytdlp(MagicMock(spec=SqlalchemyCore), tmp_path)

    assert ytdlp.wrapper.has_own_handler(url) is own
