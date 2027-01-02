"""Tests for the Downloader: what an attempt leaves in the feed's row, history and files."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

from helpers.alembic import run_migrations
from helpers.database import events_of, lose_table
from helpers.downloads import make_episode, seed_download
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.data_coordinator import RunTracker
from anypod.data_coordinator.downloader import Downloader
from anypod.data_coordinator.types import ArtifactDownloadResult, StagedMedia
from anypod.db import DownloadDatabase, FeedDatabase, RunDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Download,
    DownloadStatus,
    Feed,
    Run,
    RunKind,
    RunStatus,
    RunTrigger,
    SourceType,
    TranscriptSource,
)
from anypod.exceptions import (
    DownloadError,
    FFmpegError,
    FFProbeError,
    MediaProcessingError,
    SourceError,
    YtdlpApiError,
)
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.file_manager import FileManager
from anypod.media_processor import MediaProcessor, ProcessedMediaResult
from anypod.path_manager import PathManager
from anypod.podcast_feed import PodcastSource
from anypod.sources import DownloadedMedia, SourceSelector
from anypod.ytdlp_wrapper import YtdlpSource

FEED_ID = "talk"
RUN_ID = "run-1"
NOW = datetime.now(UTC)

QUEUED, DOWNLOADED, ERROR, SKIPPED = (
    DownloadStatus.QUEUED,
    DownloadStatus.DOWNLOADED,
    DownloadStatus.ERROR,
    DownloadStatus.SKIPPED,
)
CREATOR = TranscriptSource.CREATOR


def config(**values: object) -> FeedConfig:
    """The feed's config, which gives a download three attempts."""
    return FeedConfig.model_validate(
        {
            "url": "https://example.com/talk",
            "schedule": "0 * * * *",
            "max_errors": 3,
            **values,
        }
    )


class Source:
    """A feed source that writes the files a test gives it, as yt-dlp would.

    Attributes:
        ext: The format the media arrives in.
        image: Whether the episode has a thumbnail.
        captions: The format of the source's captions, if it has any.
        failure: Why every fetch fails, if it does.
        meanwhile: What happens elsewhere while the media is fetched.
        fetched: What was fetched, in order.
    """

    def __init__(self, paths: PathManager) -> None:
        self._paths = paths
        self.ext = "mp4"
        self.image = True
        self.captions: str | None = "vtt"
        self.failure: SourceError | None = None
        self.meanwhile: Callable[[], Awaitable[object]] | None = None
        self.fetched: list[str] = []

    async def download_media(
        self, feed_config: FeedConfig, download: Download, target_dir: Path
    ) -> DownloadedMedia:
        """Write the media into the staging directory, and the thumbnail into place."""
        assert feed_config.url == config().url
        self.fetched.append("media")
        file = target_dir / f"{download.id}.{self.ext}"
        file.write_bytes(b"fetched")
        if self.meanwhile is not None:
            await self.meanwhile()
        if self.failure is not None:
            raise self.failure
        await self._write_image(download)
        return DownloadedMedia(file_path=file, logs="yt-dlp log")

    async def download_thumbnail(
        self, feed_config: FeedConfig, download: Download
    ) -> None:
        """Write the thumbnail into place."""
        assert feed_config.url == config().url
        self.fetched.append("thumbnail")
        if self.failure is not None:
            raise self.failure
        await self._write_image(download)

    async def download_transcript(
        self,
        feed_config: FeedConfig,
        download: Download,
        transcript_lang: str,
        transcript_source: TranscriptSource,
    ) -> str | None:
        """Write the captions into place."""
        assert feed_config.url == config().url
        self.fetched.append(f"{transcript_source.value} {transcript_lang} captions")
        if self.failure is not None:
            raise self.failure
        if self.captions is not None:
            file = await self._paths.transcript_path(
                download.feed_id, download.id, transcript_lang, self.captions
            )
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text("captions")
        return self.captions

    async def _write_image(self, download: Download) -> None:
        if self.image:
            file = await self._paths.image_path(download.feed_id, download.id, "jpg")
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(b"image")


class Talk:
    """The feed under test: its files, database and source, and the downloader between them.

    Attributes:
        ffprobe: Reads every media file as 61 seconds long unless told otherwise.
        ffmpeg: Embeds captions by adding them to the end of the media file.
        convert: Converts media; leaves it as it is unless told otherwise.
    """

    def __init__(self, core: SqlalchemyCore, data_dir: Path, run: RunTracker) -> None:
        self.core = core
        self.run = run
        self.downloads = DownloadDatabase(core)
        self.paths = PathManager(data_dir, "http://anypod.test")
        self.source = Source(self.paths)

        async def probe(media: Path) -> int | None:
            return 61 if media.exists() else None

        self.ffprobe = MagicMock(spec=FFProbe)
        self.ffprobe.get_duration_seconds_from_file = AsyncMock(side_effect=probe)

        async def embed(media_path: Path, subtitle_path: Path, lang: str) -> None:
            media_path.write_bytes(media_path.read_bytes() + subtitle_path.read_bytes())

        self.ffmpeg = MagicMock(spec=FFmpeg)
        self.ffmpeg.embed_subtitles = AsyncMock(side_effect=embed)

        async def keep(*, media_path: Path, **_: object) -> ProcessedMediaResult:
            return ProcessedMediaResult(file_path=media_path, converted=False)

        processor = MagicMock(spec=MediaProcessor)
        processor.is_slow = AsyncMock(return_value=False)
        self.convert = processor.process = AsyncMock(side_effect=keep)

        self.downloader = Downloader(
            self.downloads,
            FileManager(self.paths),
            SourceSelector(
                cast(YtdlpSource, self.source), cast(PodcastSource, self.source)
            ),
            self.ffprobe,
            self.ffmpeg,
            processor,
        )

    async def store(
        self, status: DownloadStatus = QUEUED, id: str = "ep", **values: Any
    ) -> Download:
        """Put an episode in the database, and return it as read back."""
        published = {"published": NOW - timedelta(days=2)}
        episode = make_episode(FEED_ID, id, status, **(published | values))
        await seed_download(self.downloads, episode)
        return await self.stored(id)

    async def stored(self, id: str = "ep") -> Download:
        """The episode as the database holds it."""
        return await self.downloads.get_download_by_id(FEED_ID, id)

    async def feed(self) -> Feed:
        """The feed's row."""
        return await FeedDatabase(self.core).get_feed_by_id(FEED_ID)

    async def download(
        self, download: Download, feed_config: FeedConfig | None = None
    ) -> ArtifactDownloadResult | None:
        """Download an episode in the run."""
        result = await self.downloader.download_one(
            download, await self.feed(), feed_config or config(), self.run
        )
        assert not isinstance(result, StagedMedia)
        return result

    async def refresh(
        self,
        download: Download,
        feed_config: FeedConfig | None = None,
        *,
        thumbnail_url_changed: bool = False,
        transcript_metadata_changed: bool = False,
        force_transcript: bool = False,
    ) -> tuple[bool | None, bool | None]:
        """Refresh the files a metadata refresh found out of date."""
        return await self.downloader.refresh_artifacts(
            download,
            await self.feed(),
            feed_config or config(transcript_lang="en"),
            thumbnail_url_changed,
            transcript_metadata_changed,
            force_transcript,
        )

    async def media(self, ext: str = "mp4") -> Path:
        """Where the episode's media is served from."""
        file = await self.paths.media_file_path(FEED_ID, "ep", ext)
        file.parent.mkdir(parents=True, exist_ok=True)
        return file

    async def events(self) -> list[dict[str, object]]:
        """The details of what the run recorded about the episode, oldest first."""
        events = await events_of(self.core, FEED_ID, "ep", RUN_ID)
        return [{"type": e.type.value, **e.detail} for e in events]

    async def staged(self) -> list[Path]:
        """What is left of downloads in progress."""
        roots = await self.paths.staging_roots()
        return [left for root in roots for left in root.iterdir()]


@pytest_asyncio.fixture
async def talk(tmp_path: Path) -> AsyncGenerator[Talk]:
    """A feed with no episodes yet, and a run on it."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED_ID,
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/talk",
            last_successful_sync=NOW,
            transcribe=True,
        )
    )
    run_db = RunDatabase(core)
    await run_db.create_run(
        Run(
            id=RUN_ID,
            feed_id=FEED_ID,
            kind=RunKind.SYNC,
            trigger=RunTrigger.API,
            status=RunStatus.QUEUED,
            queued_at=NOW,
        )
    )
    run = RunTracker(run_db, await run_db.start_run(RUN_ID, "rev"))
    yield Talk(core, tmp_path / "data", run)
    await core.close()


# --- Downloading an episode ---


async def test_a_download_is_served_and_described_by_what_arrived(talk: Talk) -> None:
    """Size and length come from the file, its log is kept, and nothing stays in staging."""
    old_transcript = talk.paths.raw_transcript_path(FEED_ID, "ep")
    old_transcript.parent.mkdir(parents=True)
    old_transcript.write_text("{}")

    with patch("anypod.data_coordinator.downloader.time") as clock:
        clock.monotonic.side_effect = [100.0, 130.0, 200.0, 211.6]
        result = await talk.download(await talk.store(), config(transcribe=True))

    assert result == ArtifactDownloadResult(
        media_downloaded=True, thumbnail_downloaded=True, transcript_downloaded=None
    )
    assert (await talk.media()).read_bytes() == b"fetched"
    stored = await talk.stored()
    assert (stored.status, stored.filesize, stored.duration) == (DOWNLOADED, 7, 61)
    assert (stored.thumbnail_ext, stored.download_logs) == ("jpg", "yt-dlp log")
    assert stored.transcription_queued_at is not None
    assert not old_transcript.exists()
    assert await talk.staged() == []
    [downloaded] = await talk.events()
    assert (downloaded["type"], downloaded["filesize"]) == ("downloaded", 7)
    assert downloaded["seconds_taken"] == 42


async def test_a_download_without_a_thumbnail_says_so(talk: Talk) -> None:
    """A thumbnail the source did not give is not claimed, and a feed that does not transcribe queues nothing."""
    talk.source.image = False

    result = await talk.download(await talk.store())

    assert result is not None
    assert result.thumbnail_downloaded is False
    stored = await talk.stored()
    assert (stored.thumbnail_ext, stored.transcription_queued_at) == (None, None)


@pytest.mark.parametrize(
    ("ext", "mime_type"),
    [("m4a", "audio/mp4"), ("unheard-of", "application/octet-stream")],
)
async def test_a_download_in_another_format_leaves_the_old_file_to_the_caller(
    talk: Talk, ext: str, mime_type: str
) -> None:
    """The row describes the new file; the old one stays while the RSS still links to it."""
    talk.source.ext = ext
    (await talk.media("mp4")).write_bytes(b"old")

    result = await talk.download(await talk.store(DOWNLOADED))

    assert result is not None
    assert result.superseded_media_ext == "mp4"
    stored = await talk.stored()
    assert (stored.ext, stored.mime_type) == (ext, mime_type)
    assert (await talk.media(ext)).read_bytes() == b"fetched"
    assert (await talk.media("mp4")).read_bytes() == b"old"


@pytest.mark.parametrize(
    "probe",
    [
        AsyncMock(side_effect=FFProbeError("unreadable")),
        AsyncMock(return_value=0),
    ],
    ids=["failed", "zero"],
)
async def test_media_whose_length_cannot_be_read_keeps_the_sources(
    talk: Talk, probe: AsyncMock
) -> None:
    """The download succeeds with the duration the source gave."""
    talk.ffprobe.get_duration_seconds_from_file = probe

    await talk.download(await talk.store())

    stored = await talk.stored()
    assert (stored.status, stored.duration) == (DOWNLOADED, 600)


@pytest.mark.parametrize(
    ("source_type", "keep_delivered_audio"),
    [(SourceType.PLAYLIST, False), (SourceType.PODCAST, True)],
)
async def test_converted_media_is_what_is_served(
    talk: Talk, source_type: SourceType, keep_delivered_audio: bool
) -> None:
    """The conversion gets the feed's settings and the thumbnail, and its log follows the source's."""
    asked: dict[str, object] = {}

    async def convert(*, media_path: Path, **settings: object) -> ProcessedMediaResult:
        asked.update(settings)
        converted = media_path.with_suffix(".m4a")
        converted.write_bytes(b"smaller")
        return ProcessedMediaResult(converted, converted=True, logs="ffmpeg log")

    talk.convert.side_effect = convert
    feed = await talk.feed()
    feed.source_type = source_type
    await FeedDatabase(talk.core).upsert_feed(feed)

    await talk.download(await talk.store(), config(media_conversion="light"))

    assert (await talk.media("m4a")).read_bytes() == b"smaller"
    stored = await talk.stored()
    assert (stored.ext, stored.download_logs) == ("m4a", "yt-dlp log\n\nffmpeg log")
    assert asked == {
        "feed_id": FEED_ID,
        "download_id": "ep",
        "source_url": "https://example.com/talk/ep",
        "preset": "light",
        "embed_thumbnail": True,
        "thumbnail_path": await talk.paths.image_path(FEED_ID, "ep", "jpg"),
        "keep_delivered_audio": keep_delivered_audio,
    }


@pytest.mark.parametrize(
    ("failing", "logs", "output"),
    [
        ("fetch", "ERROR: HTTP 500", "ERROR: HTTP 500"),
        ("conversion", "yt-dlp log\n\nffmpeg log", "ffmpeg log"),
    ],
)
@pytest.mark.parametrize(
    ("attempts_before", "status"), [(0, QUEUED), (2, ERROR)], ids=["first", "last"]
)
async def test_a_failed_download_costs_an_attempt(
    talk: Talk,
    failing: str,
    logs: str,
    output: str,
    attempts_before: int,
    status: DownloadStatus,
) -> None:
    """The failure is raised, what the tool printed is kept, and the last attempt gives up."""
    if failing == "fetch":
        talk.source.failure = YtdlpApiError("HTTP 500", logs="ERROR: HTTP 500")
    else:
        talk.convert.side_effect = MediaProcessingError("no", logs="ffmpeg log")

    with pytest.raises(DownloadError) as raised:
        await talk.download(await talk.store(retries=attempts_before))

    assert (raised.value.feed_id, raised.value.download_id) == (FEED_ID, "ep")
    stored = await talk.stored()
    assert (stored.status, stored.retries) == (status, attempts_before + 1)
    assert stored.last_error == str(raised.value)
    assert stored.download_logs == logs
    [failed] = await talk.events()
    assert (failed["type"], failed["output"]) == ("failed", output)
    assert not (await talk.media()).exists()
    assert await talk.staged() == []


async def test_a_failed_redownload_keeps_the_episode_it_has(talk: Talk) -> None:
    """The row, its log and the served file stay; only the history says it failed."""
    (await talk.media()).write_bytes(b"old")
    before = await talk.store(DOWNLOADED, download_logs="old log")
    talk.source.failure = YtdlpApiError("HTTP 500", logs="ERROR: HTTP 500")

    with pytest.raises(DownloadError):
        await talk.download(before)

    stored = await talk.stored()
    assert (stored.status, stored.retries) == (DOWNLOADED, 0)
    assert stored.download_logs == "old log"
    assert (await talk.media()).read_bytes() == b"old"
    [failed] = await talk.events()
    assert (failed["type"], failed["output"]) == ("failed", "ERROR: HTTP 500")


@pytest.mark.parametrize("failure", [None, YtdlpApiError("HTTP 500")])
async def test_an_episode_removed_while_it_is_fetched_stays_removed(
    talk: Talk, failure: YtdlpApiError | None
) -> None:
    """Neither the file nor the failure is kept, and nothing is raised."""
    talk.source.failure = failure
    talk.source.meanwhile = lambda: talk.downloads.skip_download(FEED_ID, "ep", "no")

    assert await talk.download(await talk.store()) is None

    stored = await talk.stored()
    assert (stored.status, stored.retries) == (SKIPPED, 0)
    assert not (await talk.media()).exists()
    assert await talk.events() == []


@pytest.mark.parametrize(
    ("ext", "kept"), [("mp4", True), ("m4a", False)], ids=["recorded_path", "new_path"]
)
async def test_a_file_the_database_cannot_record_is_deleted_unless_the_row_names_it(
    talk: Talk, ext: str, kept: bool
) -> None:
    """A database failure is raised, and leaves no file that nothing serves."""
    talk.source.ext = ext
    talk.source.meanwhile = lambda: lose_table(talk.core, "event")

    with pytest.raises(DownloadError) as raised:
        await talk.download(await talk.store())

    assert (raised.value.feed_id, raised.value.download_id) == (FEED_ID, "ep")
    assert (await talk.media(ext)).exists() is kept


async def test_a_file_that_cannot_be_put_in_place_costs_an_attempt(talk: Talk) -> None:
    """A full or read-only disk is a failed download like any other."""
    with (
        patch("aiofiles.os.replace", new=AsyncMock(side_effect=OSError)),
        pytest.raises(DownloadError) as raised,
    ):
        await talk.download(await talk.store())

    assert (raised.value.feed_id, raised.value.download_id) == (FEED_ID, "ep")
    stored = await talk.stored()
    assert (stored.status, stored.retries) == (QUEUED, 1)
    assert stored.last_error == str(raised.value)
    assert [event["type"] for event in await talk.events()] == ["failed"]
    assert await talk.staged() == []


async def test_a_download_cut_off_leaves_the_episode_queued(talk: Talk) -> None:
    """A shutdown costs no attempt, and the unfinished file is deleted."""
    talk.convert.side_effect = asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await talk.download(await talk.store())

    stored = await talk.stored()
    assert (stored.status, stored.retries) == (QUEUED, 0)
    assert await talk.staged() == []


# --- The source's captions ---


async def test_captions_are_embedded_in_a_video(talk: Talk) -> None:
    """The media that arrived decides that, not what the source announced; its size counts the captions."""
    episode = await talk.store(
        ext="webm", mime_type="video/webm", transcript_source=CREATOR
    )

    result = await talk.download(episode, config(transcript_lang="en"))

    assert result is not None
    assert result.transcript_downloaded is True
    assert talk.source.fetched == ["media", "creator en captions"]
    assert (await talk.media()).read_bytes() == b"fetchedcaptions"
    stored = await talk.stored()
    assert (stored.transcript_ext, stored.transcript_lang) == ("vtt", "en")
    assert stored.transcript_source == CREATOR
    assert (stored.ext, stored.mime_type) == ("mp4", "video/mp4")
    assert stored.filesize == episode.filesize == len(b"fetchedcaptions")


@pytest.mark.parametrize("why", ["audio", "ffmpeg"])
async def test_captions_that_cannot_be_embedded_are_still_served(
    talk: Talk, why: str
) -> None:
    """Audio has no captions track, and a failed embed leaves the media as it was."""
    ext = "m4a" if why == "audio" else "mp4"
    talk.source.ext = ext
    if why == "ffmpeg":
        talk.ffmpeg.embed_subtitles.side_effect = FFmpegError("no")

    result = await talk.download(
        await talk.store(transcript_source=CREATOR), config(transcript_lang="en")
    )

    assert result is not None
    assert (result.transcript_downloaded, result.errors) == (True, [])
    assert (await talk.media(ext)).read_bytes() == b"fetched"
    stored = await talk.stored()
    assert (stored.transcript_ext, stored.filesize) == ("vtt", 7)


async def test_an_episode_whose_captions_are_missing_is_still_downloaded(
    talk: Talk,
) -> None:
    """Captions are extra: without them the episode is served and names none."""
    talk.source.captions = None

    result = await talk.download(
        await talk.store(transcript_source=CREATOR), config(transcript_lang="en")
    )

    assert result is not None
    assert (result.media_downloaded, result.transcript_downloaded) == (True, False)
    stored = await talk.stored()
    assert (stored.status, stored.transcript_ext) == (DOWNLOADED, None)


@pytest.mark.parametrize(
    ("lang", "source"),
    [(None, CREATOR), ("en", None), ("en", TranscriptSource.NOT_AVAILABLE)],
)
async def test_captions_nobody_wants_or_has_are_not_asked_for(
    talk: Talk, lang: str | None, source: TranscriptSource | None
) -> None:
    """The feed must name a language, and the source must have captions."""
    result = await talk.download(
        await talk.store(transcript_source=source), config(transcript_lang=lang)
    )

    assert result is not None
    assert result.transcript_downloaded is None
    assert talk.source.fetched == ["media"]


# --- Refreshing an episode's files ---


@pytest.mark.parametrize(
    ("thumbnail_ext", "url", "url_changed", "fetched"),
    [
        ("jpg", "https://example.com/new.jpg", True, True),
        (None, "https://example.com/new.jpg", False, True),
        (None, None, False, False),
        ("jpg", "https://example.com/new.jpg", False, False),
    ],
    ids=["changed", "missing", "none", "up_to_date"],
)
async def test_refresh_fetches_a_new_or_missing_thumbnail(
    talk: Talk,
    thumbnail_ext: str | None,
    url: str | None,
    url_changed: bool,
    fetched: bool,
) -> None:
    """The media is not fetched again for it."""
    episode = await talk.store(
        DOWNLOADED, thumbnail_ext=thumbnail_ext, remote_thumbnail_url=url
    )

    results = await talk.refresh(episode, thumbnail_url_changed=url_changed)

    assert results == (True if fetched else None, None)
    assert talk.source.fetched == (["thumbnail"] if fetched else [])
    if fetched:
        assert (await talk.stored()).thumbnail_ext == "jpg"


@pytest.mark.parametrize("why", ["source", "no_file", "database"])
async def test_refresh_reports_a_thumbnail_it_could_not_get(
    talk: Talk, why: str
) -> None:
    """The row does not name a thumbnail that is not there."""
    episode = await talk.store(DOWNLOADED)
    if why == "source":
        talk.source.failure = YtdlpApiError("HTTP 500")
    elif why == "no_file":
        talk.source.image = False
    else:
        await lose_table(talk.core, "download")

    assert await talk.refresh(episode, thumbnail_url_changed=True) == (False, None)

    if why != "database":
        assert (await talk.stored()).thumbnail_ext is None


@pytest.mark.parametrize(
    ("changed", "forced", "lang", "source", "fetched"),
    [
        (True, False, "en", TranscriptSource.AUTO, True),
        (False, True, "en", CREATOR, True),
        (False, False, "en", CREATOR, False),
        (True, True, None, CREATOR, False),
        (True, True, "en", TranscriptSource.NOT_AVAILABLE, False),
    ],
    ids=["changed", "forced", "up_to_date", "not_configured", "not_available"],
)
async def test_refresh_fetches_captions_that_changed_or_were_asked_for(
    talk: Talk,
    changed: bool,
    forced: bool,
    lang: str | None,
    source: TranscriptSource,
    fetched: bool,
) -> None:
    """They are embedded in the media the episode already has."""
    (await talk.media()).write_bytes(b"old")
    episode = await talk.store(DOWNLOADED, transcript_source=source, filesize=3)

    results = await talk.refresh(
        episode,
        config(transcript_lang=lang),
        transcript_metadata_changed=changed,
        force_transcript=forced,
    )

    assert results == (None, True if fetched else None)
    assert talk.source.fetched == ([f"{source.value} en captions"] if fetched else [])
    assert (await talk.stored()).filesize == (len(b"oldcaptions") if fetched else 3)


@pytest.mark.parametrize("why", ["source", "database"])
async def test_refresh_reports_captions_it_could_not_get(talk: Talk, why: str) -> None:
    """A failure of the source or the database is reported, not raised."""
    episode = await talk.store(DOWNLOADED, transcript_source=CREATOR)
    if why == "source":
        talk.source.failure = YtdlpApiError("HTTP 500")
    else:
        await lose_table(talk.core, "download")

    assert await talk.refresh(episode, force_transcript=True) == (None, False)


async def test_captions_without_the_media_are_still_served(talk: Talk) -> None:
    """An episode whose media is gone from disk has nothing to embed them in."""
    episode = await talk.store(DOWNLOADED, transcript_source=CREATOR)

    assert await talk.refresh(episode, force_transcript=True) == (None, True)

    assert (await talk.stored()).transcript_ext == "vtt"


# --- Choosing what to download ---


@pytest.mark.parametrize(("delay", "ready"), [(None, ["new", "old"]), ("24h", ["old"])])
async def test_queued_episodes_wait_out_the_feeds_delay(
    talk: Talk, delay: str | None, ready: list[str]
) -> None:
    """Only the feed's own queued episodes are ready, the newest first."""
    other = (await talk.feed()).model_copy(update={"id": "other"})
    await FeedDatabase(talk.core).upsert_feed(other)
    await seed_download(talk.downloads, make_episode("other", "others", QUEUED))
    await talk.store(id="old", published=NOW - timedelta(hours=25))
    await talk.store(id="new", published=NOW - timedelta(hours=23))
    await talk.store(DOWNLOADED, id="done")

    found = await talk.downloader.get_ready_downloads(
        FEED_ID, config(download_delay=delay)
    )

    assert [d.id for d in found] == ready


async def test_a_queue_that_cannot_be_read_is_a_download_error(talk: Talk) -> None:
    """The error names the feed."""
    await lose_table(talk.core, "download")

    with pytest.raises(DownloadError) as raised:
        await talk.downloader.get_ready_downloads(FEED_ID, config())

    assert raised.value.feed_id == FEED_ID
