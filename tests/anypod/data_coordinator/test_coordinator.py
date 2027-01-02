"""Tests for DataCoordinator runs over a real database, with yt-dlp work faked."""

import asyncio
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from pathlib import Path
import re
from unittest.mock import AsyncMock, MagicMock

from helpers.alembic import run_migrations
from helpers.config_store import config_store_with_feeds
from helpers.conversion import conversion_queue
from helpers.database import events_of
from helpers.downloads import seed_download
from helpers.sources import no_podcast_source
import pytest
import pytest_asyncio

from anypod.config import FeedConfig
from anypod.data_coordinator import ConversionQueue, DataCoordinator, RunTracker
from anypod.data_coordinator.conversion_queue import ConversionStatus
from anypod.data_coordinator.downloader import Downloader
from anypod.data_coordinator.enqueuer import Enqueuer
from anypod.data_coordinator.pruner import Pruner
from anypod.data_coordinator.types import Refresh
from anypod.db import DownloadDatabase, EventDatabase, FeedDatabase, RunDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    Download,
    DownloadStatus,
    EventType,
    Feed,
    Run,
    RunKind,
    RunPhase,
    RunStatus,
    RunTrigger,
    SourceType,
)
from anypod.exceptions import (
    EnqueueError,
    MediaProcessingError,
    RSSGenerationError,
    YtdlpApiError,
    describe_error,
)
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.file_manager import FileManager
from anypod.media_processor import MediaProcessor, ProcessedMediaResult
from anypod.path_manager import PathManager
from anypod.rss import RSSFeedGenerator
from anypod.sources import DownloadedMedia, SourceSelector
from anypod.transcripts import TranscriptIndex
from anypod.ytdlp_wrapper import YtdlpSource, YtdlpWrapper

FEED_ID = "the-vergecast"
NOW = datetime(2026, 11, 20, tzinfo=UTC)
FEED_CONFIG = FeedConfig.model_validate(
    {"url": "https://example.com/vergecast", "schedule": "0 * * * *"}
)
TRANSCRIBING = FEED_CONFIG.model_copy(update={"transcribe": True})
_METADATA = frozenset({Refresh.METADATA})


def _download(download_id: str, status: DownloadStatus) -> Download:
    return Download(
        feed_id=FEED_ID,
        id=download_id,
        source_url=f"https://example.com/{download_id}",
        title=download_id,
        published=NOW,
        ext="mp4",
        mime_type="video/mp4",
        filesize=1,
        duration=1,
        status=status,
    )


@pytest_asyncio.fixture
async def core(tmp_path: Path) -> AsyncGenerator[SqlalchemyCore]:
    """A migrated database holding one feed."""
    run_migrations(tmp_path / "anypod.db")
    core = SqlalchemyCore(db_dir=tmp_path)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id=FEED_ID,
            title="The Vergecast",
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/vergecast",
            last_successful_sync=NOW,
            transcribe=True,
        )
    )
    yield core
    await core.close()


@pytest.fixture
def paths(tmp_path: Path) -> PathManager:
    """Data directories under the test's tmp_path."""
    return PathManager(tmp_path / "data", "http://localhost")


def _coordinator(
    core: SqlalchemyCore,
    downloader: Downloader,
    rss_generator: RSSFeedGenerator,
) -> DataCoordinator:
    pruner = MagicMock(spec=Pruner)
    pruner.prune_feed_downloads = AsyncMock(return_value=(0, 0))
    return DataCoordinator(
        MagicMock(spec=Enqueuer),
        downloader,
        conversion_queue(core, downloader),
        pruner,
        rss_generator,
        DownloadDatabase(core),
        FeedDatabase(core),
        MagicMock(spec=TranscriptIndex),
    )


async def _staging_leftovers(paths: PathManager) -> list[Path]:
    return [left for root in await paths.staging_roots() for left in root.iterdir()]


async def _feed_enclosures(paths: PathManager) -> list[str]:
    xml = (await paths.feed_xml_path(FEED_ID)).read_text()
    return re.findall(r'<enclosure url="([^"]+)"', xml)


def _real_downloader(
    core: SqlalchemyCore,
    paths: PathManager,
    ytdlp_wrapper: MagicMock,
    media_processor: MagicMock,
) -> Downloader:
    """A Downloader over real files and database, with yt-dlp and ffmpeg faked."""
    ffprobe = MagicMock(spec=FFProbe)
    ffprobe.get_duration_seconds_from_file = AsyncMock(return_value=60)
    return Downloader(
        DownloadDatabase(core),
        FileManager(paths),
        SourceSelector(YtdlpSource(ytdlp_wrapper, None), no_podcast_source()),
        ffprobe,
        MagicMock(spec=FFmpeg),
        media_processor,
    )


def _media_processor(slow: bool = False) -> MagicMock:
    """A media processor whose conversions are quick, so a run does them, or slow."""
    media_processor = MagicMock(spec=MediaProcessor)
    media_processor.is_slow = AsyncMock(return_value=slow)
    return media_processor


def _passthrough_media(*, media_path: Path, **_kwargs: object) -> ProcessedMediaResult:
    return ProcessedMediaResult(file_path=media_path, converted=False)


async def _started_run(core: SqlalchemyCore, kind: RunKind) -> RunTracker:
    run_db = RunDatabase(core)
    await run_db.create_run(
        Run(
            id="run_1",
            feed_id=FEED_ID,
            kind=kind,
            trigger=RunTrigger.API,
            status=RunStatus.QUEUED,
            queued_at=NOW,
        )
    )
    return RunTracker(run_db, await run_db.start_run("run_1", "rev"))


async def _served_download(
    core: SqlalchemyCore, paths: PathManager, download_id: str, content: bytes
) -> Path:
    """Store a DOWNLOADED mp4 download and its served file."""
    await seed_download(
        DownloadDatabase(core), _download(download_id, DownloadStatus.DOWNLOADED)
    )
    served = await paths.media_file_path(FEED_ID, download_id, "mp4")
    served.parent.mkdir(parents=True, exist_ok=True)
    served.write_bytes(content)
    return served


async def test_download_phase_skips_a_download_removed_after_the_list_was_read(
    core: SqlalchemyCore,
) -> None:
    """A download no longer QUEUED when its turn comes is not downloaded."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, _download("kept", DownloadStatus.QUEUED))
    await seed_download(download_db, _download("removed", DownloadStatus.QUEUED))
    downloader = MagicMock(spec=Downloader)
    downloader.get_ready_downloads = AsyncMock(
        return_value=[
            _download("removed", DownloadStatus.QUEUED),
            _download("kept", DownloadStatus.QUEUED),
        ]
    )
    downloader.download_one = AsyncMock()
    coordinator = _coordinator(core, downloader, MagicMock(spec=RSSFeedGenerator))
    await download_db.skip_download(FEED_ID, "removed", "Removed by the user.")
    tracker = await _started_run(core, RunKind.RETRY)

    await coordinator.retry(FEED_ID, FEED_CONFIG, tracker, download_ids=None)

    assert [call.args[0].id for call in downloader.download_one.await_args_list] == [
        "kept"
    ]
    assert tracker.run.downloaded_count == 1
    assert (await download_db.get_download_by_id(FEED_ID, "removed")).status == (
        DownloadStatus.SKIPPED
    )


@pytest.mark.parametrize("failing_step", ["download", "conversion"])
async def test_failed_retry_of_a_downloaded_episode_keeps_it_in_the_feed(
    core: SqlalchemyCore, paths: PathManager, failing_step: str
) -> None:
    """A failed retry leaves the episode's row, file and RSS entry, and its neighbour's, as they were."""
    download_db = DownloadDatabase(core)
    served = await _served_download(core, paths, "ep", b"original")
    neighbour = await _served_download(core, paths, "ep.bonus", b"neighbour")
    before = await download_db.get_download_by_id(FEED_ID, "ep")

    async def fetch(
        download: Download, _yt_args: object, target_dir: Path, **_kwargs: object
    ) -> DownloadedMedia:
        (target_dir / f"{download.id}.mp4").write_bytes(b"replacement")
        if failing_step == "download":
            raise YtdlpApiError(
                "Sign in to confirm you're not a bot.",
                FEED_ID,
                download.id,
                logs="STDERR:\nERROR: bot check\n",
            )
        return DownloadedMedia(file_path=target_dir / f"{download.id}.mp4", logs="")

    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.download_media_to_file = AsyncMock(side_effect=fetch)
    media_processor = _media_processor()
    media_processor.process = AsyncMock(
        side_effect=MediaProcessingError("ffmpeg exited 1.")
        if failing_step == "conversion"
        else _passthrough_media
    )
    tracker = await _started_run(core, RunKind.RETRY)

    await _coordinator(
        core,
        _real_downloader(core, paths, ytdlp_wrapper, media_processor),
        RSSFeedGenerator(download_db, config_store_with_feeds({}), paths),
    ).retry(FEED_ID, FEED_CONFIG, tracker, download_ids=["ep"])

    assert (tracker.run.failed_count, len(tracker.run.errors)) == (1, 1)
    assert tracker.run.errors[0].download_id == "ep"
    assert tracker.run.errors[0].phase == (
        RunPhase.CONVERT if failing_step == "conversion" else RunPhase.DOWNLOAD
    )
    assert await download_db.get_download_by_id(FEED_ID, "ep") == before
    assert served.read_bytes() == b"original"
    assert neighbour.read_bytes() == b"neighbour"
    assert sorted(f.name for f in served.parent.iterdir()) == [
        "ep.bonus.mp4",
        "ep.mp4",
    ]
    assert sorted(await _feed_enclosures(paths)) == [
        "http://localhost/media/the-vergecast/ep.bonus.mp4",
        "http://localhost/media/the-vergecast/ep.mp4",
    ]
    assert await _staging_leftovers(paths) == []


async def test_a_run_reports_convert_while_each_episode_converts(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """Readers see download during each transfer and convert during each conversion, naming the episode."""
    download_db = DownloadDatabase(core)
    run_db = RunDatabase(core)
    for download_id, published in (
        ("new", NOW),
        ("old", datetime(2026, 11, 1, tzinfo=UTC)),
    ):
        await seed_download(
            download_db,
            _download(download_id, DownloadStatus.QUEUED).model_copy(
                update={"published": published}
            ),
        )
    seen: list[tuple[str, RunPhase | None, str | None]] = []

    async def record(step: str) -> None:
        run = await run_db.get_run("run_1")
        seen.append((step, run.phase, run.current_download_id))

    async def fetch(
        download: Download, _yt_args: object, target_dir: Path, **_kwargs: object
    ) -> DownloadedMedia:
        await record("fetch")
        (target_dir / f"{download.id}.mp4").write_bytes(b"media")
        return DownloadedMedia(file_path=target_dir / f"{download.id}.mp4", logs="")

    async def convert(
        *, download_id: str, media_path: Path, **_kwargs: object
    ) -> ProcessedMediaResult:
        await record("convert")
        if download_id == "new":
            raise MediaProcessingError("ffmpeg exited 1.")
        return ProcessedMediaResult(file_path=media_path, converted=True)

    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.download_media_to_file = AsyncMock(side_effect=fetch)
    media_processor = _media_processor()
    media_processor.process = AsyncMock(side_effect=convert)
    tracker = await _started_run(core, RunKind.RETRY)

    await _coordinator(
        core,
        _real_downloader(core, paths, ytdlp_wrapper, media_processor),
        RSSFeedGenerator(download_db, config_store_with_feeds({}), paths),
    ).retry(FEED_ID, FEED_CONFIG, tracker, download_ids=None)

    assert seen == [
        ("fetch", RunPhase.DOWNLOAD, "new"),
        ("convert", RunPhase.CONVERT, "new"),
        ("fetch", RunPhase.DOWNLOAD, "old"),
        ("convert", RunPhase.CONVERT, "old"),
    ]
    assert [(e.phase, e.download_id) for e in tracker.run.errors] == [
        (RunPhase.CONVERT, "new")
    ]
    assert tracker.run.downloaded_count == 1


class SlowConversion:
    """A feed whose one episode takes long to convert, with its queue running.

    Attributes:
        fetched: The episodes fetched from the source, in order.
        converting: Set once the conversion started.
        finish: Lets the conversion end.
        outcome: What the conversion raises, if anything.
        feed_lock: The lock a run holds while it works.
        coordinator: Carries out runs on the feed.
        queue: The conversion queue, already running.
    """

    def __init__(self, core: SqlalchemyCore, paths: PathManager) -> None:
        self.core = core
        self.paths = paths
        self.fetched: list[str] = []
        self.converting = asyncio.Event()
        self.finish = asyncio.Event()
        self.outcome: Exception | None = None
        self.feed_lock = asyncio.Semaphore(1)

        async def fetch(
            download: Download, _yt_args: object, target_dir: Path, **_kwargs: object
        ) -> DownloadedMedia:
            self.fetched.append(download.id)
            image = await paths.image_path(download.feed_id, download.id, "jpg")
            image.parent.mkdir(parents=True, exist_ok=True)
            image.write_bytes(b"image")
            (target_dir / f"{download.id}.webm").write_bytes(b"fetched")
            return DownloadedMedia(
                file_path=target_dir / f"{download.id}.webm", logs="yt-dlp log"
            )

        async def convert(*, media_path: Path, **_kwargs: object) -> object:
            self.converting.set()
            await self.finish.wait()
            if self.outcome is not None:
                raise self.outcome
            converted = media_path.with_suffix(".mp4")
            converted.write_bytes(b"converted")
            return ProcessedMediaResult(converted, converted=True, logs="ffmpeg log")

        ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
        ytdlp_wrapper.download_media_to_file = AsyncMock(side_effect=fetch)
        media_processor = _media_processor(slow=True)
        media_processor.process = AsyncMock(side_effect=convert)
        downloader = _real_downloader(core, paths, ytdlp_wrapper, media_processor)
        pruner = MagicMock(spec=Pruner)
        pruner.prune_feed_downloads = AsyncMock(return_value=(0, 0))
        self.queue = ConversionQueue(
            downloader,
            config_store_with_feeds({FEED_ID: TRANSCRIBING}),
            EventDatabase(core),
            self.feed_lock,
        )
        self.coordinator = DataCoordinator(
            MagicMock(spec=Enqueuer),
            downloader,
            self.queue,
            pruner,
            RSSFeedGenerator(
                DownloadDatabase(core), config_store_with_feeds({}), paths
            ),
            DownloadDatabase(core),
            FeedDatabase(core),
            MagicMock(spec=TranscriptIndex),
        )

    async def retry(self, tracker: RunTracker, *download_ids: str) -> None:
        """Run a retry under the feed lock, as the RunManager does."""
        async with asyncio.timeout(5), self.feed_lock:
            await self.coordinator.retry(
                FEED_ID, FEED_CONFIG, tracker, list(download_ids) or None
            )

    async def settled(self) -> None:
        """Let the conversion end and wait until the queue let go of the episode."""
        self.finish.set()
        async with asyncio.timeout(5):
            while self.queue.holds(FEED_ID, "ep") or await _staging_leftovers(
                self.paths
            ):
                await asyncio.sleep(0.01)

    async def stored(self) -> Download:
        """The episode as the database holds it."""
        return await DownloadDatabase(self.core).get_download_by_id(FEED_ID, "ep")


@pytest_asyncio.fixture
async def slow(
    core: SqlalchemyCore, paths: PathManager
) -> AsyncGenerator[SlowConversion]:
    """A feed whose conversions wait for the test, with the queue running."""
    slow = SlowConversion(core, paths)
    task = asyncio.create_task(slow.queue.run(slow.coordinator.regenerate_rss))
    yield slow
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_runs_go_on_while_a_slow_conversion_works(
    core: SqlalchemyCore, slow: SlowConversion
) -> None:
    """A run hands a slow conversion over and ends; the next one does not fetch the episode again."""
    await seed_download(DownloadDatabase(core), _download("ep", DownloadStatus.QUEUED))
    tracker = await _started_run(core, RunKind.RETRY)

    await slow.retry(tracker)
    async with asyncio.timeout(5):
        await slow.converting.wait()
    await slow.retry(tracker)

    status = slow.queue.status()
    assert status.current is not None
    assert (status.queued, status.current.id) == (0, "ep")
    assert slow.fetched == ["ep"]
    assert (await slow.stored()).status == DownloadStatus.QUEUED
    assert (tracker.run.downloaded_count, tracker.run.errors) == (0, [])
    assert await _feed_enclosures(slow.paths) == []

    await slow.settled()

    stored = await slow.stored()
    assert (stored.status, stored.ext) == (DownloadStatus.DOWNLOADED, "mp4")
    assert stored.download_logs == "yt-dlp log\n\nffmpeg log"
    assert stored.transcription_queued_at is not None
    assert [e.type for e in await events_of(core, FEED_ID, "ep", "run_1")] == [
        EventType.CONVERTING,
        EventType.DOWNLOADED,
    ]
    assert slow.queue.status() == ConversionStatus(queued=0, current=None)


@pytest.mark.parametrize("fails", [False, True])
async def test_a_queued_conversion_settles_only_while_no_run_works(
    core: SqlalchemyCore, slow: SlowConversion, fails: bool
) -> None:
    """Neither the media nor a failure is recorded while a run holds the feed lock."""
    slow.outcome = MediaProcessingError("ffmpeg exited 1.") if fails else None
    await seed_download(DownloadDatabase(core), _download("ep", DownloadStatus.QUEUED))
    await slow.retry(await _started_run(core, RunKind.RETRY))

    async with slow.feed_lock:
        slow.finish.set()
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.2):
                await slow.settled()
        before = await slow.stored()
        assert (before.status, before.retries) == (DownloadStatus.QUEUED, 0)

    await slow.settled()
    after = await slow.stored()
    assert (after.status, after.retries) == (
        (DownloadStatus.QUEUED, 1) if fails else (DownloadStatus.DOWNLOADED, 0)
    )


async def test_a_failed_queued_conversion_costs_an_attempt(
    core: SqlalchemyCore, slow: SlowConversion
) -> None:
    """The episode records why, and the next run fetches it again."""
    await seed_download(DownloadDatabase(core), _download("ep", DownloadStatus.QUEUED))
    tracker = await _started_run(core, RunKind.RETRY)
    slow.outcome = MediaProcessingError("ffmpeg exited 1.", logs="ffmpeg log")

    await slow.retry(tracker)
    await slow.settled()

    stored = await slow.stored()
    assert (stored.status, stored.retries) == (DownloadStatus.QUEUED, 1)
    assert stored.download_logs == "yt-dlp log\n\nffmpeg log"

    slow.outcome = None
    await slow.retry(tracker)
    await slow.settled()

    assert slow.fetched == ["ep", "ep"]
    assert (await slow.stored()).status == DownloadStatus.DOWNLOADED


@pytest.mark.parametrize("purged", [False, True])
async def test_an_episode_removed_while_it_converts_stays_removed(
    core: SqlalchemyCore, slow: SlowConversion, purged: bool
) -> None:
    """Its converted file is discarded, whether it was skipped or its feed purged."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, _download("ep", DownloadStatus.QUEUED))
    await slow.retry(await _started_run(core, RunKind.RETRY))
    async with asyncio.timeout(5):
        await slow.converting.wait()

    if purged:
        await FeedDatabase(core).purge_feed(FEED_ID, 0, "run_2")
    else:
        await download_db.skip_download(FEED_ID, "ep", "Removed by the user.")
    await slow.settled()

    assert not (await slow.paths.media_file_path(FEED_ID, "ep", "mp4")).exists()
    assert not (await slow.paths.image_path(FEED_ID, "ep", "jpg")).exists()
    if not purged:
        stored = await slow.stored()
        assert (stored.status, stored.retries) == (DownloadStatus.SKIPPED, 0)


async def test_an_episode_converted_again_in_place_is_served_throughout(
    core: SqlalchemyCore, slow: SlowConversion
) -> None:
    """A retried episode keeps its file until the RSS links to the new one."""
    download_db = DownloadDatabase(core)
    await seed_download(
        download_db,
        _download("ep", DownloadStatus.DOWNLOADED).model_copy(
            update={"ext": "mkv", "released_at": NOW}
        ),
    )
    old = await slow.paths.media_file_path(FEED_ID, "ep", "mkv")
    old.parent.mkdir(parents=True, exist_ok=True)
    old.write_bytes(b"original")

    await slow.retry(await _started_run(core, RunKind.RETRY), "ep")
    async with asyncio.timeout(5):
        await slow.converting.wait()
    assert old.read_bytes() == b"original"
    assert (await slow.stored()).status == DownloadStatus.DOWNLOADED

    await slow.settled()

    assert [f.name for f in old.parent.iterdir()] == ["ep.mp4"]


async def test_retry_into_another_format_deletes_the_old_file_once_the_rss_links_the_new(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """The old file stays until the RSS names the new one, then only it is deleted."""
    download_db = DownloadDatabase(core)
    served = await _served_download(core, paths, "ep", b"original")
    neighbour = await _served_download(core, paths, "ep.bonus", b"neighbour")

    async def fetch(
        download: Download, _yt_args: object, target_dir: Path, **_kwargs: object
    ) -> DownloadedMedia:
        replacement = target_dir / f"{download.id}.webm"
        replacement.write_bytes(b"replacement")
        return DownloadedMedia(file_path=replacement, logs="")

    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.download_media_to_file = AsyncMock(side_effect=fetch)
    media_processor = _media_processor()
    media_processor.process = AsyncMock(side_effect=_passthrough_media)
    rss_generator = RSSFeedGenerator(download_db, config_store_with_feeds({}), paths)
    old_file_while_rss_written: list[bool] = []
    write_rss = rss_generator.update_feed

    async def spy_update_feed(feed_id: str, feed: Feed) -> None:
        old_file_while_rss_written.append(served.exists())
        await write_rss(feed_id, feed)

    rss_generator.update_feed = spy_update_feed
    tracker = await _started_run(core, RunKind.RETRY)

    await _coordinator(
        core,
        _real_downloader(core, paths, ytdlp_wrapper, media_processor),
        rss_generator,
    ).retry(FEED_ID, FEED_CONFIG, tracker, download_ids=["ep"])

    download = await download_db.get_download_by_id(FEED_ID, "ep")
    assert (download.status, download.ext) == (DownloadStatus.DOWNLOADED, "webm")
    assert tracker.run.downloaded_count == 1
    assert old_file_while_rss_written == [True]
    assert sorted(await _feed_enclosures(paths)) == [
        "http://localhost/media/the-vergecast/ep.bonus.mp4",
        "http://localhost/media/the-vergecast/ep.webm",
    ]
    assert neighbour.read_bytes() == b"neighbour"
    assert sorted(f.name for f in served.parent.iterdir()) == [
        "ep.bonus.mp4",
        "ep.webm",
    ]
    assert await _staging_leftovers(paths) == []


async def test_download_removed_while_it_is_fetched_stays_skipped(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """A download set to SKIPPED during its fetch stays SKIPPED and its fetched file is discarded."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, _download("ep", DownloadStatus.QUEUED))

    async def fetch(
        download: Download, _yt_args: object, target_dir: Path, **_kwargs: object
    ) -> DownloadedMedia:
        await download_db.skip_download(FEED_ID, download.id, "Removed by the user.")
        fetched = target_dir / f"{download.id}.mp4"
        fetched.write_bytes(b"fetched")
        return DownloadedMedia(file_path=fetched, logs="")

    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.download_media_to_file = AsyncMock(side_effect=fetch)
    media_processor = _media_processor()
    media_processor.process = AsyncMock(side_effect=_passthrough_media)
    tracker = await _started_run(core, RunKind.RETRY)

    await _coordinator(
        core,
        _real_downloader(core, paths, ytdlp_wrapper, media_processor),
        MagicMock(spec=RSSFeedGenerator),
    ).retry(FEED_ID, FEED_CONFIG, tracker, download_ids=None)

    assert ytdlp_wrapper.download_media_to_file.await_count == 1
    assert (await download_db.get_download_by_id(FEED_ID, "ep")).status == (
        DownloadStatus.SKIPPED
    )
    assert (tracker.run.downloaded_count, tracker.run.failed_count) == (0, 0)
    assert list((paths.base_data_dir / FEED_ID).iterdir()) == []
    assert await _staging_leftovers(paths) == []


async def test_add_download_of_an_episode_older_than_since_is_archived_by_the_same_run(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """An episode added by URL still falls to since: the run downloads it, then archives it."""
    download_db = DownloadDatabase(core)
    older = _download("old", DownloadStatus.QUEUED).model_copy(
        update={"published": datetime(2026, 10, 1, tzinfo=UTC)}
    )
    await seed_download(download_db, older)
    await _served_download(core, paths, "kept", b"kept")
    config = FeedConfig.model_validate(
        {
            "url": "https://example.com/vergecast",
            "schedule": "0 * * * *",
            "since": "2026-11-01",
        }
    )

    async def fetch(
        download: Download, _yt_args: object, target_dir: Path, **_kwargs: object
    ) -> DownloadedMedia:
        """Write the episode's media, as yt-dlp would, and report it."""
        fetched = target_dir / f"{download.id}.mp4"
        fetched.write_bytes(b"fetched")
        return DownloadedMedia(file_path=fetched, logs="")

    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.download_media_to_file = AsyncMock(side_effect=fetch)
    media_processor = _media_processor()
    media_processor.process = AsyncMock(side_effect=_passthrough_media)
    file_manager = FileManager(paths)
    tracker = await _started_run(core, RunKind.IMPORT)

    downloader = _real_downloader(core, paths, ytdlp_wrapper, media_processor)

    await DataCoordinator(
        MagicMock(spec=Enqueuer),
        downloader,
        conversion_queue(core, downloader),
        Pruner(download_db, file_manager),
        RSSFeedGenerator(download_db, config_store_with_feeds({}), paths),
        download_db,
        FeedDatabase(core),
        MagicMock(spec=TranscriptIndex),
    ).add_download(FEED_ID, config, tracker)

    assert (tracker.run.downloaded_count, tracker.run.archived_count) == (1, 1)
    assert (await download_db.get_download_by_id(FEED_ID, "old")).status == (
        DownloadStatus.ARCHIVED
    )
    assert await _feed_enclosures(paths) == [
        "http://localhost/media/the-vergecast/kept.mp4"
    ]
    assert sorted(f.name for f in (paths.base_data_dir / FEED_ID).iterdir()) == [
        "kept.mp4"
    ]


async def test_download_removed_while_its_metadata_is_refreshed_stays_skipped(
    core: SqlalchemyCore,
) -> None:
    """A metadata refresh does not write back a download removed during its fetch."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, _download("ep", DownloadStatus.DOWNLOADED))

    async def fetch(*_args: object, **_kwargs: object) -> list[Download]:
        await download_db.skip_download(FEED_ID, "ep", "Removed by the user.")
        retitled = _download("ep", DownloadStatus.QUEUED)
        retitled.title = "Retitled"
        return [retitled]

    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.fetch_new_downloads_metadata = AsyncMock(side_effect=fetch)
    downloader = MagicMock(spec=Downloader)
    coordinator = DataCoordinator(
        Enqueuer(
            FeedDatabase(core),
            download_db,
            EventDatabase(core),
            SourceSelector(YtdlpSource(ytdlp_wrapper, None), no_podcast_source()),
        ),
        downloader,
        conversion_queue(core, downloader),
        MagicMock(spec=Pruner),
        MagicMock(spec=RSSFeedGenerator),
        download_db,
        FeedDatabase(core),
        MagicMock(spec=TranscriptIndex),
    )
    tracker = await _started_run(core, RunKind.REFRESH_METADATA)

    await coordinator.refresh_metadata(
        FEED_ID, FEED_CONFIG, tracker, download_ids=["ep"], what=_METADATA
    )

    stored = await download_db.get_download_by_id(FEED_ID, "ep")
    assert (stored.status, stored.title) == (DownloadStatus.SKIPPED, "ep")
    assert tracker.run.failed_count == 0
    assert not downloader.refresh_artifacts.called


async def test_a_metadata_refresh_stores_the_uploader_of_an_episode_that_had_none(
    core: SqlalchemyCore,
) -> None:
    """An episode stored before uploaders were kept gets the one its source names now."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, _download("ep", DownloadStatus.DOWNLOADED))
    fetched = _download("ep", DownloadStatus.QUEUED).model_copy(
        update={"uploader": "David Imel"}
    )
    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.fetch_new_downloads_metadata = AsyncMock(return_value=[fetched])
    downloader = MagicMock(spec=Downloader)
    downloader.refresh_artifacts = AsyncMock(return_value=(None, None))
    coordinator = DataCoordinator(
        Enqueuer(
            FeedDatabase(core),
            download_db,
            EventDatabase(core),
            SourceSelector(YtdlpSource(ytdlp_wrapper, None), no_podcast_source()),
        ),
        downloader,
        conversion_queue(core, downloader),
        MagicMock(spec=Pruner),
        MagicMock(spec=RSSFeedGenerator),
        download_db,
        FeedDatabase(core),
        MagicMock(spec=TranscriptIndex),
    )
    tracker = await _started_run(core, RunKind.REFRESH_METADATA)

    await coordinator.refresh_metadata(
        FEED_ID, FEED_CONFIG, tracker, download_ids=["ep"], what=_METADATA
    )

    stored = await download_db.get_download_by_id(FEED_ID, "ep")
    assert (stored.status, stored.uploader) == (DownloadStatus.DOWNLOADED, "David Imel")
    assert tracker.run.errors == []


async def test_refreshing_a_transcript_queues_its_transcription_even_if_the_source_fails(
    core: SqlalchemyCore,
) -> None:
    """``transcript`` on a transcribing feed retries transcription from the media, and its error says so."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, _download("ep", DownloadStatus.DOWNLOADED))
    unavailable = EnqueueError("Video unavailable.", FEED_ID, None, "ep")
    enqueuer = MagicMock(spec=Enqueuer)
    enqueuer.refresh_metadata = AsyncMock(side_effect=unavailable)
    downloader = MagicMock(spec=Downloader)
    coordinator = DataCoordinator(
        enqueuer,
        downloader,
        conversion_queue(core, downloader),
        MagicMock(spec=Pruner),
        MagicMock(spec=RSSFeedGenerator),
        download_db,
        FeedDatabase(core),
        MagicMock(spec=TranscriptIndex),
    )
    tracker = await _started_run(core, RunKind.REFRESH_METADATA)

    await coordinator.refresh_metadata(
        FEED_ID,
        FEED_CONFIG.model_copy(update={"transcribe": True}),
        tracker,
        download_ids=["ep"],
        what=frozenset({Refresh.METADATA, Refresh.TRANSCRIPT}),
    )

    queued = await download_db.next_transcription(excluding=[])
    assert tracker.run.failed_count == 1
    assert queued is not None and queued.id == "ep"
    assert [error.message for error in tracker.run.errors] == [
        f"{describe_error(unavailable)} The transcript is still being redone, "
        "from the stored media."
    ]


def _refreshing(
    core: SqlalchemyCore, refreshed: Download | None
) -> tuple[DataCoordinator, MagicMock, MagicMock]:
    """A coordinator whose source answers a metadata refresh with ``refreshed``, with its enqueuer and downloader."""
    enqueuer = MagicMock(spec=Enqueuer)
    enqueuer.refresh_metadata = AsyncMock(return_value=(refreshed, [], False, False))
    downloader = MagicMock(spec=Downloader)
    downloader.refresh_artifacts = AsyncMock(return_value=(None, None))
    coordinator = DataCoordinator(
        enqueuer,
        downloader,
        conversion_queue(core, downloader),
        MagicMock(spec=Pruner),
        MagicMock(spec=RSSFeedGenerator),
        DownloadDatabase(core),
        FeedDatabase(core),
        MagicMock(spec=TranscriptIndex),
    )
    return coordinator, enqueuer, downloader


async def test_refreshing_the_transcript_of_an_episode_without_media_says_it_was_not_redone(
    core: SqlalchemyCore,
) -> None:
    """An episode with no stored media is not transcribed again, and the run says so though its metadata refreshed."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, _download("ep", DownloadStatus.ERROR))
    coordinator, _, _ = _refreshing(core, _download("ep", DownloadStatus.ERROR))
    tracker = await _started_run(core, RunKind.REFRESH_METADATA)

    await coordinator.refresh_metadata(
        FEED_ID,
        FEED_CONFIG.model_copy(update={"transcribe": True}),
        tracker,
        download_ids=["ep"],
        what=frozenset({Refresh.METADATA, Refresh.TRANSCRIPT}),
    )

    assert await download_db.next_transcription(excluding=[]) is None
    assert tracker.run.failed_count == 0
    assert [error.message for error in tracker.run.errors] == [
        "The transcript was not redone: this episode's media is not stored. "
        "Its status is ERROR."
    ]


def _chaptered(status: DownloadStatus, description: str | None) -> Download:
    return _download("ep", status).model_copy(
        update={
            "duration": 60,
            "description": description,
            "transcribed_at": NOW,
            "edited_at": NOW,
            "chapters": [],
        }
    )


@pytest.mark.parametrize(
    ("what", "config", "download", "error"),
    [
        (
            Refresh.CHAPTERS,
            TRANSCRIBING,
            _chaptered(DownloadStatus.DOWNLOADED, None),
            None,
        ),
        (
            Refresh.CHAPTERS,
            FEED_CONFIG,
            _chaptered(DownloadStatus.DOWNLOADED, None),
            "The chapters were not written: this feed does not have transcribe on.",
        ),
        (
            Refresh.CHAPTERS,
            TRANSCRIBING,
            _chaptered(DownloadStatus.ARCHIVED, None),
            "The chapters were not written: this episode's media is not stored. "
            "Its status is ARCHIVED.",
        ),
        (
            Refresh.CHAPTERS,
            TRANSCRIBING,
            _chaptered(DownloadStatus.DOWNLOADED, None).model_copy(
                update={"transcribed_at": None}
            ),
            "The chapters were not written: this server has not transcribed this "
            "episode. Ask for transcript instead, which also writes the chapters.",
        ),
        (
            Refresh.EDIT,
            TRANSCRIBING,
            _chaptered(DownloadStatus.DOWNLOADED, None),
            None,
        ),
        (
            Refresh.EDIT,
            FEED_CONFIG,
            _chaptered(DownloadStatus.DOWNLOADED, None),
            "The transcript was not edited: this feed does not have transcribe on.",
        ),
        (
            Refresh.EDIT,
            TRANSCRIBING,
            _chaptered(DownloadStatus.ARCHIVED, None),
            "The transcript was not edited: this episode's media is not stored. "
            "Its status is ARCHIVED.",
        ),
        (
            Refresh.EDIT,
            TRANSCRIBING,
            _chaptered(DownloadStatus.DOWNLOADED, None).model_copy(
                update={"transcribed_at": None, "edited_at": None}
            ),
            "The transcript was not edited: this server has not transcribed this "
            "episode. Ask for transcript instead, which also edits it.",
        ),
    ],
)
async def test_refreshing_chapters_or_the_edit_queues_them_without_asking_the_source(
    core: SqlalchemyCore,
    what: Refresh,
    config: FeedConfig,
    download: Download,
    error: str | None,
) -> None:
    """``chapters`` alone queues a transcribed episode's chapters and ``edit`` its edit, whose commit queues the chapters, or each says why not, and reads nothing from the source."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, download)
    coordinator, enqueuer, downloader = _refreshing(core, None)
    tracker = await _started_run(core, RunKind.REFRESH_METADATA)

    await coordinator.refresh_metadata(
        FEED_ID, config, tracker, ["ep"], frozenset({what})
    )

    stored = await download_db.get_download_by_id(FEED_ID, "ep")
    assert [e.message for e in tracker.run.errors] == ([] if error is None else [error])
    waiting = (
        stored.chapters_queued_at
        if what == Refresh.CHAPTERS
        else await download_db.next_for_editor()
    )
    assert (waiting is None) == (error is not None)
    if what == Refresh.EDIT:
        assert stored.chapters_queued_at is None
    assert not enqueuer.refresh_metadata.called
    assert not downloader.refresh_artifacts.called


async def test_refreshing_the_transcript_of_a_feed_that_does_not_transcribe_fetches_the_captions(
    core: SqlalchemyCore,
) -> None:
    """``transcript`` alone fetches the source's captions again and leaves the metadata alone."""
    download_db = DownloadDatabase(core)
    download = _download("ep", DownloadStatus.DOWNLOADED)
    await seed_download(download_db, download)
    coordinator, enqueuer, downloader = _refreshing(core, download)
    tracker = await _started_run(core, RunKind.REFRESH_METADATA)

    await coordinator.refresh_metadata(
        FEED_ID, FEED_CONFIG, tracker, ["ep"], frozenset({Refresh.TRANSCRIPT})
    )

    assert not enqueuer.refresh_metadata.called
    assert downloader.refresh_artifacts.await_args.kwargs["force_transcript"] is True
    assert await download_db.next_transcription(excluding=[]) is None


async def test_download_removed_while_its_fetch_fails_keeps_its_retry_state(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """A fetch that fails after its download was removed records nothing on it."""
    download_db = DownloadDatabase(core)
    await seed_download(download_db, _download("ep", DownloadStatus.QUEUED))

    async def fetch(
        download: Download, _yt_args: object, _target_dir: Path, **_kwargs: object
    ) -> DownloadedMedia:
        await download_db.skip_download(FEED_ID, download.id, "Removed by the user.")
        raise YtdlpApiError("Connection reset.", FEED_ID, download.id)

    ytdlp_wrapper = MagicMock(spec=YtdlpWrapper)
    ytdlp_wrapper.download_media_to_file = AsyncMock(side_effect=fetch)
    media_processor = _media_processor()
    tracker = await _started_run(core, RunKind.RETRY)

    await _coordinator(
        core,
        _real_downloader(core, paths, ytdlp_wrapper, media_processor),
        MagicMock(spec=RSSFeedGenerator),
    ).retry(FEED_ID, FEED_CONFIG, tracker, download_ids=None)

    stored = await download_db.get_download_by_id(FEED_ID, "ep")
    assert (stored.status, stored.retries, stored.last_error) == (
        DownloadStatus.SKIPPED,
        0,
        None,
    )
    assert (tracker.run.downloaded_count, tracker.run.failed_count) == (0, 0)
    assert tracker.run.errors == []


async def test_a_feed_whose_rss_fails_to_write_leaves_the_other_feeds_released(
    core: SqlalchemyCore, paths: PathManager
) -> None:
    """Releasing every feed writes each one, and still reports the one that failed."""
    download_db = DownloadDatabase(core)
    await FeedDatabase(core).upsert_feed(
        Feed(
            id="decoder",
            is_enabled=True,
            source_type=SourceType.PLAYLIST,
            source_url="https://example.com/decoder",
            last_successful_sync=NOW,
        )
    )
    for feed_id in ("decoder", FEED_ID):
        await seed_download(
            download_db,
            _download(f"{feed_id}-ep", DownloadStatus.DOWNLOADED).model_copy(
                update={"feed_id": feed_id}
            ),
        )
    rss_generator = RSSFeedGenerator(download_db, config_store_with_feeds({}), paths)
    write_rss = rss_generator.update_feed

    async def fail_decoder(feed_id: str, feed: Feed) -> None:
        if feed_id == "decoder":
            raise RSSGenerationError(
                "Failed to persist RSS XML to disk.", feed_id=feed_id
            )
        await write_rss(feed_id, feed)

    rss_generator.update_feed = fail_decoder

    with pytest.raises(RSSGenerationError):
        await _coordinator(
            core, MagicMock(spec=Downloader), rss_generator
        ).release_held(None)

    assert await _feed_enclosures(paths) == [
        "http://localhost/media/the-vergecast/the-vergecast-ep.mp4"
    ]
    assert await rss_generator.feeds_to_release() == {"decoder"}
