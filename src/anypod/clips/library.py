"""Clips' files: rendered in the background, served, expired and deleted.

A clip is a row and its own files: the media, an MP4 with the picture or an
M4A without, and for a video clip a JPG of one frame for link previews. The
picture is the episode's, or, for captions on an episode without one, the
podcast's artwork, under captions on a shade; captions are drawn from the
episode's transcript as it is when the clip renders, and are part of the
picture from then on. The files
outlive the episode's own media, so a pruned or removed episode keeps its
clips; only purging the feed deletes them with the rest of its files.

Rendering is not a run. It takes no feed lock, so a clip never waits behind a
sync; clips render one at a time, in the order they were cut, each with the
threads ``FFmpeg.cut_clip`` allows. A render cut short by a shutdown leaves
its clip ``rendering``, and the next start renders it again; a render that
dies while the server runs deletes its clip, so the same arguments cut it
again.
"""

import asyncio
import contextlib
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import logging
from pathlib import Path
import time

import aiofiles.os

from ..db import ClipDatabase, DownloadDatabase, FeedDatabase
from ..db.types import Clip, ClipCaptions, ClipStatus, Download, DownloadStatus
from ..exceptions import AnypodError, FileOperationError, TranscriptReadError
from ..ffmpeg import (
    BurnedCaptions,
    ClipPicture,
    FFmpeg,
    SourcePicture,
    StillPicture,
)
from ..ffprobe import FFProbe
from ..metrics import MetricEvent, ended_by, error_field
from ..path_manager import PathManager
from ..transcripts import TranscriptKind, TranscriptStore, transcript_kind
from .captions import FONTS_DIR, caption_script

logger = logging.getLogger(__name__)

VIDEO_RENDER_RATE = 0.15
"""Seconds of work per second of a video clip, until ffmpeg reports progress."""

AUDIO_RENDER_RATE = 0.02
"""Seconds of work per second of an audio clip, until ffmpeg reports progress."""

THUMBNAIL_AT = 1.0
"""Which second of a video clip its thumbnail is taken from."""

OPEN_WRITE_INTERVAL = timedelta(hours=1)
"""How long after an open of a clip another open is not written down."""

ARTWORK_SIDE = 720
"""The width and height of a clip whose picture is the podcast's artwork."""

THUMBNAIL_EXT = "jpg"


def media_ext(video: bool) -> str:
    """Return the extension of a clip's media file: ``mp4`` with the picture."""
    return "mp4" if video else "m4a"


@dataclass(slots=True)
class _Render:
    """One clip waiting to render, or rendering.

    Attributes:
        duration: The clip's length, in seconds.
        rate: Seconds of work per second of clip, before progress is known.
        task: Renders the clip, returning the error that failed it, if any.
        started: When rendering began (monotonic), or None while it waits.
        done: Seconds of the clip written so far.
    """

    duration: float
    rate: float
    task: asyncio.Task[AnypodError | None] = field(init=False)
    started: float | None = None
    done: float = 0.0

    def remaining(self, now: float) -> float:
        """Estimate the seconds of work left, from progress once there is some."""
        if self.started is None:
            return self.duration * self.rate
        elapsed = now - self.started
        if self.done > 0:
            return elapsed / self.done * max(self.duration - self.done, 0.0)
        return max(self.duration * self.rate - elapsed, 0.0)


class ClipLibrary:
    """Render clips' files, and serve, expire and delete them.

    Attributes:
        _clip_db: Clip database.
        _download_db: Download database, to find a resumed clip's episode.
        _feed_db: Feed database, to find a podcast's artwork.
        _store: Loads the transcripts captions are drawn from.
        _paths: Locates clips' and episodes' files.
        _ffmpeg: Cuts clips and takes their thumbnails.
        _ffprobe: Reads the size of an episode's picture.
        _renders: Every clip waiting to render or rendering, in the order
            they render.
        _slot: Lets one clip render at a time.
    """

    def __init__(
        self,
        clip_db: ClipDatabase,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        store: TranscriptStore,
        paths: PathManager,
        ffmpeg: FFmpeg,
        ffprobe: FFProbe,
    ) -> None:
        self._clip_db = clip_db
        self._download_db = download_db
        self._feed_db = feed_db
        self._store = store
        self._paths = paths
        self._ffmpeg = ffmpeg
        self._ffprobe = ffprobe
        self._renders: dict[str, _Render] = {}
        self._slot = asyncio.Semaphore(1)

    def media_path(self, clip: Clip) -> Path:
        """Return the path of a clip's media file."""
        return self._paths.clip_file_path(clip.feed_id, clip.id, clip.ext)

    def thumbnail_path(self, clip: Clip) -> Path:
        """Return the path of a video clip's thumbnail."""
        return self._paths.clip_file_path(clip.feed_id, clip.id, THUMBNAIL_EXT)

    def _part_path(self, clip: Clip) -> Path:
        """Return the path a clip's media is written to before it is ready."""
        return self.media_path(clip).with_name(f".{clip.id}.part.{clip.ext}")

    def _script_path(self, clip: Clip) -> Path:
        """Return the path of the caption script a clip renders with."""
        return self.media_path(clip).with_name(f".{clip.id}.ass")

    async def _delete_files(self, clip: Clip) -> None:
        """Delete every file a clip has, finished or not."""
        for path in (
            self.media_path(clip),
            self.thumbnail_path(clip),
            self._part_path(clip),
            self._script_path(clip),
        ):
            try:
                await aiofiles.os.remove(path)
            except FileNotFoundError:
                pass
            except OSError as e:
                raise FileOperationError(
                    "Failed to delete a clip's file.",
                    feed_id=clip.feed_id,
                    file_name=str(path),
                ) from e

    async def _picture(self, clip: Clip, source: Path) -> ClipPicture | None:
        """Choose a clip's picture: the episode's, else the podcast's artwork.

        Returns:
            The picture, or None for a clip of the sound alone.
        """
        if not clip.video:
            return None
        size = (await self._ffprobe.probe_media_streams(source)).display_size
        if size is not None:
            return SourcePicture.fitting(*size)
        feed = await self._feed_db.get_feed_by_id(clip.feed_id)
        artwork = (
            await self._paths.image_path(feed.id, None, feed.image_ext)
            if feed.image_ext
            else None
        )
        return StillPicture(image=artwork, side=ARTWORK_SIDE)

    async def _captions(
        self, clip: Clip, download: Download, picture: ClipPicture | None
    ) -> BurnedCaptions | None:
        """Write a clip's caption script from the episode's transcript as it is now.

        Returns:
            The captions to burn in, or None for a clip without.

        Raises:
            TranscriptReadError: If the transcript is gone or unreadable.
        """
        if clip.captions == ClipCaptions.NONE:
            return None
        if picture is None:
            raise ValueError(f"Clip {clip.id} has captions and no picture.")
        if transcript_kind(download) == TranscriptKind.NONE:
            raise TranscriptReadError(
                "The episode no longer has a transcript to draw captions from.",
                feed_id=download.feed_id,
                download_id=download.id,
            )
        try:
            transcript = await self._store.load(download)
        except FileNotFoundError as e:
            raise TranscriptReadError(
                "The episode's transcript is gone, so its captions cannot be drawn.",
                feed_id=download.feed_id,
                download_id=download.id,
            ) from e
        match picture:
            case SourcePicture(width=width, height=height):
                shaded = False
            case StillPicture(side=side):
                width = height = side
                shaded = True
        script = self._script_path(clip)
        async with aiofiles.open(script, "w", encoding="utf-8") as file:
            await file.write(
                caption_script(
                    clip.captions,
                    transcript,
                    clip.start,
                    clip.end,
                    width,
                    height,
                    shaded,
                )
            )
        return BurnedCaptions(script=script, fonts=FONTS_DIR)

    def render(self, clip: Clip, download: Download) -> None:
        """Start rendering a clip's files in the background, unless it already is.

        Args:
            clip: The clip, stored as ``rendering``.
            download: The episode it is cut from, with its media downloaded.
        """
        if clip.id in self._renders:
            return
        duration = clip.end - clip.start
        render = _Render(
            duration=duration,
            rate=VIDEO_RENDER_RATE if clip.video else AUDIO_RENDER_RATE,
        )
        render.task = asyncio.create_task(self._render(clip, download, render))
        self._renders[clip.id] = render

    async def _render(
        self, clip: Clip, download: Download, render: _Render
    ) -> AnypodError | None:
        """Cut a clip's media and thumbnail, then mark it ready.

        A failed render, including an ffmpeg that died, deletes the clip, so
        the same arguments cut it again. A render the server's shutdown
        cancels leaves the clip ``rendering`` for the next start.

        Returns:
            The error that failed the render, or None when it succeeded.
        """
        log_params = {
            "clip_id": clip.id,
            "feed_id": clip.feed_id,
            "download_id": clip.download_id,
        }
        metric = {
            "event": MetricEvent.CLIP_RENDER,
            "media_seconds": round(render.duration, 3),
            "video": clip.video,
            "captions": clip.captions,
        }
        part, media = self._part_path(clip), self.media_path(clip)

        def progress(seconds: float) -> None:
            render.done = min(seconds, render.duration)

        try:
            async with self._slot:
                render.started = time.monotonic()
                try:
                    await aiofiles.os.makedirs(media.parent, exist_ok=True)
                    source = await self._paths.media_file_path(
                        download.feed_id, download.id, download.ext
                    )
                    picture = await self._picture(clip, source)
                    captions = await self._captions(clip, download, picture)
                    await self._ffmpeg.cut_clip(
                        source,
                        part,
                        clip.start,
                        render.duration,
                        picture,
                        captions,
                        progress,
                    )
                    if captions is not None:
                        await aiofiles.os.remove(captions.script)
                    if clip.video:
                        await self._ffmpeg.extract_frame(
                            part,
                            self.thumbnail_path(clip),
                            min(THUMBNAIL_AT, render.duration / 2),
                        )
                    await aiofiles.os.replace(part, media)
                except OSError as e:
                    raise FileOperationError(
                        "Failed to write the clip's files.",
                        feed_id=clip.feed_id,
                        file_name=str(media),
                    ) from e
                if not await self._clip_db.mark_ready(clip.id):
                    # Removed, or purged with its feed, while it rendered.
                    await self._delete_files(clip)
            logger.info(
                "Clip rendered.",
                extra={
                    **log_params,
                    **metric,
                    "outcome": "ok",
                    "seconds": round(time.monotonic() - render.started, 1),
                },
            )
            return None
        except asyncio.CancelledError:
            logger.info(
                "Clip render interrupted; it renders again at the next start.",
                extra={**log_params, **metric, "outcome": "interrupted"},
            )
            for path in (part, self._script_path(clip)):
                with contextlib.suppress(OSError):
                    await aiofiles.os.remove(path)
            raise
        except AnypodError as e:
            logger.error(
                "Rendering a clip failed.",
                extra={
                    **log_params,
                    **metric,
                    "outcome": "failed",
                    "error": error_field(e),
                },
                exc_info=e,
            )
            try:
                await self._clip_db.delete_clip(clip.id)
                await self._delete_files(clip)
            except AnypodError as cleanup:
                logger.error(
                    "Deleting a clip that failed to render failed.",
                    extra=log_params,
                    exc_info=cleanup,
                )
            return e
        except Exception as e:
            logger.error(
                "Rendering a clip failed.",
                extra={**log_params, **metric, **ended_by(e)[1]},
            )
            raise
        finally:
            if self._renders.get(clip.id) is render:
                del self._renders[clip.id]

    async def wait(self, clip_id: str, seconds: float) -> None:
        """Hold until a clip finishes rendering, or the time is up.

        Args:
            clip_id: The clip.
            seconds: The longest to hold.

        Raises:
            AnypodError: The error that failed the render, when it failed
                within the hold.
        """
        render = self._renders.get(clip_id)
        if render is None or seconds <= 0:
            return
        done, _ = await asyncio.wait({render.task}, timeout=seconds)
        # A render removing its clip cancelled is not the caller's to raise.
        if done and not render.task.cancelled() and (error := render.task.result()):
            raise error

    def remaining(self, clip_id: str) -> float | None:
        """Estimate the seconds until a clip is ready, counting the clips before it.

        Returns:
            The estimate, or None when the clip is not waiting or rendering.
        """
        if clip_id not in self._renders:
            return None
        now = time.monotonic()
        total = 0.0
        for queued_id, render in self._renders.items():
            total += render.remaining(now)
            if queued_id == clip_id:
                break
        return total

    async def resume(self) -> int:
        """Render again every clip a previous process left ``rendering``.

        A clip whose episode no longer has its media cannot be rendered
        again, and is deleted.

        Returns:
            How many clips were started again.

        Raises:
            DatabaseOperationError: If reading or deleting clips fails.
            FileOperationError: If deleting a clip's files fails.
        """
        resumed = 0
        for clip in await self._clip_db.list_clips(
            clip_id=None,
            feed_id=None,
            download_id=None,
            status=ClipStatus.RENDERING,
            opened_before=None,
        ):
            download = (
                await self._download_db.get_downloads_by_ids(
                    clip.feed_id, [clip.download_id]
                )
            ).get(clip.download_id)
            if download is None or download.status != DownloadStatus.DOWNLOADED:
                logger.warning(
                    "Deleted a clip left rendering whose episode's media is gone.",
                    extra={"clip_id": clip.id, "feed_id": clip.feed_id},
                )
                await self.remove(clip)
                continue
            self.render(clip, download)
            resumed += 1
        return resumed

    async def remove(self, clip: Clip) -> None:
        """Delete a clip and its files, stopping its render first.

        Raises:
            DatabaseOperationError: If deleting the row fails.
            FileOperationError: If deleting a file fails.
        """
        # The row goes first, so a call holding for the render finds it gone.
        await self._clip_db.delete_clip(clip.id)
        render = self._renders.get(clip.id)
        if render is not None:
            render.task.cancel()
            await asyncio.wait({render.task})
        await self._delete_files(clip)

    async def expire(self, retention: timedelta) -> int:
        """Delete every clip not opened for ``retention``.

        Returns:
            How many clips were deleted.

        Raises:
            DatabaseOperationError: If reading or deleting clips fails.
            FileOperationError: If deleting a clip's files fails.
        """
        expired = await self._clip_db.list_clips(
            clip_id=None,
            feed_id=None,
            download_id=None,
            status=None,
            opened_before=datetime.now(UTC) - retention,
        )
        for clip in expired:
            await self.remove(clip)
        return len(expired)

    async def opened(self, clip: Clip) -> None:
        """Record that a clip's page or file was opened, for ``clip_retention``.

        A player reads a file in many requests, so nothing is written when
        the clip was opened within ``OPEN_WRITE_INTERVAL``.

        Args:
            clip: The clip as just read.

        Raises:
            DatabaseOperationError: If the write fails.
        """
        now = datetime.now(UTC)
        since = now - OPEN_WRITE_INTERVAL
        if clip.last_opened_at < since:
            await self._clip_db.mark_opened(clip.id, now, since)

    async def shutdown(self) -> None:
        """Stop every render, leaving its clip ``rendering`` for the next start."""
        tasks = [render.task for render in self._renders.values()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks)
