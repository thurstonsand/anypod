"""The background queue that transcribes episodes one at a time.

The queue lives in the database: an episode is in it while its
``transcription_queued_at`` is set, so it survives a restart, and an episode
that was being transcribed when the server stopped is simply taken again. The
queue takes no feed lock: it neither waits for syncs nor holds them up. Each
episode is transcribed in a child process (``worker``), at low priority, so a
crash or an out-of-memory kill ends only that episode and its memory is given
back when it is done.
"""

import asyncio
from collections import deque
import contextlib
from dataclasses import dataclass
from datetime import timedelta
import logging
import os
from pathlib import Path
import shutil
import signal
import sys
import time

import aiofiles.os

from ..config import ConfigStore
from ..db import DownloadDatabase, FeedDatabase
from ..db.types import Download
from ..exceptions import describe_error
from ..path_manager import PathManager
from ..rss import RSSFeedGenerator
from ..transcripts.render import render
from ..transcripts.store import read_raw
from .models import ModelDownloadError, ensure_models
from .worker import FAILURE_EXIT, FAILURE_PREFIX

logger = logging.getLogger(__name__)

_OUTPUT_LINES = 20
"""How many of the worker's last lines are kept to explain a failure."""


@dataclass(frozen=True, slots=True)
class TranscriptionStatus:
    """What the transcription queue is doing.

    Attributes:
        queued: How many episodes wait to be transcribed.
        current: The episode being transcribed, if any.
    """

    queued: int
    current: Download | None


def _failure(returncode: int, output: deque[str]) -> str:
    """Say why a worker that did not write a transcript failed."""
    last = output[-1] if output else ""
    if returncode == FAILURE_EXIT and last.startswith(FAILURE_PREFIX):
        return last.removeprefix(FAILURE_PREFIX)
    if returncode == -signal.SIGKILL:
        return "the transcriber was killed, most likely for running out of memory."
    if returncode < 0:
        return (
            f"the transcriber crashed with signal {signal.Signals(-returncode).name}."
        )
    detail = f": {last.rstrip('.')}" if last else ""
    return f"the transcriber exited with code {returncode}{detail}."


class TranscriptionQueue:
    """Transcribe queued episodes one at a time, in the background.

    Attributes:
        _download_db: Holds the queue and each episode's transcription state.
        _feed_db: Reads a feed's row to write its RSS again.
        _config_store: Says whether a feed still transcribes.
        _paths: Locates media, raw transcripts, models and scratch space.
        _rss_generator: Writes a feed's RSS once an episode is transcribed.
        _threads: CPU threads a transcription may use.
        _poll_interval: How often an empty queue is checked again.
        _model_retry: How long to wait after the models could not be fetched.
        _current: The episode being transcribed, if any.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        config_store: ConfigStore,
        paths: PathManager,
        rss_generator: RSSFeedGenerator,
        threads: int,
        poll_interval: timedelta,
        model_retry: timedelta,
    ) -> None:
        self._download_db = download_db
        self._feed_db = feed_db
        self._config_store = config_store
        self._paths = paths
        self._rss_generator = rss_generator
        self._threads = threads
        self._poll_interval = poll_interval
        self._model_retry = model_retry
        self._current: Download | None = None

    async def status(self) -> TranscriptionStatus:
        """Report how many episodes wait and which one is being transcribed.

        Returns:
            The queue's state.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        current = self._current
        queued = await self._download_db.count_queued_transcriptions()
        return TranscriptionStatus(
            queued=max(0, queued - (current is not None)), current=current
        )

    async def run(self) -> None:
        """Transcribe queued episodes until cancelled.

        An empty queue is checked again every ``poll_interval``. An episode
        whose feed no longer transcribes is dropped from the queue, with the
        rest of that feed's. Cancelling stops the episode in progress, which
        stays queued and is transcribed again at the next start.
        """
        while True:
            try:
                await self._step()
            except Exception as e:
                logger.error(
                    "Transcription queue step failed; trying again shortly.", exc_info=e
                )
                await asyncio.sleep(self._poll_interval.total_seconds())

    async def _step(self) -> None:
        """Transcribe the next queued episode, or wait for one."""
        download = await self._download_db.next_transcription()
        if download is None:
            await asyncio.sleep(self._poll_interval.total_seconds())
            return
        config = self._config_store.feeds.get(download.feed_id)
        if config is None or not config.transcribe:
            await self._download_db.dequeue_transcriptions(download.feed_id)
            return
        try:
            await ensure_models(self._paths.models_dir)
        except ModelDownloadError as e:
            logger.error(
                "Could not fetch the speech models; the queue waits and tries again.",
                extra={"retry_in": str(self._model_retry)},
                exc_info=e,
            )
            await asyncio.sleep(self._model_retry.total_seconds())
            return
        self._current = download
        try:
            await self._transcribe(download)
        finally:
            self._current = None

    async def _transcribe(self, download: Download) -> None:
        """Transcribe one episode in a worker and record how it went."""
        log_params = {"feed_id": download.feed_id, "download_id": download.id}
        media = await self._paths.media_file_path(
            download.feed_id, download.id, download.ext
        )
        if not await aiofiles.os.path.isfile(media):
            await self._download_db.fail_transcription(
                download, "the media file is not on disk."
            )
            return
        out = self._paths.raw_transcript_path(download.feed_id, download.id)
        await aiofiles.os.makedirs(out.parent, exist_ok=True)
        scratch = self._paths.transcription_tmp_dir
        # Only one episode is transcribed at a time, so anything here was
        # left by a worker that was killed.
        await aiofiles.os.wrap(shutil.rmtree)(scratch, ignore_errors=True)
        await aiofiles.os.makedirs(scratch, exist_ok=True)

        logger.info("Transcribing episode.", extra=log_params)
        started = time.monotonic()
        returncode, output = await self._run_worker(media, out, scratch, log_params)
        seconds = time.monotonic() - started
        if returncode != 0:
            reason = _failure(returncode, output)
            logger.warning(
                "Transcription failed.", extra={**log_params, "reason": reason}
            )
            await self._download_db.fail_transcription(download, reason)
            return

        try:
            transcript_raw = await asyncio.to_thread(read_raw, out)
            transcript = await asyncio.to_thread(render, transcript_raw)
        except Exception as e:
            # Left queued, a transcript that cannot be read would be made
            # again and again; failing it waits for someone to look.
            logger.error(
                "Could not read the new transcript.", extra=log_params, exc_info=e
            )
            await self._download_db.fail_transcription(
                download, f"the new transcript could not be read: {describe_error(e)}"
            )
            return
        speakers = {s.speaker for s in transcript.sentences if s.speaker is not None}
        await self._download_db.finish_transcription(
            download,
            audio_seconds=transcript_raw.duration,
            seconds=seconds,
            words=len(transcript_raw.words),
            speakers=len(speakers),
        )
        logger.info(
            "Transcribed episode.",
            extra={
                **log_params,
                "seconds": round(seconds, 1),
                "audio_seconds": round(transcript_raw.duration, 1),
                "words": len(transcript_raw.words),
                "speakers": len(speakers),
            },
        )
        feed = await self._feed_db.get_feed_by_id(download.feed_id)
        await self._rss_generator.update_feed(download.feed_id, feed)

    async def _run_worker(
        self, media: Path, out: Path, scratch: Path, log_params: dict[str, str]
    ) -> tuple[int, deque[str]]:
        """Run the worker on one episode, logging what it reports.

        Returns:
            The worker's exit code and its last lines of output.
        """
        threads = str(self._threads)
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "anypod.transcription.worker",
            str(media),
            str(out),
            str(self._paths.models_dir),
            threads,
            str(scratch),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
            # A Ctrl-C in the server's terminal is the server's to handle: it
            # stops the worker itself, and the episode stays queued.
            start_new_session=True,
            env={
                **os.environ,
                "OMP_NUM_THREADS": threads,
                "OPENBLAS_NUM_THREADS": threads,
                "MKL_NUM_THREADS": threads,
            },
        )
        assert process.stderr is not None
        output: deque[str] = deque(maxlen=_OUTPUT_LINES)
        try:
            async for raw_line in process.stderr:
                line = raw_line.decode(errors="replace").rstrip()
                if line:
                    output.append(line)
                    logger.info(
                        "Transcriber: %s", line, extra={**log_params, "worker": line}
                    )
            returncode = await process.wait()
        except asyncio.CancelledError:
            # The worker leads its own process group; killing the group also
            # stops the ffmpeg it may be running.
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await process.wait()
            raise
        return returncode, output
