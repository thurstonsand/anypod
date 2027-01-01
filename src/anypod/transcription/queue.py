"""The background queue that transcribes episodes, ``workers`` of them at once.

The queue lives in the database: an episode is in it while its
``transcription_queued_at`` is set, so it survives a restart, and an episode
that was being transcribed when the server stopped is simply taken again.
Which episodes are in progress is kept in memory alone, so two workers never
take the same one. The queue takes no feed lock: it neither waits for syncs
nor holds them up. Each episode is transcribed in a child process
(``worker``), at low priority, with a scratch directory of its worker's own,
so a crash or an out-of-memory kill ends only that episode and its memory is
given back when it is done. Once an episode's transcript is stored, its voices
are recognised among the speakers already known (``transcripts.voices``), in
the same transaction, so every transcribed episode's voices belong to
speakers, and the search index is asked to read it.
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

from ..data_coordinator import DataCoordinator
from ..db import DownloadDatabase, LayerDatabase
from ..db.layer_db import EpisodeVoice, Recogniser
from ..db.types import AS_TRANSCRIBED, Download
from ..exceptions import describe_error
from ..metrics import MetricEvent, error_field
from ..path_manager import PathManager
from ..transcripts.index import TranscriptIndex
from ..transcripts.raw import RawTranscript
from ..transcripts.render import render
from ..transcripts.store import read_raw
from ..transcripts.voices import encode, known_speakers, match
from .models import ModelDownloadError, ensure_models
from .protocol import FAILURE_EXIT, FAILURE_PREFIX

logger = logging.getLogger(__name__)

_OUTPUT_LINES = 20
"""How many of the worker's last lines are kept to explain a failure."""

_EXIT_POLL_SECONDS = 0.2
"""How often a running worker is checked for having exited."""

_MODELS_UNAVAILABLE = "the speech models could not be downloaded."
"""Why a held episode failed when the speech models could not be fetched."""

_WORKER = (sys.executable, "-m", "anypod.transcription.worker")
"""The command that starts a worker, before its arguments."""


@dataclass(frozen=True, slots=True)
class TranscriptionStatus:
    """What the transcription queue is doing.

    Attributes:
        queued: How many episodes wait to be transcribed.
        current: The episodes being transcribed, in the order they were taken.
    """

    queued: int
    current: list[Download]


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
    """Transcribe queued episodes in the background, ``workers`` at a time.

    Attributes:
        _download_db: Holds the queue and each episode's transcription state.
        _layer_db: Holds the known speakers and their voices.
        _paths: Locates media, raw transcripts, models and scratch space.
        _data_coordinator: Writes a feed's RSS again once an episode is
            transcribed, or its transcription failed and so released it.
        _index: The search index, asked to read each episode transcribed.
        _threads: CPU threads each transcription may use.
        _workers: How many episodes are transcribed at once.
        _poll_interval: How often an empty queue is checked again.
        _model_retry: How long to wait after the models could not be fetched.
        _taking: Held while a worker takes an episode, so two never take
            the same one.
        _fetching_models: Held while the models are checked and fetched, so
            they are never fetched twice at once.
        _taken: The episodes workers have taken and not yet finished with,
            which no other worker takes.
        _current: The episodes being transcribed, in the order they were
            taken.
        voices_recognised: Set once the queue has recognised, or tried to,
            the voices of episodes transcribed before speakers existed.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        layer_db: LayerDatabase,
        paths: PathManager,
        data_coordinator: DataCoordinator,
        index: TranscriptIndex,
        threads: int,
        workers: int,
        poll_interval: timedelta,
        model_retry: timedelta,
    ) -> None:
        self._download_db = download_db
        self._layer_db = layer_db
        self._paths = paths
        self._data_coordinator = data_coordinator
        self._index = index
        self._threads = threads
        self._workers = workers
        self._poll_interval = poll_interval
        self._model_retry = model_retry
        self._taking = asyncio.Lock()
        self._fetching_models = asyncio.Lock()
        self._taken: list[Download] = []
        self._current: list[Download] = []
        self.voices_recognised = asyncio.Event()

    async def status(self) -> TranscriptionStatus:
        """Report how many episodes wait and which are being transcribed.

        Returns:
            The queue's state.

        Raises:
            DatabaseOperationError: If the database query fails.
        """
        current = list(self._current)
        queued = await self._download_db.count_queued_transcriptions(excluding=current)
        return TranscriptionStatus(queued=queued, current=current)

    async def run(self) -> None:
        """Transcribe queued episodes until cancelled.

        Each of ``workers`` workers takes the next episode no other worker
        has taken, and checks an empty queue again every ``poll_interval``.
        The queue holds only episodes of feeds whose applied config
        transcribes, so a config change takes the feed's episodes out when it
        applies. An episode that cannot be transcribed gets a
        ``transcript_failed`` event and its worker moves on; a failure every
        episode would share, such as models that cannot be fetched, makes the
        worker wait and try again, except that an episode held out of the RSS
        fails instead, so the outage does not keep it out. Cancelling stops
        every episode in progress, each of which stays queued and is
        transcribed again at the next start. Any scratch space a previous
        server left is removed before the workers start.

        First, the voices of episodes transcribed before speakers were
        recognised are recognised, oldest transcription first; then
        ``voices_recognised`` is set, whether or not that succeeded.
        """
        try:
            await self._recognise_earlier_episodes()
        except Exception as e:
            logger.error(
                "Could not recognise the voices of earlier transcriptions; "
                "the next start tries again.",
                exc_info=e,
            )
        self.voices_recognised.set()
        scratch = self._paths.transcription_tmp_dir
        await self._clear(scratch)
        async with asyncio.TaskGroup() as workers:
            for worker in range(1, self._workers + 1):
                workers.create_task(self._work(scratch / str(worker)))

    async def _work(self, scratch: Path) -> None:
        """Transcribe queued episodes one after another, until cancelled."""
        while True:
            try:
                await self._step(scratch)
            except Exception as e:
                logger.error(
                    "Transcription queue step failed; trying again shortly.", exc_info=e
                )
                await asyncio.sleep(self._poll_interval.total_seconds())

    async def _step(self, scratch: Path) -> None:
        """Take the next episode no other worker has and transcribe it, or wait for one."""
        async with self._taking:
            download = await self._download_db.next_transcription(excluding=self._taken)
            if download is not None:
                self._taken.append(download)
        if download is None:
            await asyncio.sleep(self._poll_interval.total_seconds())
            return
        try:
            await self._process(download, scratch)
        finally:
            self._taken.remove(download)

    async def _process(self, download: Download, scratch: Path) -> None:
        """Transcribe a taken episode and record how that ended."""
        log_params = {"feed_id": download.feed_id, "download_id": download.id}
        started = time.monotonic()
        try:
            async with self._fetching_models:
                await ensure_models(self._paths.models_dir)
        except ModelDownloadError as e:
            # A held episode would stay out of the RSS for as long as the
            # model host is unreachable, so it fails, which releases it; one
            # already in the RSS waits. New episodes come before a backfill
            # in the queue.
            if download.released_at is not None:
                logger.error(
                    "Could not fetch the speech models; the queue waits and tries again.",
                    extra={"retry_in": str(self._model_retry)},
                    exc_info=e,
                )
                await asyncio.sleep(self._model_retry.total_seconds())
                return
            logger.error(
                "Could not fetch the speech models; the held episode fails.",
                extra=log_params,
                exc_info=e,
            )
            reason = _MODELS_UNAVAILABLE
        else:
            self._current.append(download)
            started = time.monotonic()
            try:
                reason = await self._transcribe(download, scratch, log_params)
            except asyncio.CancelledError:
                logger.info(
                    "Transcription interrupted; the episode stays queued.",
                    extra={
                        **log_params,
                        "event": MetricEvent.TRANSCRIPTION,
                        "outcome": "interrupted",
                        "seconds": round(time.monotonic() - started, 1),
                    },
                )
                raise
            except Exception as e:
                logger.error(
                    "Could not transcribe episode.", extra=log_params, exc_info=e
                )
                reason = describe_error(e)
            finally:
                self._current.remove(download)
        if reason is not None:
            logger.warning(
                "Transcription failed.",
                extra={
                    **log_params,
                    "event": MetricEvent.TRANSCRIPTION,
                    "outcome": "failed",
                    "seconds": round(time.monotonic() - started, 1),
                    "error": error_field(reason),
                },
            )
            if not await self._download_db.fail_transcription(download, reason):
                logger.info(
                    "Episode changed while it was transcribed; its failure is not recorded.",
                    extra=log_params,
                )
                return
            try:
                await self._data_coordinator.release_held(download.feed_id)
            except Exception as e:
                # The failure is recorded; the feed's next RSS write releases
                # the episode.
                logger.error(
                    "Could not write the feed's RSS after a failed transcription.",
                    extra=log_params,
                    exc_info=e,
                )

    async def _transcribe(
        self, download: Download, scratch: Path, log_params: dict[str, str]
    ) -> str | None:
        """Transcribe one episode in a worker and publish its transcript.

        Returns:
            Why the episode could not be transcribed, or None if it was, or
            if it changed meanwhile and its transcript was discarded.
        """
        media = await self._paths.media_file_path(
            download.feed_id, download.id, download.ext
        )
        if not await aiofiles.os.path.isfile(media):
            return "the media file is not on disk."
        staged = scratch / "transcript.json"
        logger.info("Transcribing episode.", extra=log_params)
        started = time.monotonic()
        returncode, output = await self._run_worker(media, staged, scratch, log_params)
        seconds = time.monotonic() - started
        if returncode != 0:
            return _failure(returncode, output)
        try:
            return await self._publish(download, staged, seconds, log_params)
        finally:
            await self._clear(scratch)

    async def _publish(
        self,
        download: Download,
        staged: Path,
        seconds: float,
        log_params: dict[str, str],
    ) -> str | None:
        """Put a worker's transcript in place, if the episode still waits for it.

        Returns:
            Why the transcript could not be published, or None if it was, or
            if the episode changed meanwhile and the transcript was discarded.
        """
        try:
            transcript_raw = await asyncio.to_thread(read_raw, staged)
            transcript = await asyncio.to_thread(render, transcript_raw, AS_TRANSCRIBED)
        except Exception as e:
            logger.error(
                "Could not read the new transcript.", extra=log_params, exc_info=e
            )
            return f"the new transcript could not be read: {describe_error(e)}"
        speakers = {s.speaker for s in transcript.sentences if s.speaker is not None}
        out = self._paths.raw_transcript_path(download.feed_id, download.id)

        async def publish() -> None:
            await aiofiles.os.makedirs(out.parent, exist_ok=True)
            await aiofiles.os.replace(staged, out)

        if not await self._download_db.finish_transcription(
            download,
            audio_seconds=transcript_raw.duration,
            seconds=seconds,
            words=len(transcript_raw.words),
            speakers=len(speakers),
            recognise=self._recogniser(download, transcript_raw),
            publish=publish,
        ):
            logger.info(
                "Episode changed while it was transcribed; its transcript is discarded.",
                extra={
                    **log_params,
                    "event": MetricEvent.TRANSCRIPTION,
                    "outcome": "dropped",
                    "seconds": round(seconds, 1),
                },
            )
            return None
        self._index.request_sync(download.feed_id)
        logger.info(
            "Transcribed episode.",
            extra={
                **log_params,
                "event": MetricEvent.TRANSCRIPTION,
                "outcome": "ok",
                "seconds": round(seconds, 1),
                "media_seconds": round(transcript_raw.duration, 1),
                "words": len(transcript_raw.words),
                "speakers": len(speakers),
            },
        )
        try:
            await self._data_coordinator.regenerate_rss(download.feed_id)
        except Exception as e:
            # The transcript is published; the feed's next sync writes its
            # RSS with it.
            logger.error(
                "Could not write the feed's RSS after transcribing.",
                extra=log_params,
                exc_info=e,
            )
        return None

    @staticmethod
    def _recogniser(download: Download, raw: RawTranscript) -> Recogniser:
        """Recognise an episode's voices among the prints the database gives it.

        Those are other episodes' prints: its own earlier voices, from a
        transcript it is replacing, are forgotten first.

        Returns:
            What matches each voice with a print to the known speaker it is,
            if any.
        """

        async def recognise(prints: list[tuple[int, bytes]]) -> list[EpisodeVoice]:
            known = await asyncio.to_thread(known_speakers, prints)
            matches = await asyncio.to_thread(match, known, raw.voices)
            logger.info(
                "Recognised the episode's voices.",
                extra={
                    "feed_id": download.feed_id,
                    "download_id": download.id,
                    "voices": [
                        {
                            "label": m.label,
                            "speaker_id": m.speaker_id,
                            "best_similarity": None
                            if m.best is None
                            else round(m.best, 3),
                        }
                        for m in matches
                    ],
                },
            )
            return [
                EpisodeVoice(
                    label=m.label,
                    voiceprint=encode(voice.voiceprint),
                    speaker_id=m.speaker_id,
                    similarity=m.similarity,
                )
                for m, voice in zip(matches, raw.voices, strict=True)
            ]

        return recognise

    async def _recognise_earlier_episodes(self) -> None:
        """Recognise the voices of every transcribed episode that has none stored.

        The search index is asked to read them again once any is recorded,
        even when a later one fails, since a voice recognised as a named
        speaker renders under that name.
        """
        recorded = False
        try:
            for download in await self._layer_db.transcribed_without_voices():
                path = self._paths.raw_transcript_path(download.feed_id, download.id)
                try:
                    raw = await asyncio.to_thread(read_raw, path)
                except (FileNotFoundError, ValueError) as e:
                    logger.warning(
                        "Could not read a transcript to recognise its voices.",
                        extra={
                            "feed_id": download.feed_id,
                            "download_id": download.id,
                        },
                        exc_info=e,
                    )
                    continue
                if not raw.voices:
                    continue
                await self._layer_db.record_voices(
                    download.feed_id, download.id, self._recogniser(download, raw)
                )
                recorded = True
        finally:
            if recorded:
                self._index.request_sync(None)

    @staticmethod
    async def _clear(scratch: Path) -> None:
        """Remove the scratch directory and everything a worker left in it."""
        await aiofiles.os.wrap(shutil.rmtree)(scratch, ignore_errors=True)

    async def _run_worker(
        self, media: Path, out: Path, scratch: Path, log_params: dict[str, str]
    ) -> tuple[int, deque[str]]:
        """Run the worker on one episode, logging what it reports.

        However the worker ends, the processes it started are killed with it
        and only its transcript, if it wrote one, is left in ``scratch``.

        Returns:
            The worker's exit code and its last lines of output.
        """
        await self._clear(scratch)
        await aiofiles.os.makedirs(scratch, exist_ok=True)
        threads = str(self._threads)
        process = await asyncio.create_subprocess_exec(
            *_WORKER,
            str(media),
            str(out),
            str(self._paths.models_dir),
            threads,
            str(scratch),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
            # The worker leads a process group of its own, which holds the
            # ffmpeg it starts too, so killing the group stops both; and a
            # Ctrl-C in the server's terminal is left to the server.
            start_new_session=True,
            env={
                **os.environ,
                "OMP_NUM_THREADS": threads,
                "OPENBLAS_NUM_THREADS": threads,
                "MKL_NUM_THREADS": threads,
            },
        )
        stderr = process.stderr
        assert stderr is not None
        output: deque[str] = deque(maxlen=_OUTPUT_LINES)

        async def read() -> None:
            async for raw_line in stderr:
                line = raw_line.decode(errors="replace").rstrip()
                if line:
                    output.append(line)
                    logger.info(
                        "Transcriber: %s", line, extra={**log_params, "worker": line}
                    )

        reader = asyncio.create_task(read())
        try:
            # Watch the exit code rather than await wait(): on some Python
            # versions wait() also waits for the output to close, which a
            # process the worker left behind can hold open after the worker
            # itself has died.
            while process.returncode is None:
                await asyncio.sleep(_EXIT_POLL_SECONDS)
            returncode = process.returncode
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
            await process.wait()
            await reader
            if process.returncode != 0:
                await self._clear(scratch)
        return returncode, output
