"""The background queue that writes each episode's chapters, one at a time.

The queue lives in the database: an episode waits while its
``chapters_queued_at`` is set, it waits for no transcript and, with an
editor set, for no edit (``DownloadDatabase.next_for_chapters``), newest
published first. Storing a transcript, a failed transcription, an edit
that commits, and a ``refresh_metadata`` that asks for chapters or finds a
new chapter list in the description queue an episode.

With ``editor_model`` set and anypod's transcript in hand, the editor's
chapters run writes them from the creator's (``editor.chapters``). With no
editor, or no transcript, they are the creator's alone. A run that fails
leaves the creator's alone, records ``chapters_failed`` and is not tried
again; one the shutdown cancels leaves the episode waiting, and the next
start writes its chapters from scratch. Chapters whose episode was queued
again meanwhile are dropped without an event, since the newer request brings
its own.

A new episode is held out of the RSS while its chapters wait
(``DownloadDatabase.release``), so each set of chapters stored has the
feed's RSS written again, which releases it, and gives an episode already
in the RSS the link to its new chapters.
"""

import asyncio
from datetime import timedelta
import logging
import time
from typing import Any

from ..config import ConfigStore
from ..config.types import EditorModel
from ..data_coordinator import DataCoordinator
from ..db import DownloadDatabase, FeedDatabase, events
from ..db.types import Download
from ..editor.chapters import run_chapters
from ..editor.models import api_key, chat_model, failure_reason
from ..editor.prompt import EpisodeHeader
from ..metrics import MetricEvent, error_field
from ..transcripts import TranscriptKind, TranscriptStore, transcript_kind
from .description import CreatorChapter, creator_chapters
from .draft import creator_only

logger = logging.getLogger(__name__)


class ChaptersQueue:
    """Write waiting episodes' chapters one at a time, in the background.

    Attributes:
        _download_db: Says which episodes wait, and stores their chapters.
        _feed_db: Gives each episode's podcast.
        _data_coordinator: Writes a feed's RSS again with new chapters.
        _store: Loads each episode's transcript.
        _config_store: Holds ``editor_model``.
        _poll_interval: How often the queue looks again when nothing waits.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        data_coordinator: DataCoordinator,
        store: TranscriptStore,
        config_store: ConfigStore,
        poll_interval: timedelta,
    ) -> None:
        self._download_db = download_db
        self._feed_db = feed_db
        self._data_coordinator = data_coordinator
        self._store = store
        self._config_store = config_store
        self._poll_interval = poll_interval

    async def run(self) -> None:
        """Write waiting episodes' chapters until cancelled."""
        while True:
            try:
                wrote = await self._step()
            except Exception as e:
                logger.error(
                    "Chapters queue step failed; trying again shortly.", exc_info=e
                )
                wrote = False
            if not wrote:
                await asyncio.sleep(self._poll_interval.total_seconds())

    async def _step(self) -> bool:
        """Write the next waiting episode's chapters.

        Returns:
            Whether an episode was taken.
        """
        model = self._config_store.settings.editor_model
        download = await self._download_db.next_for_chapters(
            editor_on=model is not None
        )
        if download is None:
            return False
        if await self._write(download, model):
            try:
                await self._data_coordinator.regenerate_rss(download.feed_id)
            except Exception as e:
                # The chapters are stored; the feed's next RSS write publishes them.
                logger.error(
                    "Could not write the feed's RSS after writing chapters.",
                    extra={"feed_id": download.feed_id, "download_id": download.id},
                    exc_info=e,
                )
        return True

    async def _write(self, download: Download, model: EditorModel | None) -> bool:
        """Write one episode's chapters and record how it went.

        Returns:
            Whether chapters were stored.
        """
        creators = creator_chapters(download.description, download.duration)
        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "editor_model": None if model is None else str(model),
        }
        metric = {**log_params, "event": MetricEvent.CHAPTERS_WRITE}
        if model is None or transcript_kind(download) != TranscriptKind.ANYPOD:
            chapters = creator_only(creators, download.duration)
            stored = await self._download_db.write_chapters(
                download,
                chapters,
                failed=False,
                event=events.chapters_written(
                    download,
                    model=None,
                    requests=0,
                    stopped=None,
                    chapters=len(chapters),
                    creators=len(chapters),
                    moved=0,
                    added=0,
                    sponsors=(),
                    note=None,
                ),
            )
            logger.info(
                "Wrote the creator's chapters."
                if stored
                else "Episode was queued again; its chapters are dropped.",
                extra={
                    **metric,
                    "outcome": "ok" if stored else "dropped",
                    "seconds": 0.0,
                    "chapters": len(chapters),
                },
            )
            return stored
        key = api_key(model.provider)
        if key is None:
            return await self._fail(
                download,
                model,
                creators,
                f"this server has no key for {model.provider}.",
                0.0,
            )
        logger.info("Writing chapters.", extra=log_params)
        started = time.monotonic()
        try:
            transcript = await self._store.load(download)
            feed = await self._feed_db.get_feed_by_id(download.feed_id)
            draft, result = await run_chapters(
                transcript,
                download.duration,
                creators,
                EpisodeHeader.of(feed, download),
                chat_model(model, key),
                log_params,
            )
        except asyncio.CancelledError:
            logger.info(
                "Chapters interrupted; they are written again at the next start.",
                extra={
                    **metric,
                    "outcome": "interrupted",
                    "seconds": round(time.monotonic() - started, 1),
                },
            )
            raise
        except Exception as e:
            logger.warning("Could not write chapters.", extra=log_params, exc_info=e)
            return await self._fail(
                download,
                model,
                creators,
                failure_reason(model, e),
                time.monotonic() - started,
            )
        counts = draft.counts()
        usage = result.usage
        stored = await self._download_db.write_chapters(
            download,
            draft.chapters(),
            failed=False,
            event=events.chapters_written(
                download,
                model=str(model),
                requests=usage.requests,
                stopped=result.stopped,
                chapters=counts.chapters,
                creators=counts.creators,
                moved=counts.moved,
                added=counts.added,
                sponsors=counts.sponsors,
                note=result.note,
            ),
        )
        logger.info(
            "Wrote chapters."
            if stored
            else "Episode was queued again while its chapters were written; they are dropped.",
            extra={
                **metric,
                "outcome": "ok" if stored else "dropped",
                "seconds": round(time.monotonic() - started, 1),
                "requests": usage.requests,
                "stopped": result.stopped is not None,
                "input_tokens": usage.input_tokens,
                "cache_read_tokens": usage.cache_read_tokens,
                "cache_write_tokens": usage.cache_write_tokens,
                "output_tokens": usage.output_tokens,
                "chapters": counts.chapters,
                "creators": counts.creators,
                "moved": counts.moved,
                "added": counts.added,
                "ads": len(counts.sponsors),
            },
        )
        return stored

    async def _fail(
        self,
        download: Download,
        model: EditorModel,
        creators: list[CreatorChapter],
        error: str,
        seconds: float,
    ) -> bool:
        """Store the creator's chapters alone for a run that failed, and record why.

        Returns:
            Whether they were stored.
        """
        stored = await self._download_db.write_chapters(
            download,
            creator_only(creators, download.duration),
            failed=True,
            event=events.chapters_failed(download, str(model), error, len(creators)),
        )
        logger.warning(
            "Could not write chapters; the creator's stand.",
            extra={
                "feed_id": download.feed_id,
                "download_id": download.id,
                "editor_model": str(model),
                "event": MetricEvent.CHAPTERS_WRITE,
                "outcome": "failed",
                "seconds": round(seconds, 1),
                "error": error_field(error),
            },
        )
        return stored
