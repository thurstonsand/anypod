"""The background queue that writes each episode's chapters, one at a time.

The queue lives in the database: an episode waits while its
``chapters_queued_at`` is set, it waits for no transcript and, with an
editor set, for no edit (``DownloadDatabase.next_for_chapters``), newest
published first. Storing a transcript, a failed transcription, an edit
that commits, and a ``refresh_metadata`` that asks for chapters or finds a
new chapter list in the description queue an episode.

The creator's chapters are the ones the feed's source publishes for the
episode apart from its description, read live when the source has any
(``FeedSource.fetch_chapters``), and otherwise the description's; a source
that cannot give the ones it lists leaves the description's, with a warning.
With ``editor`` set and anypod's transcript in hand, the editor's
chapters run writes them from the creator's (``editor.chapters``), with the
feed's ``editor`` when it has one. With no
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
from ..config.types import Editor, EditorModel
from ..data_coordinator import DataCoordinator
from ..db import DownloadDatabase, FeedDatabase, events
from ..db.types import Download, Feed
from ..editor.chapters import run_chapters
from ..editor.models import EditorFailure, chat_model, missing_credentials
from ..editor.prompt import EpisodeHeader
from ..exceptions import SourceError
from ..metrics import MetricEvent, error_field
from ..sources import SourceSelector
from ..transcripts import TranscriptKind, TranscriptStore, transcript_kind
from .description import CreatorChapter, creator_chapters
from .draft import creator_only

logger = logging.getLogger(__name__)


class ChaptersQueue:
    """Write waiting episodes' chapters one at a time, in the background.

    Attributes:
        _download_db: Says which episodes wait, and stores their chapters.
        _feed_db: Gives each episode's podcast.
        _sources: Chooses the source that may publish an episode's chapters.
        _data_coordinator: Writes a feed's RSS again with new chapters.
        _store: Loads each episode's transcript.
        _config_store: Holds ``editor``.
        _poll_interval: How often the queue looks again when nothing waits.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        sources: SourceSelector,
        data_coordinator: DataCoordinator,
        store: TranscriptStore,
        config_store: ConfigStore,
        poll_interval: timedelta,
    ) -> None:
        self._download_db = download_db
        self._feed_db = feed_db
        self._sources = sources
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
        settings = self._config_store.settings
        download = await self._download_db.next_for_chapters(
            editor_on=settings.editor is not None
        )
        if download is None:
            return False
        if await self._write(download, settings.editor_for(download.feed_id)):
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

    async def _creators(self, feed: Feed, download: Download) -> list[CreatorChapter]:
        """The creator's chapters: the ones the source publishes, else the description's."""
        try:
            published = await self._sources.for_feed(feed).fetch_chapters(
                self._config_store.feeds[feed.id], download
            )
        except SourceError as e:
            logger.warning(
                "Could not fetch the source's chapters; using the description's.",
                extra={"feed_id": download.feed_id, "download_id": download.id},
                exc_info=e,
            )
            published = None
        if published is not None:
            return published
        return creator_chapters(download.description, download.duration)

    async def _write(self, download: Download, editor: Editor | None) -> bool:
        """Write one episode's chapters and record how it went.

        Returns:
            Whether chapters were stored.
        """
        feed = await self._feed_db.get_feed_by_id(download.feed_id)
        creators = await self._creators(feed, download)
        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "editor_model": None if editor is None else str(editor.model),
        }
        metric = {**log_params, "event": MetricEvent.CHAPTERS_WRITE}
        if editor is None or transcript_kind(download) != TranscriptKind.ANYPOD:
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
        model = editor.model
        chat = chat_model(
            editor, self._config_store.settings.openai_compatible_base_url
        )
        if chat is None:
            return await self._fail(
                download,
                model,
                creators,
                EditorFailure(missing_credentials(model.provider), None),
                0.0,
            )
        logger.info("Writing chapters.", extra=log_params)
        started = time.monotonic()
        try:
            transcript = await self._store.load(download)
            draft, result = await run_chapters(
                transcript,
                download.duration,
                creators,
                EpisodeHeader.of(feed, download),
                chat,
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
                EditorFailure.of(model, e),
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
        failure: EditorFailure,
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
            event=events.chapters_failed(
                download, str(model), failure.error, failure.response, len(creators)
            ),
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
                "error": error_field(failure.error),
            },
        )
        return stored
