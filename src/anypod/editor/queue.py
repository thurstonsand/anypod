"""The background queue that has the editor edit each transcribed episode, one at a time.

The queue lives in the database: an episode waits while anypod's transcript
of it is newer than its last edit, no redo is about to replace it and the
editor has not failed on it (``DownloadDatabase.next_for_editor``), newest
published first. The queue starts once the transcription queue has
recognised the voices of earlier transcriptions, which an edit needs.
Nothing waits while the server's ``editor`` is unset; the setting is
read at every step, so setting it starts the queue and changing it moves to
the new model, without editing again what was edited or what failed. Each
episode is edited by its feed's ``editor`` when the feed has one. One edit runs at a
time, beside syncs and transcription, taking no feed lock.

Nothing of an edit is written until its run ends; a run the server's
shutdown cancels leaves the episode waiting, and the next start edits it. A
run that fails is recorded with a ``transcript_edit_failed`` event and its
``edit_failed_at``, and is not tried again until ``refresh_metadata`` asks
for the edit (``DownloadDatabase.queue_edits``) or a redo replaces the
transcript. An edit that commits queues the episode's chapters; one that
fails leaves them as they are. An
edit whose episode was transcribed again or removed meanwhile, whose
episode's spellings or names a correction changed meanwhile, or that joins a
label to a speaker another episode's redo deleted or a correction renamed
meanwhile, is dropped without an event: a new transcript brings its own
edit, and an episode whose transcript is unchanged still waits and is edited
again at once, from the corrected transcript.

A new episode on a transcribing feed is held out of the RSS while it waits
here with an editor set (``DownloadDatabase.release``), so each edit that
commits or fails, and each change of ``editor``, has the feed's RSS
written again to release what is no longer held.

Before each episode the queue reviews the spelling rules that are due it
(``RuleReviews``): those of every feed once the server starts, and those of
an episode's feed after its edit. A review that fails is recorded with
``spelling_review_failed`` and made again at the next start.
"""

import asyncio
from datetime import timedelta
import logging
import time

from ..config import ConfigStore
from ..config.types import Editor, EditorModel
from ..data_coordinator import DataCoordinator
from ..db import DownloadDatabase, FeedDatabase, events
from ..db.types import Download
from ..exceptions import TranscriptChangedError
from ..metrics import MetricEvent, error_field
from ..transcripts.edit import TranscriptEdits
from .agent import run_editor
from .models import EditorFailure, chat_model
from .prompt import EpisodeHeader
from .rules import Review, RuleReviews

logger = logging.getLogger(__name__)


class EditorQueue:
    """Edit transcribed episodes one at a time, in the background.

    Attributes:
        _download_db: Says which episodes wait, and records failures.
        _feed_db: Gives each episode's podcast.
        _data_coordinator: Writes a feed's RSS again to release held
            episodes.
        _edits: Opens edits of episodes.
        _rules: Reviews the spelling rules of podcasts.
        _config_store: Holds ``editor``.
        _voices_recognised: Set once the transcription queue has recognised
            the voices of episodes transcribed before speakers existed.
        _poll_interval: How often the queue looks again when nothing waits.
        _editor: The server's editor at the last step.
        _unchecked: The feeds whose rules may be due a review, in order;
            None until the queue first has an editor.
        _failed_reviews: The reviews that failed since the server started.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        data_coordinator: DataCoordinator,
        edits: TranscriptEdits,
        rules: RuleReviews,
        config_store: ConfigStore,
        voices_recognised: asyncio.Event,
        poll_interval: timedelta,
    ) -> None:
        self._download_db = download_db
        self._feed_db = feed_db
        self._data_coordinator = data_coordinator
        self._edits = edits
        self._rules = rules
        self._config_store = config_store
        self._voices_recognised = voices_recognised
        self._poll_interval = poll_interval
        self._editor: Editor | None = None
        self._unchecked: dict[str, None] | None = None
        self._failed_reviews: set[frozenset[int]] = set()

    async def run(self) -> None:
        """Edit waiting episodes until cancelled, once earlier voices are recognised."""
        await self._voices_recognised.wait()
        while True:
            try:
                edited = await self._step()
            except Exception as e:
                logger.error(
                    "Editor queue step failed; trying again shortly.", exc_info=e
                )
                edited = False
            if not edited:
                await asyncio.sleep(self._poll_interval.total_seconds())

    async def _step(self) -> bool:
        """Review the rules due it, or else edit the next waiting episode.

        Returns:
            Whether there was either to do.
        """
        settings = self._config_store.settings
        if settings.editor != self._editor:
            self._editor = settings.editor
            # Setting or unsetting the editor changes which episodes wait
            # for it, and so which are held.
            await self._release(None)
        if settings.editor is None:
            return False
        if self._unchecked is None:
            self._unchecked = dict.fromkeys(settings.feeds)
        while self._unchecked:
            feed_id = next(iter(self._unchecked))
            for review in await self._rules.due(feed_id):
                if review.key not in self._failed_reviews:
                    editor = settings.editor_for(feed_id)
                    assert editor is not None
                    await self._review(review, editor)
                    return True
            del self._unchecked[feed_id]
        download = await self._download_db.next_for_editor()
        if download is None:
            return False
        editor = settings.editor_for(download.feed_id)
        assert editor is not None
        await self._edit(download, editor)
        self._unchecked[download.feed_id] = None
        await self._release(download.feed_id)
        return True

    async def _release(self, feed_id: str | None) -> None:
        """Write the RSS of the feed, or of every feed, that holds an episode no longer.

        Args:
            feed_id: Only this feed; None for every feed.
        """
        try:
            await self._data_coordinator.release_held(feed_id)
        except Exception as e:
            # The feed's next RSS write releases what this one did not.
            logger.error(
                "Could not write the RSS to release held episodes.",
                extra={"feed_id": feed_id},
                exc_info=e,
            )

    async def _review(self, review: Review, editor: Editor) -> None:
        """Review one group of rules and record how it went."""
        model = editor.model
        log_params = {"feed_id": review.feed_id, "editor_model": str(model)}
        metric = {
            **log_params,
            "event": MetricEvent.SPELLING_REVIEW,
            "rules": len(review.group),
        }
        started = time.monotonic()
        try:
            chat = chat_model(
                editor, self._config_store.settings.openai_compatible_base_url
            )
            written, usage, searches = await self._rules.run(
                review, chat, str(model), log_params
            )
        except Exception as e:
            self._failed_reviews.add(review.key)
            logger.warning(
                "Could not review spelling rules.",
                extra={
                    **metric,
                    "outcome": "failed",
                    "seconds": round(time.monotonic() - started, 1),
                    "error": error_field(e),
                },
                exc_info=e,
            )
            await self._rules.fail(review, str(model), EditorFailure.of(model, e))
            return
        logger.info(
            "Reviewed spelling rules."
            if written
            else "A spelling rule changed while it was reviewed; the review is dropped.",
            extra={
                **metric,
                "outcome": "ok" if written else "dropped",
                "seconds": round(time.monotonic() - started, 1),
                "searches": searches,
                "requests": usage.requests,
                "input_tokens": usage.input_tokens,
                "cache_read_tokens": usage.cache_read_tokens,
                "cache_write_tokens": usage.cache_write_tokens,
                "output_tokens": usage.output_tokens,
            },
        )

    async def _edit(self, download: Download, editor: Editor) -> None:
        """Edit one episode and record how it went."""
        model = editor.model
        log_params = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "editor_model": str(model),
        }
        metric = {**log_params, "event": MetricEvent.TRANSCRIPT_EDIT}
        logger.info("Editing transcript.", extra=log_params)
        started = time.monotonic()
        try:
            chat = chat_model(
                editor, self._config_store.settings.openai_compatible_base_url
            )
            edit = await self._edits.open(download)
            result = await run_editor(
                edit,
                EpisodeHeader.of(
                    await self._feed_db.get_feed_by_id(download.feed_id), download
                ),
                chat,
                log_params,
            )
            counts = edit.counts()
            await edit.commit(
                events.transcript_edited(
                    download,
                    model=str(model),
                    requests=result.usage.requests,
                    stopped=result.stopped,
                    spellings_fixed=counts.spellings_fixed,
                    spellings_remembered=counts.spellings_remembered,
                    speakers_named=counts.speakers_named,
                    speakers_unnamed=counts.speakers_unnamed,
                    passages_moved=counts.passages_moved,
                    note=result.note,
                )
            )
        except asyncio.CancelledError:
            logger.info(
                "Edit interrupted; the episode is edited again at the next start.",
                extra={
                    **metric,
                    "outcome": "interrupted",
                    "seconds": round(time.monotonic() - started, 1),
                },
            )
            raise
        except TranscriptChangedError:
            logger.info(
                "Episode, or a speaker the edit names, changed while it was "
                "edited; the edit is dropped and the episode edited again.",
                extra={
                    **metric,
                    "outcome": "dropped",
                    "seconds": round(time.monotonic() - started, 1),
                },
            )
            return
        except Exception as e:
            logger.warning(
                "Could not edit transcript.",
                extra={
                    **metric,
                    "outcome": "failed",
                    "seconds": round(time.monotonic() - started, 1),
                    "error": error_field(e),
                },
                exc_info=e,
            )
            await self._fail(download, model, EditorFailure.of(model, e))
            return
        usage = result.usage
        logger.info(
            "Edited transcript.",
            extra={
                **metric,
                "outcome": "ok",
                "seconds": round(time.monotonic() - started, 1),
                "requests": usage.requests,
                "stopped": result.stopped,
                "searches": result.searches,
                "input_tokens": usage.input_tokens,
                "cache_read_tokens": usage.cache_read_tokens,
                "cache_write_tokens": usage.cache_write_tokens,
                "output_tokens": usage.output_tokens,
                "spellings_fixed": counts.spellings_fixed,
                "spellings_remembered": counts.spellings_remembered,
                "speakers_named": counts.speakers_named,
                "speakers_unnamed": counts.speakers_unnamed,
                "passages_moved": counts.passages_moved,
            },
        )

    async def _fail(
        self, download: Download, model: EditorModel, failure: EditorFailure
    ) -> None:
        """Record a failed edit; the episode is not tried again until someone asks."""
        event = events.transcript_edit_failed(
            download, str(model), failure.error, failure.response
        )
        if not await self._download_db.fail_edit(download, event):
            logger.info(
                "Episode changed while it was edited; its failure is not recorded.",
                extra={"feed_id": download.feed_id, "download_id": download.id},
            )
