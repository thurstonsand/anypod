"""The background queue that has the editor edit each transcribed episode, one at a time.

The queue lives in the database: an episode waits while anypod's transcript
of it is newer than its last edit and no redo is about to replace it
(``DownloadDatabase.waiting_for_editor``), newest published first. The queue
starts once the transcription queue has recognised the voices of earlier
transcriptions, which an edit needs. Nothing waits while ``editor_model`` is
unset; the
setting is read at every step, so setting it starts the queue and changing it
moves to the new model, without editing again what was edited. One edit runs
at a time, beside syncs and transcription, taking no feed lock.

Nothing of an edit is written until its run ends; a run the server's
shutdown cancels leaves the episode waiting, and the next start edits it. A
run that fails is recorded with a ``transcript_edit_failed`` event and not
tried again until the server starts again or ``editor_model`` changes. An
edit whose episode was transcribed again or removed meanwhile, whose
episode's spellings or names a correction changed meanwhile, or that joins a
label to a speaker another episode's redo deleted or a correction renamed
meanwhile, is dropped without an event: a new transcript brings its own
edit, and an episode whose transcript is unchanged still waits and is edited
again at once, from the corrected transcript.
"""

import asyncio
from datetime import datetime, timedelta
import logging
import time

from pydantic_ai.exceptions import ModelNotFoundError

from ..config import ConfigStore
from ..config.types import EditorModel
from ..db import DownloadDatabase, FeedDatabase, events
from ..db.types import Download
from ..exceptions import TranscriptChangedError, describe_error
from ..transcripts.edit import TranscriptEdits
from .agent import PART_REQUEST_LIMIT, run_editor
from .models import api_key, chat_model
from .prompt import EpisodeHeader

logger = logging.getLogger(__name__)


class EditorQueue:
    """Edit transcribed episodes one at a time, in the background.

    Attributes:
        _download_db: Says which episodes wait, and records failures.
        _feed_db: Gives each episode's podcast.
        _edits: Opens edits of episodes.
        _config_store: Holds ``editor_model``.
        _voices_recognised: Set once the transcription queue has recognised
            the voices of episodes transcribed before speakers existed.
        _poll_interval: How often the queue looks again when nothing waits.
        _model: The model the last step ran on.
        _failed: Episodes whose edit failed since the server started or the
            model changed, by key, with the transcript the edit failed on.
    """

    def __init__(
        self,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        edits: TranscriptEdits,
        config_store: ConfigStore,
        voices_recognised: asyncio.Event,
        poll_interval: timedelta,
    ) -> None:
        self._download_db = download_db
        self._feed_db = feed_db
        self._edits = edits
        self._config_store = config_store
        self._voices_recognised = voices_recognised
        self._poll_interval = poll_interval
        self._model: EditorModel | None = None
        self._failed: dict[tuple[str, str], datetime | None] = {}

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
        """Edit the next waiting episode.

        Returns:
            Whether an episode was taken.
        """
        model = self._config_store.settings.editor_model
        if model != self._model:
            self._model = model
            self._failed.clear()
        if model is None:
            return False
        download = await self._next()
        if download is None:
            return False
        await self._edit(download, model)
        return True

    async def _next(self) -> Download | None:
        """Return the newest waiting episode whose edit has not failed on its transcript."""
        waiting = await self._download_db.waiting_for_editor(
            limit=len(self._failed) + 1
        )
        return next(
            (
                d
                for d in waiting
                if self._failed.get((d.feed_id, d.id)) != d.transcribed_at
            ),
            None,
        )

    async def _header(self, download: Download) -> EpisodeHeader:
        feed = await self._feed_db.get_feed_by_id(download.feed_id)
        return EpisodeHeader(
            podcast=feed.title or download.feed_id,
            podcast_description=feed.description,
            episode=download.title,
            published=download.published.date(),
            episode_description=download.description,
        )

    async def _edit(self, download: Download, model: EditorModel) -> None:
        """Edit one episode and record how it went."""
        log_params = {"feed_id": download.feed_id, "download_id": download.id}
        key = api_key(model.provider)
        if key is None:
            await self._fail(
                download, model, f"this server has no key for {model.provider}."
            )
            return
        logger.info(
            "Editing transcript.", extra={**log_params, "editor_model": str(model)}
        )
        started = time.monotonic()
        try:
            edit = await self._edits.open(download)
            result = await run_editor(
                edit,
                await self._header(download),
                chat_model(model, key),
                log_params,
            )
            counts = edit.counts()
            await edit.commit(
                events.transcript_edited(
                    download,
                    model=str(model),
                    requests=result.usage.requests,
                    stopped_at=PART_REQUEST_LIMIT if result.stopped else None,
                    spellings_fixed=counts.spellings_fixed,
                    spellings_remembered=counts.spellings_remembered,
                    speakers_named=counts.speakers_named,
                    speakers_unnamed=counts.speakers_unnamed,
                    passages_moved=counts.passages_moved,
                    note=result.note,
                )
            )
        except TranscriptChangedError:
            logger.info(
                "Episode, or a speaker the edit names, changed while it was "
                "edited; the edit is dropped and the episode edited again.",
                extra=log_params,
            )
            return
        except Exception as e:
            logger.warning("Could not edit transcript.", extra=log_params, exc_info=e)
            await self._fail(download, model, _reason(model, e))
            return
        usage = result.usage
        logger.info(
            "Edited transcript.",
            extra={
                **log_params,
                "editor_model": str(model),
                "seconds": round(time.monotonic() - started, 1),
                "requests": usage.requests,
                "stopped": result.stopped,
                "input_tokens": usage.input_tokens,
                "cache_read_tokens": usage.cache_read_tokens,
                "cache_write_tokens": usage.cache_write_tokens,
                "output_tokens": usage.output_tokens,
                "spellings_fixed": counts.spellings_fixed,
                "spellings_remembered": counts.spellings_remembered,
                "speakers_named": counts.speakers_named,
                "speakers_unnamed": counts.speakers_unnamed,
                "passages_moved": counts.passages_moved,
                "note": result.note,
            },
        )

    async def _fail(self, download: Download, model: EditorModel, error: str) -> None:
        """Record a failed edit, and leave the episode until the next start."""
        self._failed[download.feed_id, download.id] = download.transcribed_at
        if not await self._download_db.fail_edit(download, str(model), error):
            logger.info(
                "Episode changed while it was edited; its failure is not recorded.",
                extra={"feed_id": download.feed_id, "download_id": download.id},
            )


def _reason(model: EditorModel, error: Exception) -> str:
    """Say why a run failed, as a clause ending in a full stop."""
    if isinstance(error, ModelNotFoundError):
        return f"{model.provider} has no model named {model.name}."
    return describe_error(error)
