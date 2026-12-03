"""State reconciliation for startup and configuration changes.

This module provides the StateReconciler class, which handles synchronization
between YAML configuration and database state during application startup and
when configuration changes are detected.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
import logging
from pathlib import Path
from typing import Any

from .config import ConfigStore, FeedConfig
from .data_coordinator import Downloader
from .data_coordinator.types import DownloadArtifact
from .db import DownloadDatabase
from .db.feed_db import FeedDatabase
from .db.types import (
    CursorCause,
    Download,
    DownloadStatus,
    Feed,
    QueueCause,
    SourceType,
    TranscriptSource,
)
from .exceptions import (
    DatabaseOperationError,
    FeedNotFoundError,
    FileOperationError,
    ImageDownloadError,
    StateReconciliationError,
    YtdlpApiError,
    YtdlpError,
)
from .file_manager import FileManager
from .image_downloader import ImageDownloader
from .metadata import merge_feed_metadata
from .ytdlp_wrapper import YtdlpWrapper

logger = logging.getLogger(__name__)
# YouTube's founding year
MIN_SYNC_DATE = datetime(2005, 1, 1, tzinfo=UTC)


class FeedReconcileOutcome(StrEnum):
    """What reconciling one feed did to its database state."""

    CREATED = "created"
    UPDATED = "updated"
    UNCHANGED = "unchanged"
    RETIRED = "retired"


@dataclass(frozen=True, slots=True)
class RetentionChange:
    """What a change of a feed's ``since`` or ``keep_last`` does when it applies.

    Attributes:
        restore: Whether archived downloads are queued again.
        published_after: Restore only downloads published at or after this;
            None for any date.
        restore_limit: Restore at most this many, newest first; -1 for no limit.
        new_sync: Where the sync cursor moves and the change that moves it,
            or None to leave it.
    """

    restore: bool
    published_after: datetime | None
    restore_limit: int
    new_sync: tuple[datetime, CursorCause] | None


def plan_retention_change(
    db_feed: Feed,
    config_since: datetime | None,
    config_keep_last: int | None,
    log_params: dict[str, Any],
) -> RetentionChange | None:
    """Decide what a change of ``since`` or ``keep_last`` does to a stored feed.

    Both retention policies are considered together to decide which archived
    downloads come back and where the sync cursor moves. Downloads that fall
    out of the new policies are left for the pruner.

    Args:
        db_feed: The feed as stored, with the policies in force until now.
        config_since: The 'since' value from config (or None).
        config_keep_last: The 'keep_last' value from config (or None).
        log_params: Logging parameters for context.

    Returns:
        What the change does, or None when neither policy changes.
    """
    # Check if either retention policy has changed
    since_changed = config_since != db_feed.since
    keep_last_changed = config_keep_last != db_feed.keep_last

    if not since_changed and not keep_last_changed:
        return None

    new_sync: tuple[datetime, CursorCause] | None = None
    # The keep_last branches reset the cursor whenever keep_last leaves
    # room, which a since change alone can reach.
    keep_last_cause = (
        CursorCause.KEEP_LAST_CHANGED
        if keep_last_changed
        else CursorCause.SINCE_CHANGED
    )
    # Default to since if it exists
    restoration_cutoff_date = config_since
    match (db_feed.since, config_since):
        case (None, None):
            should_restore = False
            restoration_cutoff_date = None
        case (None, config_since):
            # Adding 'since' filter - no restoration needed (making filter stricter)
            # Pruner will handle this case automatically
            logger.debug(
                f"'since' filter added ({config_since}), no restoration needed.",
                extra={
                    **log_params,
                    "old_since": None,
                    "new_since": config_since,
                },
            )
            should_restore = False
        case (db_since, None):
            # Removing 'since' filter - potentially restore all archived downloads
            logger.info(
                f"'since' filter removed (was {db_since}), considering all archived downloads for restoration.",
                extra={**log_params, "old_since": db_since, "new_since": None},
            )
            should_restore = True
            restoration_cutoff_date = None
            # Reset sync to minimum baseline when since is removed
            new_sync = (MIN_SYNC_DATE, CursorCause.SINCE_CHANGED)
        case (db_since, config_since) if config_since < db_since:
            # Expanding 'since' to earlier date - restore downloads between the dates, setting back sync time
            logger.info(
                f"'since' date expanded from {db_since} to {config_since}, considering downloads after {config_since} for restoration.",
                extra={
                    **log_params,
                    "old_since": db_since,
                    "new_since": config_since,
                },
            )
            should_restore = True
            restoration_cutoff_date = config_since
            # Reset sync to expanded since date to allow discovery of unseen items
            new_sync = (config_since, CursorCause.SINCE_CHANGED)
        case (db_since, config_since):
            # Unchanged or `since` filter made stricter - no restoration needed
            # Pruner will handle this case automatically
            logger.debug(
                f"'since' date made stricter from {db_since} to {config_since}, no restoration needed.",
                extra={
                    **log_params,
                    "old_since": db_since,
                    "new_since": config_since,
                },
            )
            should_restore = False

    # Handle 'keep_last' changes and determine restoration limit
    match db_feed.keep_last, config_keep_last, db_feed.total_downloads:
        case (None, None, _):
            # No keep_last constraint, no contribution to restoration limit
            logger.debug(
                "No 'keep_last' constraint, no contribution to restoration limit.",
                extra=log_params,
            )
            restore_limit = -1
        case (_, config_keep_last, total_downloads) if (
            config_keep_last is not None and config_keep_last > total_downloads
        ):
            # Keep_last allows restoration - can restore up to the difference
            available_slots = config_keep_last - total_downloads
            logger.info(
                f"'keep_last' limit allows restoration, can restore up to {available_slots} archived downloads.",
                extra={
                    **log_params,
                    "old_keep_last": db_feed.keep_last,
                    "new_keep_last": config_keep_last,
                },
            )
            should_restore = True
            restore_limit = available_slots
            # If we haven't decided on a new sync yet, baseline to since/MIN
            if new_sync is None:
                new_sync = (config_since or MIN_SYNC_DATE, keep_last_cause)
        case (db_keep_last, None, _):
            # Removing 'keep_last' filter - potentially restore downloads based on since
            logger.info(
                f"'keep_last' filter removed (was {db_keep_last}), considering all archived downloads for restoration.",
                extra={
                    **log_params,
                    "old_keep_last": db_keep_last,
                    "new_keep_last": None,
                },
            )
            should_restore = True
            restore_limit = -1
            if new_sync is None:
                new_sync = (config_since or MIN_SYNC_DATE, keep_last_cause)
        case (_, config_keep_last, _):
            # Keep_last exists and is less than total downloads - constrains restoration
            # This overrides any since expansion since we're at/above the limit
            logger.debug(
                "'keep_last' limit constrains restoration.",
                extra={
                    **log_params,
                    "old_keep_last": db_feed.keep_last,
                    "new_keep_last": config_keep_last,
                },
            )
            should_restore = False
            restore_limit = -1

    return RetentionChange(
        restore=should_restore,
        published_after=restoration_cutoff_date,
        restore_limit=restore_limit,
        new_sync=new_sync,
    )


class TranscriptChange(StrEnum):
    """What a change of a feed's transcript settings does to its stored transcripts.

    Each applies to the feed's DOWNLOADED downloads.
    """

    ENABLED = "enabled"
    """``transcript_lang`` is set where there was none: fetch transcripts."""
    DISABLED = "disabled"
    """``transcript_lang`` is removed: delete the stored transcripts."""
    LANGUAGE_CHANGED = "language_changed"
    """``transcript_lang`` changes: delete the transcripts and fetch them again."""
    PRIORITY_CHANGED = "priority_changed"
    """``transcript_source_priority`` changes: delete and fetch them again."""


def plan_transcript_change(
    db_transcript_lang: str | None,
    db_transcript_source_priority: list[TranscriptSource] | None,
    config_transcript_lang: str | None,
    config_transcript_source_priority: list[TranscriptSource] | None,
) -> TranscriptChange | None:
    """Decide what a change of a feed's transcript settings does.

    Args:
        db_transcript_lang: The transcript_lang stored in database (or None).
        db_transcript_source_priority: The source priority stored in database.
        config_transcript_lang: The transcript_lang in config (or None).
        config_transcript_source_priority: The source priority in config.

    Returns:
        What the change does, or None when it changes no transcript.
    """
    lang_changed = config_transcript_lang != db_transcript_lang
    priority_changed = (
        config_transcript_source_priority != db_transcript_source_priority
    )
    match (db_transcript_lang, config_transcript_lang, lang_changed, priority_changed):
        case (None, str(), True, _):
            return TranscriptChange.ENABLED
        case (str(), None, True, _):
            return TranscriptChange.DISABLED
        case (str(), str(), True, _):
            return TranscriptChange.LANGUAGE_CHANGED
        case (_, str(), _, True):
            return TranscriptChange.PRIORITY_CHANGED
        case _:
            return None


class StateReconciler:
    """Manage state reconciliation between configuration and database.

    The StateReconciler handles synchronization of feed configuration with
    database state during startup and when configuration changes are detected.
    It ensures database consistency and applies configuration changes properly.

    Attributes:
        _file_manager: FileManager for file operations.
        _image_downloader: ImageDownloader for downloading images.
        _feed_db: Database manager for feed record operations.
        _download_db: Database manager for download record operations.
        _ytdlp_wrapper: YtdlpWrapper for feed discovery operations.
        _downloader: Downloader for artifact downloads during reconciliation.
        _config_store: Source of each feed's configuration.
        _cookies_path: Optional cookies file for yt-dlp authentication.
    """

    def __init__(
        self,
        file_manager: FileManager,
        image_downloader: ImageDownloader,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        ytdlp_wrapper: YtdlpWrapper,
        downloader: Downloader,
        config_store: ConfigStore,
        cookies_path: Path | None,
    ) -> None:
        self._file_manager = file_manager
        self._image_downloader = image_downloader
        self._feed_db = feed_db
        self._download_db = download_db
        self._ytdlp_wrapper = ytdlp_wrapper
        self._downloader = downloader
        self._config_store = config_store
        self._cookies_path = cookies_path
        logger.debug("StateReconciler initialized.")

    async def _fetch_feed_metadata(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        db_feed: Feed | None,
        cookies_path: Path | None,
    ) -> Feed:
        """Return feed metadata derived from either config or yt-dlp."""
        if feed_config.is_manual:
            return self._build_manual_feed_metadata(feed_id, feed_config)

        assert feed_config.url is not None  # Scheduled feeds validated earlier
        source_url = feed_config.url

        if (
            db_feed is None
            or db_feed.source_url != source_url
            or (not db_feed.is_enabled and feed_config.enabled)
            # A manual feed may already have this url; turning it scheduled
            # changes nothing else that would rediscover its source.
            or db_feed.source_type == SourceType.MANUAL
        ):
            # Needs discovery
            (
                source_type,
                resolved_url,
            ) = await self._ytdlp_wrapper.discover_feed_properties(
                feed_id, source_url, cookies_path
            )
        else:
            source_type = db_feed.source_type
            resolved_url = db_feed.resolved_url

        fetched_feed = await self._ytdlp_wrapper.fetch_playlist_metadata(
            feed_id=feed_id,
            source_type=source_type,
            source_url=source_url,
            resolved_url=resolved_url,
            user_yt_cli_args=feed_config.yt_args,
            cookies_path=cookies_path,
        )
        return fetched_feed

    def _build_manual_feed_metadata(
        self, feed_id: str, feed_config: FeedConfig
    ) -> Feed:
        """Synthesize metadata for manual feeds from config overrides."""
        overrides = feed_config.metadata
        assert overrides is not None  # Enforced during validation

        manual_feed = Feed(
            id=feed_id,
            is_enabled=True,
            source_type=SourceType.MANUAL,
            source_url=feed_config.url,
            resolved_url=None,
            last_successful_sync=MIN_SYNC_DATE,
        )

        manual_feed.title = overrides.title
        manual_feed.subtitle = overrides.subtitle
        manual_feed.description = overrides.description
        manual_feed.language = overrides.language
        manual_feed.author = overrides.author
        manual_feed.author_email = overrides.author_email or manual_feed.author_email
        manual_feed.remote_image_url = overrides.image_url
        manual_feed.category = overrides.category or manual_feed.category
        manual_feed.podcast_type = overrides.podcast_type or manual_feed.podcast_type
        manual_feed.explicit = (
            overrides.explicit
            if overrides.explicit is not None
            else manual_feed.explicit
        )
        return manual_feed

    async def _handle_new_feed(
        self, feed_id: str, feed_config: FeedConfig, cookies_path: Path | None = None
    ) -> None:
        """Handle a new feed by inserting it into the database.

        Args:
            feed_id: The feed identifier.
            feed_config: The FeedConfig from YAML.
            cookies_path: Optional path to cookies file for yt-dlp authentication.

        Raises:
            StateReconciliationError: If database operations fail.
        """
        log_params = {
            "feed_id": feed_id,
        }
        if feed_config.url:
            log_params["feed_url"] = feed_config.url
        logger.info("Processing new feed.", extra=log_params)

        # Set initial sync timestamp to 'since' if provided, otherwise use min
        initial_sync = feed_config.since if feed_config.since else MIN_SYNC_DATE

        fetched_feed = await self._fetch_feed_metadata(
            feed_id, feed_config, None, cookies_path
        )

        merged_metadata = merge_feed_metadata(fetched_feed, feed_config)
        new_feed = Feed(
            id=feed_id,
            is_enabled=feed_config.enabled,
            source_type=fetched_feed.source_type,
            source_url=fetched_feed.source_url,
            resolved_url=fetched_feed.resolved_url,
            last_successful_sync=initial_sync,
            since=feed_config.since,
            keep_last=feed_config.keep_last,
            transcript_lang=feed_config.transcript_lang,
            transcript_source_priority=feed_config.transcript_source_priority,
            transcribe=feed_config.transcribe,
            remember_spellings=feed_config.remember_spellings,
            **merged_metadata,
        )

        if feed_config.is_manual:
            image_ext = await self._download_manual_image_override(feed_id, feed_config)
        else:
            image_ext = await self._download_initial_feed_image(
                feed_id, feed_config, fetched_feed, cookies_path
            )

        if image_ext:
            new_feed.image_ext = image_ext
            logger.debug(
                "Successfully downloaded feed image for new feed.",
                extra={**log_params, "image_ext": image_ext},
            )

        try:
            await self._feed_db.upsert_feed(new_feed)
        except (DatabaseOperationError, ValueError) as e:
            raise StateReconciliationError(
                "Failed to insert new feed into database.",
                feed_id=feed_id,
            ) from e

    async def _download_manual_image_override(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        existing_feed: Feed | None = None,
    ) -> str | None:
        """Download image override for manual feeds, if configured."""
        override_url = feed_config.metadata.image_url if feed_config.metadata else None
        if not override_url:
            return None

        if existing_feed and existing_feed.remote_image_url == override_url:
            return existing_feed.image_ext

        try:
            result = await self._image_downloader.download_feed_image_direct(
                feed_id, override_url
            )
        except ImageDownloadError as e:
            logger.warning(
                "Failed to download manual feed image override.",
                extra={"feed_id": feed_id, "image_url": override_url},
                exc_info=e,
            )
            return None

        logger.debug(
            "Downloaded manual feed image override.",
            extra={"feed_id": feed_id, "image_ext": result},
        )
        return result

    async def _download_initial_feed_image(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        fetched_feed: Feed,
        cookies_path: Path | None,
    ) -> str | None:
        """Download the image for newly created scheduled feeds."""
        image_ext = None
        override_url = feed_config.metadata.image_url if feed_config.metadata else None
        if override_url:
            try:
                image_ext = await self._image_downloader.download_feed_image_direct(
                    feed_id, override_url
                )
            except ImageDownloadError as e:
                logger.warning(
                    "Failed to download feed image from override URL.",
                    extra={"feed_id": feed_id, "image_url": override_url},
                    exc_info=e,
                )

        if image_ext:
            return image_ext

        try:
            # this is guaranteed by earlier filtering
            assert fetched_feed.source_url is not None
            return await self._image_downloader.download_feed_image_ytdlp(
                feed_id=feed_id,
                source_type=fetched_feed.source_type,
                source_url=fetched_feed.source_url,
                resolved_url=fetched_feed.resolved_url,
                user_yt_cli_args=feed_config.yt_args,
                cookies_path=cookies_path,
            )
        except ImageDownloadError as e:
            logger.warning(
                "Failed to download natural feed image via yt-dlp.",
                extra={"feed_id": feed_id},
                exc_info=e,
            )
            return None

    async def _handle_constraint_changes(
        self,
        feed_id: str,
        config_since: datetime | None,
        config_keep_last: int | None,
        db_feed: Feed,
        log_params: dict[str, Any],
        run_id: str | None,
    ) -> tuple[datetime, CursorCause] | None:
        """Handle since/keep_last changes: restoration and sync timestamp resets.

        :func:`plan_retention_change` decides what the change does; this
        restores the archived downloads it names.

        Args:
            feed_id: The feed identifier.
            config_since: The 'since' value from config (or None).
            config_keep_last: The 'keep_last' value from config (or None).
            db_feed: The existing Feed from database.
            log_params: Logging parameters for context.
            run_id: The apply run making the change, if any.

        Returns:
            The last_successful_sync to set and the change that resets it, or
            None if no change needed.

        Raises:
            StateReconciliationError: If database operations fail.
        """
        change = plan_retention_change(
            db_feed, config_since, config_keep_last, log_params
        )
        if change is None:
            return None
        new_sync = change.new_sync
        if not change.restore:
            return new_sync
        restoration_cutoff_date = change.published_after
        restore_limit = change.restore_limit
        since_changed = config_since != db_feed.since
        keep_last_changed = config_keep_last != db_feed.keep_last

        # Find archived downloads that should be restored
        try:
            downloads_to_restore = await self._download_db.get_downloads_by_status(
                DownloadStatus.ARCHIVED,
                feed_id=feed_id,
                published_after=restoration_cutoff_date,  # None means all downloads
                limit=restore_limit,
            )
        except DatabaseOperationError as e:
            raise StateReconciliationError(
                "Failed to fetch archived downloads for retention policy check.",
                feed_id=feed_id,
            ) from e

        if not downloads_to_restore:
            logger.debug(
                "No archived downloads to restore for retention policy changes.",
                extra=log_params,
            )
            return new_sync

        # Log the restoration details
        restore_reason: list[str] = []
        if since_changed:
            restore_reason.append("'since' expansion")
        if keep_last_changed and config_keep_last is not None:
            restore_reason.append("'keep_last' increase")
        if keep_last_changed and config_keep_last is None:
            restore_reason.append("'keep_last' removed")

        logger.info(
            f"Restoring {len(downloads_to_restore)} archived downloads due to {' and '.join(restore_reason)}.",
            extra={
                **log_params,
                "since_date": config_since.isoformat() if config_since else None,
                "keep_last": config_keep_last,
            },
        )

        # Restore downloads to QUEUED status in batch
        download_ids = [dl.id for dl in downloads_to_restore]
        try:
            count_restored = await self._download_db.requeue_downloads(
                feed_id,
                download_ids,
                from_status=DownloadStatus.ARCHIVED,
                cause=QueueCause.RESTORED,
                run_id=run_id,
            )
            logger.info(
                f"Successfully restored {count_restored} archived downloads to QUEUED.",
                extra={**log_params, "count_restored": count_restored},
            )
        except DatabaseOperationError as e:
            raise StateReconciliationError(
                "Failed to restore archived downloads.",
                feed_id=feed_id,
            ) from e

        return new_sync

    async def _handle_image_url_changes(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        db_feed: Feed,
        updated_feed: Feed,
        cookies_path: Path | None = None,
    ) -> str | None:
        """Handle image URL override changes and removals.

        Args:
            feed_id: The feed identifier.
            feed_config: The FeedConfig from YAML.
            db_feed: The existing Feed from database.
            updated_feed: The updated Feed with merged metadata.
            cookies_path: Path to cookies.txt file for yt-dlp authentication.

        Returns:
            New image_ext value or None if no change needed.

        Raises:
            StateReconciliationError: If image operations fail.
        """
        log_params = {"feed_id": feed_id}

        # Prepare inputs for decision: DB value, config override, and current natural URL
        config_image_url = (
            feed_config.metadata.image_url if feed_config.metadata else None
        )
        db_url = db_feed.remote_image_url
        curr_url = updated_feed.remote_image_url

        # Determine what action to take based on URL changes
        match (db_url, config_image_url, curr_url):
            # Override added/changed: config provides a URL different from DB value
            case (old_url, str() as new_url, _) if old_url != new_url:
                logger.debug(
                    "Image URL override change detected - will download new image.",
                    extra={**log_params, "old_url": old_url, "new_url": new_url},
                )
                should_download = True
                download_by_ytdlp = False
            # Override removed: DB had a URL; config cleared it; natural differs from DB value
            case (str() as old_url, None, str() as natural_url) if (
                old_url != natural_url
            ):
                logger.debug(
                    "Image URL override removed - will download natural feed image.",
                    extra={
                        **log_params,
                        "old_url": old_url,
                        "natural_url": natural_url,
                    },
                )
                should_download = True
                download_by_ytdlp = True
            case _:
                return None

        # Execute the download
        if should_download:
            try:
                if download_by_ytdlp:
                    # this is guaranteed by earlier filtering
                    assert updated_feed.source_url is not None
                    result = await self._image_downloader.download_feed_image_ytdlp(
                        feed_id=feed_id,
                        source_type=updated_feed.source_type,
                        source_url=updated_feed.source_url,
                        resolved_url=updated_feed.resolved_url,
                        user_yt_cli_args=feed_config.yt_args,
                        cookies_path=cookies_path,
                    )

                else:
                    # config_image_url is guaranteed to be defined due to match statement
                    assert config_image_url is not None
                    result = await self._image_downloader.download_feed_image_direct(
                        feed_id,
                        config_image_url,
                    )
            except ImageDownloadError as e:
                logger.warning(
                    f"Failed to download feed image via {'ytdlp' if download_by_ytdlp else 'direct'} method.",
                    extra=log_params,
                    exc_info=e,
                )
                return None
            else:
                if result:
                    logger.debug(
                        f"Successfully downloaded feed image via {'ytdlp' if download_by_ytdlp else 'direct'} method.",
                        extra={**log_params, "image_ext": result},
                    )
                    return result
                else:
                    logger.warning(
                        f"Feed image download via {'ytdlp' if download_by_ytdlp else 'direct'} method failed.",
                        extra=log_params,
                    )
                    return None

        return None

    async def _download_transcripts_for_downloads(
        self,
        feed_id: str,
        downloads: list[Download],
        feed_config: FeedConfig,
        cookies_path: Path | None,
        log_params: dict[str, Any],
    ) -> None:
        """Download transcripts for a list of downloads.

        For each download, refreshes metadata to determine transcript_source,
        then delegates transcript downloading and persistence to Downloader.

        Args:
            feed_id: The feed identifier.
            downloads: List of Download objects to process.
            feed_config: Feed configuration containing transcript settings and yt_args.
            cookies_path: Path to cookies.txt file for yt-dlp authentication.
            log_params: Logging parameters for context.

        Raises:
            StateReconciliationError: If metadata fetch fails for a download.
        """
        lang = feed_config.transcript_lang
        if not lang:
            return

        success_count = 0
        unavailable_count = 0
        fail_count = 0

        for download in downloads:
            if download.transcript_ext:
                continue

            download_log_params = {**log_params, "download_id": download.id}

            # Refresh metadata to get transcript_source
            try:
                refreshed_downloads = await self._ytdlp_wrapper.fetch_new_downloads_metadata(
                    feed_id=feed_id,
                    source_type=SourceType.SINGLE_VIDEO,
                    source_url=download.source_url,
                    resolved_url=None,
                    user_yt_cli_args=feed_config.yt_args,
                    transcript_lang=lang,
                    transcript_source_priority=feed_config.transcript_source_priority,
                    cookies_path=cookies_path,
                )
            except (YtdlpApiError, YtdlpError) as e:
                raise StateReconciliationError(
                    f"Failed to refresh metadata for transcript detection (download_id={download.id}).",
                    feed_id=feed_id,
                ) from e

            if not refreshed_downloads:
                logger.debug(
                    "No metadata returned for download during transcript backfill.",
                    extra=download_log_params,
                )
                unavailable_count += 1
                continue

            refreshed_download = refreshed_downloads[0]
            transcript_source = refreshed_download.transcript_source

            if (
                not transcript_source
                or transcript_source == TranscriptSource.NOT_AVAILABLE
            ):
                logger.debug(
                    "No transcript available for download.",
                    extra=download_log_params,
                )
                unavailable_count += 1
                continue

            download_with_source = download.model_copy(
                update={"transcript_source": transcript_source}
            )
            result = await self._downloader.download_artifacts(
                download_with_source,
                feed_config,
                DownloadArtifact.TRANSCRIPT,
                cookies_path,
                None,
            )

            if result.transcript_downloaded:
                success_count += 1
            else:
                fail_count += 1

        logger.info(
            f"Transcript download complete: {success_count} succeeded, {unavailable_count} unavailable, {fail_count} failed.",
            extra={
                **log_params,
                "success_count": success_count,
                "unavailable_count": unavailable_count,
                "fail_count": fail_count,
            },
        )

    async def _delete_transcripts_for_downloads(
        self,
        feed_id: str,
        downloads: list[Download],
        log_params: dict[str, Any],
    ) -> list[Download]:
        """Delete transcripts for a list of downloads.

        Args:
            feed_id: The feed identifier.
            downloads: List of Download objects to process.
            log_params: Logging parameters for context.

        Returns:
            List of Download objects with cleared transcript metadata.
        """
        deleted_count = 0
        cleared_downloads: list[Download] = []
        for download in downloads:
            if not download.transcript_lang or not download.transcript_ext:
                cleared_downloads.append(download)
                continue

            try:
                await self._file_manager.delete_transcript(
                    feed_id,
                    download.id,
                    download.transcript_lang,
                    download.transcript_ext,
                )
                deleted_count += 1
            except FileNotFoundError:
                logger.debug(
                    "Transcript file not found for deletion.",
                    extra={**log_params, "download_id": download.id},
                )
            except FileOperationError as e:
                logger.warning(
                    "Failed to delete transcript file.",
                    extra={**log_params, "download_id": download.id},
                    exc_info=e,
                )

            try:
                await self._download_db.set_transcript_metadata(
                    feed_id=feed_id,
                    download_id=download.id,
                    transcript_ext=None,
                    transcript_lang=None,
                    transcript_source=None,
                )
                cleared_downloads.append(
                    download.model_copy(
                        update={
                            "transcript_ext": None,
                            "transcript_lang": None,
                            "transcript_source": None,
                        }
                    )
                )
            except DatabaseOperationError as e:
                logger.warning(
                    "Failed to clear transcript metadata.",
                    extra={**log_params, "download_id": download.id},
                    exc_info=e,
                )

        logger.info(
            f"Deleted {deleted_count} transcript files.",
            extra={**log_params, "deleted_count": deleted_count},
        )

        return cleared_downloads

    async def _handle_transcript_config_changes(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        db_transcript_lang: str | None,
        db_transcript_source_priority: list[TranscriptSource] | None,
        cookies_path: Path | None,
        log_params: dict[str, Any],
    ) -> None:
        """Handle transcript config changes: download or delete transcripts.

        Triggers re-processing when transcript_lang or transcript_source_priority
        changes. When transcript_lang is enabled (None → value), downloads transcripts
        for all DOWNLOADED items. When disabled (value → None), deletes all transcript
        files and clears metadata. When language or priority changes, re-downloads
        with the updated configuration.

        Args:
            feed_id: The feed identifier.
            feed_config: Feed configuration containing transcript settings and yt_args.
            db_transcript_lang: The transcript_lang stored in database (or None).
            db_transcript_source_priority: Ordered list of transcript sources from database.
            cookies_path: Path to cookies.txt file for yt-dlp authentication.
            log_params: Logging parameters for context.

        Raises:
            StateReconciliationError: If database or file operations fail.
        """
        config_transcript_lang = feed_config.transcript_lang
        config_transcript_source_priority = feed_config.transcript_source_priority
        change = plan_transcript_change(
            db_transcript_lang,
            db_transcript_source_priority,
            config_transcript_lang,
            config_transcript_source_priority,
        )
        if change is None:
            return

        try:
            downloads = await self._download_db.get_downloads_by_status(
                DownloadStatus.DOWNLOADED, feed_id=feed_id
            )
        except DatabaseOperationError as e:
            raise StateReconciliationError(
                "Failed to fetch downloads for transcript reconciliation.",
                feed_id=feed_id,
            ) from e

        if not downloads:
            logger.debug(
                "No downloaded items to reconcile transcripts for.",
                extra=log_params,
            )
            return

        match change:
            case TranscriptChange.ENABLED:
                logger.info(
                    f"Transcript support enabled with lang '{config_transcript_lang}', downloading transcripts for {len(downloads)} items.",
                    extra={**log_params, "transcript_lang": config_transcript_lang},
                )
                await self._download_transcripts_for_downloads(
                    feed_id,
                    downloads,
                    feed_config,
                    cookies_path,
                    log_params,
                )

            case TranscriptChange.DISABLED:
                logger.info(
                    f"Transcript support disabled (was '{db_transcript_lang}'), deleting transcripts for {len(downloads)} items.",
                    extra={**log_params, "old_transcript_lang": db_transcript_lang},
                )
                await self._delete_transcripts_for_downloads(
                    feed_id, downloads, log_params
                )

            case TranscriptChange.LANGUAGE_CHANGED:
                logger.info(
                    f"Transcript language changed from '{db_transcript_lang}' to '{config_transcript_lang}', re-downloading transcripts for {len(downloads)} items.",
                    extra={
                        **log_params,
                        "old_transcript_lang": db_transcript_lang,
                        "new_transcript_lang": config_transcript_lang,
                    },
                )
                cleared_downloads = await self._delete_transcripts_for_downloads(
                    feed_id, downloads, log_params
                )
                await self._download_transcripts_for_downloads(
                    feed_id,
                    cleared_downloads,
                    feed_config,
                    cookies_path,
                    log_params,
                )

            case TranscriptChange.PRIORITY_CHANGED:
                logger.info(
                    f"Transcript source priority changed, re-downloading transcripts for {len(downloads)} items.",
                    extra={
                        **log_params,
                        "transcript_lang": config_transcript_lang,
                        "old_priority": [s.value for s in db_transcript_source_priority]
                        if db_transcript_source_priority
                        else None,
                        "new_priority": [
                            s.value for s in config_transcript_source_priority
                        ]
                        if config_transcript_source_priority
                        else None,
                    },
                )
                cleared_downloads = await self._delete_transcripts_for_downloads(
                    feed_id, downloads, log_params
                )
                await self._download_transcripts_for_downloads(
                    feed_id,
                    cleared_downloads,
                    feed_config,
                    cookies_path,
                    log_params,
                )

    async def _handle_transcribe_change(
        self,
        feed_id: str,
        db_transcribe: bool,
        config_transcribe: bool,
        log_params: dict[str, Any],
    ) -> None:
        """Queue or dequeue a feed's episodes when ``transcribe`` turns on or off.

        Turning it on queues every downloaded episode anypod has not
        transcribed, newest first; turning it off empties the feed's part of
        the queue. Transcripts already made stay.

        Args:
            feed_id: The feed identifier.
            db_transcribe: Whether the feed transcribed before this change.
            config_transcribe: Whether the config now says it does.
            log_params: Logging context.

        Raises:
            StateReconciliationError: If the database operation fails.
        """
        if db_transcribe == config_transcribe:
            return
        try:
            if config_transcribe:
                count = await self._download_db.queue_untranscribed(feed_id)
                logger.info(
                    "Transcription turned on; queued the downloaded episodes.",
                    extra={**log_params, "queued": count},
                )
            else:
                count = await self._download_db.dequeue_transcriptions(feed_id)
                logger.info(
                    "Transcription turned off; emptied the feed's queue.",
                    extra={**log_params, "dequeued": count},
                )
        except DatabaseOperationError as e:
            raise StateReconciliationError(
                "Failed to change the feed's transcription queue.", feed_id=feed_id
            ) from e

    async def _handle_existing_feed(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        db_feed: Feed,
        cookies_path: Path | None,
        run_id: str | None,
    ) -> bool:
        """Handle an existing feed by applying configuration changes.

        Args:
            feed_id: The feed identifier.
            feed_config: The FeedConfig from YAML.
            db_feed: The existing Feed from database.
            cookies_path: Path to cookies.txt file for yt-dlp authentication.
            run_id: The apply run making the changes, if any.

        Returns:
            True if any changes were applied.

        Raises:
            StateReconciliationError: If database operations fail.
        """
        log_params = {"feed_id": feed_id}

        fetched_feed = await self._fetch_feed_metadata(
            feed_id, feed_config, db_feed, cookies_path
        )

        merged_metadata = merge_feed_metadata(fetched_feed, feed_config)
        updated_feed = db_feed.model_copy(
            update={
                **merged_metadata,
                "is_enabled": feed_config.enabled,
                "source_type": fetched_feed.source_type,
                "source_url": fetched_feed.source_url,
                "resolved_url": fetched_feed.resolved_url,
                "since": feed_config.since,
                "keep_last": feed_config.keep_last,
                "transcript_lang": feed_config.transcript_lang,
                "transcript_source_priority": feed_config.transcript_source_priority,
                "transcribe": feed_config.transcribe,
                "remember_spellings": feed_config.remember_spellings,
            }
        )

        cursor_cause: CursorCause | None = None
        url_changed = db_feed.source_url != fetched_feed.source_url
        if (not db_feed.is_enabled and feed_config.enabled) or url_changed:
            logger.info(
                "Feed metadata reset due to enablement or URL change.",
                extra=log_params,
            )
            updated_feed.last_successful_sync = (
                feed_config.since if feed_config.since else MIN_SYNC_DATE
            )
            updated_feed.last_failed_sync = None
            updated_feed.consecutive_failures = 0
            cursor_cause = (
                CursorCause.URL_CHANGED if url_changed else CursorCause.ENABLED
            )

        if db_feed.since is not None and feed_config.since is None:
            logger.info(
                "'since' constraint removed, resetting last_successful_sync to allow re-fetching all videos.",
                extra={**log_params, "old_since": db_feed.since, "new_since": None},
            )
            updated_feed.last_successful_sync = MIN_SYNC_DATE
            cursor_cause = CursorCause.SINCE_CHANGED

        new_sync = await self._handle_constraint_changes(
            feed_id,
            feed_config.since,
            feed_config.keep_last,
            db_feed,
            log_params,
            run_id,
        )
        if new_sync is not None:
            updated_feed.last_successful_sync, cursor_cause = new_sync

        if feed_config.is_manual:
            new_image_ext = await self._download_manual_image_override(
                feed_id, feed_config, existing_feed=db_feed
            )
        else:
            new_image_ext = await self._handle_image_url_changes(
                feed_id, feed_config, db_feed, updated_feed, cookies_path
            )
        if new_image_ext is not None:
            updated_feed.image_ext = new_image_ext

        await self._handle_transcript_config_changes(
            feed_id,
            feed_config,
            db_feed.transcript_lang,
            db_feed.transcript_source_priority,
            cookies_path,
            log_params,
        )

        await self._handle_transcribe_change(
            feed_id, db_feed.transcribe, feed_config.transcribe, log_params
        )

        if updated_feed != db_feed:
            logger.debug("Feed configuration changes applied.", extra=log_params)
            try:
                await self._feed_db.upsert_feed(updated_feed, cursor_cause, run_id)
            except DatabaseOperationError as e:
                raise StateReconciliationError(
                    "Failed to update feed configuration.",
                    feed_id=feed_id,
                ) from e
            return True

        logger.debug("No feed configuration changes detected.", extra=log_params)
        return False

    async def _retire_feed(self, feed_id: str, run_id: str | None) -> None:
        """Retire a feed the config no longer lists: stop syncing it, keep its data.

        Its downloads, media, artwork and RSS stay as they are and keep being
        served; listing the feed in the config again restores it.

        Args:
            feed_id: The feed identifier.
            run_id: The apply run retiring it, if any.

        Raises:
            StateReconciliationError: If the feed cannot be disabled.
        """
        try:
            await self._feed_db.retire_feed(feed_id, run_id)
        except DatabaseOperationError as e:
            raise StateReconciliationError(
                "Failed to retire feed.",
                feed_id=feed_id,
            ) from e
        logger.info("Feed retired.", extra={"feed_id": feed_id})

    async def reconcile_local_state(self) -> None:
        """Apply fast, SQLite-only startup reconciliation without network calls.

        Runs synchronously before the HTTP server binds so removed or disabled
        feeds disappear from public listings immediately while upstream yt-dlp
        reconciliation runs asynchronously in the background.

        Actions performed:
        - Feeds enabled in DB but removed from the config are retired.
        - Feeds enabled in DB with ``enabled: false`` in the config are
          marked disabled in DB without deleting their existing artwork.

        Raises:
            StateReconciliationError: If reading feeds from SQLite fails.
        """
        config_feeds = self._config_store.feeds
        logger.debug(
            "Starting local-only startup state reconciliation.",
            extra={"config_feed_count": len(config_feeds)},
        )

        try:
            db_feeds = await self._feed_db.get_feeds()
        except (DatabaseOperationError, ValueError) as e:
            raise StateReconciliationError(
                "Failed to fetch feeds from database during local reconciliation.",
            ) from e

        retired_count = 0
        disabled_count = 0

        for db_feed in db_feeds:
            feed_config = config_feeds.get(db_feed.id)
            if feed_config is None:
                if db_feed.is_enabled:
                    try:
                        await self._retire_feed(db_feed.id, None)
                    except StateReconciliationError as e:
                        logger.warning(
                            "Failed to retire removed feed during local reconciliation.",
                            extra={"feed_id": db_feed.id},
                            exc_info=e,
                        )
                    else:
                        retired_count += 1
                continue

            if not feed_config.enabled and db_feed.is_enabled:
                disabled_feed = db_feed.model_copy(update={"is_enabled": False})
                try:
                    await self._feed_db.upsert_feed(disabled_feed)
                except DatabaseOperationError as e:
                    logger.warning(
                        "Failed to disable paused feed during local reconciliation.",
                        extra={"feed_id": db_feed.id},
                        exc_info=e,
                    )
                else:
                    disabled_count += 1

        logger.info(
            "Local startup state reconciliation completed.",
            extra={
                "retired_feeds": retired_count,
                "disabled_feeds": disabled_count,
            },
        )

    async def _get_db_feed(self, feed_id: str) -> Feed | None:
        """Return the feed's database record, or None if it has none.

        Args:
            feed_id: The feed identifier.

        Returns:
            The stored Feed, or None if the feed is not in the database.

        Raises:
            StateReconciliationError: If reading the feed from the database fails.
        """
        try:
            return await self._feed_db.get_feed_by_id(feed_id)
        except FeedNotFoundError:
            return None
        except (DatabaseOperationError, ValueError) as e:
            raise StateReconciliationError(
                "Failed to fetch feed from database.",
                feed_id=feed_id,
            ) from e

    async def reconcile_feed(
        self, feed_id: str, run_id: str | None
    ) -> FeedReconcileOutcome:
        """Reconcile one feed's database state with its configuration in the store.

        - A feed in the config but not the database is inserted.
        - A feed in both has configuration changes applied.
        - A feed enabled in the database but absent from the config is retired.

        Args:
            feed_id: The feed identifier.
            run_id: The apply run reconciling it, if any.

        Returns:
            What reconciliation did to the feed.

        Raises:
            StateReconciliationError: If reconciliation fails.
            YtdlpError: If fetching the feed's metadata from its source fails.
        """
        feed_config = self._config_store.feeds.get(feed_id)
        db_feed = await self._get_db_feed(feed_id)

        if feed_config is None:
            if db_feed is None or not db_feed.is_enabled:
                return FeedReconcileOutcome.UNCHANGED
            await self._retire_feed(feed_id, run_id)
            return FeedReconcileOutcome.RETIRED

        if db_feed is None:
            await self._handle_new_feed(feed_id, feed_config, self._cookies_path)
            return FeedReconcileOutcome.CREATED

        if await self._handle_existing_feed(
            feed_id, feed_config, db_feed, self._cookies_path, run_id
        ):
            return FeedReconcileOutcome.UPDATED
        return FeedReconcileOutcome.UNCHANGED

    async def reconcile_startup_state(self) -> list[str]:
        """Reconcile every configured and stored feed with the database on startup.

        Runs :meth:`reconcile_feed` for each feed in the config store, then for
        each feed the database holds that the config no longer lists. A feed
        that fails is logged and skipped so the others still reconcile.

        Returns:
            List of feed IDs that are ready for scheduling (enabled and valid).

        Raises:
            StateReconciliationError: If the feeds cannot be read from the database.
        """
        config_feeds = self._config_store.feeds
        logger.debug(
            "Starting state reconciliation for startup.",
            extra={"config_feed_count": len(config_feeds)},
        )

        try:
            db_feeds = await self._feed_db.get_feeds()
        except (DatabaseOperationError, ValueError) as e:
            raise StateReconciliationError(
                "Failed to fetch feeds from database.",
            ) from e

        db_feed_ids = {feed.id for feed in db_feeds}
        ready_feeds: list[str] = []
        new_count = 0
        changed_count = 0
        failed_feeds: dict[str, str] = {}  # Track feeds that failed with error summary

        total_feeds = len(config_feeds)
        for idx, (feed_id, feed_config) in enumerate(config_feeds.items(), start=1):
            logger.info(
                "Reconciling feed.",
                extra={
                    "feed_id": feed_id,
                    "progress": f"{idx}/{total_feeds}",
                },
            )
            try:
                outcome = await self.reconcile_feed(feed_id, None)
            except (StateReconciliationError, YtdlpError) as e:
                failed_feeds[feed_id] = str(e)
                logger.warning(
                    "Failed to update existing feed, continuing with others."
                    if feed_id in db_feed_ids
                    else "Failed to add new feed, continuing with others.",
                    extra={"feed_id": feed_id},
                    exc_info=e,
                )
                continue

            if outcome == FeedReconcileOutcome.CREATED:
                new_count += 1
            elif outcome == FeedReconcileOutcome.UPDATED:
                changed_count += 1
            if feed_config.enabled and not feed_config.is_manual:
                ready_feeds.append(feed_id)

        retired_count = 0
        for db_feed in db_feeds:
            if db_feed.id in config_feeds or not db_feed.is_enabled:
                continue
            try:
                outcome = await self.reconcile_feed(db_feed.id, None)
            except StateReconciliationError as e:
                logger.warning(
                    "Failed to retire removed feed, continuing with others.",
                    extra={"feed_id": db_feed.id},
                    exc_info=e,
                )
                continue
            if outcome == FeedReconcileOutcome.RETIRED:
                retired_count += 1

        logger.info(
            "State reconciliation completed successfully.",
            extra={
                "new_feeds": new_count,
                "retired_feeds": retired_count,
                "changed_feeds": changed_count,
                "ready_feeds": len(ready_feeds),
                "failed_feeds": len(failed_feeds),
            },
        )

        # If we have configured feeds but none are ready, include error details
        if config_feeds and not ready_feeds and failed_feeds:
            logger.error(
                "All configured feeds failed during reconciliation.",
                extra={
                    "configured_feeds": len(config_feeds),
                    "failed_feeds": failed_feeds,
                },
            )

        return ready_feeds
