"""High-level wrapper for yt-dlp operations.

This module provides the YtdlpWrapper class that orchestrates yt-dlp operations
for metadata fetching and media downloading, integrating with source-specific
handlers for different platforms.
"""

from collections.abc import Awaitable, Callable
from datetime import date, datetime, timedelta
import json
import logging
from pathlib import Path
import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

import aiofiles
import aiofiles.os

from ..config.types import MediaConversionPreset
from ..db.app_state_db import AppStateDatabase
from ..db.types import (
    Download,
    Feed,
    Rejection,
    RejectionRule,
    Sighting,
    SourceType,
    TranscriptSource,
)
from ..exceptions import (
    FFmpegError,
    FFProbeError,
    YtdlpApiError,
    YtdlpDataError,
    YtdlpDownloadFilteredOutError,
    describe_error,
)
from ..ffmpeg import FFmpeg
from ..ffprobe import FFProbe
from ..media_processor import default_format_for_preset
from ..path_manager import PathManager
from ..sources import DownloadedMedia, SourceFetch
from ..transcripts.webvtt import flatten_cues
from ..ytdlp_grammar import parse_yt_args
from .core import SourceListing, YtdlpArgs, YtdlpCore, YtdlpInfo
from .core.source_options import cookie_jar
from .handlers import GenericHandler, HandlerSelector, PatreonHandler, YoutubeHandler
from .handlers.base_handler import SourceHandlerBase
from .types import EntrySelection, SourceReplay

logger = logging.getLogger(__name__)


def _upload_day(info: YtdlpInfo) -> date | None:
    """Return the day yt-dlp says an entry was uploaded, if it says."""
    upload_date = info.get("upload_date", str)
    return date.fromisoformat(upload_date) if upload_date else None


def _sighting(info: YtdlpInfo, rejection: Rejection | None) -> Sighting:
    """Build the sighting of one listed entry."""
    return Sighting(
        download_id=info.required("id", str),
        title=info.get("title", str),
        source_url=info.get("webpage_url", str),
        upload_date=_upload_day(info),
        rejection=rejection,
    )


# Failures of one entry that are the server's or the network's, not the entry's.
_PASSING_ERROR = re.compile(
    r"HTTP Error 5\d\d|TransportError|IncompleteRead|SSLError|timed out"
    r"|Failed to extract any player response"
)


def _unavailable(error: str) -> Rejection:
    """Return the rejection of an entry yt-dlp failed on, marked when its error can pass."""
    detail: dict[str, object] = {"error": error}
    if _PASSING_ERROR.search(error):
        detail["temporary"] = True
    return Rejection(RejectionRule.UNAVAILABLE, detail)


def _unprinted_rejection(
    info: YtdlpInfo,
    error: str | None,
    cursor: date | None,
    since: date | None,
) -> Rejection:
    """Decide why yt-dlp extracted an entry and did not print it.

    Args:
        info: The entry as yt-dlp extracted it.
        error: yt-dlp's error for the entry, if it reported one.
        cursor: The day yt-dlp's ``--break-match-filters`` compared uploads
            against, or None when the cursor did not apply.
        since: The feed's ``since`` day, if set.

    Returns:
        The rejection: the error, the date the listing broke on, or the
        feed's own filters.
    """
    if error is not None:
        return _unavailable(error)
    uploaded = _upload_day(info)
    # yt-dlp's `upload_date >= <cursor>` fails for an entry with no upload date;
    # that cursor is since itself only when the two are the same day.
    if cursor is not None and (uploaded is None or uploaded < cursor):
        if since is not None and (
            since == cursor if uploaded is None else uploaded < since
        ):
            return Rejection(RejectionRule.BEFORE_SINCE, {"since": since.isoformat()})
        return Rejection(RejectionRule.BEFORE_CURSOR, {"cursor": cursor.isoformat()})
    return Rejection(RejectionRule.FILTER, {})


_URL_DELIMITERS = re.compile(r"[/?&=#.:]")


def _download_format(
    user_yt_cli_args: list[str],
    media_conversion: MediaConversionPreset,
) -> str | None:
    """Return the format selector a download adds to the feed's own arguments.

    Args:
        user_yt_cli_args: The feed's ``yt_args``.
        media_conversion: The feed's conversion preset.

    Returns:
        The preset's default ``--format``, or None when the feed gives its
        own or the preset defers to yt-dlp's default.
    """
    if YtdlpArgs.has_format_arg(user_yt_cli_args):
        return None
    return default_format_for_preset(media_conversion)


def _listing_ids(listing: SourceListing, listing_urls: list[str]) -> set[str | None]:
    """Return the IDs by which a yt-dlp error names the listing, not an entry.

    They are the playlist its entries came from and, for a listing that
    failed before reaching any entry, the parts of the URLs it was asked for.
    The video of a YouTube ``watch?v=...&list=...`` URL is an entry.

    Args:
        listing: What yt-dlp reported.
        listing_urls: The URLs of a listing that is not itself an entry. A
            single video's listing is its entry, so it passes none.

    Returns:
        The IDs of the listing itself.
    """
    ids = {info.get("playlist_id", str) for info in listing.observed}
    for url in listing_urls:
        ids.update(_URL_DELIMITERS.split(url))
    for url in listing_urls:
        ids.difference_update(parse_qs(urlsplit(url).query).get("v", []))
    return ids


def _sightings(
    listing: SourceListing,
    selection: EntrySelection,
    taken: set[str],
    cursor: date | None,
    since: date | None,
    listing_ids: set[str | None],
    unreadable: dict[str, str],
) -> list[Sighting]:
    """Decide, for every entry a listing showed, whether the sync took it and why not.

    Each rule comes from a check anypod makes itself: yt-dlp's error for the
    entry, its upload date against the cursor and ``since``, and the
    handler's choice among a post's attachments. An entry yt-dlp extracted
    or printed and that none of those explain was dropped by the feed's own
    ``yt_args``.

    Args:
        listing: What yt-dlp reported.
        selection: The handler's choice among the printed entries.
        taken: The IDs of the downloads parsed from the selected entries.
        cursor: The day yt-dlp's ``--break-match-filters`` compared uploads
            against, or None when the cursor did not apply.
        since: The feed's ``since`` day, if set.
        listing_ids: The IDs that name the listing itself, whose errors are
            no entry's.
        unreadable: Why each selected entry anypod could not parse failed, by ID.

    Returns:
        One sighting per entry, in the order yt-dlp reached them; entries
        that failed extraction, and so carry no metadata, come last.
    """
    printed = {info.required("id", str): info for info in listing.entries}
    sightings: dict[str, Sighting] = {}
    for info in [*listing.observed, *listing.entries]:
        download_id = info.required("id", str)
        if download_id in sightings:
            continue
        printed_info = printed.get(download_id)
        if download_id in taken:
            rejection = None
        elif download_id in unreadable:
            rejection = Rejection(
                RejectionRule.UNAVAILABLE,
                {"error": unreadable[download_id], "temporary": True},
            )
        elif printed_info is None:
            rejection = _unprinted_rejection(
                info, listing.errors.get(download_id), cursor, since
            )
        elif (kept := selection.duplicates.get(download_id)) is not None:
            rejection = Rejection(RejectionRule.DUPLICATE, {"kept_download_id": kept})
        else:
            rejection = Rejection(RejectionRule.FILTER, {})
        sightings[download_id] = _sighting(printed_info or info, rejection)
    for download_id, error in listing.errors.items():
        if download_id not in sightings and download_id not in listing_ids:
            sightings[download_id] = Sighting(
                download_id=download_id,
                title=None,
                source_url=None,
                upload_date=None,
                rejection=_unavailable(error),
            )
    return list(sightings.values())


def loadable_listing(
    listing: YtdlpInfo, entries: list[dict[str, Any]]
) -> dict[str, Any]:
    """Return a listing of ``entries`` that yt-dlp can process with ``--load-info-json``.

    The listing keeps the source playlist's own fields but drops its
    ``webpage_url``, from which yt-dlp lists the whole source again when
    processing a loaded listing fails, and ``requested_entries``, which makes
    it look for entries past the ones given.

    Args:
        listing: The source's listing, as ``--dump-single-json`` printed it.
        entries: The entries the listing holds, in source order.

    Returns:
        The listing as an info JSON object.
    """
    fields = {
        key: value
        for key, value in listing.to_dict().items()
        if key not in ("webpage_url", "requested_entries", "entries")
    }
    return {**fields, "entries": entries}


class YtdlpWrapper:
    """Wrapper around yt-dlp for fetching and parsing metadata and downloading media.

    Provides high-level methods for metadata extraction and media downloading,
    integrating with source-specific handlers to support different platforms
    and URL types.

    Attributes:
        _paths: Manages application directories for temporary and data storage.
        _pot_provider_url: Base URL for the POT provider, or None if disabled.
        _app_state_db: Database interface for application state management.
        _yt_channel: YouTube channel (stable, nightly) for yt-dlp self-updates.
        _yt_update_freq: Minimum interval between yt-dlp self-updates.
        _handler_selector: Resolves which source handler should process a URL.
        _version: The installed yt-dlp version, once read; reset by each update.
    """

    def __init__(
        self,
        paths: PathManager,
        pot_provider_url: str | None,
        app_state_db: AppStateDatabase,
        yt_channel: str,
        yt_update_freq: timedelta,
        ffmpeg: FFmpeg,
        ffprobe: FFProbe,
        handler_selector: HandlerSelector,
    ):
        self._paths = paths
        self._pot_provider_url = pot_provider_url if pot_provider_url else None
        self._app_state_db = app_state_db
        self._yt_channel = yt_channel
        self._yt_update_freq = yt_update_freq
        self._ffmpeg = ffmpeg
        self._ffprobe = ffprobe
        self._handler_selector = handler_selector
        self._version: str | None = None
        logger.debug(
            "YtdlpWrapper initialized.",
            extra={
                "app_tmp_dir": str(self._paths.base_tmp_dir),
                "app_data_dir": str(self._paths.base_data_dir),
                "pot_provider_url": self._pot_provider_url or "<disabled>",
                "yt_channel": self._yt_channel,
                "yt_update_freq_seconds": int(self._yt_update_freq.total_seconds()),
            },
        )

    _DISABLED_UPDATE_CHANNELS = frozenset({"", "disabled", "none", "off", "false"})

    async def update_yt_dlp(self) -> bool:
        """Run a standalone best-effort yt-dlp self-update if due.

        Checks whether updates are enabled and whether the minimum interval
        tracked in ``app_state`` has elapsed. Failures are logged as warnings
        and never raise so feed processing is unaffected.

        Returns:
            True if an update command ran and succeeded, False otherwise.
        """
        channel = self._yt_channel.strip()
        if (
            channel.lower() in self._DISABLED_UPDATE_CHANNELS
            or self._yt_update_freq <= timedelta(0)
        ):
            logger.debug(
                "yt-dlp self-update disabled.",
                extra={
                    "yt_channel": self._yt_channel,
                    "yt_update_freq_seconds": int(self._yt_update_freq.total_seconds()),
                },
            )
            return False

        try:
            is_stale = await self._app_state_db.update_yt_dlp_timestamp_if_stale(
                self._yt_update_freq
            )
        except Exception as e:
            logger.warning(
                "Failed to check yt-dlp update schedule; skipping self-update.",
                exc_info=e,
            )
            return False

        if not is_stale:
            return False

        try:
            logs = await YtdlpCore.update(channel)
        except YtdlpApiError as e:
            logger.warning(
                "Standalone yt-dlp self-update failed; continuing with existing binary.",
                extra={"yt_channel": channel},
                exc_info=e,
            )
            return False

        self._version = None
        logger.info(
            "yt-dlp self-update check completed.",
            extra={"yt_channel": channel, "ytdlp_logs": logs or None},
        )
        return True

    async def yt_dlp_version(self) -> str:
        """Return the installed yt-dlp version, read once per update.

        Returns:
            The version yt-dlp reports.

        Raises:
            YtdlpApiError: If yt-dlp is missing or cannot report its version.
        """
        if self._version is None:
            self._version = await YtdlpCore.version()
        return self._version

    def has_own_handler(self, url: str) -> bool:
        """Tell whether ``url`` reaches a handler of its own: YouTube, Patreon or X.

        Args:
            url: The URL to read.

        Returns:
            Whether it does, rather than the generic handler.

        Raises:
            YtdlpError: If the URL has no hostname.
        """
        return not isinstance(self._handler_selector.select(url), GenericHandler)

    def _pot_extractor_args(self, args: YtdlpArgs) -> YtdlpArgs:
        """Apply POT provider related extractor args to the given builder.

        When ``self._pot_provider_url`` is unset/empty, force yt-dlp to never
        fetch POT. Otherwise, configure the youtubepot HTTP provider base URL.

        Args:
            args: The :class:`YtdlpArgs` builder to modify.

        Returns:
            The same builder instance for chaining.
        """
        extractor_arg = (
            f"youtubepot-bgutilhttp:base_url={self._pot_provider_url}"
            if self._pot_provider_url
            else "youtube:fetch_pot=never"
        )
        return args.extractor_args(extractor_arg)

    @staticmethod
    def _apply_youtube_cookie_args(
        args: YtdlpArgs,
        handler: object,
        user_yt_cli_args: list[str],
        cookies_path: Path | None,
    ) -> YtdlpArgs:
        """Apply youtubetab:skip=authcheck when YouTube runs with cookies unless overridden."""
        if (
            cookies_path is not None
            and isinstance(handler, YoutubeHandler)
            and not YtdlpArgs.has_extractor_arg_prefix(user_yt_cli_args, "youtubetab:")
        ):
            args = args.extractor_args("youtubetab:skip=authcheck")
        return args

    async def discover_feed_properties(
        self,
        feed_id: str,
        url: str,
        cookies_path: Path | None = None,
    ) -> tuple[SourceType, str | None]:
        """Discover feed properties: source type and resolved URL.

        Determine the feed's source type and the final resolved URL to use for
        metadata fetching.

        Args:
            feed_id: The feed identifier.
            url: The original feed URL from configuration.
            cookies_path: Path to cookies.txt file for authentication, or None if not needed.

        Returns:
            Tuple of (source_type, resolved_url) where:
            - source_type: The categorized type of the feed source
            - resolved_url: The final URL to use for metadata fetching

        Raises:
            YtdlpApiError: If discovery fails or no fetchable URL is determined.
        """
        log_config: dict[str, Any] = {
            "feed_id": feed_id,
            "url": url,
        }

        logger.debug("Discovering feed properties.", extra=log_config)

        # Prepare discovery args with centralized configuration and universal options
        discovery_args = YtdlpArgs().quiet().no_warnings()
        discovery_args = self._pot_extractor_args(discovery_args)
        if cookies_path:
            discovery_args = discovery_args.cookies(cookies_path)

        handler = self._handler_selector.select(url)
        discovery_args = self._apply_youtube_cookie_args(
            discovery_args, handler, [], cookies_path
        )
        resolved_url, source_type = await handler.determine_fetch_strategy(
            feed_id, url, discovery_args
        )

        logger.debug(
            "Successfully discovered feed properties.",
            extra={
                **log_config,
                "source_type": source_type.value,
                "resolved_url": resolved_url,
            },
        )

        return source_type, resolved_url

    async def fetch_playlist_metadata(
        self,
        feed_id: str,
        source_type: SourceType,
        source_url: str,
        resolved_url: str | None,
        user_yt_cli_args: list[str],
        cookies_path: Path | None = None,
    ) -> Feed:
        """Get playlist metadata from yt-dlp. Does not retrieve download metadata.

        Args:
            feed_id: The identifier for the feed.
            source_type: The source type of the feed.
            source_url: The original source URL from configuration.
            resolved_url: The resolved URL to fetch from.
            user_yt_cli_args: User-configured command-line arguments for yt-dlp.
            cookies_path: Path to cookies.txt file for authentication, or None if not needed.

        Returns:
            A Feed object with extracted metadata and ``resolved_url``.

        Raises:
            YtdlpApiError: If yt-dlp fails to execute or encounters an error.
        """
        fetch_url = resolved_url or source_url
        log_config: dict[str, Any] = {
            "feed_id": feed_id,
            "source_url": source_url,
            "source_type": str(source_type),
            "num_user_yt_cli_args": len(user_yt_cli_args),
        }

        logger.debug("Fetching playlist metadata for feed.", extra=log_config)

        info_args = YtdlpArgs(user_yt_cli_args)
        info_args = self._pot_extractor_args(info_args)
        if cookies_path:
            info_args = info_args.cookies(cookies_path)

        handler = self._handler_selector.select(fetch_url)
        info_args = self._apply_youtube_cookie_args(
            info_args, handler, user_yt_cli_args, cookies_path
        )
        info_args = handler.prepare_args(info_args)

        logger.debug(
            "Acquiring playlist metadata.",
            extra=log_config,
        )
        playlist_result = await YtdlpCore.extract_playlist_info(info_args, fetch_url)
        if playlist_result.logs:
            logger.debug(
                "yt-dlp playlist metadata logs.",
                extra={**log_config, "ytdlp_logs": playlist_result.logs},
            )
        ytdlp_info = playlist_result.payload

        extracted_feed = handler.extract_feed_metadata(
            feed_id,
            ytdlp_info,
            source_type,
            source_url,
        )
        extracted_feed.resolved_url = resolved_url

        logger.debug(
            "Successfully processed playlist metadata.",
            extra=log_config,
        )

        return extracted_feed

    async def _convert_thumbnail_to_jpg_if_needed(
        self, feed_id: str, log_config: dict[str, Any]
    ) -> str | None:
        """Convert downloaded thumbnail to JPG if needed.

        WORKAROUND: yt-dlp ignores --convert-thumbnails for playlist thumbnails.
        This function finds the downloaded file and converts it to JPG using ffmpeg.
        Remove this when yt-dlp fixes playlist thumbnail conversion.

        Args:
            feed_id: The feed identifier.
            log_config: Logging context dictionary.

        Returns:
            "jpg" if successful, None if failed.
        """
        # Find the downloaded thumbnail file
        downloaded_ext = None
        downloaded_path = None
        for ext in ["jpg", "png", "webp"]:
            path = await self._paths.image_path(feed_id, None, ext)
            if await aiofiles.os.path.isfile(path):
                downloaded_ext = ext
                downloaded_path = path
                break

        if not downloaded_path or not downloaded_ext:
            logger.warning(
                "Feed thumbnail download appeared to succeed but file not found.",
                extra=log_config,
            )
            return None

        # Convert to JPG if needed (required for podcast players)
        if downloaded_ext != "jpg":
            try:
                jpg_path = await self._paths.image_path(feed_id, None, "jpg")
                await self._ffmpeg.convert_image_to_jpg(downloaded_path, jpg_path)
                # Remove the original non-JPG file
                await aiofiles.os.remove(downloaded_path)
                logger.debug(
                    "Feed thumbnail converted to JPG.",
                    extra={**log_config, "original_ext": downloaded_ext},
                )
            except (FFmpegError, ValueError, OSError) as e:
                logger.warning(
                    "Failed to convert thumbnail to JPG.",
                    extra={**log_config, "original_ext": downloaded_ext},
                    exc_info=e,
                )
                return None

        logger.debug("Feed thumbnail downloaded successfully.", extra=log_config)
        return "jpg"

    async def download_feed_thumbnail(
        self,
        feed_id: str,
        source_type: SourceType,
        source_url: str,
        resolved_url: str | None,
        user_yt_cli_args: list[str],
        cookies_path: Path | None = None,
    ) -> str | None:
        """Download the feed-level thumbnail.

        For single videos, this downloads the video's thumbnail. For playlists
        and channels, it downloads the playlist-level thumbnail.

        Args:
            feed_id: The identifier for the feed.
            source_type: The source type of the feed.
            source_url: The original source URL from configuration.
            resolved_url: The resolved URL to fetch from.
            user_yt_cli_args: User-configured command-line arguments for yt-dlp.
            cookies_path: Path to cookies.txt file for authentication, or None if not needed.

        Returns:
            Extension string (e.g., "jpg") if successful, None if failed.

        Raises:
            YtdlpApiError: If the thumbnail download fails.
        """
        resolved_url = resolved_url or source_url
        log_config: dict[str, Any] = {
            "feed_id": feed_id,
            "source_url": source_url,
            "resolved_url": resolved_url,
            "source_type": str(source_type),
        }

        logger.debug("Downloading feed thumbnail.", extra=log_config)

        feed_images_dir = await self._paths.feed_images_dir(feed_id)
        feed_tmp_dir = await self._paths.feed_tmp_dir(feed_id)

        # Base args for thumbnail download
        thumb_args = (
            YtdlpArgs(user_yt_cli_args)
            .skip_download()
            .write_thumbnail()
            .convert_thumbnails("jpg")
            .paths_temp(feed_tmp_dir)
        )
        thumb_args = self._pot_extractor_args(thumb_args)

        handler = self._handler_selector.select(resolved_url)
        thumb_args = self._apply_youtube_cookie_args(
            thumb_args, handler, user_yt_cli_args, cookies_path
        )
        thumb_args = handler.prepare_args(thumb_args)

        # For single video feeds, use the video's thumbnail as the feed image.
        if source_type == SourceType.SINGLE_VIDEO:
            thumb_args.paths_thumbnail(feed_images_dir).output_thumbnail(
                f"{feed_id}.%(ext)s"
            )
        else:
            thumb_args.paths_pl_thumbnail(feed_images_dir).output_pl_thumbnail(
                f"{feed_id}.%(ext)s"
            ).output_thumbnail("").playlist_items(":0")

        if cookies_path:
            thumb_args = thumb_args.cookies(cookies_path)

        await YtdlpCore.download(thumb_args, resolved_url)

        # Convert thumbnail to JPG if needed (yt-dlp bug workaround)
        return await self._convert_thumbnail_to_jpg_if_needed(feed_id, log_config)

    async def download_media_thumbnail(
        self,
        download: Download,
        user_yt_cli_args: list[str],
        cookies_path: Path | None = None,
    ) -> str:
        """Download only the thumbnail for a download (skip media).

        Useful for refreshing thumbnails when the remote thumbnail URL changes
        without re-downloading the media file.

        Args:
            download: The Download object to fetch thumbnail for.
            user_yt_cli_args: User-configured command-line arguments for yt-dlp.
            cookies_path: Path to cookies.txt file for authentication, or None if not needed.

        Returns:
            yt-dlp execution logs.

        Raises:
            YtdlpApiError: If the thumbnail download fails.
        """
        thumbnails_dir = await self._paths.download_images_dir(download.feed_id)
        temp_dir = await self._paths.feed_tmp_dir(download.feed_id)

        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "source_url": download.source_url,
        }

        logger.debug("Downloading thumbnail for existing download.", extra=log_params)

        thumb_args = (
            YtdlpArgs(user_yt_cli_args)
            .skip_download()
            .write_thumbnail()
            .convert_thumbnails("jpg")
            .paths_thumbnail(thumbnails_dir)
            .output_thumbnail(f"{download.id}.%(ext)s")
            .paths_pl_thumbnail(thumbnails_dir)
            .output_pl_thumbnail(f"{download.id}.%(ext)s")
            .paths_temp(temp_dir)
        )

        thumb_args = self._pot_extractor_args(thumb_args)

        handler = self._handler_selector.select(download.source_url)
        thumb_args = self._apply_youtube_cookie_args(
            thumb_args, handler, user_yt_cli_args, cookies_path
        )
        thumb_args = handler.prepare_args(thumb_args)
        if download.playlist_index is not None:
            thumb_args = thumb_args.playlist_items(download.playlist_index)

        if cookies_path:
            thumb_args = thumb_args.cookies(cookies_path)

        logs = await YtdlpCore.download(thumb_args, download.source_url)

        logger.debug("Thumbnail downloaded for existing download.", extra=log_params)
        return logs

    def _downloads_info_args(
        self,
        handler: SourceHandlerBase,
        source_type: SourceType,
        user_yt_cli_args: list[str],
        fetch_since_date: datetime | None,
        keep_last: int | None,
        cookies_path: Path | None,
    ) -> YtdlpArgs:
        """Build the yt-dlp arguments that list a feed's entries for enqueuing.

        The feed's own arguments, ``keep_last`` and the sync cursor are all
        yt-dlp arguments, so yt-dlp applies them while it lists the source:
        ``keep_last`` as ``--playlist-items`` and the cursor as a lazy
        ``--break-match-filters`` on the upload date. Neither applies to a
        single video. The cookies file is the one :func:`cookie_jar` names,
        passed last.

        Args:
            handler: The source handler for the URL being listed.
            source_type: The source type of the feed.
            user_yt_cli_args: User-configured command-line arguments for yt-dlp.
            fetch_since_date: The cutoff date for fetching videos (inclusive).
            keep_last: Maximum number of recent playlist items to fetch.
            cookies_path: The server's cookies file, if one is configured.

        Returns:
            The arguments for a downloads metadata extraction.
        """
        info_args = YtdlpArgs(user_yt_cli_args).convert_thumbnails("jpg")
        info_args = self._pot_extractor_args(info_args)

        if source_type != SourceType.SINGLE_VIDEO:
            if keep_last:
                info_args.playlist_items(f":{keep_last}")
            if fetch_since_date:
                # Use lazy_playlist with break_match_filters for early termination
                info_args.lazy_playlist()
                info_args.break_match_filters(
                    f"upload_date >= {fetch_since_date:%Y%m%d}"
                )

        jar = cookie_jar(cookies_path, parse_yt_args(user_yt_cli_args).options)
        if jar is not None:
            info_args = info_args.cookies(jar)

        info_args = self._apply_youtube_cookie_args(
            info_args, handler, user_yt_cli_args, cookies_path
        )
        return handler.prepare_args(info_args)

    async def extract_download_entries(
        self,
        feed_id: str,
        source_type: SourceType,
        source_url: str,
        resolved_url: str | None,
        user_yt_cli_args: list[str],
        fetch_since_date: datetime | None,
        keep_last: int | None,
        cookies_path: Path | None,
    ) -> SourceListing:
        """List a feed's entries from its source with yt-dlp.

        This is the step that reaches the network. yt-dlp applies the feed's
        arguments, ``keep_last`` and the sync cursor while it lists, so the
        printed entries are the ones those select, before the source
        handler's own post-selection in :meth:`select_download_entries`. The
        listing also holds the entries yt-dlp extracted and then filtered out,
        and its per-entry errors.

        Args:
            feed_id: The identifier for the feed.
            source_type: The source type of the feed.
            source_url: The original source URL from configuration.
            resolved_url: The resolved URL to fetch from.
            user_yt_cli_args: User-configured command-line arguments for yt-dlp.
            fetch_since_date: The cutoff date for fetching videos (inclusive).
            keep_last: Maximum number of recent playlist items to fetch.
            cookies_path: Path to cookies.txt file for authentication.

        Returns:
            What the listing reported.

        Raises:
            YtdlpApiError: If yt-dlp fails to execute or encounters an error.
        """
        resolved_url = resolved_url or source_url
        log_config: dict[str, Any] = {
            "feed_id": feed_id,
            "source_url": source_url,
            "source_type": str(source_type),
            "num_user_yt_cli_args": len(user_yt_cli_args),
        }
        if source_type != SourceType.SINGLE_VIDEO:
            if keep_last:
                log_config["keep_last"] = keep_last
            if fetch_since_date:
                log_config["fetch_since_date_day_aligned"] = fetch_since_date.strftime(
                    "%Y%m%d"
                )

        logger.debug("Fetching new downloads metadata for feed.", extra=log_config)

        handler = self._handler_selector.select(resolved_url)
        info_args = self._downloads_info_args(
            handler,
            source_type,
            user_yt_cli_args,
            fetch_since_date,
            keep_last,
            cookies_path,
        )

        logger.debug(
            "Acquiring downloads metadata.",
            extra=log_config,
        )
        downloads_result = await YtdlpCore.extract_downloads_info(
            info_args, resolved_url
        )
        if downloads_result.logs:
            logger.debug(
                "yt-dlp downloads metadata logs.",
                extra={**log_config, "ytdlp_logs": downloads_result.logs},
            )
        return downloads_result.payload

    def select_download_entries(
        self, url: str, entries: list[YtdlpInfo]
    ) -> EntrySelection:
        """Apply the source handler's own post-selection to listed entries.

        Runs no yt-dlp and makes no network request, so it works on stored
        entries as well as freshly listed ones. Today only Patreon selects:
        a post with several attachments keeps one of them.

        Args:
            url: The URL the entries were listed from; it picks the source handler.
            entries: Entries as yt-dlp printed them, in source order.

        Returns:
            The selected entries, in source order, and the ones dropped for
            another attachment of their post.
        """
        handler = self._handler_selector.select(url)
        if not isinstance(handler, PatreonHandler):
            return EntrySelection(selected=entries, duplicates={})
        selected = handler.select_post_entries(entries)
        kept_by_post = {
            handler.post_url(info): info.required("id", str) for info in selected
        }
        kept_ids = set(kept_by_post.values())
        duplicates = {
            info.required("id", str): kept_by_post.get(handler.post_url(info))
            for info in entries
            if info.required("id", str) not in kept_ids
        }
        return EntrySelection(selected=selected, duplicates=duplicates)

    async def capture_source(
        self,
        source_type: SourceType,
        fetch_url: str,
        source_args: list[str],
        limit: int,
        cookies_path: Path | None,
        listing_path: Path,
        on_entry: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> tuple[YtdlpInfo, dict[str, str]]:
        """List a source's newest ``limit`` items and extract each one in full.

        The listing is flat, which costs a request per page, so it says in
        what order the source lists its items, including the ones that fail.
        yt-dlp then extracts every listed item, which is the slow part, with
        the arguments a sync lists the source with, minus the feed's own
        selection: no ``since``, no ``keep_last`` and only ``source_args``
        from its ``yt_args``.

        Args:
            source_type: The source type of the feed.
            fetch_url: The URL a sync fetches the feed's downloads from.
            source_args: The options in the feed's ``yt_args`` that change
                what the source returns.
            limit: How many of the source's newest items to list.
            cookies_path: Cookies file for authentication, used by this
                capture alone.
            listing_path: Where to write the flat listing for yt-dlp to load.
            on_entry: Called with each extracted entry, in source order.

        Returns:
            The flat listing, and the error yt-dlp printed for each item it
            could not extract, by the item's ID.

        Raises:
            YtdlpProcessError: If the extraction failed as a whole, as when a
                signal ends it partway, rather than on some items.
            YtdlpApiError: If listing the source fails.
        """
        handler = self._handler_selector.select(fetch_url)
        list_args = self._downloads_info_args(
            handler, source_type, source_args, None, limit, cookies_path
        )
        listing = (await YtdlpCore.extract_playlist_info(list_args, fetch_url)).payload
        # A single video's listing is the video itself, already extracted.
        loadable = (
            loadable_listing(listing, listing.required("entries", list[dict[str, Any]]))
            if listing.is_collection()
            else listing.to_dict()
        )
        async with aiofiles.open(listing_path, "w", encoding="utf-8") as file:
            await file.write(json.dumps(loadable))
        extract_args = (
            self._downloads_info_args(
                handler, source_type, source_args, None, None, cookies_path
            )
            .no_clean_info_json()
            .load_info_json(listing_path)
        )
        errors = await YtdlpCore.process_info_json(extract_args, on_entry)
        return listing, errors

    async def replay_capture(
        self,
        source_type: SourceType,
        source_url: str,
        fetch_url: str,
        user_yt_cli_args: list[str],
        since: datetime | None,
        listing_path: Path,
        stored: list[YtdlpInfo],
    ) -> SourceReplay:
        """Decide what a feed's config takes from stored entries, as a sync decides it.

        yt-dlp lists the stored entries with the arguments a sync lists the
        source with, ``since`` standing where a sync's cursor stands, so it
        decides the filters, the format choice and where ``since`` ends the
        listing, offline. The handler's selection and the rules come from the
        code a sync uses. yt-dlp ignores ``--playlist-items`` on stored
        entries, so the caller applies ``keep_last`` by storing only the
        entries it lists.

        A stored entry carries every field, so yt-dlp checks the feed's
        filters and ``since`` on it before the stage at which a sync, whose
        listing gives only some fields by then, observes entries. An entry
        it drops there gets the rule a sync gives one it observes and does
        not print. When ``since`` cut the listing short, a second listing
        without match filters shows which entries pass the checks yt-dlp
        makes before ``since``, such as ``--dateafter``; the first of them
        ``since`` rejects is where the listing stopped.

        Args:
            source_type: The source type of the feed.
            source_url: The feed's ``url``.
            fetch_url: The URL the entries were listed from; it picks the
                source handler.
            user_yt_cli_args: The ``yt_args`` to test, without the options a
                replay cannot run offline.
            since: The feed's ``since``.
            listing_path: The stored listing, every entry extracted in full.
            stored: The entries the listing holds, in its order.

        Returns:
            The sightings, the entries a sync would take, and where the
            listing stopped.

        Raises:
            YtdlpProcessError: If yt-dlp failed as a whole on these
                arguments, as on a usage error or a crash, or was killed.
            YtdlpApiError: If yt-dlp is missing.
        """
        handler = self._handler_selector.select(fetch_url)
        args = self._downloads_info_args(
            handler, source_type, user_yt_cli_args, since, None, None
        ).no_clean_info_json()
        listing = (
            await YtdlpCore.replay_downloads_info(args, listing_path, fetch_url)
        ).payload
        selection = self.select_download_entries(fetch_url, listing.entries)
        # A handler parses an entry yt-dlp printed with no file extension as
        # filtered out.
        taken = {
            info.required("id", str): info
            for info in selection.selected
            if info.get("ext", str)
        }
        listed = source_type != SourceType.SINGLE_VIDEO
        cursor = since.date() if listed and since else None
        sighted = {
            sighting.download_id: sighting
            for sighting in _sightings(
                listing,
                selection,
                set(taken),
                cursor,
                cursor,
                _listing_ids(listing, [source_url, fetch_url] if listed else []),
                {},
            )
        }
        stop: str | None = None
        if listing.cancelled and cursor is not None:
            unfiltered = (
                self._downloads_info_args(
                    handler, source_type, user_yt_cli_args, None, None, None
                )
                .no_clean_info_json()
                .no_match_filters()
            )
            checked = (
                await YtdlpCore.replay_downloads_info(
                    unfiltered, listing_path, fetch_url
                )
            ).payload
            stop = next(
                (
                    info.required("id", str)
                    for info in checked.observed
                    if (uploaded := _upload_day(info)) is None or uploaded < cursor
                ),
                None,
            )
        sightings: list[Sighting] = []
        reached: set[str] = set()
        stopped_at: str | None = None
        for info in stored:
            download_id = info.required("id", str)
            if download_id in reached or stopped_at is not None:
                continue
            reached.add(download_id)
            if (sighting := sighted.pop(download_id, None)) is not None:
                sightings.append(sighting)
            else:
                sightings.append(
                    _sighting(info, _unprinted_rejection(info, None, cursor, cursor))
                )
            if download_id == stop:
                stopped_at = download_id
        sightings.extend(sighted.values())
        return SourceReplay(sightings=sightings, taken=taken, stopped_at=stopped_at)

    async def choose_download_formats(
        self,
        source_type: SourceType,
        fetch_url: str,
        user_yt_cli_args: list[str],
        media_conversion: MediaConversionPreset,
        listing_path: Path,
    ) -> dict[str, YtdlpInfo] | None:
        """Choose, offline, the format a download of each stored entry fetches.

        A download adds the conversion preset's default format to the feed's
        arguments when they give none, so the format a listing chose is not
        the one a download fetches. yt-dlp chooses again with that default,
        and with no match filters, which the entries already passed.

        Args:
            source_type: The source type of the feed.
            fetch_url: The URL the entries were listed from; it picks the
                source handler.
            user_yt_cli_args: The ``yt_args`` to test, without the options a
                replay cannot run offline.
            media_conversion: The feed's conversion preset.
            listing_path: A stored listing of only the entries to choose for,
                since the feed's arguments may stop it early, as
                ``--max-downloads`` does.

        Returns:
            Each entry with the format a download fetches, by ID; None when a
            download adds no format, so the listing's choice is a download's.

        Raises:
            YtdlpProcessError: If yt-dlp failed as a whole on these
                arguments, or was killed.
            YtdlpApiError: If yt-dlp is missing.
        """
        preset_fmt = _download_format(user_yt_cli_args, media_conversion)
        if preset_fmt is None:
            return None
        args = (
            self._downloads_info_args(
                self._handler_selector.select(fetch_url),
                source_type,
                user_yt_cli_args,
                None,
                None,
                None,
            )
            .no_clean_info_json()
            .no_match_filters()
            .format(preset_fmt)
        )
        listing = (
            await YtdlpCore.replay_downloads_info(args, listing_path, fetch_url)
        ).payload
        return {info.required("id", str): info for info in listing.entries}

    async def parse_downloads(
        self,
        feed_id: str,
        url: str,
        entries: list[YtdlpInfo],
        transcript_lang: str | None,
        transcript_source_priority: list[TranscriptSource] | None,
    ) -> tuple[list[Download], dict[str, str]]:
        """Parse selected entries into downloads, skipping ones yt-dlp filtered out.

        Parsing can reach the network: the Patreon handler probes a media URL
        with ffprobe when an entry carries no duration.

        Args:
            feed_id: The identifier for the feed.
            url: The URL the entries were listed from; it picks the source handler.
            entries: Selected entries, in source order.
            transcript_lang: Language code for transcripts (e.g., "en"). If provided,
                determines transcript_source for each download.
            transcript_source_priority: Ordered list of transcript sources to try.
                Without one, no transcript is looked up.

        Returns:
            The parsed downloads, in source order, and why each entry that
            could not be parsed failed, by ID.
        """
        handler = self._handler_selector.select(url)
        parsed_downloads: list[Download] = []
        unreadable: dict[str, str] = {}
        for ytdlp_info in entries:
            try:
                download = await handler.extract_download_metadata(
                    feed_id,
                    ytdlp_info,
                    transcript_lang,
                    transcript_source_priority,
                )
            except YtdlpDownloadFilteredOutError:
                # Video was filtered out by yt-dlp, skip it
                logger.debug(
                    "Video filtered out by yt-dlp, skipping.",
                    extra={"feed_id": feed_id},
                )
            except YtdlpDataError as e:
                download_id = ytdlp_info.required("id", str)
                logger.warning(
                    "Could not read an entry, skipping it.",
                    extra={"feed_id": feed_id, "download_id": download_id},
                    exc_info=e,
                )
                unreadable[download_id] = describe_error(e)
            else:
                parsed_downloads.append(download)
        return parsed_downloads, unreadable

    async def fetch_source(
        self,
        feed_id: str,
        source_type: SourceType,
        source_url: str,
        resolved_url: str | None,
        user_yt_cli_args: list[str],
        fetch_since_date: datetime | None,
        since: datetime | None,
        keep_last: int | None,
        transcript_lang: str | None,
        transcript_source_priority: list[TranscriptSource] | None,
        cookies_path: Path | None,
    ) -> SourceFetch:
        """Fetch a feed's downloads from its source, and what the source showed.

        Lists the source with :meth:`extract_download_entries`, applies the
        handler's post-selection with :meth:`select_download_entries`, and
        parses the result with :meth:`parse_downloads`. Every entry the
        listing showed becomes a sighting, with the rule that kept the sync
        from taking it when it was not taken.

        Args:
            feed_id: The identifier for the feed.
            source_type: The source type of the feed.
            source_url: The original source URL from configuration.
            resolved_url: The resolved URL to fetch from.
            user_yt_cli_args: User-configured command-line arguments for yt-dlp.
            fetch_since_date: The sync cursor: the cutoff date for fetching
                videos (inclusive).
            since: The feed's ``since``, which names the rule when an entry
                older than the cursor is also older than it.
            keep_last: Maximum number of recent playlist items to fetch.
            transcript_lang: Language code for transcripts (e.g., "en"). If provided,
                determines transcript_source for each download.
            transcript_source_priority: Ordered list of transcript sources to try.
                Without one, no transcript is looked up.
            cookies_path: Path to cookies.txt file for authentication.

        Returns:
            The parsed downloads and the sightings, both in source order.

        Raises:
            YtdlpApiError: If yt-dlp fails to execute, or could not list the
                whole source, so entries may be missing.
            YtdlpDataError: If a single video's metadata cannot be read.
        """
        resolved_url = resolved_url or source_url
        listing = await self.extract_download_entries(
            feed_id,
            source_type,
            source_url,
            resolved_url,
            user_yt_cli_args,
            fetch_since_date,
            keep_last,
            cookies_path,
        )
        listing_ids: set[str | None] = (
            set()
            if source_type == SourceType.SINGLE_VIDEO
            else _listing_ids(listing, [source_url, resolved_url])
        )
        for listing_id, error in listing.errors.items():
            if listing_id in listing_ids:
                raise YtdlpApiError(
                    f"yt-dlp could not list the whole source: {error}",
                    feed_id=feed_id,
                    url=resolved_url,
                )
        selection = self.select_download_entries(resolved_url, listing.entries)
        parsed_downloads, unreadable = await self.parse_downloads(
            feed_id,
            resolved_url,
            selection.selected,
            transcript_lang,
            transcript_source_priority,
        )
        if source_type == SourceType.SINGLE_VIDEO and not parsed_downloads:
            for download_id, error in unreadable.items():
                raise YtdlpDataError(error, feed_id=feed_id, download_id=download_id)
        cursor_applied = source_type != SourceType.SINGLE_VIDEO and fetch_since_date
        sightings = _sightings(
            listing,
            selection,
            {download.id for download in parsed_downloads},
            fetch_since_date.date() if cursor_applied and fetch_since_date else None,
            since.date() if since else None,
            listing_ids,
            unreadable,
        )

        logger.debug(
            "Successfully processed downloads metadata.",
            extra={
                "feed_id": feed_id,
                "fetch_url": resolved_url,
                "source_url": source_url,
                "num_downloads_identified": len(parsed_downloads),
                "num_entries_seen": len(sightings),
            },
        )
        return SourceFetch(
            downloads=parsed_downloads,
            sightings=sightings,
            truncated=listing.truncated,
        )

    async def fetch_new_downloads_metadata(
        self,
        feed_id: str,
        source_type: SourceType,
        source_url: str,
        resolved_url: str | None,
        user_yt_cli_args: list[str],
        fetch_since_date: datetime | None = None,
        keep_last: int | None = None,
        transcript_lang: str | None = None,
        transcript_source_priority: list[TranscriptSource] | None = None,
        cookies_path: Path | None = None,
    ) -> list[Download]:
        """Get download metadata for enqueuing. Does not retrieve playlist metadata.

        :meth:`fetch_source` without the sightings, for callers that record
        no history of the source.

        Args:
            feed_id: The identifier for the feed.
            source_type: The source type of the feed.
            source_url: The original source URL from configuration.
            resolved_url: The resolved URL to fetch from.
            user_yt_cli_args: User-configured command-line arguments for yt-dlp.
            fetch_since_date: The cutoff date for fetching videos (inclusive).
            keep_last: Maximum number of recent playlist items to fetch.
            transcript_lang: Language code for transcripts (e.g., "en"). If provided,
                determines transcript_source for each download.
            transcript_source_priority: Ordered list of transcript sources to try.
                Without one, no transcript is looked up.
            cookies_path: Path to cookies.txt file for authentication.

        Returns:
            A list of Download objects. Empty list if no downloads are found.

        Raises:
            YtdlpApiError: If yt-dlp fails to execute or encounters an error.
        """
        fetched = await self.fetch_source(
            feed_id,
            source_type,
            source_url,
            resolved_url,
            user_yt_cli_args,
            fetch_since_date,
            None,
            keep_last,
            transcript_lang,
            transcript_source_priority,
            cookies_path,
        )
        return fetched.downloads

    async def _find_and_normalize_transcript(
        self,
        feed_id: str,
        download_id: str,
        transcript_lang: str,
    ) -> Path | None:
        """Find transcript file and normalize its name and cue layout.

        yt-dlp creates files with platform-specific language code casing
        (e.g., Twitter uses "EN", YouTube uses "en"). Find matches
        regardless of casing, then normalizes to lowercase. Multi-line cues
        are flattened to one line each.

        Args:
            feed_id: The feed identifier.
            download_id: The download identifier.
            transcript_lang: Expected language code (e.g., "en").

        Returns:
            Path to the normalized transcript file if found, None otherwise.
        """
        transcripts_dir = await self._paths.feed_transcripts_dir(feed_id)
        expected_filename = f"{download_id}.{transcript_lang.lower()}.vtt"
        expected_path = transcripts_dir / expected_filename

        pattern = f"{download_id}.{transcript_lang}.vtt"
        actual_path = next(transcripts_dir.glob(pattern, case_sensitive=False), None)

        if actual_path is None:
            return None
        if actual_path.name != expected_filename:
            await aiofiles.os.rename(actual_path, expected_path)
            logger.debug(
                "Renamed transcript file to normalize language code.",
                extra={
                    "feed_id": feed_id,
                    "download_id": download_id,
                    "original_name": actual_path.name,
                    "normalized_name": expected_filename,
                },
            )
        async with aiofiles.open(expected_path, encoding="utf-8") as f:
            content = await f.read()
        async with aiofiles.open(expected_path, "w", encoding="utf-8") as f:
            await f.write(flatten_cues(content))
        return expected_path

    async def download_transcript_only(
        self,
        download: Download,
        transcript_lang: str,
        transcript_source: TranscriptSource,
        cookies_path: Path | None = None,
    ) -> str | None:
        """Download only the transcript for an existing media file.

        Used after a media download, and for backfilling transcripts on media
        that is already downloaded. The caller determines transcript_source.

        Delegates to the appropriate handler's download_transcript() method,
        which uses the best approach for each source:
        - YouTube: Uses youtube-transcript-api for clean VTT output
        - Others: Uses yt-dlp subtitle download

        Args:
            download: The Download to fetch the transcript for.
            transcript_lang: Language code for subtitles (e.g., "en").
            transcript_source: Source type (creator or auto-generated) determined by caller.
            cookies_path: Path to cookies.txt file for authentication, or None.

        Returns:
            Extension string ("vtt") if transcript was downloaded, None otherwise.
        """
        feed_id = download.feed_id
        await self._paths.feed_transcripts_dir(feed_id)
        output_path = await self._paths.transcript_path(
            feed_id, download.id, transcript_lang, "vtt"
        )

        log_params: dict[str, Any] = {
            "feed_id": feed_id,
            "download_id": download.id,
            "source_url": download.source_url,
            "transcript_lang": transcript_lang,
            "transcript_source": str(transcript_source),
        }

        logger.debug("Requesting transcript-only download.", extra=log_params)

        handler = self._handler_selector.select(download.source_url)
        success = await handler.download_transcript(
            download=download,
            transcript_lang=transcript_lang,
            transcript_source=transcript_source,
            output_path=output_path,
            cookies_path=cookies_path,
        )

        if not success:
            logger.debug(
                "Handler reported transcript download failed or unavailable.",
                extra=log_params,
            )
            return None

        # Verify file exists and normalize language code casing if needed
        transcript_path = await self._find_and_normalize_transcript(
            feed_id, download.id, transcript_lang
        )
        if transcript_path:
            logger.debug(
                "Transcript downloaded successfully.",
                extra={
                    **log_params,
                    "transcript_ext": "vtt",
                },
            )
            return "vtt"

        logger.debug(
            "Transcript file not found after download attempt.",
            extra=log_params,
        )
        return None

    async def _handle_corrupt_download_file(
        self,
        download: Download,
        downloaded_file: Path,
        reason: str,
        download_logs: str,
    ) -> YtdlpApiError:
        """Delete a corrupt download file and return a `YtdlpApiError`.

        Attempts to remove the corrupt file from disk and logs the operation.
        Returns a `YtdlpApiError` with diagnostic context after attempting cleanup.

        Args:
            download: The `Download` object associated with the corrupt file.
            downloaded_file: Path to the corrupt file to be deleted.
            reason: Human-readable explanation of why the file is considered corrupt.
            download_logs: Combined stdout/stderr logs from the yt-dlp download attempt.

        Returns:
            YtdlpApiError: Exception to be raised by the caller.
        """
        log_params = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "downloaded_file_path": str(downloaded_file),
        }
        try:
            await aiofiles.os.remove(downloaded_file)
        except FileNotFoundError as cleanup_err:
            logger.debug(
                "Corrupt download file missing during cleanup.",
                extra=log_params,
                exc_info=cleanup_err,
            )
        except OSError as cleanup_err:
            logger.warning(
                "Failed to delete corrupt download file.",
                extra=log_params,
                exc_info=cleanup_err,
            )
        else:
            logger.debug("Deleted corrupt download file.", extra=log_params)

        return YtdlpApiError(
            message=reason,
            feed_id=download.feed_id,
            download_id=download.id,
            url=download.source_url,
            logs=download_logs,
        )

    async def _verify_download_file_integrity(
        self,
        download: Download,
        downloaded_file: Path,
        download_logs: str,
    ) -> None:
        """Verify that a downloaded media file is valid and uncorrupted.

        Uses `ffprobe` to probe the file and extract duration. If the file cannot
        be read or reports a non-positive duration, it is considered corrupt and
        will be quarantined (deleted) with a `YtdlpApiError` raised.

        Args:
            download: The `Download` object associated with the file.
            downloaded_file: Path to the downloaded media file to verify.
            download_logs: Combined stdout/stderr logs from the yt-dlp download attempt.

        Raises:
            YtdlpApiError: If the file fails integrity checks (via `_handle_corrupt_download_file`).
        """
        try:
            duration = await self._ffprobe.get_duration_seconds_from_file(
                downloaded_file
            )
        except (FFProbeError, FileNotFoundError) as e:
            raise await self._handle_corrupt_download_file(
                download,
                downloaded_file,
                "Downloaded file is corrupt (ffprobe failed to read media).",
                download_logs,
            ) from e

        if duration <= 0:
            raise await self._handle_corrupt_download_file(
                download,
                downloaded_file,
                "Downloaded file is corrupt (ffprobe reported non-positive duration).",
                download_logs,
            )

    async def download_media_to_file(
        self,
        download: Download,
        user_yt_cli_args: list[str],
        target_dir: Path,
        cookies_path: Path | None = None,
        media_conversion: MediaConversionPreset = MediaConversionPreset.OFF,
    ) -> DownloadedMedia:
        """Download the media for a given Download into ``target_dir``.

        The episode thumbnail goes straight to the feed's image directory.

        Args:
            download: The Download object containing metadata.
            user_yt_cli_args: User-provided yt-dlp CLI arguments for this feed.
            target_dir: An empty directory of this download's own; the media
                file lands in it and yt-dlp's partial files under it.
            cookies_path: Path to cookies.txt file for authentication, or None if not needed.
            media_conversion: Conversion preset used to select a smart default format when no -f is given.

        Returns:
            DownloadedMedia containing the file path and execution logs.

        Raises:
            YtdlpApiError: If the download fails or the downloaded file is not found.
        """
        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "download_target_dir": str(target_dir),
            "source_url": download.source_url,
        }

        logger.debug(
            "Requesting media download via yt-dlp.",
            extra=log_params,
        )

        # Inline download options
        thumbnails_dir = await self._paths.download_images_dir(download.feed_id)
        download_args = (
            YtdlpArgs(user_yt_cli_args)
            .convert_thumbnails("jpg")
            .write_thumbnail()
            .paths_thumbnail(thumbnails_dir)
            .output_thumbnail(f"{download.id}.%(ext)s")
            # For single posts that are playlist items (e.g., multi-attachment Patreon posts)
            .paths_pl_thumbnail(thumbnails_dir)
            .output_pl_thumbnail(f"{download.id}.%(ext)s")
            .output(f"{download.id}.%(ext)s")
            .paths_temp(target_dir / "partial")
            .paths_home(target_dir)
        )

        if preset_fmt := _download_format(user_yt_cli_args, media_conversion):
            download_args = download_args.format(preset_fmt)

        download_args = self._pot_extractor_args(download_args)

        if cookies_path:
            download_args = download_args.cookies(cookies_path)

        handler = self._handler_selector.select(download.source_url)
        download_args = self._apply_youtube_cookie_args(
            download_args, handler, user_yt_cli_args, cookies_path
        )
        download_args = handler.prepare_media_download_args(
            download_args,
            download,
        )

        url_to_download = download.source_url

        download_logs = await YtdlpCore.download(download_args, url_to_download)

        downloaded_files = list(
            await aiofiles.os.wrap(target_dir.glob)(f"{download.id}.*")
        )

        if not downloaded_files:
            raise YtdlpApiError(
                message="Downloaded file not found after attempted download. yt-dlp might have filtered.",
                feed_id=download.feed_id,
                download_id=download.id,
                url=url_to_download,
            )
        if len(downloaded_files) > 1:
            logger.warning(
                "Multiple files found after attempting download. Using the first one.",
                extra={
                    **log_params,
                    "files_found": [str(f) for f in downloaded_files],
                },
            )

        downloaded_file = downloaded_files[0]

        if not await aiofiles.os.path.isfile(downloaded_file):
            raise YtdlpApiError(
                message="Downloaded file is invalid (not a file).",
                feed_id=download.feed_id,
                download_id=download.id,
                url=url_to_download,
            )

        await self._verify_download_file_integrity(
            download,
            downloaded_file,
            download_logs,
        )

        logger.debug(
            "Download complete.",
            extra={
                **log_params,
                "file_path": str(downloaded_file),
            },
        )

        return DownloadedMedia(
            file_path=downloaded_file,
            logs=download_logs,
        )
