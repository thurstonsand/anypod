"""High-level wrapper for yt-dlp operations.

This module provides the YtdlpWrapper class that orchestrates yt-dlp operations
for metadata fetching and media downloading, integrating with source-specific
handlers for different platforms.
"""

from datetime import datetime, timedelta
import logging
from pathlib import Path
from typing import Any

import aiofiles
import aiofiles.os

from ..config.types import MediaConversionPreset
from ..db.app_state_db import AppStateDatabase
from ..db.types import Download, Feed, SourceType, TranscriptSource
from ..exceptions import (
    FFmpegError,
    FFProbeError,
    FileOperationError,
    YtdlpApiError,
    YtdlpDownloadFilteredOutError,
)
from ..ffmpeg import FFmpeg
from ..ffprobe import FFProbe
from ..media_processor import default_format_for_preset
from ..path_manager import PathManager
from .core import YtdlpArgs, YtdlpCore, YtdlpInfo
from .handlers import HandlerSelector, PatreonHandler, YoutubeHandler
from .handlers.base_handler import SourceHandlerBase
from .types import DownloadedMedia

logger = logging.getLogger(__name__)


def _flatten_vtt_cues(vtt: str) -> str:
    """Join each cue's text lines into one line.

    Podcast apps render every line break inside a cue as a paragraph break,
    which splits sentences mid-phrase. Header, NOTE, and STYLE blocks have no
    timing line and are left unchanged.

    Args:
        vtt: WebVTT file content.

    Returns:
        The content with every cue's payload on a single line.
    """
    normalized = vtt.replace("\r\n", "\n")
    body = normalized.rstrip("\n")
    blocks = body.split("\n\n")
    flattened: list[str] = []
    for block in blocks:
        lines = block.split("\n")
        timing_idx = next((i for i, line in enumerate(lines) if "-->" in line), None)
        if timing_idx is None:
            flattened.append(block)
            continue
        text = " ".join(
            line.strip() for line in lines[timing_idx + 1 :] if line.strip()
        )
        flattened.append("\n".join([*lines[: timing_idx + 1], text]))
    return "\n\n".join(flattened) + normalized[len(body) :]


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

    async def _prepare_download_dir(self, feed_id: str) -> tuple[Path, Path]:
        try:
            feed_temp_path = await self._paths.feed_tmp_dir(feed_id)
            feed_data_path = await self._paths.feed_data_dir(feed_id)
        except ValueError as e:
            raise YtdlpApiError(
                message="Invalid feed identifier for yt-dlp paths.",
                feed_id=feed_id,
            ) from e
        except FileOperationError as e:
            raise YtdlpApiError(
                message="Failed to create directories for yt-dlp paths.",
                feed_id=feed_id,
            ) from e

        return feed_temp_path, feed_data_path

    def _match_filter_since_date(self, since_date: datetime) -> str:
        """Create break-match-filters expression for date filtering.

        Args:
            since_date: The datetime to filter from.

        Returns:
            Filter expression in the format "upload_date >= YYYYMMDD".
        """
        date_str = since_date.strftime("%Y%m%d")
        return f"upload_date >= {date_str}"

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
            A Feed object with extracted metadata.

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

        logger.debug("Fetching playlist metadata for feed.", extra=log_config)

        info_args = YtdlpArgs(user_yt_cli_args)
        info_args = self._pot_extractor_args(info_args)
        if cookies_path:
            info_args = info_args.cookies(cookies_path)

        handler = self._handler_selector.select(resolved_url)
        info_args = self._apply_youtube_cookie_args(
            info_args, handler, user_yt_cli_args, cookies_path
        )
        info_args = handler.prepare_playlist_info_args(info_args)

        logger.debug(
            "Acquiring playlist metadata.",
            extra=log_config,
        )
        playlist_result = await YtdlpCore.extract_playlist_info(info_args, resolved_url)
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
        thumb_args = handler.prepare_thumbnail_args(thumb_args)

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
        thumb_args = handler.prepare_thumbnail_args(thumb_args)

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
        single video.

        Args:
            handler: The source handler for the URL being listed.
            source_type: The source type of the feed.
            user_yt_cli_args: User-configured command-line arguments for yt-dlp.
            fetch_since_date: The cutoff date for fetching videos (inclusive).
            keep_last: Maximum number of recent playlist items to fetch.
            cookies_path: Path to cookies.txt file for authentication.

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
                date_filter_expr = self._match_filter_since_date(fetch_since_date)
                info_args.break_match_filters(date_filter_expr)

        if cookies_path:
            info_args = info_args.cookies(cookies_path)

        info_args = self._apply_youtube_cookie_args(
            info_args, handler, user_yt_cli_args, cookies_path
        )
        return handler.prepare_downloads_info_args(info_args)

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
    ) -> list[YtdlpInfo]:
        """List a feed's entries from its source with yt-dlp.

        This is the step that reaches the network. yt-dlp applies the feed's
        arguments, ``keep_last`` and the sync cursor while it lists, so the
        returned entries are the ones those select, before the source
        handler's own post-selection in :meth:`select_download_entries`.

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
            The entries yt-dlp printed, in source order.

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
        self,
        url: str,
        entries: list[YtdlpInfo],
        prefer_audio: bool,
    ) -> list[YtdlpInfo]:
        """Apply the source handler's own post-selection to listed entries.

        Runs no yt-dlp and makes no network request, so it works on stored
        entries as well as freshly listed ones. Today only Patreon selects:
        a post with several attachments keeps one of them.

        Args:
            url: The URL the entries were listed from; it picks the source handler.
            entries: Entries as yt-dlp printed them, in source order.
            prefer_audio: Prefer audio attachment over video on multi-attachment
                sources (currently Patreon).

        Returns:
            The selected entries, in source order.
        """
        handler = self._handler_selector.select(url)
        if isinstance(handler, PatreonHandler):
            return handler.select_post_entries(entries, prefer_audio=prefer_audio)
        return entries

    async def parse_downloads(
        self,
        feed_id: str,
        url: str,
        entries: list[YtdlpInfo],
        transcript_lang: str | None,
        transcript_source_priority: list[TranscriptSource] | None,
    ) -> list[Download]:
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
                Defaults to [CREATOR, AUTO] if not provided.

        Returns:
            The parsed downloads, in source order.
        """
        handler = self._handler_selector.select(url)
        parsed_downloads: list[Download] = []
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
            else:
                parsed_downloads.append(download)
        return parsed_downloads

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
        *,
        prefer_audio: bool = False,
    ) -> list[Download]:
        """Get download metadata for enqueuing. Does not retrieve playlist metadata.

        Lists the source with :meth:`extract_download_entries`, applies the
        handler's post-selection with :meth:`select_download_entries`, and
        parses the result with :meth:`parse_downloads`.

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
                Defaults to [CREATOR, AUTO] if not provided.
            cookies_path: Path to cookies.txt file for authentication.
            prefer_audio: Prefer audio attachment over video on multi-attachment
                sources (currently Patreon).

        Returns:
            A list of Download objects. Empty list if no downloads are found.

        Raises:
            YtdlpApiError: If yt-dlp fails to execute or encounters an error.
        """
        resolved_url = resolved_url or source_url
        entries = await self.extract_download_entries(
            feed_id,
            source_type,
            source_url,
            resolved_url,
            user_yt_cli_args,
            fetch_since_date,
            keep_last,
            cookies_path,
        )
        selected = self.select_download_entries(resolved_url, entries, prefer_audio)
        if not selected:
            logger.debug(
                "No new downloads found.",
                extra={
                    "feed_id": feed_id,
                    "source_url": source_url,
                    "source_type": str(source_type),
                },
            )
            return []

        parsed_downloads = await self.parse_downloads(
            feed_id,
            resolved_url,
            selected,
            transcript_lang,
            transcript_source_priority,
        )

        logger.debug(
            "Successfully processed downloads metadata.",
            extra={
                "feed_id": feed_id,
                "fetch_url": resolved_url,
                "source_url": source_url,
                "num_downloads_identified": len(parsed_downloads),
            },
        )

        return parsed_downloads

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
            await f.write(_flatten_vtt_cues(content))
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
        cookies_path: Path | None = None,
        media_conversion: MediaConversionPreset = MediaConversionPreset.OFF,
        prefer_audio: bool = False,
    ) -> DownloadedMedia:
        """Download the media for a given Download to a target directory.

        yt-dlp will place the final file in a feed-specific subdirectory within
        the application's configured data directory, along with the episode thumbnail.

        Args:
            download: The Download object containing metadata.
            user_yt_cli_args: User-provided yt-dlp CLI arguments for this feed.
            cookies_path: Path to cookies.txt file for authentication, or None if not needed.
            media_conversion: Conversion preset used to select a smart default format when no -f is given.
            prefer_audio: Whether to prefer audio-only streams when choosing a default format.

        Returns:
            DownloadedMedia containing the file path and execution logs.

        Raises:
            YtdlpApiError: If the download fails or the downloaded file is not found.
        """
        download_temp_dir, download_data_dir = await self._prepare_download_dir(
            download.feed_id
        )

        log_params: dict[str, Any] = {
            "feed_id": download.feed_id,
            "download_id": download.id,
            "download_target_dir": str(download_data_dir),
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
            .paths_temp(download_temp_dir)
            .paths_home(download_data_dir)
        )

        if not YtdlpArgs.has_format_arg(user_yt_cli_args):
            preset_fmt = default_format_for_preset(
                media_conversion, prefer_audio=prefer_audio
            )
            if preset_fmt:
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

        # A file left by an earlier download of this item, such as one a retry
        # is replacing, would make yt-dlp skip the download or be found below in
        # place of the new file when its extension differs. It is set aside, and
        # put back if the new download fails, so a failed retry keeps it.
        set_aside = [
            (earlier_file, download_temp_dir / f"{earlier_file.name}.earlier")
            for earlier_file in await aiofiles.os.wrap(download_data_dir.glob)(
                f"{download.id}.*"
            )
        ]
        for earlier_file, aside in set_aside:
            await aiofiles.os.replace(earlier_file, aside)
        try:
            download_logs = await YtdlpCore.download(download_args, url_to_download)

            downloaded_files = list(
                await aiofiles.os.wrap(download_data_dir.glob)(f"{download.id}.*")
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

            # Use aiofiles.os.stat for file size check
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
        except BaseException:
            for earlier_file, aside in set_aside:
                await aiofiles.os.replace(aside, earlier_file)
            raise
        for _, aside in set_aside:
            await aiofiles.os.remove(aside)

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
