"""The source that mirrors a plain podcast feed: anypod reads the RSS and fetches each file itself.

No yt-dlp runs for a podcast feed. Every read of the feed is one GET of its
``url``, sending back the validators its host gave for the copy anypod
holds, so an unchanged feed costs a 304. That copy lives in memory, one per
feed, so a restart costs one full fetch. An episode's file address is never
stored: a download, a transcript and a refresh read the feed again and find
the episode by its ID, so an address that expires, as on a paid feed, is
still fresh when it is fetched. Each file is fetched with one GET of the
address the feed publishes, following its redirects, measurement prefixes
included. An episode's chapters file is read the same way, live, whenever
its chapters are written, and never stored.
"""

import codecs
from dataclasses import dataclass
from datetime import UTC, datetime
import logging
from pathlib import Path
from typing import Any

import aiofiles
import aiofiles.os
import httpx

from ..chapters.description import CreatorChapter
from ..config import FeedConfig
from ..db.types import (
    Download,
    DownloadStatus,
    Feed,
    Rejection,
    RejectionRule,
    Sighting,
    SourceType,
    TranscriptSource,
)
from ..exceptions import FFmpegError, FFProbeError, SourceFetchError
from ..ffmpeg import FFmpeg
from ..ffprobe import FFProbe
from ..mimetypes import mimetypes
from ..path_manager import PathManager
from ..sources import DownloadedMedia, SourceFetch
from ..transcripts.webvtt import flatten_cues, srt_to_webvtt
from .document import PodcastDocument, PodcastEpisode, parse_chapters, parse_feed

logger = logging.getLogger(__name__)

# Fetched audio is stored byte for byte, so ask the host not to compress it.
_FILE_HEADERS = {"Accept-Encoding": "identity"}


async def _read_markup(response: httpx.Response) -> bytes | None:
    """Read a response whole when it starts as markup, or stop at once and return None.

    Its first byte after any byte order mark and white space decides, so a
    media file or an endless stream is not read on.
    """
    chunks: list[bytes] = []
    decided = False
    async for chunk in response.aiter_bytes():
        chunks.append(chunk)
        if decided:
            continue
        received = b"".join(chunks)
        head = received.removeprefix(codecs.BOM_UTF8).lstrip()
        if not head or codecs.BOM_UTF8.startswith(received):
            continue
        if not head.startswith(b"<"):
            return None
        decided = True
    return b"".join(chunks)


@dataclass(frozen=True, slots=True)
class _HeldCopy:
    """The last copy of a feed anypod read, with the validators its host gave.

    Attributes:
        url: The URL it was read from.
        etag: The host's ``ETag``, if it gave one.
        last_modified: The host's ``Last-Modified``, if it gave one.
        document: The feed as read.
    """

    url: str
    etag: str | None
    last_modified: str | None
    document: PodcastDocument


class PodcastSource:
    """A feed source that reads a podcast feed's RSS and fetches its files over HTTP.

    Attributes:
        _client: Sends every request, with anypod's User-Agent.
        _paths: Where artwork and transcripts go.
        _ffprobe: Tells whether fetched artwork is already JPG.
        _ffmpeg: Converts artwork that is not.
        _copies: The last copy of each feed read, by feed ID.
    """

    def __init__(
        self,
        client: httpx.AsyncClient,
        paths: PathManager,
        ffprobe: FFProbe,
        ffmpeg: FFmpeg,
    ) -> None:
        self._client = client
        self._paths = paths
        self._ffprobe = ffprobe
        self._ffmpeg = ffmpeg
        self._copies: dict[str, _HeldCopy] = {}

    def _hold(
        self,
        feed_id: str,
        url: str,
        response: httpx.Response,
        document: PodcastDocument,
    ) -> None:
        """Hold a copy just read, with its host's validators."""
        self._copies[feed_id] = _HeldCopy(
            url=url,
            etag=response.headers.get("ETag"),
            last_modified=response.headers.get("Last-Modified"),
            document=document,
        )

    def _parse(
        self, feed_id: str, url: str, response: httpx.Response, content: bytes
    ) -> PodcastDocument | None:
        """Parse a feed read from ``url``, resolving its URLs against where it was read from.

        Logs how many items were dropped for having no date that reads.
        """
        document = parse_feed(content, str(response.url))
        if document is not None and document.undated:
            logger.warning(
                "Podcast feed items without a readable date were dropped.",
                extra={"feed_id": feed_id, "url": url, "dropped": document.undated},
            )
        return document

    async def is_podcast_feed(self, feed_id: str, url: str) -> bool:
        """Fetch a feed's ``url`` once and tell whether it is a podcast feed.

        It is when the response is RSS with at least one dated ``item`` that
        has an ``enclosure``. A podcast feed's copy is held, so the next read
        of it sends the host's validators. A response that answers with any
        other error, is audio or video, or does not start as markup is not
        a podcast feed, and its body is not read on; a podcast feed is read
        whole.

        Args:
            feed_id: The feed identifier.
            url: The feed's ``url``.

        Returns:
            Whether the URL holds a podcast feed.

        Raises:
            SourceFetchError: If the URL cannot be fetched, or answers with a
                server error or 429, so discovery is tried again later.
        """
        log_params = {"feed_id": feed_id, "url": url}
        try:
            async with self._client.stream("GET", url) as response:
                status = response.status_code
                if status >= 500 or status == 429:
                    raise SourceFetchError(
                        f"The podcast feed answered HTTP {status}.",
                        feed_id=feed_id,
                        url=url,
                    )
                content_type = response.headers.get("Content-Type", "").lower()
                content = (
                    await _read_markup(response)
                    if response.is_success
                    and not content_type.startswith(("audio/", "video/"))
                    else None
                )
        except httpx.InvalidURL as e:
            logger.debug(
                "URL cannot be requested, so it is not a podcast feed.",
                extra=log_params,
                exc_info=e,
            )
            return False
        except httpx.HTTPError as e:
            raise SourceFetchError(
                "The podcast feed could not be fetched.", feed_id=feed_id, url=url
            ) from e
        document = (
            self._parse(feed_id, url, response, content)
            if content is not None
            else None
        )
        if document is None or not document.episodes:
            logger.debug(
                "URL does not hold a podcast feed.",
                extra={
                    **log_params,
                    "status_code": status,
                    "content_type": content_type,
                },
            )
            return False
        self._hold(feed_id, url, response, document)
        return True

    async def _read(self, feed_id: str, url: str) -> PodcastDocument:
        """Read a feed, sending the validators of the copy held.

        Raises:
            SourceFetchError: If the feed cannot be fetched, answers with an
                error, or is not RSS.
        """
        held = self._copies.get(feed_id)
        headers: dict[str, str] = {}
        if held is not None and held.url == url:
            if held.etag is not None:
                headers["If-None-Match"] = held.etag
            if held.last_modified is not None:
                headers["If-Modified-Since"] = held.last_modified
        log_params = {"feed_id": feed_id, "url": url, "conditional": bool(headers)}
        try:
            response = await self._client.get(url, headers=headers)
        except (httpx.HTTPError, httpx.InvalidURL) as e:
            raise SourceFetchError(
                "The podcast feed could not be fetched.", feed_id=feed_id, url=url
            ) from e
        if held is not None and headers and response.status_code == 304:
            logger.debug("Podcast feed is unchanged.", extra=log_params)
            return held.document
        if not response.is_success:
            raise SourceFetchError(
                f"The podcast feed answered HTTP {response.status_code}.",
                feed_id=feed_id,
                url=url,
            )
        document = self._parse(feed_id, url, response, response.content)
        if document is None:
            raise SourceFetchError(
                "The podcast feed is not RSS.", feed_id=feed_id, url=url
            )
        self._hold(feed_id, url, response, document)
        logger.debug(
            "Podcast feed read.",
            extra={**log_params, "episodes": len(document.episodes)},
        )
        return document

    async def _listed_episode(
        self, feed_config: FeedConfig, download: Download
    ) -> PodcastEpisode:
        """Read the feed again and find an episode in it.

        Raises:
            SourceFetchError: If the feed cannot be read, or no longer lists
                the episode.
        """
        assert feed_config.url is not None  # A podcast feed has a url
        document = await self._read(download.feed_id, feed_config.url)
        episode = document.episode(download.id)
        if episode is None:
            raise SourceFetchError(
                "The feed no longer lists this episode.",
                feed_id=download.feed_id,
                download_id=download.id,
                url=feed_config.url,
            )
        return episode

    async def _fetch_to_file(
        self, url: str, target: Path, what: str, log_params: dict[str, Any]
    ) -> str:
        """Fetch a file with one GET, following redirects, into ``target``.

        Args:
            url: The file's address.
            target: Where to write it.
            what: What the file is, to start a failure's message, such as
                ``The episode's file``.
            log_params: Context for the failure.

        Returns:
            Each request of the fetch and its status, one per line.

        Raises:
            SourceFetchError: If the file cannot be fetched or written, or
                answers with an error.
        """
        try:
            async with self._client.stream(
                "GET", url, headers=_FILE_HEADERS
            ) as response:
                chain = "\n".join(
                    f"GET {hop.request.url} -> {hop.status_code}"
                    for hop in (*response.history, response)
                )
                if not response.is_success:
                    raise SourceFetchError(
                        f"{what} answered HTTP {response.status_code}.",
                        url=url,
                        logs=chain,
                        **log_params,
                    )
                async with aiofiles.open(target, "wb") as file:
                    async for chunk in response.aiter_bytes():
                        await file.write(chunk)
        except (httpx.HTTPError, httpx.InvalidURL, OSError) as e:
            raise SourceFetchError(
                f"{what} could not be fetched.", url=url, **log_params
            ) from e
        return chain

    async def _store_artwork(
        self, feed_id: str, url: str, target: Path, log_params: dict[str, Any]
    ) -> None:
        """Fetch artwork and store it at ``target`` as JPG, converting it when it is not.

        Raises:
            SourceFetchError: If it cannot be fetched or stored as JPG.
        """
        fetched = await self._paths.tmp_file(feed_id)
        try:
            await self._fetch_to_file(url, fetched, "The artwork", log_params)
            if await self._ffprobe.is_jpg_file(fetched):
                await aiofiles.os.replace(fetched, target)
            else:
                await self._ffmpeg.convert_image_to_jpg(fetched, target)
        except (FFProbeError, FFmpegError, OSError) as e:
            raise SourceFetchError(
                "The artwork could not be stored as JPG.", url=url, **log_params
            ) from e
        finally:
            fetched.unlink(missing_ok=True)

    def _download(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        document: PodcastDocument,
        episode: PodcastEpisode,
    ) -> Download | None:
        """Turn an episode into a download, or None when its file has no known extension.

        Its ``source_url`` is the episode's page, else the show's, else
        anypod's own feed: never the feed's ``url``, which may be a secret.

        The feed's duration and length are what the RSS states, or the
        generic handler's one-second and one-byte stand-ins when it states
        none; the downloader replaces both with the file's own.
        """
        ext = episode.file_ext
        if ext is None:
            logger.warning(
                "Podcast episode's file has no extension anypod knows; skipping it.",
                extra={
                    "feed_id": feed_id,
                    "download_id": episode.download_id,
                    "file_url": episode.file_url,
                    "file_type": episode.file_type,
                },
            )
            return None
        lang = feed_config.transcript_lang
        priority = feed_config.transcript_source_priority or []
        transcript_source = (
            TranscriptSource.CREATOR
            if lang is not None
            and TranscriptSource.CREATOR in priority
            and episode.transcript(lang) is not None
            else TranscriptSource.NOT_AVAILABLE
        )
        return Download(
            feed_id=feed_id,
            id=episode.download_id,
            source_url=episode.link or document.link or self._paths.feed_url(feed_id),
            title=episode.title,
            published=episode.published,
            ext=ext,
            mime_type=episode.file_type
            or mimetypes.guess_type(f"file.{ext}")[0]
            or "application/octet-stream",
            filesize=episode.file_length or 1,
            duration=episode.duration or 1,
            status=DownloadStatus.QUEUED,
            remote_thumbnail_url=episode.image_url,
            description=episode.description,
            uploader=episode.author,
            episode_type=episode.episode_type,
            season=episode.season,
            episode_number=episode.episode_number,
            transcript_source=transcript_source,
        )

    async def fetch_feed(
        self,
        feed_id: str,
        feed_config: FeedConfig,
        source_type: SourceType,
        resolved_url: str | None,
    ) -> Feed:
        """Read what the feed says about the show.

        Args:
            feed_id: The feed identifier.
            feed_config: The feed's configuration; its ``url`` is the feed.
            source_type: Always PODCAST.
            resolved_url: Always None: the feed is read from its ``url``.

        Returns:
            The show's title, description, author, language, categories,
            explicit flag, type, artwork and page, as the feed gives them.

        Raises:
            SourceFetchError: If the feed cannot be read.
        """
        assert feed_config.url is not None  # A podcast feed has a url
        document = await self._read(feed_id, feed_config.url)
        feed = Feed(
            id=feed_id,
            is_enabled=True,
            source_type=source_type,
            source_url=feed_config.url,
            resolved_url=resolved_url,
            link=document.link,
            last_successful_sync=datetime.now(UTC),
            title=document.title,
            description=document.description,
            language=document.language,
            author=document.author,
            remote_image_url=document.image_url,
        )
        if document.categories is not None:
            feed.category = document.categories
        if document.podcast_type is not None:
            feed.podcast_type = document.podcast_type
        if document.explicit is not None:
            feed.explicit = document.explicit
        return feed

    async def download_feed_image(
        self, feed: Feed, feed_config: FeedConfig
    ) -> str | None:
        """Fetch the show's artwork into the feed's image.

        Args:
            feed: The feed, with the artwork URL its RSS gives.
            feed_config: The feed's configuration.

        Returns:
            ``jpg``, or None when the feed gives no artwork.

        Raises:
            SourceFetchError: If the artwork cannot be fetched or stored.
        """
        if feed.remote_image_url is None:
            return None
        await self._paths.feed_images_dir(feed.id)
        target = await self._paths.image_path(feed.id, None, "jpg")
        await self._store_artwork(
            feed.id, feed.remote_image_url, target, {"feed_id": feed.id}
        )
        return "jpg"

    async def list_episodes(
        self, feed: Feed, feed_config: FeedConfig, cursor: datetime
    ) -> SourceFetch:
        """List the feed's episodes newest first, as yt-dlp lists a channel.

        The newest ``keep_last`` episodes are considered; the listing stops
        at the first one published on a day before the cursor's, which is
        seen and not taken. Feeds that list oldest first, as some serial
        shows do, are read newest first too. Nothing is sent to any file
        address.

        Args:
            feed: The feed, with its source resolved.
            feed_config: The feed's configuration.
            cursor: The sync cursor.

        Returns:
            The episodes taken, and every episode the listing reached.

        Raises:
            SourceFetchError: If the feed cannot be read.
        """
        assert feed_config.url is not None  # A podcast feed has a url
        document = await self._read(feed.id, feed_config.url)
        cursor_day = cursor.date()
        since_day = feed_config.since.date() if feed_config.since else None
        downloads: list[Download] = []
        sightings: list[Sighting] = []
        newest_first = sorted(
            document.episodes, key=lambda e: e.published, reverse=True
        )
        for position, episode in enumerate(newest_first, start=1):
            if feed_config.keep_last is not None and position > feed_config.keep_last:
                break
            day = episode.published.astimezone(UTC).date()
            if day < cursor_day:
                rejection = (
                    Rejection(
                        RejectionRule.BEFORE_SINCE, {"since": since_day.isoformat()}
                    )
                    if since_day is not None and day < since_day
                    else Rejection(
                        RejectionRule.BEFORE_CURSOR, {"cursor": cursor_day.isoformat()}
                    )
                )
                sightings.append(
                    Sighting(
                        download_id=episode.download_id,
                        title=episode.title,
                        source_url=episode.link,
                        upload_date=day,
                        rejection=rejection,
                    )
                )
                break
            download = self._download(feed.id, feed_config, document, episode)
            if download is None:
                continue
            downloads.append(download)
            sightings.append(
                Sighting(
                    download_id=download.id,
                    title=download.title,
                    source_url=download.source_url,
                    upload_date=day,
                    rejection=None,
                )
            )
        return SourceFetch(downloads=downloads, sightings=sightings, truncated=False)

    async def refresh_episode(
        self, feed_config: FeedConfig, download: Download
    ) -> Download | None:
        """Read the feed again and return the episode as it lists it now.

        Args:
            feed_config: The feed's configuration.
            download: The episode as anypod has it.

        Returns:
            The episode, or None when the feed no longer lists it.

        Raises:
            SourceFetchError: If the feed cannot be read.
        """
        assert feed_config.url is not None  # A podcast feed has a url
        document = await self._read(download.feed_id, feed_config.url)
        episode = document.episode(download.id)
        if episode is None:
            return None
        return self._download(download.feed_id, feed_config, document, episode)

    async def download_media(
        self, feed_config: FeedConfig, download: Download, target_dir: Path
    ) -> DownloadedMedia:
        """Fetch an episode's file from the address the feed lists now, and its artwork.

        Args:
            feed_config: The feed's configuration.
            download: The episode.
            target_dir: An empty directory of this download's own.

        Returns:
            The file, and each request of its fetch with its status.

        Raises:
            SourceFetchError: If the feed cannot be read or no longer lists
                the episode, or the file cannot be fetched.
        """
        episode = await self._listed_episode(feed_config, download)
        log_params = {"feed_id": download.feed_id, "download_id": download.id}
        file_path = target_dir / f"{download.id}.{episode.file_ext or download.ext}"
        chain = await self._fetch_to_file(
            episode.file_url, file_path, "The episode's file", log_params
        )
        if episode.image_url is not None:
            await self._paths.download_images_dir(download.feed_id)
            target = await self._paths.image_path(download.feed_id, download.id, "jpg")
            try:
                await self._store_artwork(
                    download.feed_id, episode.image_url, target, log_params
                )
            except SourceFetchError as e:
                logger.warning(
                    "Episode artwork could not be fetched; keeping the media.",
                    extra=log_params,
                    exc_info=e,
                )
        return DownloadedMedia(file_path=file_path, logs=chain)

    async def download_thumbnail(
        self, feed_config: FeedConfig, download: Download
    ) -> None:
        """Fetch an episode's artwork, from the URL anypod holds, into place.

        Args:
            feed_config: The feed's configuration.
            download: The episode.

        Raises:
            SourceFetchError: If the artwork cannot be fetched or stored.
        """
        if download.remote_thumbnail_url is None:
            return
        await self._paths.download_images_dir(download.feed_id)
        target = await self._paths.image_path(download.feed_id, download.id, "jpg")
        await self._store_artwork(
            download.feed_id,
            download.remote_thumbnail_url,
            target,
            {"feed_id": download.feed_id, "download_id": download.id},
        )

    async def download_transcript(
        self,
        feed_config: FeedConfig,
        download: Download,
        transcript_lang: str,
        transcript_source: TranscriptSource,
    ) -> str | None:
        """Fetch the show's transcript of an episode into place, as WebVTT.

        WebVTT is taken when the feed offers it, SubRip converted otherwise;
        other types are not read.

        Args:
            feed_config: The feed's configuration.
            download: The episode.
            transcript_lang: The transcript's language code.
            transcript_source: Which transcript to take; a podcast feed has
                only the show's own.

        Returns:
            ``vtt``, or None when the feed lists no transcript to take.

        Raises:
            SourceFetchError: If the feed cannot be read or no longer lists
                the episode, or the transcript cannot be fetched.
        """
        if transcript_source != TranscriptSource.CREATOR:
            return None
        episode = await self._listed_episode(feed_config, download)
        transcript = episode.transcript(transcript_lang)
        if transcript is None:
            return None
        log_params = {"feed_id": download.feed_id, "download_id": download.id}
        try:
            response = await self._client.get(transcript.url)
        except (httpx.HTTPError, httpx.InvalidURL) as e:
            raise SourceFetchError(
                "The transcript could not be fetched.", url=transcript.url, **log_params
            ) from e
        if not response.is_success:
            raise SourceFetchError(
                f"The transcript answered HTTP {response.status_code}.",
                url=transcript.url,
                **log_params,
            )
        text = response.text.removeprefix("\ufeff").lstrip()
        vtt = srt_to_webvtt(text) if transcript.is_srt else text
        if not vtt.startswith("WEBVTT"):
            logger.warning(
                "Podcast transcript is not WebVTT; skipping it.",
                extra={**log_params, "url": transcript.url},
            )
            return None
        await self._paths.feed_transcripts_dir(download.feed_id)
        path = await self._paths.transcript_path(
            download.feed_id, download.id, transcript_lang, "vtt"
        )
        try:
            async with aiofiles.open(path, "w", encoding="utf-8") as file:
                await file.write(flatten_cues(vtt))
        except OSError as e:
            raise SourceFetchError(
                "The transcript could not be stored.", url=transcript.url, **log_params
            ) from e
        return "vtt"

    async def fetch_chapters(
        self, feed_config: FeedConfig, download: Download
    ) -> list[CreatorChapter] | None:
        """Read the feed again and fetch the JSON chapters file it lists for an episode now.

        Args:
            feed_config: The feed's configuration.
            download: The episode, with its duration.

        Returns:
            The file's chapters, as ``parse_chapters`` reads them, or None
            when the feed lists no JSON chapters file for the episode.

        Raises:
            SourceFetchError: If the feed cannot be read or no longer lists
                the episode, or the file cannot be fetched or is not JSON
                chapters.
        """
        episode = await self._listed_episode(feed_config, download)
        url = episode.chapters_url
        if url is None:
            return None
        log_params = {"feed_id": download.feed_id, "download_id": download.id}
        try:
            response = await self._client.get(url)
        except (httpx.HTTPError, httpx.InvalidURL) as e:
            raise SourceFetchError(
                "The chapters file could not be fetched.", url=url, **log_params
            ) from e
        if not response.is_success:
            raise SourceFetchError(
                f"The chapters file answered HTTP {response.status_code}.",
                url=url,
                **log_params,
            )
        chapters = parse_chapters(response.content, download.duration)
        if chapters is None:
            raise SourceFetchError(
                "The chapters file is not JSON chapters.", url=url, **log_params
            )
        return chapters
