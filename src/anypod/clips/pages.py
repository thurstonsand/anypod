"""Serve clips to anyone with their link: the page, the media file and the thumbnail.

There is no listing; a clip is found only by its unguessable ID. Every open
of a page or a file counts toward keeping the clip under ``clip_retention``.
"""

from pathlib import Path

from ..db import ClipDatabase, DownloadDatabase, FeedDatabase
from ..db.types import Clip, ClipStatus
from ..exceptions import UnknownClipError
from ..path_manager import PathManager
from ..transcripts import TranscriptStore, source_url_at
from .library import THUMBNAIL_EXT, ClipLibrary
from .page import ClipPage, render_page
from .said import said_in


class ClipPages:
    """Build clips' pages and find their files.

    Attributes:
        _clip_db: Clip database.
        _download_db: Download database.
        _feed_db: Feed database.
        _store: Loads transcripts.
        _library: Locates clips' files and records opens.
        _paths: Builds URLs.
    """

    def __init__(
        self,
        clip_db: ClipDatabase,
        download_db: DownloadDatabase,
        feed_db: FeedDatabase,
        store: TranscriptStore,
        library: ClipLibrary,
        paths: PathManager,
    ) -> None:
        self._clip_db = clip_db
        self._download_db = download_db
        self._feed_db = feed_db
        self._store = store
        self._library = library
        self._paths = paths

    async def _clip(self, clip_id: str) -> Clip:
        """Return a clip."""
        clip = await self._clip_db.get_clip(clip_id)
        if clip is None:
            raise UnknownClipError(f'No clip "{clip_id}".', clip_id=clip_id)
        return clip

    async def page(self, clip_id: str) -> str:
        """Return a clip's page as HTML.

        Raises:
            UnknownClipError: If there is no such clip.
            DatabaseOperationError: If a database query fails.
            FFProbeError: If a ready clip's file cannot be read.
        """
        clip = await self._clip(clip_id)
        await self._library.opened(clip)
        download = await self._download_db.get_download_by_id(
            clip.feed_id, clip.download_id
        )
        feed = await self._feed_db.get_feed_by_id(clip.feed_id)
        ready = clip.status == ClipStatus.READY
        artwork_url = (
            self._paths.image_url(feed.id, None, feed.image_ext)
            if feed.image_ext
            else None
        )
        return render_page(
            ClipPage(
                title=clip.title,
                podcast=feed.title or feed.id,
                artwork_url=artwork_url,
                episode_title=download.title,
                published=download.published,
                start=clip.start,
                duration=clip.end - clip.start,
                video=clip.video,
                ready=ready,
                frame=await self._library.frame_size(clip) if ready else None,
                page_url=self._paths.clip_url(clip.id, None),
                file_url=self._paths.clip_url(clip.id, clip.ext),
                thumbnail_url=(
                    self._paths.clip_url(clip.id, THUMBNAIL_EXT) if clip.video else None
                ),
                source_url_at_start=source_url_at(download.source_url, clip.start),
                sentences=await said_in(self._store, download, clip),
            )
        )

    async def file(self, clip_id: str, ext: str) -> Path:
        """Return the path of a clip's media file, or of a video clip's thumbnail.

        Raises:
            UnknownClipError: If there is no such clip, it is still being
                cut, or it has no file with that extension.
            DatabaseOperationError: If a database query fails.
        """
        clip = await self._clip(clip_id)
        if clip.status != ClipStatus.READY:
            raise UnknownClipError(f'No file "{clip_id}.{ext}".', clip_id=clip_id)
        if ext == clip.ext:
            path = self._library.media_path(clip)
        elif ext == THUMBNAIL_EXT and clip.video:
            path = self._library.thumbnail_path(clip)
        else:
            raise UnknownClipError(f'No file "{clip_id}.{ext}".', clip_id=clip_id)
        await self._library.opened(clip)
        return path
