"""Captures: stored copies of a source's newest entries, each extracted in full.

A capture lists a source once, slowly, so that any number of candidate
configs can be tested against it offline. It applies only the options that
change what the source returns, so one capture serves every filter, format
choice, ``since`` and ``keep_last`` a preview tries. Each source has one
capture, kept for six hours.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
import hashlib
import json
import logging
from pathlib import Path
import shutil
import tempfile
from typing import Any
import uuid

import aiofiles
import aiofiles.os
from pydantic import BaseModel, ValidationError

from ..db.types import SourceType
from ..exceptions import YtdlpDataError
from ..ytdlp_wrapper import YtdlpWrapper
from ..ytdlp_wrapper.core import YtdlpInfo
from ..ytdlp_wrapper.core.source_options import COOKIE_OPTIONS, cookie_jar
from ..ytdlp_wrapper.ytdlp_wrapper import loadable_listing

logger = logging.getLogger(__name__)

CAPTURE_TTL = timedelta(hours=6)
"""How long a capture is reused."""

# Fields that make up most of a stored entry and that filters rarely test:
# four YouTube entries went from 31 MB to 1.6 MB without them.
LEAN_DROPPED = ("automatic_captions", "subtitles", "heatmap", "thumbnails")

_RECORD = "capture.json"
_COOKIES = "cookies"
_WORK_PREFIX = "work-"


class CaptureEntryError(YtdlpDataError):
    """Raised when a captured entry cannot be placed in the source's listing.

    Attributes:
        download_id: The entry's ID.
    """

    def __init__(self, message: str, download_id: str):
        super().__init__(message)
        self.download_id = download_id


class CapturedEntry(BaseModel):
    """One entry of a capture, where the source lists it.

    Attributes:
        download_id: The entry's ID, as a download of it would have.
        title: The entry's title.
        upload_date: The day yt-dlp says it was uploaded, as ``YYYYMMDD``.
        duration: Its length in seconds, when the source gives one.
        position: The 1-based position of its item in the source's listing.
        nested_index: For an entry of a nested playlist, such as one
            attachment of a multi-attachment post, its 1-based position in
            that playlist; None for an item of the listing itself.
    """

    download_id: str
    title: str | None
    upload_date: str | None
    duration: float | None
    position: int
    nested_index: int | None


class CapturedError(BaseModel):
    """One item of the listing that yt-dlp could not extract.

    Attributes:
        download_id: The item's ID.
        title: The item's title, when the listing gives one.
        position: The item's 1-based position in the listing, when it is there.
        message: yt-dlp's error, such as ``You do not have access to this post``.
    """

    download_id: str
    title: str | None
    position: int | None
    message: str


class Capture(BaseModel):
    """A stored copy of a source's newest entries.

    Attributes:
        source_url: The feed's ``url`` the capture was taken for.
        fetch_url: The URL the source was listed from.
        source_type: What kind of source it is.
        captured_at: When the capture finished.
        limit: How many of the source's newest items it listed.
        listed: How many items the listing held; fewer than ``limit`` means
            the capture holds the whole source.
        yt_dlp_version: The version of the yt-dlp that took it.
        source_args: The options from the feed's ``yt_args`` it was taken
            with, each with its values: the ones that change what the
            source returns.
        listing: The name of the file, beside the record, that yt-dlp replays.
        entries: Every extracted entry, in source order.
        errors: Every item yt-dlp could not extract.
    """

    source_url: str
    fetch_url: str
    source_type: SourceType
    captured_at: datetime
    limit: int
    listed: int
    yt_dlp_version: str
    source_args: list[tuple[str, ...]]
    listing: str
    entries: list[CapturedEntry]
    errors: list[CapturedError]

    def covers(self, limit: int) -> bool:
        """Return whether the capture holds the source's newest ``limit`` items.

        Args:
            limit: How many items a preview tests.

        Returns:
            True when it listed at least that many, or the whole source.
        """
        return self.limit >= limit or self.listed < self.limit

    def is_fresh(self, now: datetime) -> bool:
        """Return whether the capture is young enough to reuse.

        Args:
            now: The current time.

        Returns:
            True when it is under :data:`CAPTURE_TTL` old.
        """
        return now - self.captured_at < CAPTURE_TTL


def _lean(entry: dict[str, Any], listing_webpage_url: str | None) -> dict[str, Any]:
    """Return an entry as its extractor gave it, without the bulky fields filters never test.

    yt-dlp copies the fields of the formats it chose, such as ``vcodec``
    and ``ext``, onto the entry it prints. A replay chooses again with the
    feed's own format selection, and filters on those fields before it
    does, so the capture's choice is dropped; an entry with no ``formats``
    is its own only format and keeps them.

    The ``cookies`` yt-dlp serializes onto an entry and its formats are the
    capture's session, which a replay never uses, and are dropped too.

    yt-dlp gives each entry the ``playlist_webpage_url`` of the listing it
    came from. The listing a capture loads has none, so that a failure there
    cannot list the whole source again; the items of the source's own
    listing get its URL back here, as a sync sees them.
    """
    formats: list[dict[str, Any]] = entry.get("formats") or []
    chosen = {key for fmt in formats for key in fmt}
    if formats:
        chosen.update(("requested_formats", "requested_downloads"))
    lean = {
        key: value
        for key, value in entry.items()
        if key not in LEAN_DROPPED and key not in chosen and key != _COOKIES
    }
    if formats:
        lean["formats"] = [
            {key: value for key, value in fmt.items() if key != _COOKIES}
            for fmt in formats
        ]
    if lean.get("playlist_webpage_url") is None and listing_webpage_url is not None:
        lean["playlist_webpage_url"] = listing_webpage_url
    return lean


def _placed(
    entries: list[YtdlpInfo], listing: YtdlpInfo, errors: dict[str, str]
) -> tuple[list[CapturedEntry], dict[str, int]]:
    """Place each extracted entry in the source's listing.

    yt-dlp numbers an item of the listing with ``playlist_index``. An
    attachment of a nested playlist carries that playlist's own numbering
    and ID instead, so its item is found by the nested playlist's ID, or by
    its URL where the listing gives items none: Patreon lists each post by
    its URL alone, which its attachments carry as ``playlist_webpage_url``.

    An item that failed is placed by its ID when the listing gives one.
    Otherwise yt-dlp reports failures in the order it reaches the items, so
    when as many failed as the listing has items no entry came from, each
    failure takes the next of those items.

    Args:
        entries: The extracted entries, in source order.
        listing: The flat listing they were extracted from.
        errors: yt-dlp's error for each item it could not extract, by the
            item's ID, in the order it reported them.

    Returns:
        The captured entries, and the position of each item that failed, by
        its ID, where it is known.

    Raises:
        CaptureEntryError: If a nested entry's playlist is not in the listing.
    """
    if not listing.is_collection():
        return [
            CapturedEntry(
                download_id=info.required("id", str),
                title=info.get("title", str),
                upload_date=info.get("upload_date", str),
                duration=info.get("duration", (int, float)),
                position=1,
                nested_index=None,
            )
            for info in entries
        ], dict.fromkeys(errors, 1)

    listing_id = listing.get("id", str)
    items = [item for item in listing.entries() or [] if item is not None]
    # A post a listing repeats is placed at its last position.
    positions = {
        item_id: index
        for index, item in enumerate(items, start=1)
        if (item_id := item.get("id", str)) is not None
    }
    url_positions = {
        url: index
        for index, item in enumerate(items, start=1)
        if (url := item.get("url", str)) is not None
    }
    placed: list[CapturedEntry] = []
    for info in entries:
        download_id = info.required("id", str)
        playlist_id = info.get("playlist_id", str)
        playlist_url = info.get("playlist_webpage_url", str)
        index = info.required("playlist_index", int)
        if playlist_id is None or playlist_id == listing_id:
            position, nested_index = index, None
        elif playlist_id in positions:
            position, nested_index = positions[playlist_id], index
        elif playlist_url in url_positions:
            position, nested_index = url_positions[playlist_url], index
        else:
            raise CaptureEntryError(
                f"Entry {download_id} is in playlist {playlist_id}, which the "
                "source's listing does not hold.",
                download_id=download_id,
            )
        placed.append(
            CapturedEntry(
                download_id=download_id,
                title=info.get("title", str),
                upload_date=info.get("upload_date", str),
                duration=info.get("duration", (int, float)),
                position=position,
                nested_index=nested_index,
            )
        )
    failed = {
        download_id: positions[download_id]
        for download_id in errors
        if download_id in positions
    }
    unplaced = [download_id for download_id in errors if download_id not in failed]
    gaps = sorted(
        set(range(1, len(items) + 1))
        - {entry.position for entry in placed}
        - set(failed.values())
    )
    if len(unplaced) == len(gaps):
        failed |= dict(zip(unplaced, gaps, strict=True))
    return placed, failed


def _replayable(listing: YtdlpInfo, entries: list[YtdlpInfo]) -> dict[str, Any]:
    """Return the info JSON a replay loads: the listing with its full entries."""
    if not listing.is_collection():
        return _lean((entries[0] if entries else listing).to_dict(), None)
    webpage_url = listing.get("webpage_url", str)
    return loadable_listing(
        listing, [_lean(info.to_dict(), webpage_url) for info in entries]
    )


class CaptureStore:
    """Where captures are kept: one directory per source, beside captures in progress.

    The record of a capture names its listing file, which is moved into
    place under a new name before the record is, so a reader never pairs a
    record with another capture's listing.

    Attributes:
        _root: The directory holding every capture.
        _lock: Serializes saves, so a sweep never deletes a capture another
            save just put in place.
    """

    def __init__(self, root: Path) -> None:
        self._root = root
        self._lock = asyncio.Lock()

    def _source_dir(self, source_url: str) -> Path:
        """Return the directory of the capture of ``source_url``."""
        return self._root / hashlib.sha256(source_url.encode()).hexdigest()[:16]

    def listing_path(self, capture: Capture) -> Path:
        """Return the file yt-dlp replays for ``capture``.

        Args:
            capture: A capture the store returned.

        Returns:
            The listing's path.
        """
        return self._source_dir(capture.source_url) / capture.listing

    @asynccontextmanager
    async def listing(self, capture: Capture, kept: list[bool]) -> AsyncGenerator[Path]:
        """Yield a file yt-dlp replays that holds only some of a capture's entries.

        Args:
            capture: A capture the store returned.
            kept: For each of the capture's entries, in order, whether the
                file holds it.

        Yields:
            The capture's own listing when it keeps every entry, otherwise a
            copy without the others, which is removed afterwards.
        """
        path = self.listing_path(capture)
        if all(kept):
            yield path
            return
        work_dir = await self.work_dir()
        try:
            async with aiofiles.open(path, encoding="utf-8") as file:
                listing = await asyncio.to_thread(json.loads, await file.read())
            listing["entries"] = [
                entry
                for entry, keep in zip(listing["entries"], kept, strict=True)
                if keep
            ]
            pruned = work_dir / "listing.json"
            async with aiofiles.open(pruned, "w", encoding="utf-8") as file:
                await file.write(await asyncio.to_thread(json.dumps, listing))
            yield pruned
        finally:
            await asyncio.to_thread(shutil.rmtree, work_dir, ignore_errors=True)

    async def load(self, source_url: str) -> Capture | None:
        """Return the capture of a source, however old, or None if there is none.

        Args:
            source_url: The feed's ``url``.

        Returns:
            The capture, or None when there is none or its record is in the
            form of an older anypod, which a new capture replaces.
        """
        try:
            async with aiofiles.open(
                self._source_dir(source_url) / _RECORD, encoding="utf-8"
            ) as file:
                text = await file.read()
        except FileNotFoundError:
            return None
        try:
            return Capture.model_validate_json(text)
        except ValidationError:
            return None

    async def work_dir(self) -> Path:
        """Create a directory for a capture in progress.

        Returns:
            A new, empty directory, which the caller removes.
        """
        await aiofiles.os.makedirs(self._root, exist_ok=True)
        return Path(
            await asyncio.to_thread(
                tempfile.mkdtemp, prefix=_WORK_PREFIX, dir=self._root
            )
        )

    async def save(self, capture: Capture, listing: Path) -> None:
        """Put a capture in place of the source's previous one.

        The previous capture's listing stays until the next capture of the
        source replaces this one, so a preview replaying it as this one
        lands still finds it; older listings are deleted. So is every
        capture that has expired, and every capture in progress older than
        that, which a stopped process left behind.

        Args:
            capture: The new capture; its ``listing`` names the file it will have.
            listing: The listing file, which is moved into place.
        """
        async with self._lock:
            previous = await self.load(capture.source_url)
            source_dir = self._source_dir(capture.source_url)
            await aiofiles.os.makedirs(source_dir, exist_ok=True)
            await aiofiles.os.replace(listing, source_dir / capture.listing)
            staged = source_dir / f".{_RECORD}.{uuid.uuid4().hex}"
            async with aiofiles.open(staged, "w", encoding="utf-8") as file:
                await file.write(capture.model_dump_json())
            await aiofiles.os.replace(staged, source_dir / _RECORD)
            kept = {_RECORD, capture.listing}
            if previous is not None:
                kept.add(previous.listing)
            for name in await aiofiles.os.listdir(source_dir):
                if name not in kept:
                    await aiofiles.os.remove(source_dir / name)
            await self._sweep(capture.captured_at)

    async def _sweep(self, now: datetime) -> None:
        """Delete what has outlived :data:`CAPTURE_TTL`."""
        for name in await aiofiles.os.listdir(self._root):
            path = self._root / name
            marker = path if name.startswith(_WORK_PREFIX) else path / _RECORD
            try:
                modified = (await aiofiles.os.stat(marker)).st_mtime
            except FileNotFoundError:
                continue
            if now - datetime.fromtimestamp(modified, UTC) >= CAPTURE_TTL:
                await asyncio.to_thread(shutil.rmtree, path, ignore_errors=True)


class SourceCapturer:
    """Take a capture of a source and store it.

    Attributes:
        _ytdlp_wrapper: Lists and extracts the source.
        _store: Where captures are kept.
        _cookies_path: The server's cookies file, if any.
    """

    def __init__(
        self,
        ytdlp_wrapper: YtdlpWrapper,
        store: CaptureStore,
        cookies_path: Path | None,
    ) -> None:
        self._ytdlp_wrapper = ytdlp_wrapper
        self._store = store
        self._cookies_path = cookies_path

    async def capture(
        self,
        feed_id: str,
        source_url: str,
        source: tuple[SourceType, str] | None,
        source_args: list[tuple[str, ...]],
        limit: int,
        on_entry: Callable[[], Awaitable[None]],
    ) -> Capture:
        """List a source's newest ``limit`` items, extract each in full, and store them.

        yt-dlp writes its cookies file back when it exits, truncating it in
        place, so two processes given one file can each read the other's
        half-written copy. A capture runs beside syncs rather than after
        them, so it gives yt-dlp a copy of the cookies file a sync reads,
        which :func:`cookie_jar` names, in the place a sync passes it, and
        never the file.

        Args:
            feed_id: The feed being previewed, for discovery and logs.
            source_url: The feed's ``url``.
            source: The source type and the URL a sync fetches from, when the
                feed's stored row already resolved them; None to discover them.
            source_args: The options from the feed's ``yt_args`` that change
                what the source returns, each with its values.
            limit: How many of the source's newest items to list.
            on_entry: Awaited as each entry is extracted.

        Returns:
            The stored capture.

        Raises:
            YtdlpApiError: If discovering or listing the source fails, or
                the extraction fails as a whole; nothing is stored then.
            CaptureEntryError: If an entry cannot be placed in the listing.
        """
        jar = cookie_jar(self._cookies_path, source_args)
        listing_args = [
            arg
            for option in source_args
            if option[0] not in COOKIE_OPTIONS
            for arg in option
        ]
        work_dir = await self._store.work_dir()
        try:
            # The copy stands where the jar does: as the server's file, or
            # as the feed's own --cookies when the server has none.
            cookies = None
            if jar is not None:
                copy = work_dir / "cookies.txt"
                await asyncio.to_thread(shutil.copyfile, jar, copy)
                if self._cookies_path is not None:
                    cookies = copy
                else:
                    listing_args += ["--cookies", str(copy)]
            if source is None:
                (
                    source_type,
                    resolved_url,
                ) = await self._ytdlp_wrapper.discover_feed_properties(
                    feed_id, source_url, cookies
                )
                fetch_url = resolved_url or source_url
            else:
                source_type, fetch_url = source

            extracted: list[YtdlpInfo] = []

            async def collect(entry: dict[str, Any]) -> None:
                extracted.append(YtdlpInfo(entry))
                await on_entry()

            listing, errors = await self._ytdlp_wrapper.capture_source(
                source_type,
                fetch_url,
                listing_args,
                limit,
                cookies,
                work_dir / "listed.json",
                collect,
            )
            entries, failed = _placed(extracted, listing, errors)
            listed = (
                len([item for item in listing.entries() or [] if item is not None])
                if listing.is_collection()
                else 1
            )
            titles = {
                item_id: item.get("title", str)
                for item in listing.entries() or []
                if item is not None and (item_id := item.get("id", str)) is not None
            }
            name = f"listing-{uuid.uuid4().hex}.json"
            async with aiofiles.open(work_dir / name, "w", encoding="utf-8") as file:
                await file.write(json.dumps(_replayable(listing, extracted)))
            capture = Capture(
                source_url=source_url,
                fetch_url=fetch_url,
                source_type=source_type,
                captured_at=datetime.now(UTC),
                limit=limit,
                listed=listed,
                yt_dlp_version=await self._ytdlp_wrapper.yt_dlp_version(),
                source_args=source_args,
                listing=name,
                entries=entries,
                errors=[
                    CapturedError(
                        download_id=download_id,
                        title=titles.get(download_id),
                        position=failed.get(download_id),
                        message=message,
                    )
                    for download_id, message in errors.items()
                ],
            )
            await self._store.save(capture, work_dir / name)
        finally:
            await asyncio.to_thread(shutil.rmtree, work_dir, ignore_errors=True)
        logger.info(
            "Captured source.",
            extra={
                "feed_id": feed_id,
                "source_url": source_url,
                "entries": len(capture.entries),
                "errors": len(capture.errors),
            },
        )
        return capture
