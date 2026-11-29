# pyright: reportPrivateUsage=false

"""A yt-dlp extractor that serves a sanitized snapshot as a live source, offline.

A snapshot is the JSON lines a sync's listing printed, and the stderr of the
same run. This extractor rebuilds the source behind them, so that yt-dlp can
list and extract it as a sync does: the listing's items in their order, each
a video, a nested playlist of a post's attachments, or an item whose
extraction fails with the error the run printed.

The source of snapshot ``<name>`` is ``https://<host>/anypod-snapshot/<name>``
and an item of it is ``…/item/<id>``, or ``…/posts/<id>`` on Patreon, which lists
its posts by URL alone; the host picks anypod's source handler.
yt-dlp loads this file as a plugin when its directory's parent is on
``PYTHONPATH``, and reads the snapshots from ``ANYPOD_SNAPSHOT_DIR``.

An item carries the value of the ``anypod_jar`` cookie yt-dlp sends for
it, if any, as ``anypod_jar``, so a test can tell which cookies file it read.

When ``ANYPOD_SNAPSHOT_KILL`` names a file holding an item's ID, the yt-dlp
process extracting that item kills itself, once: it deletes the file first.
"""

from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import signal
from typing import TYPE_CHECKING, Any, cast

from yt_dlp import YoutubeDL
from yt_dlp.extractor.common import InfoExtractor
from yt_dlp.utils import ExtractorError

if TYPE_CHECKING:
    from yt_dlp.extractor.common import _InfoDict

# Fields yt-dlp adds to an entry from the playlist it lists it in.
_PLAYLIST_FIELDS = frozenset(
    {
        "playlist",
        "playlist_id",
        "playlist_title",
        "playlist_index",
        "playlist_count",
        "playlist_autonumber",
        "playlist_webpage_url",
        "playlist_uploader",
        "playlist_uploader_id",
        "playlist_channel",
        "playlist_channel_id",
        "n_entries",
        "__last_playlist_index",
    }
)


@dataclass
class _Item:
    """One item of the rebuilt listing."""

    id: str
    video: dict[str, Any] | None = None
    attachments: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    error: str | None = None


# Fields yt-dlp copies onto a printed entry from the formats it chose; an
# extractor gives them only on an entry that is its own only format.
# yt-dlp's type stubs do not declare its documented set of format fields.
_CHOSEN_FORMAT_FIELDS: frozenset[str] = frozenset(
    {*vars(YoutubeDL)["_format_fields"], "requested_formats", "requested_downloads"}
)


def _own_fields(entry: dict[str, Any]) -> dict[str, Any]:
    dropped = (
        _PLAYLIST_FIELDS | _CHOSEN_FORMAT_FIELDS
        if entry.get("formats")
        else _PLAYLIST_FIELDS
    )
    return {k: v for k, v in entry.items() if k not in dropped}


def _source(name: str) -> tuple[dict[str, Any], list[_Item]]:
    """Rebuild a snapshot's listing: its first top-level entry, and its items."""
    snapshots = Path(os.environ["ANYPOD_SNAPSHOT_DIR"])
    entries = [
        json.loads(line)
        for line in (snapshots / f"{name}.jsonl").read_text().splitlines()
        if line.strip()
    ]
    stderr = snapshots / f"{name}.stderr"
    errors = [
        tuple(line.split("] ", 1)[1].split(": ", 1))
        for line in (stderr.read_text().splitlines() if stderr.exists() else [])
        if line.startswith("ERROR: [")
    ]
    # Top-level entries carry the listing's playlist_id; a post's attachments
    # carry the post's, and its URL as their playlist_webpage_url.
    top = next(
        (e for e in entries if "/posts/" not in (e.get("playlist_webpage_url") or "")),
        entries[0],
    )
    listing_id = top.get("playlist_id")
    items: list[_Item] = []
    for entry in entries:
        if entry.get("playlist_id") == listing_id:
            # A gap in the top-level numbering is an item that failed.
            index = entry.get("playlist_index") or len(items) + 1
            while len(items) + 1 < index and errors:
                error_id, message = errors.pop(0)
                items.append(_Item(id=error_id, error=message))
            items.append(_Item(id=entry["id"], video=_own_fields(entry)))
        elif items and items[-1].attachments and items[-1].id == entry["playlist_id"]:
            items[-1].attachments.append(_own_fields(entry))
        else:
            items.append(
                _Item(
                    id=entry["playlist_id"],
                    attachments=[_own_fields(entry)],
                )
            )
    # Errors left over failed after the last item the run printed.
    items.extend(_Item(id=error_id, error=message) for error_id, message in errors)
    return top, items


class AnypodSnapshotIE(InfoExtractor):
    """Serves a snapshot's listing and its items."""

    _VALID_URL = (
        r"https?://(?:www\.)?(?P<host>patreon\.com|youtube\.com|x\.com)"
        r"/anypod-snapshot/(?P<name>[\w-]+)(?:/(?:item|posts)/(?P<item>[\w-]+))?"
    )

    def _real_extract(self, url: str) -> _InfoDict:
        match = self._match_valid_url(url)
        assert match is not None
        name, item_id = match.group("name"), match.group("item")
        top, items = _source(name)
        if item_id is None:
            base = url.split("?")[0]
            patreon = match.group("host") == "patreon.com"
            return self.playlist_result(
                (
                    cast(
                        "_InfoDict",
                        self.url_result(
                            f"{base}/{'posts' if patreon else 'item'}/{item.id}",
                            # yt-dlp's generic extractor lists an RSS feed's
                            # items with no ID, and its Patreon extractor lists
                            # a creator's posts by their URLs alone.
                            video_id=None
                            if patreon or name.endswith("_rss")
                            else item.id,
                        ),
                    )
                    for item in items
                ),
                top.get("playlist_id") or name,
                top.get("playlist_title") or name,
                # The rebuilt source lives at its snapshot URL, so a feed
                # that discovers it keeps fetching the snapshot.
                webpage_url=url,
                multi_video=name.endswith("_multi"),
            )
        item = next(item for item in items if item.id == item_id)
        kill = Path(os.environ.get("ANYPOD_SNAPSHOT_KILL", "/nonexistent"))
        if kill.is_file() and kill.read_text() == item_id:
            kill.unlink()
            os.kill(os.getpid(), signal.SIGKILL)
        if item.error is not None:
            raise ExtractorError(item.error, expected=True, video_id=item_id)
        if item.video is not None:
            video = dict(item.video)
            if (jar := self._get_cookies(url).get("anypod_jar")) is not None:
                video["anypod_jar"] = jar.value
            return cast("_InfoDict", video)
        return cast(
            "_InfoDict",
            {
                "_type": "playlist",
                "id": item.id,
                "title": item.attachments[0].get("title"),
                # The post's attachments carry this as playlist_webpage_url.
                "webpage_url": url,
                # yt-dlp's Patreon extractor gives a post's attachments a
                # timestamp and no upload date, so a date filter on the
                # listing passes them until yt-dlp derives it.
                "entries": [
                    {k: v for k, v in attachment.items() if k != "upload_date"}
                    if "timestamp" in attachment
                    else dict(attachment)
                    for attachment in item.attachments
                ],
            },
        )
