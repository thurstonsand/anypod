"""Replay: what a feed config selects from a capture, decided as a sync decides it.

yt-dlp itself lists the capture with the feed's ``yt_args`` and ``since``,
through the arguments a sync lists the source with, so its filters, its
format choice and the lazy ``--break-match-filters`` that ends a listing at
``since`` all decide as they do in a sync. The source handler's choice
among a post's attachments and the rule for each rejected entry come from
the code a sync records its history with. yt-dlp does not apply
``--playlist-items`` to a loaded capture, so the capture is cut to
``keep_last`` first, as yt-dlp cuts a listing: an item past it is never
reached, at every level of nesting, and cannot end the listing either.

A preview tests the config, not the sync cursor: ``since`` stands where the
cursor would, so no entry is rejected for the cursor.
"""

from dataclasses import dataclass
from datetime import date
from enum import StrEnum
import re
import sys

from pydantic import BaseModel

from ..config import FeedConfig
from ..db.types import RejectionRule, SourceType
from ..ytdlp_grammar import POSTPROCESS_STAGES, parse_yt_args
from ..ytdlp_wrapper import YtdlpWrapper
from ..ytdlp_wrapper.core import YtdlpInfo
from ..ytdlp_wrapper.core.source_options import select_source_options
from ..ytdlp_wrapper.feed_rules import within_keep_last
from .capture import LEAN_DROPPED, Capture, CapturedEntry, CaptureStore


class Decision(StrEnum):
    """Whether a config takes an entry."""

    SELECTED = "selected"
    REJECTED = "rejected"


class PreviewRule(StrEnum):
    """Why a config does not take an entry a sync would never reach.

    A sync records no rule for these, because its listing stops before
    them: at ``keep_last``, or at the entry ``since`` ends it on.
    """

    BEYOND_KEEP_LAST = "beyond_keep_last"
    NOT_REACHED = "not_reached"


type Rule = RejectionRule | PreviewRule

RULES: tuple[Rule, ...] = (
    *(rule for rule in RejectionRule if rule is not RejectionRule.BEFORE_CURSOR),
    *PreviewRule,
)
"""Every rule a preview gives; it tests no cursor."""


class EntryFormat(BaseModel):
    """The format a download of a selected entry fetches, as yt-dlp chose it.

    Attributes:
        ext: The file extension.
        vcodec: The video codec, or ``none`` for audio only.
        acodec: The audio codec, or ``none`` for video only.
    """

    ext: str | None
    vcodec: str | None
    acodec: str | None


@dataclass(frozen=True, slots=True)
class Outcome:
    """What a config does with one entry of a capture.

    Attributes:
        download_id: The entry's ID, as a download of it would have.
        title: The entry's title, when known.
        upload_date: The day it was uploaded, when known.
        duration: Its length in seconds, when the source gives one.
        rule: Why the config does not take it; None when it does.
        format: The format a download fetches, for a selected entry.
    """

    download_id: str
    title: str | None
    upload_date: date | None
    duration: float | None
    rule: Rule | None
    format: EntryFormat | None

    @property
    def decision(self) -> Decision:
        """Whether the config takes the entry."""
        return Decision.SELECTED if self.rule is None else Decision.REJECTED


@dataclass(frozen=True, slots=True)
class Replay:
    """What a config does with a capture's newest entries.

    Attributes:
        outcomes: One per entry and per item that failed extraction, in
            source order; a failed item whose place is unknown comes last.
        stopped_at: The entry ``since`` ended the listing on, which a sync
            reaches nothing after; None when the listing ran to its end.
    """

    outcomes: list[Outcome]
    stopped_at: Outcome | None


# Options a replay leaves out, and that a preview therefore cannot test:
# they write what a sync reads (the download archive records what yt-dlp
# saw; --print-to-file writes), delete or run something even while yt-dlp
# simulates (--rm-cache-dir empties the cache before anything is listed;
# --exec and post-processors), or reach the network (--check-formats probes
# each format; SponsorBlock asks its API; --batch-file adds URLs to list).
# A file --config-locations names would bring in any of these unread. A
# replay always simulates, so --no-simulate has no effect there either.
_LEFT_OUT = frozenset(
    {
        "--download-archive",
        "--force-write-archive",
        "--print-to-file",
        "--check-formats",
        "--check-all-formats",
        "--exec",
        "--use-postprocessor",
        "--sponsorblock-mark",
        "--sponsorblock-remove",
        "--no-simulate",
        "--rm-cache-dir",
        "--batch-file",
        "--config-locations",
    }
)
# Options whose effect a loaded capture cannot show: yt-dlp ignores item
# numbering on one, and its items that failed extraction are not in it to
# count toward --skip-playlist-after-errors.
_IGNORED = frozenset(
    {
        "--skip-playlist-after-errors",
        "--playlist-items",
        "--playlist-start",
        "--playlist-end",
        "--playlist-reverse",
        "--playlist-random",
    }
)
_FILTERS = frozenset({"--match-filters", "--break-match-filters"})
# A sync's listing checks a flat item's few fields before yt-dlp rewrites
# metadata at its default pre_process stage, and the rest after; a captured
# entry carries every field, so a replay checks them all before the rewrite.
_REWRITES = frozenset(
    {"--parse-metadata", "--replace-in-metadata", "--metadata-from-title"}
)
_CHECKS = _FILTERS | {
    "--match-title",
    "--reject-title",
    "--date",
    "--datebefore",
    "--dateafter",
    "--min-views",
    "--max-views",
    "--age-limit",
}
# yt-dlp sets these on each entry from how it listed the playlist: the
# capture's full listing counts its items, while a sync lists only keep_last
# of them, or lazily when since is set, which leaves them unset.
_LISTING_FIELDS = ("n_entries", "playlist_count", "__last_playlist_index")
# Fields a filter can name whose stored value is not what a sync tests.
_UNREPLAYABLE_FIELD = re.compile(
    rf"\b(?:{'|'.join((*LEAN_DROPPED, *_LISTING_FIELDS))})\b"
)


@dataclass(frozen=True, slots=True)
class ReplayArguments:
    """A feed's ``yt_args`` as a replay runs them.

    Attributes:
        args: The arguments yt-dlp gets over the capture.
        not_replayable: The options whose effect the replay cannot
            reproduce, each with its values: the ones that change what the
            source returns, which only a new capture tests, and the ones a
            preview cannot test at all.
        source: The options that change what the source returns, which a
            capture is taken with.
    """

    args: list[str]
    not_replayable: list[tuple[str, ...]]
    source: list[tuple[str, ...]]


def _rewrites_before_filters(option: tuple[str, ...]) -> bool:
    """Return whether a metadata rewrite runs at yt-dlp's ``pre_process`` stage."""
    when, separator, _ = option[1].partition(":")
    return option[0] == "--metadata-from-title" or (
        not separator or when not in POSTPROCESS_STAGES or when == "pre_process"
    )


def replay_arguments(
    yt_args: list[str], captured_with: list[tuple[str, ...]]
) -> ReplayArguments:
    """Split a feed's ``yt_args`` into what a replay runs and what it cannot.

    Args:
        yt_args: The feed's ``yt_args``.
        captured_with: The source options the capture was taken with.

    Returns:
        The arguments for the replay, and the options it cannot reproduce.
    """
    parsed = parse_yt_args(yt_args)
    source = select_source_options(parsed.options)
    args: list[str] = []
    not_replayable = [
        *(option for option in source if option not in captured_with),
        *(option for option in captured_with if option not in source),
    ]
    checked = any(option[0] in _CHECKS for option in parsed.options)
    for option in parsed.options:
        name = option[0]
        if option in source:
            continue
        if checked and name in _REWRITES and _rewrites_before_filters(option):
            not_replayable.append(option)
        if name in _LEFT_OUT:
            not_replayable.append(option)
            continue
        if name in _IGNORED or (
            name in _FILTERS and any(_UNREPLAYABLE_FIELD.search(v) for v in option[1:])
        ):
            not_replayable.append(option)
        args.extend(option)
    return ReplayArguments(
        args=[*args, *parsed.unknown], not_replayable=not_replayable, source=source
    )


def _within(entry: CapturedEntry, keep_last: int) -> bool:
    """Return whether a listing that takes ``keep_last`` items reaches an entry."""
    return within_keep_last(entry.position, keep_last) and (
        entry.nested_index is None or within_keep_last(entry.nested_index, keep_last)
    )


def _stored(entry: CapturedEntry) -> YtdlpInfo:
    """Return the fields of a captured entry a sync's rules read."""
    return YtdlpInfo(
        {
            "id": entry.download_id,
            "title": entry.title,
            "upload_date": entry.upload_date,
        }
    )


async def replay(
    ytdlp_wrapper: YtdlpWrapper,
    store: CaptureStore,
    capture: Capture,
    config: FeedConfig,
    limit: int,
) -> Replay:
    """Decide what ``config`` takes from a capture's newest ``limit`` items, offline.

    Args:
        ytdlp_wrapper: Runs yt-dlp over the capture, and the source handler.
        store: Where the capture is kept.
        capture: The capture.
        config: The feed config to test.
        limit: How many of the source's newest items to decide for; a
            capture can hold more.

    Returns:
        One outcome per entry and per item that failed extraction, and the
        entry the listing stopped on.

    Raises:
        YtdlpProcessError: If yt-dlp failed as a whole on the config's
            arguments, or was killed.
        YtdlpApiError: If yt-dlp is missing.
    """
    arguments = replay_arguments(config.yt_args, capture.source_args)
    listed = capture.source_type != SourceType.SINGLE_VIDEO
    keep_last = config.keep_last if listed else None
    kept = [keep_last is None or _within(entry, keep_last) for entry in capture.entries]
    replayed = None
    if capture.entries:
        async with store.listing(capture, kept) as listing_path:
            replayed = await ytdlp_wrapper.replay_capture(
                capture.source_type,
                capture.source_url,
                capture.fetch_url,
                arguments.args,
                config.since if listed else None,
                config.prefer_audio,
                listing_path,
                [
                    _stored(entry)
                    for entry, keep in zip(capture.entries, kept, strict=True)
                    if keep
                ],
            )
    taken = replayed.taken if replayed is not None else {}
    if taken:
        async with store.listing(
            capture,
            [
                keep and entry.download_id in taken
                for entry, keep in zip(capture.entries, kept, strict=True)
            ],
        ) as listing_path:
            chosen = await ytdlp_wrapper.choose_download_formats(
                capture.source_type,
                capture.fetch_url,
                arguments.args,
                config.media_conversion,
                config.prefer_audio,
                listing_path,
            )
        if chosen is not None:
            taken = {download_id: chosen[download_id] for download_id in taken}
    sightings = (
        {sighting.download_id: sighting for sighting in replayed.sightings}
        if replayed is not None
        else {}
    )
    stopped_at = replayed.stopped_at if replayed is not None else None

    placed: list[tuple[int, Outcome]] = []
    decided: set[str] = set()
    stop_position: int | None = None
    stop_outcome: Outcome | None = None
    for entry, keep in zip(capture.entries, kept, strict=True):
        if entry.download_id in decided:
            continue
        decided.add(entry.download_id)
        sighting = sightings.get(entry.download_id)
        rule: Rule | None
        if not keep:
            rule = PreviewRule.BEYOND_KEEP_LAST
        elif sighting is None:
            rule = PreviewRule.NOT_REACHED
        else:
            rule = sighting.rejection.rule if sighting.rejection else None
        info = taken.get(entry.download_id)
        outcome = Outcome(
            download_id=entry.download_id,
            title=entry.title,
            upload_date=date.fromisoformat(entry.upload_date)
            if entry.upload_date
            else None,
            duration=entry.duration,
            rule=rule,
            format=EntryFormat(
                ext=info.get("ext", str),
                vcodec=info.get("vcodec", str),
                acodec=info.get("acodec", str),
            )
            if rule is None and info is not None
            else None,
        )
        if entry.download_id == stopped_at:
            stop_position, stop_outcome = entry.position, outcome
        if entry.position <= limit:
            placed.append((entry.position, outcome))
    for error in capture.errors:
        if error.position is not None and error.position > limit:
            continue
        if (
            keep_last is not None
            and error.position is not None
            and not within_keep_last(error.position, keep_last)
        ):
            rule = PreviewRule.BEYOND_KEEP_LAST
        elif stop_position is not None and (
            error.position is None or error.position > stop_position
        ):
            rule = PreviewRule.NOT_REACHED
        else:
            rule = RejectionRule.UNAVAILABLE
        placed.append(
            (
                error.position if error.position is not None else sys.maxsize,
                Outcome(
                    download_id=error.download_id,
                    title=error.title,
                    upload_date=None,
                    duration=None,
                    rule=rule,
                    format=None,
                ),
            )
        )
    placed.sort(key=lambda item: item[0])
    return Replay(outcomes=[outcome for _, outcome in placed], stopped_at=stop_outcome)
