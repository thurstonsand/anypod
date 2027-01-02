"""Builders for each type of event, holding the sentence anypod writes for it.

Every event that code writes is built here, so its ``summary`` and ``detail``
read the same wherever it happens. The database classes add the events
their transitions cause in the same transaction; other code adds one with
``EventDatabase.append``.
"""

from collections.abc import Sequence, Set
from datetime import UTC, date, datetime
from typing import Any

from ..editor.limits import EARLY_REPLY_LIMIT, PART_REQUEST_LIMIT, Stop
from .types import (
    ArchiveRule,
    ConfigSource,
    CursorCause,
    Download,
    DownloadStatus,
    Event,
    EventType,
    QueueCause,
    Rejection,
    RejectionRule,
    Run,
    RunStatus,
    Sighting,
    Spelling,
)


def new_event(
    type: EventType,
    feed_id: str,
    summary: str,
    *,
    download_id: str | None = None,
    run_id: str | None = None,
    title: str | None = None,
    source_url: str | None = None,
    detail: dict[str, Any] | None = None,
) -> Event:
    """Build an event that happens now.

    Args:
        type: What happened.
        feed_id: The feed it happened to.
        summary: One sentence saying what happened, in anypod's words.
        download_id: The download or source entry it concerns, if any.
        run_id: The run it happens in, if any.
        title: The download's or entry's title, if known.
        source_url: The download's or entry's URL, if known.
        detail: Facts specific to the event's type.

    Returns:
        The event, ready to be added.
    """
    return Event(
        at=datetime.now(UTC),
        type=type,
        feed_id=feed_id,
        download_id=download_id,
        run_id=run_id,
        title=title,
        source_url=source_url,
        summary=summary,
        detail=detail or {},
    )


def _download_event(
    type: EventType,
    download: Download,
    summary: str,
    run_id: str | None,
    detail: dict[str, Any],
) -> Event:
    """Build an event about one download."""
    return new_event(
        type,
        download.feed_id,
        summary,
        download_id=download.id,
        run_id=run_id,
        title=download.title,
        source_url=download.source_url,
        detail=detail,
    )


def _status_word(status: DownloadStatus) -> str:
    return status.value.lower()


def _queued_summary(cause: QueueCause, previous: DownloadStatus | None) -> str:
    match cause, previous:
        case QueueCause.DISCOVERED, None:
            return "Queued: a sync found it in the source."
        case QueueCause.DISCOVERED, DownloadStatus.UPCOMING:
            return "Queued: it was announced and can now be downloaded."
        case QueueCause.DISCOVERED, DownloadStatus.ERROR:
            return "Queued again: the source still lists it after it failed."
        case QueueCause.DISCOVERED, _:
            return f"Queued again: the source lists it and it was {_status_word(previous)}."
        case QueueCause.RETRY, None:
            return "Queued for a retry."
        case QueueCause.RETRY, DownloadStatus.QUEUED:
            return "Queued for a retry, with its failed attempts reset."
        case QueueCause.RETRY, _:
            return f"Queued for a retry; it was {_status_word(previous)}."
        case QueueCause.IMPORT, _:
            return "Queued: added to the feed by URL."
        case QueueCause.RESTORED, _:
            return (
                "Queued: restored from archived because the feed's since or "
                "keep_last now covers it."
            )


def queued(
    download: Download,
    cause: QueueCause,
    previous: DownloadStatus | None,
    run_id: str | None,
) -> Event:
    """Build the event for a download becoming QUEUED.

    Args:
        download: The download, as queued.
        cause: Why it was queued.
        previous: Its status before, or None for a new download.
        run_id: The run that queued it, if any.

    Returns:
        The event.
    """
    return _download_event(
        EventType.QUEUED,
        download,
        _queued_summary(cause, previous),
        run_id,
        {"cause": cause.value},
    )


def upcoming(download: Download, run_id: str | None) -> Event:
    """Build the event for a download announced but not yet downloadable.

    Args:
        download: The download, as stored.
        run_id: The run that found it, if any.

    Returns:
        The event.
    """
    published = download.published.date().isoformat()
    return _download_event(
        EventType.UPCOMING,
        download,
        f"Upcoming: announced for {published} and not downloadable yet.",
        run_id,
        {},
    )


def _size(size: int) -> str:
    if size >= 1_000_000:
        return f"{size / 1_000_000:.1f} MB"
    return f"{size / 1_000:.0f} KB"


def _clock(seconds: int) -> str:
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes}:{secs:02d}"


def converting(download: Download, run_id: str | None) -> Event:
    """Build the event for a download's fetched media joining the conversion queue.

    Args:
        download: The download, as read before it was fetched.
        run_id: The run that fetched it, if any.

    Returns:
        The event.
    """
    return _download_event(
        EventType.CONVERTING,
        download,
        "Fetched; waiting to be converted in the background.",
        run_id,
        {},
    )


def downloaded(download: Download, seconds_taken: int, run_id: str | None) -> Event:
    """Build the event for a download's media landing on disk.

    Args:
        download: The download, as marked DOWNLOADED.
        seconds_taken: How long the attempt took, conversion included.
        run_id: The run that downloaded it, if any.

    Returns:
        The event.
    """
    return _download_event(
        EventType.DOWNLOADED,
        download,
        f"Downloaded: {download.ext}, {_size(download.filesize)}, "
        f"{_clock(download.duration)} long, in {seconds_taken} s.",
        run_id,
        {
            "ext": download.ext,
            "filesize": download.filesize,
            "duration": download.duration,
            "seconds_taken": seconds_taken,
        },
    )


# How much of an attempt's output its failed event keeps: the last lines, and
# at most this many characters of them, so one huge line cannot fill a row.
_FAILURE_OUTPUT_LINES = 20
_FAILURE_OUTPUT_CHARS = 4000


def _tail(output: str | None) -> str | None:
    """Return the end of an attempt's output: its last non-empty lines, cut to size."""
    if not output:
        return None
    lines = [line for line in output.splitlines() if line.strip()]
    return "\n".join(lines[-_FAILURE_OUTPUT_LINES:])[-_FAILURE_OUTPUT_CHARS:] or None


def failed(
    download: Download,
    error: str,
    attempt: int,
    max_attempts: int | None,
    gave_up: bool,
    output: str | None,
    run_id: str | None,
) -> Event:
    """Build the event for a failed download attempt.

    Args:
        download: The download, as left by the failure.
        error: What failed.
        attempt: Which consecutive failed attempt this is.
        max_attempts: Attempts before anypod gives up, or None for a
            re-download that keeps the episode it has whatever happens.
        gave_up: Whether this failure moved the download to ERROR.
        output: What yt-dlp printed for the attempt, if anything; the event
            keeps its last lines.
        run_id: The run that made the attempt, if any.

    Returns:
        The event.
    """
    first_line = error.strip().splitlines()[0] if error.strip() else "unknown error"
    if max_attempts is None:
        summary = f"Re-download failed; the earlier file stays: {first_line}"
    elif gave_up:
        summary = (
            f"Attempt {attempt} of {max_attempts} failed, so it is now ERROR "
            f"until retried: {first_line}"
        )
    else:
        summary = f"Attempt {attempt} of {max_attempts} failed: {first_line}"
    return _download_event(
        EventType.FAILED,
        download,
        summary,
        run_id,
        {
            "error": error,
            "attempt": attempt,
            "gave_up": gave_up,
            "output": _tail(output),
        },
    )


_ARCHIVE_SUMMARIES = {
    ArchiveRule.KEEP_LAST: "Archived: it is older than the newest keep_last downloads; its media is deleted.",
    ArchiveRule.SINCE: "Archived: it was published before since; its media is deleted.",
}


def archived(download: Download, rule: ArchiveRule, run_id: str | None) -> Event:
    """Build the event for a download being archived.

    Args:
        download: The download, as archived.
        rule: The retention rule that archived it.
        run_id: The run that archived it, if any.

    Returns:
        The event.
    """
    return _download_event(
        EventType.ARCHIVED,
        download,
        _ARCHIVE_SUMMARIES[rule],
        run_id,
        {"rule": rule.value},
    )


def skipped(download: Download, reason: str) -> Event:
    """Build the event for a download removed on purpose.

    Args:
        download: The download, as skipped.
        reason: Why it was removed, as the caller gave it.

    Returns:
        The event.
    """
    return _download_event(
        EventType.SKIPPED,
        download,
        f"Removed from the feed: {reason}",
        None,
        {"reason": reason},
    )


def metadata_refreshed(
    download: Download, changed: list[str], run_id: str | None
) -> Event:
    """Build the event for a download's metadata being fetched again.

    Args:
        download: The download, as updated.
        changed: The fields whose value changed.
        run_id: The run that fetched it, if any.

    Returns:
        The event.
    """
    summary = (
        f"Metadata re-fetched; changed: {', '.join(changed)}."
        if changed
        else "Metadata re-fetched; nothing changed."
    )
    return _download_event(
        EventType.METADATA_REFRESHED,
        download,
        summary,
        run_id,
        {"changed": changed},
    )


def _elapsed(seconds: float) -> str:
    """Write a span of work as ``2h 5m``, ``4m 31s`` or ``45s``."""
    whole = round(seconds)
    hours, rest = divmod(whole, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours}h {minutes}m"
    if minutes:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def _count(n: int, noun: str) -> str:
    return f"{n:,} {noun}" if n == 1 else f"{n:,} {noun}s"


def transcribed(
    download: Download, audio_seconds: float, seconds: float, words: int, speakers: int
) -> Event:
    """Build the event for anypod storing its own transcript of a download.

    Args:
        download: The download transcribed.
        audio_seconds: How long its audio is.
        seconds: How long transcribing it took.
        words: How many words the transcript has.
        speakers: How many speakers it numbers.

    Returns:
        The event.
    """
    audio_duration = _clock(round(audio_seconds))
    return _download_event(
        EventType.TRANSCRIBED,
        download,
        f"Transcribed {audio_duration} of audio in {_elapsed(seconds)}: "
        f"{_count(words, 'word')}, {_count(speakers, 'speaker')}.",
        None,
        {
            "audio_duration": audio_duration,
            "seconds": round(seconds, 1),
            "words": words,
            "speakers": speakers,
        },
    )


def transcript_failed(download: Download, error: str) -> Event:
    """Build the event for a transcription that failed.

    Args:
        download: The download whose transcription failed.
        error: Why, as a clause that ends the summary, such as ``the media
            file has no audio stream.``

    Returns:
        The event.
    """
    return _download_event(
        EventType.TRANSCRIPT_FAILED,
        download,
        f"Transcription failed: {error}",
        None,
        {"error": error},
    )


def _stop_sentence(stopped: Stop) -> str:
    """Say why the editor was stopped before its closing sentence."""
    match stopped:
        case Stop.REQUEST_LIMIT:
            return f"The editor was stopped after {PART_REQUEST_LIMIT} requests on one part."
        case Stop.EARLY_REPLIES:
            return (
                f"The editor was stopped after {EARLY_REPLY_LIMIT} replies before the "
                "transcript had ended."
            )


def _edit_summary(
    spellings_fixed: int,
    spellings_remembered: int,
    speakers_named: int,
    passages_moved: int,
    note: str | None,
    stopped: bool,
) -> str:
    """Say what an edit did, then the editor's own sentence, then whether it was stopped."""
    if not spellings_fixed:
        fixed = "Fixed no spellings,"
    elif not spellings_remembered:
        fixed = f"Fixed {_count(spellings_fixed, 'spelling')},"
    elif spellings_fixed == 1:
        fixed = "Fixed 1 spelling, remembered for this podcast,"
    else:
        fixed = (
            f"Fixed {_count(spellings_fixed, 'spelling')}, "
            f"{spellings_remembered:,} of them remembered for this podcast,"
        )
    named = (
        f"named {_count(speakers_named, 'speaker')}"
        if speakers_named
        else "named no speakers"
    )
    if not passages_moved:
        moved = "moved no passages"
    elif passages_moved == 1:
        moved = "moved 1 passage to another speaker"
    else:
        moved = f"moved {passages_moved:,} passages to another speaker"
    sentences = [f"{fixed} {named} and {moved}."]
    if note:
        sentences.append(note)
    if stopped:
        sentences.append(_stop_sentence(Stop.REQUEST_LIMIT))
    return " ".join(sentences)


def transcript_edited(
    download: Download,
    model: str,
    requests: int,
    stopped: bool,
    spellings_fixed: int,
    spellings_remembered: int,
    speakers_named: int,
    speakers_unnamed: int,
    passages_moved: int,
    note: str | None,
) -> Event:
    """Build the event for the editor finishing an edit of a transcript.

    Args:
        download: The download edited.
        model: The model that edited it, as ``editor.model`` names it.
        requests: How many requests the editor made of the model.
        stopped: Whether it was stopped at the limit of requests on one part.
        spellings_fixed: How many spellings it fixed.
        spellings_remembered: How many of them its podcast now remembers.
        speakers_named: How many speaker labels it named.
        speakers_unnamed: How many speaker labels have no name after it.
        passages_moved: How many passages it gave to another speaker label.
        note: The editor's closing sentence; None when it was stopped
            before it wrote one.

    Returns:
        The event.
    """
    return _download_event(
        EventType.TRANSCRIPT_EDITED,
        download,
        _edit_summary(
            spellings_fixed,
            spellings_remembered,
            speakers_named,
            passages_moved,
            note,
            stopped,
        ),
        None,
        {
            "model": model,
            "requests": requests,
            "stopped": stopped,
            "spellings_fixed": spellings_fixed,
            "spellings_remembered": spellings_remembered,
            "speakers_named": speakers_named,
            "speakers_unnamed": speakers_unnamed,
            "passages_moved": passages_moved,
            "note": note,
        },
    )


def _failure_detail(
    model: str, error: str, response: list[Any] | None
) -> dict[str, Any]:
    """The detail of a failed editor run: its model, its error, and any response the provider refused."""
    detail: dict[str, Any] = {"model": model, "error": error}
    if response is not None:
        detail["response"] = response
    return detail


def transcript_edit_failed(
    download: Download, model: str, error: str, response: list[Any] | None
) -> Event:
    """Build the event for an edit of a transcript the editor could not finish.

    Args:
        download: The download whose edit failed.
        model: The model it ran on, as ``editor.model`` names it.
        error: Why, as a clause ending in a full stop, such as ``openai has
            no model named gpt-6.2-sol.``
        response: The response the provider's content filter ended, as
            Pydantic AI serialises it; None for any other failure.

    Returns:
        The event.
    """
    return _download_event(
        EventType.TRANSCRIPT_EDIT_FAILED,
        download,
        f"The editor could not run: {error} The transcript is published as transcribed.",
        None,
        _failure_detail(model, error, response),
    )


def _spelling(spelling: Spelling) -> str:
    return f'"{spelling.wrong}" -> "{spelling.right}"'


def spelling_rules_reviewed(
    feed_id: str,
    model: str,
    reviewed: Sequence[tuple[Spelling, Sequence[Spelling], str]],
) -> Event:
    """Build the event for the editor reviewing spellings a podcast remembers.

    Args:
        feed_id: The podcast's feed.
        model: The model that reviewed them, as ``editor.model`` names it.
        reviewed: Each spelling, what the podcast remembers in its place, and
            the model's reason.

    Returns:
        The event.
    """
    said: list[str] = []
    rules: list[dict[str, Any]] = []
    for spelling, becomes, reason in reviewed:
        if not becomes:
            verdict = "removed"
            said.append(f"removed {_spelling(spelling)}")
        elif list(becomes) == [spelling]:
            verdict = "kept"
            said.append(f"kept {_spelling(spelling)}")
        else:
            verdict = "replaced"
            said.append(
                f"replaced {_spelling(spelling)} with "
                f"{' and '.join(map(_spelling, becomes))}"
            )
        rules.append(
            {
                "wrong": spelling.wrong,
                "right": spelling.right,
                "verdict": verdict,
                "becomes": [{"wrong": s.wrong, "right": s.right} for s in becomes],
                "reason": reason,
            }
        )
    return new_event(
        EventType.SPELLING_RULES_REVIEWED,
        feed_id,
        f"Reviewed {_count(len(reviewed), 'spelling rule')}: {', '.join(said)}.",
        detail={"model": model, "rules": rules},
    )


def spelling_review_failed(
    feed_id: str,
    model: str,
    rules: Sequence[Spelling],
    error: str,
    response: list[Any] | None,
) -> Event:
    """Build the event for a review of remembered spellings the editor could not finish.

    Args:
        feed_id: The podcast's feed.
        model: The model it ran on, as ``editor.model`` names it.
        rules: The spellings.
        error: Why, as a clause ending in a full stop.
        response: The response the provider's content filter ended, as
            Pydantic AI serialises it; None for any other failure.

    Returns:
        The event.
    """
    stay = "It stays as it is." if len(rules) == 1 else "They stay as they are."
    return new_event(
        EventType.SPELLING_REVIEW_FAILED,
        feed_id,
        f"The editor could not review {_count(len(rules), 'spelling rule')}: "
        f"{error} {stay}",
        detail={
            **_failure_detail(model, error, response),
            "rules": [{"wrong": s.wrong, "right": s.right} for s in rules],
        },
    )


def _chapters_summary(
    chapters: int,
    creators: int,
    moved: int,
    added: int,
    sponsors: Sequence[str],
) -> str:
    """Say how many chapters an episode has, of each kind, leaving out a kind it has none of."""
    if not chapters:
        return "No chapters."
    parts: list[str] = []
    if creators:
        parts.append(
            f"{creators:,} the creator's"
            + (f", {moved:,} of them moved" if moved else "")
        )
    if added:
        parts.append(f"{added:,} added")
    if sponsors:
        parts.append(f"{_count(len(sponsors), 'ad')} ({', '.join(sponsors)})")
    return f"{_count(chapters, 'chapter')}: {'; '.join(parts)}."


def chapters_written(
    download: Download,
    model: str | None,
    requests: int,
    stopped: Stop | None,
    chapters: int,
    creators: int,
    moved: int,
    added: int,
    sponsors: Sequence[str],
    note: str | None,
) -> Event:
    """Build the event for an episode's chapters being written.

    Args:
        download: The episode.
        model: The model that wrote them, as ``editor.model`` names it;
            None when they are the creator's, with no editor.
        requests: How many requests the editor made of the model.
        stopped: Why the run was stopped before its closing sentence; None
            when it finished, or with no editor.
        chapters: How many chapters it has.
        creators: How many of them are the creator's, counting a chapter
            that resumes after an ad with the one it resumes.
        moved: How many of the creator's start elsewhere than the creator wrote.
        added: How many are the editor's own.
        sponsors: Each ad's sponsor, in order.
        note: The editor's closing sentence, if it wrote one.

    Returns:
        The event.
    """
    sentences = [_chapters_summary(chapters, creators, moved, added, sponsors)]
    if note:
        sentences.append(note)
    if stopped is not None:
        sentences.append(_stop_sentence(stopped))
    return _download_event(
        EventType.CHAPTERS_WRITTEN,
        download,
        " ".join(sentences),
        None,
        {
            "model": model,
            "requests": requests,
            "stopped": stopped is not None,
            "chapters": chapters,
            "creators": creators,
            "moved": moved,
            "added": added,
            "ads": list(sponsors),
            "note": note,
        },
    )


def chapters_failed(
    download: Download,
    model: str,
    error: str,
    response: list[Any] | None,
    creators: int,
) -> Event:
    """Build the event for a chapters run that failed, leaving the creator's chapters.

    Args:
        download: The episode.
        model: The model it ran on, as ``editor.model`` names it.
        error: Why, as a clause ending in a full stop, such as ``openai has
            no model named gpt-6.2-sol.``
        response: The response the provider's content filter ended, as
            Pydantic AI serialises it; None for any other failure.
        creators: How many chapters the creator gave.

    Returns:
        The event.
    """
    left = (
        "The episode is published with the creator's chapters alone."
        if creators
        else "The episode is published without chapters."
    )
    return _download_event(
        EventType.CHAPTERS_FAILED,
        download,
        f"The editor could not write the chapters: {error} {left}",
        None,
        {**_failure_detail(model, error, response), "creators": creators},
    )


def _iso(day: date | None) -> str | None:
    return day.isoformat() if day else None


def seen(feed_id: str, sighting: Sighting, run_id: str | None) -> Event:
    """Build the event for a sync finding an entry in the source for the first time.

    Args:
        feed_id: The feed synced.
        sighting: The entry as the sync saw it.
        run_id: The sync's run, if any.

    Returns:
        The event.
    """
    summary = (
        f"Seen in the source for the first time, uploaded {sighting.upload_date.isoformat()}."
        if sighting.upload_date
        else "Seen in the source for the first time."
    )
    return new_event(
        EventType.SEEN,
        feed_id,
        summary,
        download_id=sighting.download_id,
        run_id=run_id,
        title=sighting.title,
        source_url=sighting.source_url,
        detail={"upload_date": _iso(sighting.upload_date)},
    )


def _rejected_summary(rejection: Rejection, upload_date: date | None) -> str:
    detail = rejection.detail
    uploaded = (
        f"uploaded {upload_date.isoformat()}" if upload_date else "upload date unknown"
    )
    match rejection.rule:
        case RejectionRule.BEFORE_CURSOR if upload_date is None:
            return (
                f"Rejected: it has no upload date, and the sync cursor "
                f"{detail['cursor']} takes only entries uploaded on or after it."
            )
        case RejectionRule.BEFORE_CURSOR:
            return f"Rejected: {uploaded}, before the sync cursor {detail['cursor']}."
        case RejectionRule.BEFORE_SINCE if upload_date is None:
            return (
                f"Rejected: it has no upload date, and since {detail['since']} "
                "takes only entries uploaded on or after it."
            )
        case RejectionRule.BEFORE_SINCE:
            return f"Rejected: {uploaded}, before since {detail['since']}."
        case RejectionRule.DUPLICATE:
            return (
                "Rejected: another attachment of the same post, "
                f"{detail['kept_download_id']}, is the one kept."
            )
        case RejectionRule.UNAVAILABLE:
            return f"Rejected: yt-dlp could not use it: {detail['error']}"
        case RejectionRule.FILTER:
            return f"Rejected: {uploaded}, and the feed's yt_args filtered it out."


def rejected(
    feed_id: str, sighting: Sighting, rejection: Rejection, run_id: str | None
) -> Event:
    """Build the event for a sync turning down an entry it saw.

    Args:
        feed_id: The feed synced.
        sighting: The entry as the sync saw it.
        rejection: Why it was turned down.
        run_id: The sync's run, if any.

    Returns:
        The event.
    """
    return new_event(
        EventType.REJECTED,
        feed_id,
        _rejected_summary(rejection, sighting.upload_date),
        download_id=sighting.download_id,
        run_id=run_id,
        title=sighting.title,
        source_url=sighting.source_url,
        detail={
            "rule": rejection.rule.value,
            "upload_date": _iso(sighting.upload_date),
            **rejection.detail,
        },
    )


_CURSOR_RESET_REASONS = {
    CursorCause.URL_CHANGED: "the feed's url changed",
    CursorCause.SINCE_CHANGED: "since changed",
    CursorCause.KEEP_LAST_CHANGED: "keep_last changed",
    CursorCause.ENABLED: "the feed was enabled again",
}


def cursor_moved(
    feed_id: str,
    before: datetime,
    after: datetime,
    cause: CursorCause,
    run_id: str | None,
) -> Event:
    """Build the event for a feed's sync cursor moving.

    Args:
        feed_id: The feed whose cursor moved.
        before: The cursor before.
        after: The cursor now.
        cause: Why it moved.
        run_id: The run that moved it, if any.

    Returns:
        The event.
    """
    since_day, to_day = before.date().isoformat(), after.date().isoformat()
    match cause:
        case CursorCause.SYNC:
            summary = (
                f"Sync cursor moved from {since_day} to {to_day}: later syncs take "
                f"entries uploaded on or after {to_day}."
            )
        case CursorCause.REWIND:
            summary = (
                f"Sync cursor rewound from {since_day} to {to_day}, so entries "
                f"uploaded on or after {to_day} are reconsidered."
            )
        case _:
            summary = (
                f"Sync cursor reset from {since_day} to {to_day} because "
                f"{_CURSOR_RESET_REASONS[cause]}, so the next sync reconsiders "
                f"entries uploaded on or after {to_day}."
            )
    return new_event(
        EventType.CURSOR_MOVED,
        feed_id,
        summary,
        run_id=run_id,
        detail={
            "from": before.isoformat(),
            "to": after.isoformat(),
            "cause": cause.value,
        },
    )


def config_applied(
    feed_id: str,
    revision: str,
    source: ConfigSource,
    changed_keys: Set[str] | None,
    run_id: str,
) -> Event:
    """Build the event for a revision of ``feeds.yaml`` taking effect for a feed.

    Args:
        feed_id: The feed it took effect for.
        revision: The revision whose config the apply reconciled.
        source: Who made the change being applied.
        changed_keys: The feed's keys whose effective value differs from the
            config last in effect for it; None when none was, as at boot or
            for a feed just added.
        run_id: The apply run.

    Returns:
        The event.
    """
    if changed_keys is None and source is ConfigSource.BOOT:
        summary = "Config took effect at boot."
    elif changed_keys is None:
        summary = (
            f"Config took effect ({source.value}) for a feed that had no config "
            "in effect."
        )
    elif changed_keys:
        summary = (
            f"Config took effect ({source.value}); changed: "
            f"{', '.join(sorted(changed_keys))}."
        )
    else:
        summary = f"Config took effect ({source.value}); nothing in this feed changed."
    return new_event(
        EventType.CONFIG_APPLIED,
        feed_id,
        summary,
        run_id=run_id,
        detail={
            "revision": revision,
            "changed_keys": None if changed_keys is None else sorted(changed_keys),
            "source": source.value,
        },
    )


def feed_retired(feed_id: str, run_id: str | None) -> Event:
    """Build the event for a feed leaving ``feeds.yaml``.

    Args:
        feed_id: The feed retired.
        run_id: The apply run that retired it, if any.

    Returns:
        The event.
    """
    return new_event(
        EventType.FEED_RETIRED,
        feed_id,
        "Retired: the feed is no longer in feeds.yaml, so it stops syncing; its "
        "downloads and RSS are still served.",
        run_id=run_id,
    )


def feed_purged(feed_id: str, downloads: int, files: int, run_id: str) -> Event:
    """Build the event for a feed's data being deleted for good.

    Args:
        feed_id: The feed purged.
        downloads: How many downloads were deleted.
        files: How many files were deleted.
        run_id: The apply run that purged it.

    Returns:
        The event.
    """
    return new_event(
        EventType.FEED_PURGED,
        feed_id,
        f"Purged: deleted {downloads} downloads, {files} files, and the feed's "
        "earlier runs and history.",
        run_id=run_id,
        detail={"downloads": downloads, "files": files},
    )


def _run_name(run: Run) -> str:
    return run.kind.value.replace("_", " ").capitalize()


def _run_detail(run: Run) -> dict[str, Any]:
    return {
        "kind": run.kind.value,
        "trigger": run.trigger.value,
        "status": run.status.value,
        "counts": {
            "seen": run.seen_count,
            "queued": run.queued_count,
            "downloaded": run.downloaded_count,
            "failed": run.failed_count,
            "archived": run.archived_count,
        },
    }


def run_started(run: Run) -> Event:
    """Build the event for a run taking the feed lock and starting work.

    Args:
        run: The run, now RUNNING.

    Returns:
        The event.
    """
    return new_event(
        EventType.RUN_STARTED,
        run.feed_id,
        f"{_run_name(run)} started, asked for by {run.trigger.value}.",
        run_id=run.id,
        detail=_run_detail(run),
    )


def run_finished(run: Run) -> Event:
    """Build the event for a run ending.

    Args:
        run: The run, in its finished status.

    Returns:
        The event.
    """
    counts = (
        f"saw {run.seen_count}, queued {run.queued_count}, downloaded "
        f"{run.downloaded_count}, failed {run.failed_count}, archived "
        f"{run.archived_count}"
    )
    match run.status:
        case RunStatus.SUCCEEDED:
            summary = f"{_run_name(run)} succeeded: {counts}."
        case RunStatus.FAILED:
            noun = "error" if len(run.errors) == 1 else "errors"
            summary = (
                f"{_run_name(run)} failed with {len(run.errors)} {noun}: {counts}."
            )
        case _:
            summary = f"{_run_name(run)} was interrupted before it finished: {counts}."
    return new_event(
        EventType.RUN_FINISHED,
        run.feed_id,
        summary,
        run_id=run.id,
        detail=_run_detail(run),
    )


def request_rejected(
    feed_id: str,
    operation: str,
    error: str,
    source_url: str | None,
    run_id: str | None,
) -> Event:
    """Build the event for a request anypod refused.

    Args:
        feed_id: The feed the request named.
        operation: The operation refused, named as the tool that asks for it.
        error: The refusal, as the caller received it.
        source_url: The URL the request carried, if any.
        run_id: The run that refused it once started, if any.

    Returns:
        The event.
    """
    return new_event(
        EventType.REQUEST_REJECTED,
        feed_id,
        f"Refused {operation}: {error}",
        run_id=run_id,
        source_url=source_url,
        detail={"operation": operation, "error": error},
    )
