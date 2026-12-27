"""What an MCP client sees: the server description, its instructions and every tool.

The text here is the agent surface's, character for character. A tool is
added by declaring it below and listing it in ``TOOLS``.
"""

from typing import Any

from pydantic import Field

from ...config import ConfigSource, ConfigStatus, Section
from ...data_coordinator.types import Refresh
from ...db.types import (
    CallOutcome,
    ClipCaptions,
    ClipStatus,
    EventType,
    RunKind,
    RunPhase,
    RunStatus,
    RunTrigger,
    ShownStatus,
)
from ...operations import (
    FeedEdit,
    FeedState,
    GuideTopic,
    PreviewShow,
    PreviewStatus,
)
from ...operations.arguments import (
    EpisodeTime,
    IsoDate,
    IsoDateOrDateTime,
    IsoDateOrDateTimeEnd,
)
from ...preview import RULES, Decision
from ...transcripts import TranscriptKind
from .tool import (
    BOOLEAN,
    INTEGER,
    NULLABLE_NUMBER,
    NULLABLE_STRING,
    NUMBER,
    READ_ONLY,
    READ_ONLY_ONLINE,
    STRING,
    WRITES,
    WRITES_ADDITIVE_IDEMPOTENT,
    WRITES_ADDITIVE_ONLINE,
    WRITES_DESTRUCTIVE,
    WRITES_DESTRUCTIVE_IDEMPOTENT_ONLINE,
    WRITES_ONLINE,
    Arguments,
    Tool,
    array_of,
    enum_of,
    object_of,
)

DESCRIPTION = (
    "Manage a self-hosted anypod server, which turns YouTube channels and "
    "playlists, Patreon creators and X posts into podcast RSS feeds: add, change, "
    "test and remove feeds, sync them, add or remove single episodes, find out "
    "why an episode is missing, duplicated, late or failing, search what was said "
    "in any episode, cut clips of it, and correct a transcript's names and "
    "spellings."
)
"""What the server is for, in one sentence.

A client that lists servers shows this alone, and one that loads the
instructions may never show it, so the instructions open with it.
"""

INSTRUCTIONS = f"""\
{DESCRIPTION}
- Call read_guide before proceeding.
- Start with get_status: it lists every feed_id and what is running or failing.
- Tools that do work return a run. A run still going when the call returns \
keeps going; follow it with get_run instead of calling the tool again."""

HOLD_SECONDS = 20
"""How long a call that starts a run, or reads one still going, holds for it."""

_EVENT = object_of(
    nullable=False,
    at=STRING,
    type=enum_of(EventType, nullable=False),
    feed_id=STRING,
    download_id=NULLABLE_STRING,
    run_id=NULLABLE_STRING,
    summary=STRING,
)

_RUN = {
    "run_id": STRING,
    "feed_id": STRING,
    "kind": enum_of(RunKind, nullable=False),
    "status": enum_of(RunStatus, nullable=False),
    "phase": enum_of(RunPhase, nullable=True),
    "note": NULLABLE_STRING,
    "events": {"type": ["array", "null"]},
}


class NoArguments(Arguments):
    """A tool that takes no arguments."""


class ReadGuideArguments(Arguments):
    """Arguments of read_guide."""

    topic: GuideTopic | None = Field(
        default=None, description="Omit for the main guide."
    )


class GetFeedArguments(Arguments):
    """Arguments of get_feed."""

    feed_id: str


class ListDownloadsArguments(Arguments):
    """Arguments of list_downloads."""

    feed_id: str
    status: ShownStatus | None = Field(
        default=None,
        description=(
            "`UPCOMING` (announced, not yet downloadable), `QUEUED` (waiting to "
            "download), `PROCESSING` (downloaded; held out of the RSS until its "
            "transcript and chapters are done), `DOWNLOADED` (in the RSS), `ERROR` (could not "
            "complete the download), `SKIPPED` (removed on purpose), `ARCHIVED` "
            "(pruned by `keep_last` or `since`)."
        ),
    )
    query: str | None = Field(
        default=None, description="Case-insensitive substring of the title."
    )
    published_after: IsoDate | None = Field(default=None, description="Inclusive.")
    published_before: IsoDate | None = Field(default=None, description="Inclusive.")
    limit: int = Field(default=20, ge=1, le=100)


class GetDownloadArguments(Arguments):
    """Arguments of get_download."""

    feed_id: str
    download_id: str


class SearchTranscriptsArguments(Arguments):
    """Arguments of search_transcripts."""

    query: str = Field(
        description=(
            "Words that must all appear in the episode, such as `dairy quota "
            "trade deal`. A word also matches longer words that start with it. "
            '`"an exact phrase"` and `-word` narrow it; `OR` widens it.'
        )
    )
    feed_id: str | None = None
    speaker: str | None = Field(
        default=None,
        description=(
            "Case-insensitive substring of the speaker's name. "
            "A `source` transcript names no speakers."
        ),
    )
    published_after: IsoDate | None = Field(default=None, description="Inclusive.")
    published_before: IsoDate | None = Field(default=None, description="Inclusive.")
    limit: int = Field(default=10, ge=1, le=50, description="Episodes to return.")


class ReadTranscriptArguments(Arguments):
    """Arguments of read_transcript."""

    feed_id: str
    download_id: str
    start: EpisodeTime | None = Field(
        default=None, description="Such as `1:13:30`. Omit for the beginning."
    )
    end: EpisodeTime | None = Field(
        default=None, description="Omit to read 2,000 words."
    )


class CreateClipArguments(Arguments):
    """Arguments of create_clip."""

    feed_id: str
    download_id: str
    start: EpisodeTime = Field(description="Such as `1:13:30`.")
    end: EpisodeTime
    title: str = Field(description="Shown on the clip's page.")
    audio_only: bool = Field(
        default=False,
        description="`true` cuts the sound alone from an episode that has a picture.",
    )
    captions: ClipCaptions | None = Field(
        default=None,
        description=(
            "Captions burned into the picture: `highlight` (a few words, the "
            "spoken one coloured), `speakers` (two lines with the speaker's "
            "name), `pop` (one large word at a time). Omit for `highlight` when "
            "the episode has a picture and anypod's own transcript, otherwise "
            "`none`. On an episode without a picture, a style makes a video of "
            "the artwork with the captions over it."
        ),
    )


class ListClipsArguments(Arguments):
    """Arguments of list_clips."""

    clip_id: str | None = Field(default=None, description="Returns that clip alone.")
    feed_id: str | None = None
    download_id: str | None = None
    query: str | None = Field(
        default=None,
        description=(
            "Words that must all appear in the clip's title or in what is said in it."
        ),
    )


class RemoveClipArguments(Arguments):
    """Arguments of remove_clip."""

    clip_id: str


_DRY_RUN = "`true` reports what the change would do and changes nothing."


class NameSpeakerArguments(Arguments):
    """Arguments of name_speaker."""

    feed_id: str
    download_id: str
    speaker: str = Field(
        description=(
            "As `read_transcript` shows them, such as `Speaker 2` or `Ann Drea Lopez`."
        )
    )
    name: str | None = Field(
        description=(
            "If the name is already in use on this podcast, the two speakers are "
            "combined into one. `null` removes the name."
        ),
        json_schema_extra={"type": ["string", "null"]},
    )
    dry_run: bool = Field(default=False, description=_DRY_RUN)


class FixSpellingArguments(Arguments):
    """Arguments of fix_spelling."""

    feed_id: str
    download_id: str | None = Field(
        default=None, description="Omit to fix it for the whole podcast."
    )
    wrong: str = Field(
        description=(
            "Copied from the transcript, with enough words that it cannot match "
            "correct text."
        )
    )
    right: str
    dry_run: bool = Field(default=False, description=_DRY_RUN)


class ListSpellingsArguments(Arguments):
    """Arguments of list_spellings."""

    feed_id: str
    query: str | None = Field(
        default=None, description="Case-insensitive substring of either side."
    )


class RemoveSpellingArguments(Arguments):
    """Arguments of remove_spelling."""

    feed_id: str
    wrong: str = Field(description="As `list_spellings` shows it.")


class GetHistoryArguments(Arguments):
    """Arguments of get_history."""

    feed_id: str | None = None
    download_id: str | None = None
    query: str | None = Field(
        default=None,
        description=(
            "Case-insensitive substring of an event's download title, download ID "
            "or source URL."
        ),
    )
    run_id: str | None = None
    types: list[EventType] | None = Field(
        default=None, description="`run_finished` alone lists past runs."
    )
    since: IsoDateOrDateTime | None = None
    until: IsoDateOrDateTimeEnd | None = None
    limit: int = Field(default=50, ge=1, le=200)


class GetConfigArguments(Arguments):
    """Arguments of get_config."""

    revision: str | None = Field(default=None, description="Omit for the current file.")


class GetRunArguments(Arguments):
    """Arguments of get_run."""

    run_id: str


_REASON = "One sentence on why."

# The Edit object's fields, which set_feed and preview_feed both take.
_EDIT_SET = (
    'Keys to set, such as `{"keep_last": 10, "metadata.title": "The '
    'Vergecast"}`. The rest of the block, comments included, stays as '
    "written. `null` overrides a default with nothing."
)
_EDIT_UNSET = "Keys to remove, so their defaults apply."
_EDIT_YAML = (
    "The feed's whole block as YAML, without the feed ID line. Replaces "
    "the block and its comments. Not combinable with `set` or `unset`."
)


class PreviewFeedArguments(Arguments):
    """Arguments of preview_feed."""

    feed_id: str
    set: dict[str, Any] | None = Field(default=None, description=_EDIT_SET)
    unset: list[str] | None = Field(default=None, description=_EDIT_UNSET)
    yaml: str | None = Field(default=None, description=_EDIT_YAML)
    limit: int = Field(
        default=50,
        ge=1,
        le=500,
        description=(
            "How many of the source's newest videos or posts to test. A post can "
            "return several entries."
        ),
    )
    recapture: bool = Field(
        default=False,
        description="`true` fetches the source again instead of using the cache.",
    )
    show: PreviewShow = Field(
        default=PreviewShow.ALL,
        description=(
            "`changes`: only entries whose outcome differs from the current config."
        ),
    )


class SetFeedArguments(Arguments):
    """Arguments of set_feed."""

    feed_id: str
    reason: str = Field(description=_REASON)
    set: dict[str, Any] | None = Field(default=None, description=_EDIT_SET)
    unset: list[str] | None = Field(default=None, description=_EDIT_UNSET)
    yaml: str | None = Field(default=None, description=_EDIT_YAML)


class SetConfigArguments(Arguments):
    """Arguments of set_config."""

    section: Section
    reason: str = Field(description=_REASON)
    set: dict[str, Any] | None = Field(
        default=None, description="Keys in that section."
    )
    unset: list[str] | None = Field(default=None, description="Keys in that section.")


class RemoveFeedArguments(Arguments):
    """Arguments of remove_feed."""

    feed_id: str
    reason: str = Field(description=_REASON)
    purge: bool = Field(
        default=False,
        description="`true` also deletes the feed's media, RSS and history for good.",
    )


class SyncFeedArguments(Arguments):
    """Arguments of sync_feed."""

    feed_id: str
    since: IsoDate | None = Field(
        default=None,
        description=(
            "Moves the sync cursor back to this date first, so entries uploaded "
            "on or after it are reconsidered."
        ),
    )


class AddDownloadArguments(Arguments):
    """Arguments of add_download."""

    feed_id: str
    url: str = Field(json_schema_extra={"format": "uri"})


class RetryDownloadsArguments(Arguments):
    """Arguments of retry_downloads."""

    feed_id: str
    download_ids: list[str] | None = Field(
        default=None, description="Omit for every download in `ERROR`."
    )


class RefreshMetadataArguments(Arguments):
    """Arguments of refresh_metadata."""

    feed_id: str
    download_ids: list[str] | None = Field(
        description="`null` for every download in `DOWNLOADED`."
    )
    what: list[Refresh] = Field(
        default=[Refresh.METADATA],
        min_length=1,
        description=(
            "`metadata` re-fetches what the source says about the episode; a "
            "chapter list that changed in the description has the chapters written "
            "again. `transcript` redoes the transcript: on a feed with `transcribe` "
            "on, this server transcribes and edits the episode and writes its "
            "chapters again; on any other feed, the source's captions are fetched "
            "again. `edit` edits the transcript again and writes the chapters "
            "again. `chapters` writes the chapters again from the transcript as it "
            "stands. Transcribing takes minutes for each episode, and each edit and "
            "each set of chapters is billed by the editor's provider."
        ),
    )


class RemoveDownloadsArguments(Arguments):
    """Arguments of remove_downloads."""

    feed_id: str
    download_ids: list[str]
    reason: str = Field(description=_REASON)


class ListCallsArguments(Arguments):
    """Arguments of list_calls."""

    outcome: CallOutcome | None = None
    name: str | None = Field(
        default=None,
        description="One tool or route, such as `set_feed` or `PATCH /feeds/{feed_id}`.",
    )
    since: IsoDateOrDateTime | None = None
    limit: int = Field(default=50, ge=1, le=200)


READ_GUIDE = Tool(
    name="read_guide",
    description=(
        "The operating guide for these tools: how to combine them to add or change "
        "a feed, write yt-dlp filters, find out why an episode is missing, "
        "duplicated, late or failing, find and clip what was said in an "
        "episode, and correct a transcript."
    ),
    annotations=READ_ONLY,
    arguments=ReadGuideArguments,
    output_schema=object_of(nullable=False, guide=STRING),
    call=lambda operations, arguments: operations.read_guide(arguments.topic),
    text_field="guide",
)

GET_STATUS = Tool(
    name="get_status",
    description=(
        "Reports the state of the server and of every feed: feed IDs, sync state, "
        "failures, and what is running now. Start here when you do not know a "
        "feed's ID or what is wrong."
    ),
    annotations=READ_ONLY,
    arguments=NoArguments,
    output_schema=object_of(
        nullable=False,
        config=object_of(nullable=False, status=enum_of(ConfigStatus, nullable=False)),
        running=object_of(nullable=True, **_RUN),
        transcription=object_of(
            nullable=False,
            queued=INTEGER,
            current=array_of(
                object_of(nullable=False, feed_id=STRING, download_id=STRING)
            ),
        ),
        editor=object_of(
            nullable=False,
            model=NULLABLE_STRING,
            failed=array_of(
                object_of(nullable=False, feed_id=STRING, download_ids=array_of(STRING))
            ),
            error=NULLABLE_STRING,
        ),
        feeds=array_of(
            object_of(
                nullable=False,
                feed_id=STRING,
                title=NULLABLE_STRING,
                state=enum_of(FeedState, nullable=False),
                consecutive_failures=INTEGER,
            )
        ),
    ),
    call=lambda operations, _: operations.get_status(),
)

GET_FEED = Tool(
    name="get_feed",
    description=(
        "Returns one feed in full: its raw YAML, the effective config after "
        "defaults, the sync cursor, the schedule, recent runs and download counts. "
        "Use before changing a feed and to check how it is doing."
    ),
    annotations=READ_ONLY,
    arguments=GetFeedArguments,
    output_schema=object_of(
        nullable=False,
        feed_id=STRING,
        yaml=NULLABLE_STRING,
        state=enum_of(FeedState, nullable=False),
        recent_runs=array_of(object_of(nullable=False, **_RUN)),
    ),
    call=lambda operations, arguments: operations.get_feed(arguments.feed_id),
)

LIST_DOWNLOADS = Tool(
    name="list_downloads",
    description=(
        "Lists a feed's downloads (its episodes), newest first. Use to find a "
        "download_id, to see what is queued or failing, or to spot duplicates. It "
        "shows only what anypod stored; for entries anypod saw in the source and "
        "did not take, use get_history."
    ),
    annotations=READ_ONLY,
    arguments=ListDownloadsArguments,
    output_schema=object_of(
        nullable=False,
        downloads=array_of(
            object_of(
                nullable=False,
                download_id=STRING,
                title=STRING,
                status=enum_of(ShownStatus, nullable=False),
                published=STRING,
                transcript=enum_of(TranscriptKind, nullable=False),
            )
        ),
        total=INTEGER,
        truncated=NULLABLE_STRING,
    ),
    call=lambda operations, arguments: operations.list_downloads(
        arguments.feed_id,
        arguments.status,
        arguments.query,
        arguments.published_after,
        arguments.published_before,
        arguments.limit,
        0,
    ),
)

GET_DOWNLOAD = Tool(
    name="get_download",
    description=(
        "Returns one download in full: its description as the source gives it, its "
        "chapters, its length, its status and a link to its source. Use to learn what "
        "an episode is about and where each topic and ad starts."
    ),
    annotations=READ_ONLY,
    arguments=GetDownloadArguments,
    output_schema=object_of(
        nullable=False,
        feed_id=STRING,
        download_id=STRING,
        title=STRING,
        description=NULLABLE_STRING,
        chapters=array_of(
            object_of(nullable=False, start=STRING, title=STRING, ad=BOOLEAN)
        ),
        published=STRING,
        duration=STRING,
        status=enum_of(ShownStatus, nullable=False),
        transcript=enum_of(TranscriptKind, nullable=False),
        source_url=STRING,
    ),
    call=lambda operations, arguments: operations.get_download(
        arguments.feed_id, arguments.download_id
    ),
)

_SENTENCE = {
    "start": STRING,
    "end": STRING,
    "speaker": NULLABLE_STRING,
    "text": STRING,
}

SEARCH_TRANSCRIPTS = Tool(
    name="search_transcripts",
    description=(
        "Searches what was said in every episode that has a transcript. Returns "
        "matching episodes, best first, each with up to three passages, their "
        "times and a link that opens the source at that moment. Use to find where "
        "something was said."
    ),
    annotations=READ_ONLY,
    arguments=SearchTranscriptsArguments,
    output_schema=object_of(
        nullable=False,
        episodes=array_of(
            object_of(
                nullable=False,
                feed_id=STRING,
                download_id=STRING,
                title=STRING,
                published=STRING,
                passages=array_of(
                    object_of(
                        nullable=False,
                        **_SENTENCE,
                        source_url_at_start=NULLABLE_STRING,
                    )
                ),
            )
        ),
        total=INTEGER,
        truncated=NULLABLE_STRING,
    ),
    call=lambda operations, arguments: operations.search_transcripts(
        arguments.query,
        arguments.feed_id,
        arguments.speaker,
        arguments.published_after,
        arguments.published_before,
        arguments.limit,
    ),
)

READ_TRANSCRIPT = Tool(
    name="read_transcript",
    description=(
        "Returns one episode's transcript from `start`, as sentences with their "
        "times and speakers, up to 2,000 words a call. Use to read around a search "
        "passage and to choose where a clip starts and ends."
    ),
    annotations=READ_ONLY,
    arguments=ReadTranscriptArguments,
    output_schema=object_of(
        nullable=False,
        title=STRING,
        duration=STRING,
        transcript=enum_of(
            (TranscriptKind.SOURCE, TranscriptKind.ANYPOD), nullable=False
        ),
        speakers=array_of(object_of(nullable=False, speaker=STRING, share=NUMBER)),
        sentences=array_of(object_of(nullable=False, **_SENTENCE)),
        next_start=NULLABLE_STRING,
    ),
    call=lambda operations, arguments: operations.read_transcript(
        arguments.feed_id, arguments.download_id, arguments.start, arguments.end
    ),
)

_CLIP = object_of(
    nullable=False,
    clip_id=STRING,
    title=STRING,
    feed_id=STRING,
    download_id=STRING,
    episode_title=STRING,
    start=STRING,
    end=STRING,
    duration=STRING,
    video=BOOLEAN,
    captions=enum_of(ClipCaptions, nullable=False),
    status=enum_of(ClipStatus, nullable=False),
    note=NULLABLE_STRING,
    url=STRING,
    file_url=STRING,
    source_url_at_start=NULLABLE_STRING,
    first_sentence=NULLABLE_STRING,
    last_sentence=NULLABLE_STRING,
    created=STRING,
)

CREATE_CLIP = Tool(
    name="create_clip",
    description=(
        "Cuts a clip from an episode and returns a link to its page, which has a "
        "player and the clip's transcript, and a link to the media file. The same "
        "arguments return the same clip."
    ),
    annotations=WRITES_ADDITIVE_IDEMPOTENT,
    arguments=CreateClipArguments,
    output_schema=_CLIP,
    call=lambda operations, arguments: operations.create_clip(
        arguments.feed_id,
        arguments.download_id,
        arguments.start,
        arguments.end,
        arguments.title,
        arguments.audio_only,
        arguments.captions,
        HOLD_SECONDS,
    ),
)

LIST_CLIPS = Tool(
    name="list_clips",
    description=(
        "Lists clips cut earlier, newest first, 20 at most, with their links. Use "
        "to find a clip again, and to check on one still rendering."
    ),
    annotations=READ_ONLY,
    arguments=ListClipsArguments,
    output_schema=object_of(
        nullable=False,
        clips=array_of(_CLIP),
        total=INTEGER,
        truncated=NULLABLE_STRING,
    ),
    call=lambda operations, arguments: operations.list_clips(
        arguments.clip_id, arguments.feed_id, arguments.download_id, arguments.query
    ),
)

REMOVE_CLIP = Tool(
    name="remove_clip",
    description="Deletes a clip and its media file.",
    annotations=WRITES_DESTRUCTIVE,
    arguments=RemoveClipArguments,
    output_schema=object_of(nullable=False, clip_id=STRING, title=STRING),
    call=lambda operations, arguments: operations.remove_clip(arguments.clip_id),
)

NAME_SPEAKER = Tool(
    name="name_speaker",
    description=(
        "Names or renames a speaker in one episode's transcript. The name follows "
        "the voice into every episode of the podcast it is recognised in. Use when "
        "a transcript has the wrong name for someone or leaves them numbered."
    ),
    annotations=WRITES_DESTRUCTIVE,
    arguments=NameSpeakerArguments,
    output_schema=object_of(
        nullable=False, speaker=STRING, episodes=INTEGER, note=NULLABLE_STRING
    ),
    call=lambda operations, arguments: operations.name_speaker(
        arguments.feed_id,
        arguments.download_id,
        arguments.speaker,
        arguments.name,
        arguments.dry_run,
    ),
)

FIX_SPELLING = Tool(
    name="fix_spelling",
    description=(
        "Replaces a misspelling with the right words wherever it appears, as whole "
        "words, ignoring case: in one episode, or in every episode of the podcast, "
        "including new ones."
    ),
    annotations=WRITES,
    arguments=FixSpellingArguments,
    output_schema=object_of(
        nullable=False, places=INTEGER, episodes=INTEGER, contexts=array_of(STRING)
    ),
    call=lambda operations, arguments: operations.fix_spelling(
        arguments.feed_id,
        arguments.download_id,
        arguments.wrong,
        arguments.right,
        arguments.dry_run,
    ),
)

LIST_SPELLINGS = Tool(
    name="list_spellings",
    description=(
        "Lists the spellings a podcast remembers, which replace words in the raw "
        "transcript."
    ),
    annotations=READ_ONLY,
    arguments=ListSpellingsArguments,
    output_schema=object_of(
        nullable=False,
        spellings=array_of(
            object_of(
                nullable=False,
                wrong=STRING,
                right=STRING,
                download_id=NULLABLE_STRING,
                created=STRING,
            )
        ),
        total=INTEGER,
        truncated=NULLABLE_STRING,
    ),
    call=lambda operations, arguments: operations.list_spellings(
        arguments.feed_id, arguments.query
    ),
)

REMOVE_SPELLING = Tool(
    name="remove_spelling",
    description=(
        "Removes a spelling a podcast remembers, so those words revert to the raw "
        "transcript."
    ),
    annotations=WRITES_DESTRUCTIVE,
    arguments=RemoveSpellingArguments,
    output_schema=object_of(
        nullable=False, wrong=STRING, right=STRING, episodes=INTEGER
    ),
    call=lambda operations, arguments: operations.remove_spelling(
        arguments.feed_id, arguments.wrong
    ),
)

GET_HISTORY = Tool(
    name="get_history",
    description=(
        "Returns the recorded timeline of events, newest first. Use to find out "
        "why an episode is missing, duplicated, late or failing. It holds only "
        "what anypod saw; to check what the source lists now, use preview_feed."
    ),
    annotations=READ_ONLY,
    arguments=GetHistoryArguments,
    output_schema=object_of(
        nullable=False,
        events=array_of(_EVENT),
        truncated=INTEGER,
        recorded_since=NULLABLE_STRING,
    ),
    call=lambda operations, arguments: operations.get_history(
        arguments.feed_id,
        arguments.download_id,
        arguments.query,
        arguments.run_id,
        arguments.types,
        arguments.since,
        arguments.until,
        arguments.limit,
    ),
)

GET_CONFIG = Tool(
    name="get_config",
    description=(
        "Returns feeds.yaml, the defaults every feed inherits, and the server "
        "settings. Use before changing defaults or settings, and to read an "
        "earlier revision of the file."
    ),
    annotations=READ_ONLY,
    arguments=GetConfigArguments,
    output_schema=object_of(
        nullable=False,
        yaml=STRING,
        revision=STRING,
        status=enum_of(ConfigStatus, nullable=False),
        settings=array_of(
            object_of(nullable=False, name=STRING, value={}, restart_required=BOOLEAN)
        ),
    ),
    call=lambda operations, arguments: operations.get_config(arguments.revision),
)

GET_RUN = Tool(
    name="get_run",
    description=(
        "Returns one run's status, progress and errors, waiting up to 20 seconds "
        "for a run still going. A run that downloads or converts media can take "
        "hours."
    ),
    annotations=READ_ONLY,
    arguments=GetRunArguments,
    output_schema=object_of(nullable=False, **_RUN),
    call=lambda operations, arguments: operations.get_run(
        arguments.run_id, HOLD_SECONDS
    ),
)

PREVIEW_FEED = Tool(
    name="preview_feed",
    description=(
        "Tests what a feed would select from its source. With no edit it tests the "
        "feed's current config; with an edit it tests that change. Works for new "
        "feeds as well. Use before set_feed changes url, yt_args, since or "
        "keep_last, and to check whether the source lists an episode at all. "
        "Caches the source for 6 hours."
    ),
    annotations=READ_ONLY_ONLINE,
    arguments=PreviewFeedArguments,
    output_schema=object_of(
        nullable=False,
        status=enum_of(PreviewStatus, nullable=False),
        run=object_of(nullable=False, **_RUN),
        revision=STRING,
        capture=object_of(
            nullable=False,
            captured_at=STRING,
            entries=INTEGER,
            limit=INTEGER,
            source_url=STRING,
            yt_dlp_version=STRING,
            errors=array_of(object_of(nullable=False, count=INTEGER, message=STRING)),
        ),
        summary=object_of(
            nullable=False, selected=INTEGER, rejected=object_of(nullable=False)
        ),
        entries=array_of(
            object_of(
                nullable=False,
                download_id=STRING,
                title=NULLABLE_STRING,
                upload_date=NULLABLE_STRING,
                duration=NULLABLE_NUMBER,
                decision=enum_of(Decision, nullable=False),
                rule=enum_of(RULES, nullable=True),
                format=object_of(
                    nullable=True,
                    ext=NULLABLE_STRING,
                    vcodec=NULLABLE_STRING,
                    acodec=NULLABLE_STRING,
                ),
                existing_status=enum_of(ShownStatus, nullable=True),
            )
        ),
        stopped=object_of(
            nullable=True,
            download_id=STRING,
            title=NULLABLE_STRING,
            upload_date=NULLABLE_STRING,
        ),
        changes=object_of(
            nullable=False,
            would_add=array_of(STRING),
            no_longer_selected=array_of(STRING),
        ),
        config_effects=array_of(STRING),
        diff=STRING,
        not_replayable=array_of(STRING),
    ),
    call=lambda operations, arguments: operations.preview_feed(
        arguments.feed_id,
        None
        if arguments.set is None and arguments.unset is None and arguments.yaml is None
        else FeedEdit(set=arguments.set, unset=arguments.unset, yaml=arguments.yaml),
        arguments.limit,
        arguments.recapture,
        arguments.show,
        RunTrigger.MCP,
        HOLD_SECONDS,
    ),
)

SET_FEED = Tool(
    name="set_feed",
    description=(
        "Creates or changes a feed in feeds.yaml, applied without a restart. "
        "Changing url, since or keep_last can add, archive or restore downloads; "
        "preview_feed shows the effect first. A new scheduled feed starts its "
        "first sync by itself."
    ),
    annotations=WRITES_DESTRUCTIVE_IDEMPOTENT_ONLINE,
    arguments=SetFeedArguments,
    output_schema=object_of(
        nullable=False,
        revision=STRING,
        diff=STRING,
        run=object_of(nullable=False, **_RUN),
        warnings=array_of(STRING),
    ),
    call=lambda operations, arguments: operations.set_feed(
        arguments.feed_id,
        FeedEdit(set=arguments.set, unset=arguments.unset, yaml=arguments.yaml),
        ConfigSource.MCP,
        arguments.reason,
        HOLD_SECONDS,
    ),
)

SET_CONFIG = Tool(
    name="set_config",
    description=(
        "Changes the defaults every feed inherits, or a server setting, in "
        "feeds.yaml. Defaults apply at once; a server setting applies at the next "
        "restart."
    ),
    annotations=WRITES_DESTRUCTIVE_IDEMPOTENT_ONLINE,
    arguments=SetConfigArguments,
    output_schema=object_of(
        nullable=False,
        revision=STRING,
        diff=STRING,
        runs=array_of(object_of(nullable=False, **_RUN)),
        warnings=array_of(STRING),
    ),
    call=lambda operations, arguments: operations.set_config(
        arguments.section,
        arguments.set or {},
        arguments.unset or [],
        ConfigSource.MCP,
        arguments.reason,
        HOLD_SECONDS,
    ),
)

REMOVE_FEED = Tool(
    name="remove_feed",
    description=(
        "Retires a feed: removes its block from feeds.yaml and stops syncing it. "
        "Its downloads and RSS keep being served, and adding the block back with "
        "set_feed restores it, unless `purge` deletes them."
    ),
    annotations=WRITES_DESTRUCTIVE,
    arguments=RemoveFeedArguments,
    output_schema=object_of(
        nullable=False,
        revision=STRING,
        diff=STRING,
        run=object_of(nullable=False, **_RUN),
        warnings=array_of(STRING),
    ),
    call=lambda operations, arguments: operations.remove_feed(
        arguments.feed_id,
        arguments.purge,
        ConfigSource.MCP,
        arguments.reason,
        HOLD_SECONDS,
    ),
)

SYNC_FEED = Tool(
    name="sync_feed",
    description=(
        "Syncs a feed now: fetches and downloads its new entries from the source."
    ),
    annotations=WRITES_ADDITIVE_ONLINE,
    arguments=SyncFeedArguments,
    output_schema=object_of(nullable=False, **_RUN),
    call=lambda operations, arguments: operations.sync_feed(
        arguments.feed_id, arguments.since, RunTrigger.MCP, HOLD_SECONDS
    ),
)

ADD_DOWNLOAD = Tool(
    name="add_download",
    description=(
        "Adds one video or post by URL to a feed. Use for manual feeds, and when "
        "a scheduled feed's source does not list an episode that exists. The "
        "feed's `since` and `keep_last` still apply: an episode outside them is "
        "archived by the same run."
    ),
    annotations=WRITES_ADDITIVE_ONLINE,
    arguments=AddDownloadArguments,
    output_schema=object_of(nullable=False, **_RUN, download_id=STRING, new=BOOLEAN),
    call=lambda operations, arguments: operations.add_download(
        arguments.feed_id, arguments.url, RunTrigger.MCP, HOLD_SECONDS
    ),
)

RETRY_DOWNLOADS = Tool(
    name="retry_downloads",
    description=(
        "Queues downloads to be fetched again. Use to retry failed downloads, "
        "replace a bad file, or restore a removed download."
    ),
    annotations=WRITES_ONLINE,
    arguments=RetryDownloadsArguments,
    output_schema=object_of(nullable=False, **_RUN),
    call=lambda operations, arguments: operations.retry_downloads(
        arguments.feed_id, arguments.download_ids, RunTrigger.MCP, HOLD_SECONDS
    ),
)

REFRESH_METADATA = Tool(
    name="refresh_metadata",
    description=(
        "Refreshes existing downloads without downloading the media again: their "
        "metadata from the source, their transcript, its edit, or their chapters. "
        "Use when the source changed something after the download, or to "
        "transcribe episodes downloaded before `transcribe` was on."
    ),
    annotations=WRITES_ONLINE,
    arguments=RefreshMetadataArguments,
    output_schema=object_of(nullable=False, **_RUN),
    call=lambda operations, arguments: operations.refresh_metadata(
        arguments.feed_id,
        arguments.download_ids,
        frozenset(arguments.what),
        RunTrigger.MCP,
        HOLD_SECONDS,
    ),
)

REMOVE_DOWNLOADS = Tool(
    name="remove_downloads",
    description=(
        "Removes downloads from a feed and its RSS, deletes their media, and keeps "
        "later syncs from fetching them again. Use for duplicates and unwanted "
        "episodes; retry_downloads restores one."
    ),
    annotations=WRITES_DESTRUCTIVE,
    arguments=RemoveDownloadsArguments,
    output_schema=object_of(
        nullable=False,
        downloads=array_of(object_of(nullable=False, download_id=STRING, title=STRING)),
    ),
    call=lambda operations, arguments: operations.remove_downloads(
        arguments.feed_id, arguments.download_ids, arguments.reason
    ),
)

LIST_CALLS = Tool(
    name="list_calls",
    description=(
        "Lists recorded calls to anypod's tools and admin API, newest first. Use "
        "to find patterns in how tools are used."
    ),
    annotations=READ_ONLY,
    arguments=ListCallsArguments,
    output_schema=object_of(
        nullable=False,
        calls=array_of(
            object_of(
                nullable=False,
                at=STRING,
                name=STRING,
                outcome=enum_of(CallOutcome, nullable=False),
                error=NULLABLE_STRING,
            )
        ),
        truncated=NULLABLE_STRING,
        recorded_since=NULLABLE_STRING,
    ),
    call=lambda operations, arguments: operations.list_calls(
        None, arguments.name, arguments.outcome, arguments.since, arguments.limit
    ),
)

TOOLS: tuple[Tool[Any], ...] = (
    READ_GUIDE,
    GET_STATUS,
    GET_FEED,
    LIST_DOWNLOADS,
    GET_DOWNLOAD,
    SEARCH_TRANSCRIPTS,
    READ_TRANSCRIPT,
    CREATE_CLIP,
    LIST_CLIPS,
    REMOVE_CLIP,
    NAME_SPEAKER,
    FIX_SPELLING,
    LIST_SPELLINGS,
    REMOVE_SPELLING,
    GET_HISTORY,
    GET_CONFIG,
    GET_RUN,
    PREVIEW_FEED,
    SET_FEED,
    SET_CONFIG,
    REMOVE_FEED,
    SYNC_FEED,
    ADD_DOWNLOAD,
    RETRY_DOWNLOADS,
    REFRESH_METADATA,
    REMOVE_DOWNLOADS,
    LIST_CALLS,
)
"""Every tool, in the order ``tools/list`` lists them."""
