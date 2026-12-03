"""Admin endpoints (private/local-only), shaped around the jobs an operator does.

This router exposes administration endpoints intended for trusted access only.
It should be served from a separate FastAPI app bound to a private interface
or port, and not exposed on the public internet.

Each endpoint is a REST adapter over one service in ``anypod.operations``: it
parses the request, calls the service, and returns its result. Refusals and
failures are Anypod exceptions, which the app's exception handlers turn into
responses. An endpoint that starts a run takes ``wait``, the seconds to hold
for the run to finish before returning it.
"""

from typing import Annotated, Any, Literal

from fastapi import APIRouter, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field
import yaml

from ...config import Section
from ...db.types import (
    CallInterface,
    CallOutcome,
    ClipCaptions,
    ConfigSource,
    DownloadStatus,
    EventType,
    RunKind,
    RunStatus,
    RunTrigger,
)
from ...exceptions import InvalidArgumentsError
from ...operations import (
    AddDownloadResult,
    CallList,
    ClipList,
    ClipResult,
    ConfigView,
    ConfigWriteResult,
    DownloadList,
    DownloadRow,
    FeedDetail,
    FeedEdit,
    FeedList,
    FeedRemoval,
    FeedWriteResult,
    GuideTopic,
    History,
    Preview,
    PreviewCapturing,
    PreviewShow,
    RemovedClip,
    RemovedDownloads,
    RemovedSpelling,
    RevisionList,
    RunList,
    RunResult,
    SpeakerNameResult,
    SpellingFixResult,
    SpellingList,
    Status,
    TranscriptPage,
    TranscriptSearch,
)
from ...operations.arguments import (
    EpisodeTime,
    IsoDate,
    IsoDateOrDateTime,
    IsoDateOrDateTimeEnd,
)
from ..call_recording import note_run
from ..dependencies import OperationsDep

router = APIRouter(prefix="/admin")

MAX_WAIT_SECONDS = 50

Wait = Annotated[
    int,
    Query(
        ge=0,
        le=MAX_WAIT_SECONDS,
        description="Seconds to hold for the run to finish before returning it.",
    ),
]


Reason = Annotated[str | None, Query(min_length=1, description="One sentence on why.")]

YAML_MEDIA_TYPE = "application/yaml"
MARKDOWN_MEDIA_TYPE = "text/markdown"


class _Request(BaseModel):
    """Base for request bodies, which refuse parameters they do not declare."""

    model_config = ConfigDict(extra="forbid")


@router.get("/status")
async def get_status(operations: OperationsDep) -> Status:
    """Report the state of the server and of every feed."""
    return await operations.get_status()


@router.get("/feeds")
async def list_feeds(operations: OperationsDep) -> FeedList:
    """Report the state of every feed, configured or retired."""
    return await operations.list_feeds()


@router.get("/feeds/{feed_id}")
async def get_feed(feed_id: str, operations: OperationsDep) -> FeedDetail:
    """Return one feed in full, configured or retired."""
    return await operations.get_feed(feed_id)


class FeedPatchRequest(_Request):
    """Body of a request that sets and unsets keys in a feed's block.

    Attributes:
        set: Keys to set, such as ``{"keep_last": 10, "metadata.title": "…"}``.
            The rest of the block, comments included, stays as written.
            ``null`` overrides a default with nothing.
        unset: Keys to remove, so their defaults apply.
        reason: One sentence on why.
    """

    set: dict[str, Any] | None = None
    unset: list[str] | None = None
    reason: str | None = Field(default=None, min_length=1)


@router.patch("/feeds/{feed_id}")
async def patch_feed(
    request: Request,
    feed_id: str,
    payload: FeedPatchRequest,
    operations: OperationsDep,
    wait: Wait = 0,
) -> FeedWriteResult:
    """Set and unset keys in a feed's block, creating the feed when it is new."""
    result = await operations.set_feed(
        feed_id,
        FeedEdit(set=payload.set, unset=payload.unset, yaml=None),
        ConfigSource.API,
        payload.reason,
        wait,
    )
    note_run(request, result.run.run_id)
    return result


class FeedPutRequest(_Request):
    """Body of a request that replaces a feed's whole block.

    Send exactly one of ``yaml`` and ``config``.

    Attributes:
        yaml: The feed's block as YAML, without the feed ID line, comments
            included.
        config: The feed's keys as an object, written as the block.
        reason: One sentence on why.
    """

    yaml: str | None = None
    config: dict[str, Any] | None = None
    reason: str | None = Field(default=None, min_length=1)


@router.put("/feeds/{feed_id}")
async def put_feed(
    request: Request,
    feed_id: str,
    payload: FeedPutRequest,
    operations: OperationsDep,
    wait: Wait = 0,
) -> FeedWriteResult:
    """Replace a feed's whole block, creating the feed when it is new."""
    if (payload.yaml is None) == (payload.config is None):
        raise InvalidArgumentsError("Send exactly one of yaml and config.")
    block = (
        payload.yaml
        if payload.yaml is not None
        else yaml.safe_dump(payload.config, sort_keys=False, allow_unicode=True)
    )
    result = await operations.set_feed(
        feed_id,
        FeedEdit(set=None, unset=None, yaml=block),
        ConfigSource.API,
        payload.reason,
        wait,
    )
    note_run(request, result.run.run_id)
    return result


@router.delete("/feeds/{feed_id}")
async def remove_feed(
    request: Request,
    feed_id: str,
    operations: OperationsDep,
    reason: Reason = None,
    purge: Annotated[
        bool,
        Query(description="Also delete the feed's media, RSS and history for good."),
    ] = False,
    wait: Wait = 0,
) -> FeedRemoval:
    """Retire a feed: remove its block from feeds.yaml and stop syncing it."""
    result = await operations.remove_feed(
        feed_id, purge, ConfigSource.API, reason, wait
    )
    note_run(request, result.run.run_id)
    return result


class PreviewRequest(_Request):
    """Body of a preview request: an edit to test, or none, and what to test.

    Attributes:
        set: Keys to set, as in a ``PATCH`` of the feed.
        unset: Keys to remove, so their defaults apply.
        yaml: The feed's whole block as YAML, as in a ``PUT`` of the feed. Not
            combinable with ``set`` or ``unset``.
        limit: How many of the source's newest videos or posts to test. A post can
            return several entries.
        recapture: ``true`` fetches the source again instead of using the cache.
        show: ``changes``: only entries whose outcome differs from the current
            config.
    """

    set: dict[str, Any] | None = None
    unset: list[str] | None = None
    yaml: str | None = None
    limit: int = Field(default=50, ge=1, le=500)
    recapture: bool = False
    show: PreviewShow = PreviewShow.ALL


@router.post("/feeds/{feed_id}/preview")
async def preview_feed(
    request: Request,
    feed_id: str,
    operations: OperationsDep,
    wait: Wait = 0,
    payload: PreviewRequest | None = None,
) -> Preview | PreviewCapturing:
    """Test what a feed's config, or an edit to it, selects from its source."""
    payload = payload or PreviewRequest()
    edit = (
        None
        if payload.set is None and payload.unset is None and payload.yaml is None
        else FeedEdit(set=payload.set, unset=payload.unset, yaml=payload.yaml)
    )
    result = await operations.preview_feed(
        feed_id,
        edit,
        payload.limit,
        payload.recapture,
        payload.show,
        RunTrigger.API,
        wait,
    )
    if isinstance(result, PreviewCapturing):
        note_run(request, result.run.run_id)
    return result


class SyncRequest(_Request):
    """Body of a sync request.

    Attributes:
        since: Moves the sync cursor back to this date first, so entries
            uploaded on or after it are reconsidered.
    """

    since: IsoDate | None = None


@router.post("/feeds/{feed_id}/sync")
async def sync_feed(
    request: Request,
    feed_id: str,
    operations: OperationsDep,
    wait: Wait = 0,
    payload: SyncRequest | None = None,
) -> RunResult:
    """Sync a feed now: fetch and download its new entries from the source."""
    since = payload.since if payload else None
    run = await operations.sync_feed(feed_id, since, RunTrigger.API, wait)
    note_run(request, run.run_id)
    return run


class RetryRequest(_Request):
    """Body of a retry request.

    Attributes:
        download_ids: Omit for every download in ERROR.
    """

    download_ids: list[str] | None = None


@router.post("/feeds/{feed_id}/retry")
async def retry_downloads(
    request: Request,
    feed_id: str,
    operations: OperationsDep,
    wait: Wait = 0,
    payload: RetryRequest | None = None,
) -> RunResult:
    """Queue downloads to be fetched again, whatever their status."""
    download_ids = payload.download_ids if payload else None
    run = await operations.retry_downloads(feed_id, download_ids, RunTrigger.API, wait)
    note_run(request, run.run_id)
    return run


class RefreshMetadataRequest(_Request):
    """Body of a metadata refresh request.

    Attributes:
        download_ids: The downloads to refresh.
        include_transcript: Fetch each transcript even if its metadata is unchanged.
    """

    download_ids: list[str]
    include_transcript: bool = False


@router.post("/feeds/{feed_id}/refresh-metadata")
async def refresh_metadata(
    request: Request,
    feed_id: str,
    payload: RefreshMetadataRequest,
    operations: OperationsDep,
    wait: Wait = 0,
) -> RunResult:
    """Re-fetch downloads' metadata without downloading their media again."""
    run = await operations.refresh_metadata(
        feed_id,
        payload.download_ids,
        payload.include_transcript,
        RunTrigger.API,
        wait,
    )
    note_run(request, run.run_id)
    return run


def _uppercase(value: Any) -> Any:
    """Accept a download status in any case."""
    return value.strip().upper() if isinstance(value, str) else value


@router.get("/feeds/{feed_id}/downloads")
async def list_downloads(
    feed_id: str,
    operations: OperationsDep,
    status: Annotated[
        DownloadStatus | None, BeforeValidator(_uppercase), Query()
    ] = None,
    q: Annotated[
        str | None,
        Query(description="Case-insensitive substring of the title."),
    ] = None,
    published_after: Annotated[IsoDate | None, Query(description="Inclusive.")] = None,
    published_before: Annotated[IsoDate | None, Query(description="Inclusive.")] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> DownloadList:
    """List a feed's downloads (its episodes), newest first."""
    return await operations.list_downloads(
        feed_id, status, q, published_after, published_before, limit, offset
    )


@router.get("/feeds/{feed_id}/downloads/{download_id}")
async def get_download(
    feed_id: str,
    download_id: str,
    operations: OperationsDep,
    fields: Annotated[
        str | None,
        Query(description="Comma-separated columns to include; omit for all."),
    ] = None,
) -> DownloadRow:
    """Return a download's stored columns."""
    requested = (
        None
        if fields is None
        else [field.strip() for field in fields.split(",") if field.strip()]
    )
    return await operations.get_download(feed_id, download_id, requested)


class AddDownloadRequest(_Request):
    """Body of a request to add a download by URL.

    Attributes:
        url: URL of one video or post.
    """

    url: str = Field(min_length=1, json_schema_extra={"format": "uri"})


@router.get("/feeds/{feed_id}/downloads/{download_id}/transcript")
async def read_transcript(
    feed_id: str,
    download_id: str,
    operations: OperationsDep,
    start: Annotated[
        EpisodeTime | None,
        Query(description="Such as `1:13:30`. Omit for the beginning."),
    ] = None,
    end: Annotated[
        EpisodeTime | None, Query(description="Omit to read 2,000 words.")
    ] = None,
) -> TranscriptPage:
    """Return one episode's transcript from `start`, up to 2,000 words."""
    return await operations.read_transcript(feed_id, download_id, start, end)


class NameSpeakerRequest(_Request):
    """Body of a request to name a speaker an episode's transcript shows.

    Attributes:
        speaker: As the transcript shows them, such as `Speaker 2`.
        name: The name; null removes it. A name already in use on this
            podcast combines the two speakers into one.
        dry_run: `true` reports what the change would do and changes nothing.
    """

    speaker: str
    name: str | None
    dry_run: bool = False


@router.post("/feeds/{feed_id}/downloads/{download_id}/speakers")
async def name_speaker(
    feed_id: str,
    download_id: str,
    payload: NameSpeakerRequest,
    operations: OperationsDep,
) -> SpeakerNameResult:
    """Name, rename or unname a speaker one episode's transcript shows."""
    return await operations.name_speaker(
        feed_id, download_id, payload.speaker, payload.name, payload.dry_run
    )


@router.post("/feeds/{feed_id}/downloads")
async def add_download(
    request: Request,
    feed_id: str,
    payload: AddDownloadRequest,
    operations: OperationsDep,
    wait: Wait = 0,
) -> AddDownloadResult:
    """Add one video or post by URL to a feed, scheduled or manual."""
    run = await operations.add_download(feed_id, payload.url, RunTrigger.API, wait)
    note_run(request, run.run_id)
    return run


@router.delete("/feeds/{feed_id}/downloads/{download_id}")
async def remove_download(
    feed_id: str,
    download_id: str,
    operations: OperationsDep,
    reason: Annotated[str, Query(min_length=1, description="One sentence on why.")],
) -> RemovedDownloads:
    """Remove a download from its feed and RSS, delete its media, and keep it skipped."""
    return await operations.remove_downloads(feed_id, [download_id], reason)


@router.get("/transcripts/search")
async def search_transcripts(
    operations: OperationsDep,
    q: Annotated[
        str,
        Query(
            min_length=1,
            description=(
                "Words that must all appear in the episode. A word also matches "
                'longer words that start with it. `"an exact phrase"` and `-word` '
                "narrow it; `OR` widens it."
            ),
        ),
    ],
    feed_id: str | None = None,
    speaker: Annotated[
        str | None,
        Query(
            description=(
                "Case-insensitive substring of the speaker's name. "
                "A `source` transcript names no speakers."
            )
        ),
    ] = None,
    published_after: Annotated[IsoDate | None, Query(description="Inclusive.")] = None,
    published_before: Annotated[IsoDate | None, Query(description="Inclusive.")] = None,
    limit: Annotated[int, Query(ge=1, le=50)] = 10,
) -> TranscriptSearch:
    """Search what was said in every episode that has a transcript, best first."""
    return await operations.search_transcripts(
        q, feed_id, speaker, published_after, published_before, limit
    )


class FixSpellingRequest(_Request):
    """Body of a request to fix a misspelling.

    Attributes:
        wrong: Copied from the transcript, with enough words that it cannot
            match correct text.
        right: What it should read.
        download_id: The episode to fix it in; omit to fix it for the whole
            podcast.
        dry_run: `true` reports what the change would do and changes nothing.
    """

    wrong: str
    right: str
    download_id: str | None = None
    dry_run: bool = False


@router.post("/feeds/{feed_id}/spellings")
async def fix_spelling(
    feed_id: str, payload: FixSpellingRequest, operations: OperationsDep
) -> SpellingFixResult:
    """Replace a misspelling in one episode, or in every episode of the podcast."""
    return await operations.fix_spelling(
        feed_id, payload.download_id, payload.wrong, payload.right, payload.dry_run
    )


@router.get("/feeds/{feed_id}/spellings")
async def list_spellings(
    feed_id: str,
    operations: OperationsDep,
    q: Annotated[
        str | None,
        Query(description="Case-insensitive substring of either side."),
    ] = None,
) -> SpellingList:
    """List the spellings a podcast remembers, newest first, 50 at most."""
    return await operations.list_spellings(feed_id, q)


@router.delete("/feeds/{feed_id}/spellings")
async def remove_spelling(
    feed_id: str,
    operations: OperationsDep,
    wrong: Annotated[
        str, Query(min_length=1, description="As the spelling list shows it.")
    ],
) -> RemovedSpelling:
    """Stop applying a spelling a podcast remembers; its words read as transcribed."""
    return await operations.remove_spelling(feed_id, wrong)


class CreateClipRequest(_Request):
    """Body of a request to cut a clip from an episode.

    Attributes:
        feed_id: The feed identifier.
        download_id: The episode to cut from.
        start: Such as `1:13:30`.
        end: Where the clip ends.
        title: Shown on the clip's page.
        audio_only: `true` cuts the sound alone from an episode that has a picture.
        captions: Captions burned into the picture; omit for the default.
    """

    feed_id: str
    download_id: str
    start: EpisodeTime
    end: EpisodeTime
    title: str
    audio_only: bool = False
    captions: ClipCaptions | None = None


@router.post("/clips")
async def create_clip(
    payload: CreateClipRequest,
    operations: OperationsDep,
    wait: Annotated[
        int,
        Query(
            ge=0,
            le=MAX_WAIT_SECONDS,
            description="Seconds to hold for the clip to render before returning it.",
        ),
    ] = 0,
) -> ClipResult:
    """Cut a clip from an episode, or return the one cut from the same arguments."""
    return await operations.create_clip(
        payload.feed_id,
        payload.download_id,
        payload.start,
        payload.end,
        payload.title,
        payload.audio_only,
        payload.captions,
        wait,
    )


@router.get("/clips")
async def list_clips(
    operations: OperationsDep,
    clip_id: Annotated[
        str | None, Query(description="Returns that clip alone.")
    ] = None,
    feed_id: str | None = None,
    download_id: str | None = None,
    q: Annotated[
        str | None,
        Query(
            description=(
                "Words that must all appear in the clip's title or in what is "
                "said in it."
            )
        ),
    ] = None,
) -> ClipList:
    """List clips cut earlier, newest first, 20 at most."""
    return await operations.list_clips(clip_id, feed_id, download_id, q)


@router.delete("/clips/{clip_id}")
async def remove_clip(clip_id: str, operations: OperationsDep) -> RemovedClip:
    """Delete a clip and its media file."""
    return await operations.remove_clip(clip_id)


@router.get(
    "/config",
    response_model=ConfigView,
    responses={200: {"content": {YAML_MEDIA_TYPE: {"schema": {"type": "string"}}}}},
)
async def get_config(
    request: Request,
    operations: OperationsDep,
    revision: Annotated[
        str | None, Query(description="Omit for the current file.")
    ] = None,
) -> ConfigView | Response:
    """Return feeds.yaml, the defaults every feed inherits, and the server settings.

    With ``Accept: application/yaml``, return only the file's text, with its
    revision as the ``ETag``.
    """
    config = await operations.get_config(revision)
    if YAML_MEDIA_TYPE in request.headers.get("accept", ""):
        return Response(
            content=config.yaml,
            media_type=YAML_MEDIA_TYPE,
            headers={"ETag": f'"{config.revision}"'},
        )
    return config


def _note_only_run(request: Request, result: ConfigWriteResult) -> None:
    """Tell the call recorder the run a config write started, when it started one.

    A call records one run, so a write that applied several feeds records none.
    """
    if len(result.runs) == 1:
        note_run(request, result.runs[0].run_id)


@router.put(
    "/config",
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {YAML_MEDIA_TYPE: {"schema": {"type": "string"}}},
        }
    },
)
async def put_config(
    request: Request,
    operations: OperationsDep,
    reason: Reason = None,
    wait: Wait = 0,
) -> ConfigWriteResult:
    """Replace feeds.yaml whole; the one write allowed while the file is invalid."""
    try:
        text = (await request.body()).decode("utf-8")
    except UnicodeDecodeError as e:
        raise InvalidArgumentsError("The request body is not UTF-8 text.") from e
    result = await operations.replace_config(text, ConfigSource.API, reason, wait)
    _note_only_run(request, result)
    return result


class ConfigPatchRequest(_Request):
    """Body of a request that sets and unsets keys in one section of feeds.yaml.

    Attributes:
        section: ``defaults`` for what every feed inherits, ``settings`` for
            the server settings.
        set: Keys to set in that section.
        unset: Keys to remove, so their defaults apply.
        reason: One sentence on why.
    """

    section: Literal["defaults", "settings"]
    set: dict[str, Any] | None = None
    unset: list[str] | None = None
    reason: str | None = Field(default=None, min_length=1)


@router.patch("/config")
async def patch_config(
    request: Request,
    payload: ConfigPatchRequest,
    operations: OperationsDep,
    wait: Wait = 0,
) -> ConfigWriteResult:
    """Change the defaults every feed inherits, or a server setting."""
    result = await operations.set_config(
        Section(payload.section),
        payload.set or {},
        payload.unset or [],
        ConfigSource.API,
        payload.reason,
        wait,
    )
    _note_only_run(request, result)
    return result


@router.get("/config/revisions")
async def list_config_revisions(
    operations: OperationsDep,
    limit: Annotated[int, Query(ge=1, le=100)] = 10,
) -> RevisionList:
    """List the versions of feeds.yaml that took effect, newest first."""
    return await operations.list_config_revisions(limit)


@router.get("/runs")
async def list_runs(
    operations: OperationsDep,
    feed_id: str | None = None,
    kind: RunKind | None = None,
    status: RunStatus | None = None,
    since: Annotated[
        IsoDateOrDateTime | None,
        Query(description="Only runs requested at or after this time."),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> RunList:
    """List runs, newest first."""
    return await operations.list_runs(feed_id, kind, status, since, limit)


@router.get("/runs/{run_id}")
async def get_run(
    request: Request,
    run_id: str,
    operations: OperationsDep,
    wait: Wait = 0,
) -> RunResult:
    """Return one run's status, progress and errors."""
    run = await operations.get_run(run_id, wait)
    note_run(request, run.run_id)
    return run


@router.get("/calls")
async def list_calls(
    operations: OperationsDep,
    interface: CallInterface | None = None,
    name: Annotated[
        str | None,
        Query(
            description="One tool or route, such as `set_feed` or "
            "`PATCH /feeds/{feed_id}`."
        ),
    ] = None,
    outcome: CallOutcome | None = None,
    since: IsoDateOrDateTime | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> CallList:
    """List recorded calls to anypod's tools and admin API, newest first."""
    return await operations.list_calls(interface, name, outcome, since, limit)


@router.get(
    "/guide",
    response_class=Response,
    responses={200: {"content": {MARKDOWN_MEDIA_TYPE: {"schema": {"type": "string"}}}}},
)
async def read_guide(
    operations: OperationsDep,
    topic: Annotated[
        GuideTopic | None, Query(description="Omit for the main guide.")
    ] = None,
) -> Response:
    """Return the operating guide for anypod's MCP tools, or one topic, as Markdown."""
    guide = await operations.read_guide(topic)
    return Response(content=guide.guide, media_type=MARKDOWN_MEDIA_TYPE)


@router.get("/events")
async def get_history(
    operations: OperationsDep,
    feed_id: str | None = None,
    download_id: str | None = None,
    run_id: str | None = None,
    type: Annotated[
        list[EventType] | None,
        Query(
            description="Repeat for several types. run_finished alone lists past runs."
        ),
    ] = None,
    q: Annotated[
        str | None,
        Query(
            description=(
                "Case-insensitive substring of an event's download title, "
                "download ID or source URL."
            )
        ),
    ] = None,
    since: IsoDateOrDateTime | None = None,
    until: Annotated[
        IsoDateOrDateTimeEnd | None,
        Query(description="A date includes that whole day."),
    ] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> History:
    """Return the recorded timeline of events, newest first."""
    return await operations.get_history(
        feed_id, download_id, q, run_id, type, since, until, limit
    )
