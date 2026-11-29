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

from typing import Annotated, Any

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from ...db.types import (
    CallInterface,
    CallOutcome,
    DownloadStatus,
    RunKind,
    RunStatus,
    RunTrigger,
)
from ...operations import (
    AddDownloadResult,
    CallList,
    DownloadList,
    DownloadRow,
    FeedList,
    RemovedDownloads,
    RunList,
    RunResult,
    Status,
)
from ...operations.arguments import IsoDate, IsoDateOrDateTime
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
