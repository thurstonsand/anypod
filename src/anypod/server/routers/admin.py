"""Admin endpoints for maintenance operations (private/local-only).

This router exposes administration endpoints intended for trusted access only.
It should be served from a separate FastAPI app bound to a private interface
or port, and not exposed on the public internet.

Each endpoint is a REST adapter over one service in ``anypod.operations``:
it parses the request, calls the service, and maps the service's result or
exception to the HTTP response.
"""

from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import AwareDatetime, BaseModel, BeforeValidator, Field

from ...db.types import DownloadStatus
from ...exceptions import (
    DatabaseOperationError,
    DownloadFileDeletionError,
    DownloadNotFoundError,
    DownloadStatusError,
    EnqueueError,
    FeedDisabledError,
    FeedNotConfiguredError,
    FeedNotFoundError,
    FeedNotManualError,
    ManualSubmissionError,
    ManualSubmissionUnavailableError,
    RSSGenerationError,
    UnsupportedDownloadFieldsError,
)
from ...operations import (
    DownloadFieldsResponse,
    DownloadListResponse,
    FeedListResponse,
    ManualDownloadResponse,
    RefreshFeedResponse,
    RefreshMetadataResponse,
    RequeueResponse,
    ResetSyncResponse,
)
from ..dependencies import OperationsDep
from ..validation import ValidatedFeedId

router = APIRouter(prefix="/admin")

type _CommonError = (
    FeedNotConfiguredError
    | FeedDisabledError
    | FeedNotFoundError
    | DownloadNotFoundError
    | DownloadStatusError
    | UnsupportedDownloadFieldsError
    | DatabaseOperationError
)
_COMMON_ERRORS = (
    FeedNotConfiguredError,
    FeedDisabledError,
    FeedNotFoundError,
    DownloadNotFoundError,
    DownloadStatusError,
    UnsupportedDownloadFieldsError,
    DatabaseOperationError,
)


def _http_error(error: _CommonError) -> HTTPException:
    """Map an exception every admin endpoint reports the same way to its HTTP error.

    Args:
        error: The exception raised by an operation.

    Returns:
        The HTTPException to raise in its place.
    """
    match error:
        case FeedNotConfiguredError():
            return HTTPException(status_code=404, detail="Feed not configured")
        case FeedDisabledError():
            return HTTPException(status_code=400, detail="Feed is disabled")
        case FeedNotFoundError():
            return HTTPException(status_code=404, detail="Feed not found")
        case DownloadNotFoundError():
            return HTTPException(status_code=404, detail="Download not found")
        case DownloadStatusError(status=status):
            return HTTPException(
                status_code=400,
                detail=f"Download is not in ERROR status (current: {status})",
            )
        case UnsupportedDownloadFieldsError(fields=fields):
            return HTTPException(
                status_code=400,
                detail=f"Unsupported field(s) requested: {', '.join(fields)}",
            )
        case DatabaseOperationError():
            return HTTPException(status_code=500, detail="Database error")


@router.get("/feeds", response_model=FeedListResponse)
async def list_admin_feeds(operations: OperationsDep) -> FeedListResponse:
    """List all feeds in the database with sync state and download counts.

    Includes both enabled and disabled/paused feeds, sharing the underlying
    query helper with the public ``GET /feeds`` listing.

    Raises:
        HTTPException: 500 on database errors.
    """
    try:
        return await operations.list_feeds()
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


def _normalize_download_status(value: Any) -> Any:
    """Normalize string status query parameters to uppercase enum values."""
    if isinstance(value, str):
        return value.strip().upper()
    return value


@router.get("/feeds/{feed_id}/downloads", response_model=DownloadListResponse)
async def list_feed_downloads(
    feed_id: ValidatedFeedId,
    operations: OperationsDep,
    status: Annotated[
        DownloadStatus | None,
        BeforeValidator(_normalize_download_status),
        Query(
            description="Optional status filter (case-insensitive, e.g. queued, downloaded, error).",
        ),
    ] = None,
    limit: Annotated[
        int,
        Query(
            ge=1,
            le=500,
            description="Maximum number of downloads to return (1-500).",
        ),
    ] = 50,
    offset: Annotated[
        int,
        Query(
            ge=0,
            description="Number of downloads to skip for pagination.",
        ),
    ] = 0,
) -> DownloadListResponse:
    """List downloads for a feed, newest first, with optional status filtering.

    Args:
        feed_id: The feed identifier (validated and sanitized).
        operations: Admin operation services.
        status: Optional DownloadStatus filter.
        limit: Maximum number of records to return.
        offset: Pagination offset.

    Raises:
        HTTPException: 404 if feed does not exist; 500 on database errors.
    """
    try:
        return await operations.list_downloads(feed_id, status, limit, offset)
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


@router.post(
    "/feeds/{feed_id}/refresh",
    response_model=RefreshFeedResponse,
    status_code=202,
)
async def refresh_feed(
    feed_id: ValidatedFeedId,
    operations: OperationsDep,
) -> RefreshFeedResponse:
    """Manually trigger feed processing outside of its normal schedule.

    Immediately enqueues the feed for metadata fetching, downloading,
    pruning, and RSS generation. The processing runs asynchronously
    in the background. Works for both scheduled (cron) and manual feeds.

    Args:
        feed_id: The feed identifier (validated and sanitized).
        operations: Admin operation services.

    Raises:
        HTTPException: 404 if feed not found or not configured;
            400 if feed is disabled; 500 on database errors.
    """
    try:
        return await operations.refresh_feed(feed_id)
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


@router.post("/feeds/{feed_id}/requeue", response_model=RequeueResponse)
async def requeue_error_downloads(
    feed_id: ValidatedFeedId,
    operations: OperationsDep,
) -> RequeueResponse:
    """Requeue all downloads in ERROR status for the specified feed.

    Validates the feed exists. Re-queues all downloads currently in ERROR
    for that feed and triggers the processing pipeline. The operation is
    idempotent.

    Args:
        feed_id: The feed identifier (validated and sanitized).
        operations: Admin operation services.

    Raises:
        HTTPException: 404 if feed not found or not configured;
            400 if feed is disabled; 500 on database errors.
    """
    try:
        return await operations.requeue_error_downloads(feed_id)
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


@router.post(
    "/feeds/{feed_id}/downloads/{download_id}/requeue", response_model=RequeueResponse
)
async def requeue_download(
    feed_id: ValidatedFeedId,
    download_id: str,
    operations: OperationsDep,
) -> RequeueResponse:
    """Requeue a single ERROR download and trigger processing.

    Validates the download exists and is in ERROR status. Re-queues the
    download and triggers the processing pipeline.

    Args:
        feed_id: The feed identifier (validated and sanitized).
        download_id: The download identifier to requeue.
        operations: Admin operation services.

    Raises:
        HTTPException: 404 if feed or download not found or not configured;
            400 if feed is disabled or download is not in ERROR status;
            500 on database errors.
    """
    try:
        return await operations.requeue_download(feed_id, download_id)
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


class ResetSyncRequest(BaseModel):
    """Request model for resetting a feed's last_successful_sync timestamp.

    Attributes:
        sync_time: The ISO 8601 timestamp to set as the last successful sync time.
    """

    sync_time: AwareDatetime = Field(
        ...,
        description="ISO 8601 timestamp with timezone to set as last_successful_sync.",
    )


@router.post("/feeds/{feed_id}/reset-sync", response_model=ResetSyncResponse)
async def reset_sync_timestamp(
    feed_id: ValidatedFeedId,
    payload: ResetSyncRequest,
    operations: OperationsDep,
) -> ResetSyncResponse:
    """Reset the last_successful_sync timestamp for a feed.

    Sets the feed's last_successful_sync to the provided timestamp, allowing
    the enqueuer to rediscover content published after that time. This also
    resets consecutive_failures to 0.

    Args:
        feed_id: The feed identifier (validated and sanitized).
        payload: Request body containing the sync_time timestamp.
        operations: Admin operation services.

    Raises:
        HTTPException: 404 if feed not found; 500 on database errors.
    """
    try:
        return await operations.reset_sync(feed_id, payload.sync_time)
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


class ManualDownloadRequest(BaseModel):
    """Request schema for manual video submissions."""

    url: str = Field(
        ...,
        min_length=1,
        description="Video URL supported by yt-dlp.",
    )


@router.post("/feeds/{feed_id}/downloads", response_model=ManualDownloadResponse)
async def submit_manual_download(
    feed_id: ValidatedFeedId,
    payload: ManualDownloadRequest,
    operations: OperationsDep,
) -> ManualDownloadResponse:
    """Accept a single video URL for manual processing."""
    try:
        return await operations.submit_download(feed_id, payload.url)
    except FeedNotManualError as e:
        raise HTTPException(
            status_code=400, detail="Feed does not accept manual submissions"
        ) from e
    except ManualSubmissionUnavailableError as e:
        raise HTTPException(
            status_code=422,
            detail="The provided URL is not yet available as downloadable media. This may be a scheduled premiere or live stream that hasn't started yet.",
        ) from e
    except ManualSubmissionError as e:
        raise HTTPException(
            status_code=400,
            detail="Unable to process URL. Please verify it's a valid URL supported by yt-dlp and that the content is accessible.",
        ) from e
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


@router.get(
    "/feeds/{feed_id}/downloads/{download_id}",
    response_model=DownloadFieldsResponse,
)
async def get_download_fields(
    feed_id: ValidatedFeedId,
    download_id: str,
    operations: OperationsDep,
    fields: str | None = Query(
        default=None,
        description=(
            "Comma-separated list of download fields to include. "
            "Defaults to all columns."
        ),
    ),
) -> DownloadFieldsResponse:
    """Retrieve selected fields for a download record."""
    requested_fields: list[str] | None = None
    if fields:
        requested_fields = [
            field.strip() for field in fields.split(",") if field.strip()
        ]
        if not requested_fields:
            raise HTTPException(status_code=400, detail="No fields specified")

    try:
        return await operations.get_download_fields(
            feed_id, download_id, requested_fields
        )
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


class RefreshMetadataRequest(BaseModel):
    """Request model for metadata refresh operations.

    Attributes:
        refresh_transcript: Force re-download transcript even if metadata unchanged.
    """

    refresh_transcript: bool = False


@router.post(
    "/feeds/{feed_id}/downloads/{download_id}/refresh-metadata",
    response_model=RefreshMetadataResponse,
)
async def refresh_download_metadata(
    feed_id: ValidatedFeedId,
    download_id: str,
    operations: OperationsDep,
    payload: RefreshMetadataRequest | None = None,
) -> RefreshMetadataResponse:
    """Re-fetch metadata for a specific download from yt-dlp.

    Updates database metadata fields. Preserves the download's status
    and file paths.
    Can be called on any download status (QUEUED, DOWNLOADED, etc.).

    Args:
        feed_id: The feed identifier (validated and sanitized).
        download_id: The download identifier.
        operations: Admin operation services.
        payload: Optional request body with refresh options (defaults to
            ``refresh_transcript=False`` when omitted).

    Raises:
        HTTPException: 404 if feed or download not found; 400 if feed is disabled
            or not configured; 500 on database or yt-dlp errors.
    """
    refresh_transcript = payload.refresh_transcript if payload is not None else False
    try:
        return await operations.refresh_download_metadata(
            feed_id, download_id, refresh_transcript
        )
    except EnqueueError as e:
        raise HTTPException(status_code=500, detail="Failed to refresh metadata") from e
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e


_FILE_DELETION_DETAILS = {
    "media": "Failed to delete download file",
    "thumbnail": "Failed to delete thumbnail",
    "transcript": "Failed to delete transcript",
}


@router.delete(
    "/feeds/{feed_id}/downloads/{download_id}",
    status_code=204,
)
async def delete_download(
    feed_id: ValidatedFeedId,
    download_id: str,
    operations: OperationsDep,
) -> Response:
    """Delete a download from a manual feed with full cleanup.

    Args:
        feed_id: Feed identifier for the manual feed.
        download_id: Identifier of the download to remove.
        operations: Admin operation services.

    Returns:
        Empty 204 response on success.

    Raises:
        HTTPException: 404 for missing feed or download, 400 for non-manual feed,
            500 for filesystem or database failures, or RSS regeneration failures.
    """
    try:
        await operations.delete_download(feed_id, download_id)
    except FeedNotManualError as e:
        raise HTTPException(
            status_code=400,
            detail="Download deletion is only supported for manual feeds",
        ) from e
    except RSSGenerationError as e:
        raise HTTPException(
            status_code=500, detail="Failed to regenerate RSS feed"
        ) from e
    except DownloadFileDeletionError as e:
        raise HTTPException(
            status_code=500, detail=_FILE_DELETION_DETAILS[e.artifact]
        ) from e
    except _COMMON_ERRORS as e:
        raise _http_error(e) from e
    return Response(status_code=204)
