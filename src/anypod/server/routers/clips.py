"""Public clip endpoints: a clip's page, and its media file and thumbnail."""

import logging

from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse, HTMLResponse

from ...exceptions import UnknownClipError
from ...mimetypes import mimetypes
from ..dependencies import ClipPagesDep
from ..validation import ValidatedExtension, ValidatedFilename

logger = logging.getLogger(__name__)

router = APIRouter()


# Declared before the page, whose path would otherwise take the extension
# as part of the clip ID.
@router.api_route("/clips/{clip_id}.{ext}", methods=["GET", "HEAD"])
async def serve_clip_file(
    clip_id: ValidatedFilename, ext: ValidatedExtension, pages: ClipPagesDep
) -> FileResponse:
    """Serve a clip's media file, or a video clip's thumbnail.

    Raises:
        HTTPException: 404 when the clip does not exist, is still being cut,
            or has no file with that extension.
    """
    try:
        path = await pages.file(clip_id, ext)
    except UnknownClipError as e:
        raise HTTPException(status_code=404, detail="Clip not found") from e
    return FileResponse(
        path=path,
        media_type=mimetypes.guess_type(f"file.{ext}")[0],
        headers={"Cache-Control": "public, max-age=86400"},
    )


@router.get("/clips/{clip_id}", response_class=HTMLResponse)
async def serve_clip_page(
    clip_id: ValidatedFilename, pages: ClipPagesDep
) -> HTMLResponse:
    """Serve a clip's page, with its transcript as it is now.

    Raises:
        HTTPException: 404 when the clip does not exist.
    """
    try:
        page = await pages.page(clip_id)
    except UnknownClipError as e:
        raise HTTPException(status_code=404, detail="Clip not found") from e
    return HTMLResponse(page, headers={"Cache-Control": "no-cache"})
