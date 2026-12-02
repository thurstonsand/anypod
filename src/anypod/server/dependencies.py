"""Dependency provider functions for FastAPI endpoints.

This module contains functions that retrieve dependencies from the
application state for use in FastAPI endpoints via the Depends system.
"""

from typing import Annotated

from fastapi import Depends, Request

from anypod.clips import ClipPages
from anypod.db.download_db import DownloadDatabase
from anypod.db.feed_db import FeedDatabase
from anypod.file_manager import FileManager
from anypod.operations import Operations
from anypod.transcripts import TranscriptStore


def get_file_manager(request: Request) -> FileManager:
    """Return the shared :class:`FileManager` from application state.

    Args:
        request: Incoming FastAPI request.

    Returns:
        File manager stored on ``app.state``.
    """
    return request.app.state.file_manager


def get_feed_database(request: Request) -> FeedDatabase:
    """Return the :class:`FeedDatabase` bound to the app.

    Args:
        request: Incoming FastAPI request.

    Returns:
        Feed database reference.
    """
    return request.app.state.feed_database


def get_download_database(request: Request) -> DownloadDatabase:
    """Return the :class:`DownloadDatabase` stored on ``app.state``.

    Args:
        request: Incoming FastAPI request.

    Returns:
        Download database reference.
    """
    return request.app.state.download_database


def get_operations(request: Request) -> Operations:
    """Return the admin :class:`Operations` services stored on ``app.state``.

    Args:
        request: Incoming FastAPI request.

    Returns:
        The admin operation services.
    """
    return request.app.state.operations


def get_clip_pages(request: Request) -> ClipPages:
    """Return the :class:`ClipPages` stored on ``app.state``.

    Args:
        request: Incoming FastAPI request.

    Returns:
        Builds clips' pages and finds their files.
    """
    return request.app.state.clip_pages


def get_transcript_store(request: Request) -> TranscriptStore:
    """Return the :class:`TranscriptStore` stored on ``app.state``.

    Args:
        request: Incoming FastAPI request.

    Returns:
        The transcript store.
    """
    return request.app.state.transcript_store


FileManagerDep = Annotated[FileManager, Depends(get_file_manager)]
# RSS feed serving no longer depends on RSSFeedGenerator; feeds are served from disk
FeedDatabaseDep = Annotated[FeedDatabase, Depends(get_feed_database)]
DownloadDatabaseDep = Annotated[DownloadDatabase, Depends(get_download_database)]
OperationsDep = Annotated[Operations, Depends(get_operations)]
ClipPagesDep = Annotated[ClipPages, Depends(get_clip_pages)]
TranscriptStoreDep = Annotated[TranscriptStore, Depends(get_transcript_store)]
