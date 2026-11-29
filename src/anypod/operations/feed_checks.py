"""Preconditions operations check before they act, with the refusal for each.

An operation that starts a run needs the feed in the config, enabled and
set up in the database, unless its last config apply failed: a run on such
a feed applies the config again first, which also sets the feed up. An
operation that reads needs the feed in the database only, so retired feeds
stay readable. Each refusal names what the caller could send instead, and a
write records its refusal in the feed's history.
"""

from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager

from ..config import ConfigStore, FeedConfig
from ..db import DownloadDatabase, EventDatabase, FeedDatabase, events
from ..db.types import Download, Feed
from ..exceptions import (
    DownloadNotFoundError,
    FeedNotFoundError,
    OperationRefusedError,
    UnknownDownloadError,
    UnknownFeedError,
)
from ..run_manager import RunManager


def _quoted(values: Iterable[str]) -> str:
    """Join values as a comma-separated list of quoted strings."""
    return ", ".join(f'"{value}"' for value in values)


def unknown_feed_error(feed_id: str, feed_ids: Iterable[str]) -> UnknownFeedError:
    """Build the refusal for a feed ID that does not exist, listing the ones that do.

    Args:
        feed_id: The feed ID the caller sent.
        feed_ids: The feed IDs that would be accepted.

    Returns:
        The refusal to raise.
    """
    known = sorted(feed_ids)
    listing = f"Feeds: {', '.join(known)}." if known else "No feeds are configured."
    return UnknownFeedError(f'No feed "{feed_id}". {listing}', feed_id=feed_id)


async def require_runnable_feed(
    config_store: ConfigStore,
    feed_db: FeedDatabase,
    run_manager: RunManager,
    feed_id: str,
) -> tuple[FeedConfig, Feed | None]:
    """Return a feed's config and row, requiring it to be configured, enabled and set up.

    Args:
        config_store: Source of every feed's configuration.
        feed_db: Feed database.
        run_manager: Knows each feed's latest config apply.
        feed_id: The feed identifier.

    Returns:
        The feed's configuration and its database row, which is None for a
        feed whose first apply failed before setting it up.

    Raises:
        UnknownFeedError: If the configuration does not define the feed.
        OperationRefusedError: If the feed is disabled or not yet in the
            database while it has no failed apply.
        DatabaseOperationError: If reading the feed fails.
    """
    feed_config = config_store.feeds.get(feed_id)
    if feed_config is None:
        raise unknown_feed_error(feed_id, config_store.feeds)
    if not feed_config.enabled:
        raise OperationRefusedError(
            f'Feed "{feed_id}" is disabled. Set enabled: true for it in '
            "feeds.yaml, then try again."
        )
    try:
        feed = await feed_db.get_feed_by_id(feed_id)
    except FeedNotFoundError as e:
        if await run_manager.apply_error(feed_id) is not None:
            return feed_config, None
        raise OperationRefusedError(
            f'Feed "{feed_id}" is in feeds.yaml but anypod has not set it up '
            "yet. Try again once startup finishes."
        ) from e
    return feed_config, feed


async def require_known_feed(
    config_store: ConfigStore, feed_db: FeedDatabase, feed_id: str
) -> Feed:
    """Return a feed's database row, configured or retired.

    Args:
        config_store: Source of every feed's configuration.
        feed_db: Feed database.
        feed_id: The feed identifier.

    Returns:
        The feed's database row.

    Raises:
        UnknownFeedError: If the database has no such feed.
        DatabaseOperationError: If reading feeds fails.
    """
    try:
        return await feed_db.get_feed_by_id(feed_id)
    except FeedNotFoundError as e:
        known = {feed.id for feed in await feed_db.get_feeds()} | set(
            config_store.feeds
        )
        raise unknown_feed_error(feed_id, known) from e


async def require_downloads(
    download_db: DownloadDatabase, feed_id: str, download_ids: list[str]
) -> list[Download]:
    """Return a feed's downloads by ID, requiring every one to exist.

    Args:
        download_db: Download database.
        feed_id: The feed identifier.
        download_ids: The download identifiers, without repeats.

    Returns:
        The downloads, in the order of ``download_ids``.

    Raises:
        UnknownDownloadError: If any of the downloads does not exist.
        DatabaseOperationError: If reading a download fails.
    """
    downloads: list[Download] = []
    missing: list[str] = []
    for download_id in download_ids:
        try:
            downloads.append(await download_db.get_download_by_id(feed_id, download_id))
        except DownloadNotFoundError:
            missing.append(download_id)
    if missing:
        noun = "download" if len(missing) == 1 else "downloads"
        raise UnknownDownloadError(
            f'No {noun} {_quoted(missing)} in feed "{feed_id}".',
            feed_id=feed_id,
            download_ids=missing,
        )
    return downloads


@asynccontextmanager
async def refusals_recorded(
    event_db: EventDatabase, feed_id: str, operation: str, source_url: str | None
) -> AsyncGenerator[None]:
    """Record a refusal of a request on a known feed in that feed's history.

    A request naming a feed that does not exist has no history to go in.

    Args:
        event_db: Event database.
        feed_id: The feed the request named.
        operation: The operation, named as the tool that asks for it.
        source_url: The URL the request carried, if any.

    Yields:
        Nothing; the request runs inside.

    Raises:
        OperationRefusedError: The refusal, once recorded.
        DatabaseOperationError: If recording it fails.
    """
    try:
        yield
    except UnknownFeedError:
        raise
    except OperationRefusedError as e:
        await event_db.append(
            events.request_rejected(feed_id, operation, str(e), source_url, None)
        )
        raise
