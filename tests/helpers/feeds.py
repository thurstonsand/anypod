"""Creation of feed rows for tests."""

from anypod.db import FeedDatabase
from anypod.db.types import Feed, SourceType
from anypod.state_reconciler import MIN_SYNC_DATE


async def create_test_feed(
    feed_db: FeedDatabase,
    feed_id: str,
    source_url: str,
    source_type: SourceType,
    resolved_url: str | None = None,
) -> Feed:
    """Create an enabled feed that has never synced."""
    feed = Feed(
        id=feed_id,
        is_enabled=True,
        source_type=source_type,
        source_url=source_url,
        resolved_url=resolved_url,
        last_successful_sync=MIN_SYNC_DATE,
        title=f"Test Feed {feed_id}",
        description=f"Test description for {feed_id}",  # Required for RSS generation
    )
    await feed_db.upsert_feed(feed)
    return feed
