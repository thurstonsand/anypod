"""Feed preconditions shared by operations.

Operations that act on a feed first check that the configuration defines
it, and often that it is enabled, before touching the database or the
source.
"""

from ..config import ConfigStore, FeedConfig
from ..exceptions import FeedDisabledError, FeedNotConfiguredError


def require_configured_feed(config_store: ConfigStore, feed_id: str) -> FeedConfig:
    """Return the feed's configuration, requiring the config to define the feed.

    Args:
        config_store: Source of every feed's configuration.
        feed_id: The feed identifier.

    Returns:
        The feed's configuration.

    Raises:
        FeedNotConfiguredError: If the configuration does not define the feed.
    """
    feed_config = config_store.feeds.get(feed_id)
    if feed_config is None:
        raise FeedNotConfiguredError("Feed is not configured.", feed_id=feed_id)
    return feed_config


def require_enabled_feed(config_store: ConfigStore, feed_id: str) -> FeedConfig:
    """Return the feed's configuration, requiring the feed to be configured and enabled.

    Args:
        config_store: Source of every feed's configuration.
        feed_id: The feed identifier.

    Returns:
        The feed's configuration.

    Raises:
        FeedNotConfiguredError: If the configuration does not define the feed.
        FeedDisabledError: If the feed is disabled.
    """
    feed_config = require_configured_feed(config_store, feed_id)
    if not feed_config.enabled:
        raise FeedDisabledError("Feed is disabled.", feed_id=feed_id)
    return feed_config
