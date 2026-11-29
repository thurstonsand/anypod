"""Build a ConfigStore over an in-memory feed mapping for tests."""

from anypod.config import AppSettings, ConfigStore, FeedConfig


def config_store_with_feeds(feeds: dict[str, FeedConfig]) -> ConfigStore:
    """Return a ConfigStore whose feeds are ``feeds``, without reading any file.

    The store holds the mapping itself, so feeds a test adds to it after
    building the store are visible through the store. Its text, and so its
    revision, is a fixed placeholder that does not describe the feeds.

    Args:
        feeds: Feed configurations keyed by feed ID.

    Returns:
        A ConfigStore serving ``feeds``.
    """
    settings = AppSettings.model_construct(feeds=feeds)
    settings._config_text = "# feeds built in memory by the test\n"  # pyright: ignore[reportPrivateUsage]
    return ConfigStore(settings)
