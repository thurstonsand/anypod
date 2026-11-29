"""Ownership of the loaded configuration for a running Anypod process.

This module provides the ConfigStore, the single place that loads
``feeds.yaml`` and holds the validated configuration the rest of the
application reads.
"""

from collections.abc import Mapping

from .config import AppSettings
from .feed_config import FeedConfig


class ConfigStore:
    """Hold the current validated configuration loaded from ``feeds.yaml``.

    The store is the only code that loads the config file. Components that act
    on a feed look its configuration up here when they start work instead of
    keeping their own copy, so every run uses the configuration the store
    holds at that moment.

    Attributes:
        _settings: The validated settings, including every feed configuration.
    """

    def __init__(self, settings: AppSettings) -> None:
        self._settings = settings

    @classmethod
    def load(cls) -> ConfigStore:
        """Load settings from the environment, the command line, and the config file.

        Returns:
            A store holding the loaded settings.

        Raises:
            ConfigLoadError: If the config file cannot be read or parsed.
            ValidationError: If the configuration is invalid.
        """
        return cls(AppSettings())

    @property
    def settings(self) -> AppSettings:
        """Return the validated settings, including every feed configuration."""
        return self._settings

    @property
    def feeds(self) -> Mapping[str, FeedConfig]:
        """Return the current configuration of every feed, keyed by feed ID."""
        return self._settings.feeds
