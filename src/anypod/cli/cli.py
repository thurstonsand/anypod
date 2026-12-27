"""Command-line interface entry points for Anypod.

This module provides the main CLI function that loads the configuration, sets
up logging and runs the service.
"""

import logging

from ..config import ConfigStore
from ..logging_config import setup_logging
from .default import default


async def main_cli():
    """Initialize and run the Anypod application based on configuration.

    Loads application settings, sets up logging and runs the service until it
    stops.
    """
    config_store = ConfigStore.load()
    settings = config_store.settings

    setup_logging(
        log_format_type=settings.log_format,
        app_log_level_name=settings.log_level,
        include_stacktrace=settings.log_include_stacktrace,
        metrics_file=settings.metrics_file,
    )

    logger = logging.getLogger(__name__)

    for warning_msg in settings.config_warnings:
        logger.warning(warning_msg)

    logger.debug(
        "Application logging configured.",
        extra={
            "log_format": settings.log_format,
            "log_level": settings.log_level,
            "include_stacktrace": settings.log_include_stacktrace,
        },
    )
    logger.debug(
        "Application settings loaded.",
        extra={
            "config_file": str(settings.config_file),
        },
    )

    await default(config_store)

    logger.debug("main_cli execution finished.")
