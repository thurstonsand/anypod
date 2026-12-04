"""Command-line interface entry points for Anypod.

This module provides the main CLI function that handles application
initialization, logging setup, and routing to different execution modes
based on configuration settings.
"""

import logging

from ..config import ConfigStore, DebugMode
from ..logging_config import setup_logging
from ..path_manager import PathManager
from .debug_downloader import run_debug_downloader_mode
from .debug_enqueuer import run_debug_enqueuer_mode
from .debug_ytdlp import run_debug_ytdlp_mode
from .default import default


async def main_cli():
    """Initialize and run the Anypod application based on configuration.

    Sets up logging, loads application settings, and routes execution
    to the appropriate mode (default, ytdlp debug, enqueuer debug, or
    downloader debug) based on the DEBUG_MODE setting.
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
            "active_debug_mode": settings.debug_mode,
        },
    )

    # Set up directories and paths based on mode
    match settings.debug_mode:
        case DebugMode.YTDLP | DebugMode.ENQUEUER | DebugMode.DOWNLOADER:
            paths = PathManager(
                base_data_dir=settings.data_dir,
                base_url=settings.base_url,
            )

            # Run debug mode
            match settings.debug_mode:
                case DebugMode.YTDLP:
                    logger.info(
                        "Initializing Anypod in 'ytdlp' debug mode.",
                        extra={"debug_config_file_path": str(settings.config_file)},
                    )
                    await run_debug_ytdlp_mode(
                        settings,
                        paths,
                    )
                case DebugMode.ENQUEUER:
                    logger.info(
                        "Initializing Anypod in 'enqueuer' debug mode.",
                        extra={"feeds_config_file_path": str(settings.config_file)},
                    )
                    await run_debug_enqueuer_mode(
                        config_store,
                        paths,
                    )
                case DebugMode.DOWNLOADER:
                    logger.info(
                        "Initializing Anypod in 'downloader' debug mode.",
                        extra={"feeds_config_file_path": str(settings.config_file)},
                    )
                    await run_debug_downloader_mode(
                        settings,
                        paths,
                    )

        case None:
            logger.debug("Initializing Anypod in default mode.")
            await default(config_store)

    logger.debug("main_cli execution finished.")
