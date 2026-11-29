"""Serve the sanitized yt-dlp snapshots as live sources, offline.

``serve_snapshots`` lets every yt-dlp subprocess the test starts load the
``anypod_snapshot`` plugin, which answers the URLs in ``SNAPSHOT_URLS`` from
the snapshots, and routes everything else to a dead proxy so that a request
that would reach the network fails instead.
"""

from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from anypod.db.app_state_db import AppStateDatabase
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe
from anypod.path_manager import PathManager
from anypod.ytdlp_wrapper import YtdlpWrapper
from anypod.ytdlp_wrapper.handlers import HandlerSelector

_HELPERS = Path(__file__).parent

SNAPSHOT_DIR = _HELPERS.parent / "anypod" / "ytdlp_wrapper" / "snapshots"
"""The sanitized snapshots."""

SNAPSHOT_URLS = {
    "patreon": "https://www.patreon.com/anypod-snapshot/patreon_lemonade_stand",
    "youtube": "https://www.youtube.com/anypod-snapshot/youtube_videos",
    "x": "https://x.com/anypod-snapshot/x_videos",
}
"""The source each snapshot is served as, by a short name."""

DEAD_PROXY = "http://127.0.0.1:9"


def serve_snapshots(monkeypatch: pytest.MonkeyPatch, snapshots: Path) -> None:
    """Make the yt-dlp subprocesses a test starts serve the snapshots, and only them.

    Args:
        monkeypatch: The test's monkeypatch, which undoes this afterwards.
        snapshots: The directory of snapshots to serve, such as ``SNAPSHOT_DIR``.
    """
    monkeypatch.setenv("PYTHONPATH", str(_HELPERS / "snapshot_plugin"))
    monkeypatch.setenv("ANYPOD_SNAPSHOT_DIR", str(snapshots))
    for name in ("HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"):
        monkeypatch.setenv(name, DEAD_PROXY)


def snapshot_ytdlp_wrapper(paths: PathManager) -> YtdlpWrapper:
    """Return the production wrapper and handlers, with ffprobe answering 60 seconds.

    Patreon entries carry no duration, so parsing one probes its media,
    which has no server behind it here.

    Args:
        paths: Where the wrapper keeps files.

    Returns:
        The wrapper.
    """
    ffprobe = MagicMock(spec=FFProbe)
    ffprobe.get_duration_seconds_from_url = AsyncMock(return_value=60)
    return YtdlpWrapper(
        paths,
        None,
        app_state_db=MagicMock(spec=AppStateDatabase),
        yt_channel="disabled",
        yt_update_freq=timedelta(0),
        ffmpeg=MagicMock(spec=FFmpeg),
        ffprobe=ffprobe,
        handler_selector=HandlerSelector(ffprobe),
    )
