"""How the transcription worker tells the queue that an episode failed.

Kept apart from the worker so the server, which only reads these, never
imports the speech stack the worker runs.
"""

FAILURE_PREFIX = "anypod-transcription-failure: "
"""Starts the worker's last line when it says why an episode failed."""
FAILURE_EXIT = 3
"""The worker's exit code when an episode cannot be transcribed."""
