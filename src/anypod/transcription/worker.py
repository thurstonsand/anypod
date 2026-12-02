"""Transcribe one episode in a process of its own.

``python -m anypod.transcription.worker MEDIA OUT MODELS_DIR THREADS TMP_DIR``
writes the episode's raw transcript to OUT. Progress goes to stderr, one
line per step. When the episode cannot be transcribed, the last line says
why after ``FAILURE_PREFIX`` and the process exits with ``FAILURE_EXIT``.
The queue that runs it puts the transcript in place, and removes TMP_DIR
however the worker ends.
"""

import argparse
import ctypes
import os
from pathlib import Path
import resource
import signal
import sys

from .engine import TranscriptionFailure, run
from .models import ModelPaths
from .protocol import FAILURE_EXIT, FAILURE_PREFIX


def _log(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


def _die_with_parent() -> None:
    """Have Linux kill this process if the server that started it dies."""
    if sys.platform == "linux":
        pr_set_pdeathsig = 1
        ctypes.CDLL(None).prctl(pr_set_pdeathsig, signal.SIGKILL)


def main() -> None:
    """Transcribe the episode the arguments name."""
    _die_with_parent()
    parser = argparse.ArgumentParser()
    parser.add_argument("media", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("models_dir", type=Path)
    parser.add_argument("threads", type=int)
    parser.add_argument("tmp_dir", type=Path)
    args = parser.parse_args()

    os.nice(10)
    try:
        raw = run(
            args.media,
            args.tmp_dir / "audio.pcm",
            ModelPaths.under(args.models_dir),
            args.threads,
            _log,
        )
    except TranscriptionFailure as e:
        _log(f"{FAILURE_PREFIX}{e.reason}")
        sys.exit(FAILURE_EXIT)
    args.out.write_text(raw.model_dump_json(), encoding="utf-8")
    peak = max(
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,
    )
    _log(f"wrote {len(raw.words)} words; peak memory {peak // 1024} MB")


if __name__ == "__main__":
    main()
