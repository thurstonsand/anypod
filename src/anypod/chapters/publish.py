"""An episode's chapters as podcast apps read them: a Podcasting 2.0 JSON chapters file.

The file gives each chapter its title and start and nothing else, which is
all Pocket Casts reads. The RSS links it by a digest of what it holds, so the
link changes whenever the chapters do: Pocket Casts on iOS never fetches a
link it has seen again.
"""

import hashlib
import json

from ..db.types import Chapter

MEDIA_TYPE = "application/json+chapters"
"""The chapters file's type, in the RSS and on the response."""


def _entries(chapters: list[Chapter]) -> list[dict[str, object]]:
    return [{"startTime": round(c.start, 1), "title": c.title} for c in chapters]


def chapters_file(chapters: list[Chapter]) -> bytes:
    """Write an episode's chapters as a JSON chapters file.

    Args:
        chapters: The episode's chapters.

    Returns:
        The file's bytes.
    """
    return json.dumps(
        {"version": "1.2.0", "chapters": _entries(chapters)}, ensure_ascii=False
    ).encode()


def chapters_digest(chapters: list[Chapter]) -> str:
    """Name one version of an episode's chapters, for the link to its file.

    Args:
        chapters: The episode's chapters.

    Returns:
        Twelve hex digits that change whenever the file's content does.
    """
    return hashlib.sha256(chapters_file(chapters)).hexdigest()[:12]
