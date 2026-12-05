"""What is said in a clip, read from its episode's transcript as it is now."""

from collections.abc import Sequence
import logging

from ..db.types import Clip, Download
from ..transcripts import (
    Sentence,
    Transcript,
    TranscriptIndex,
    TranscriptKind,
    TranscriptStore,
    transcript_kind,
)

logger = logging.getLogger(__name__)


async def _load(store: TranscriptStore, download: Download) -> Transcript | None:
    """Load an episode's transcript, or None when it has none."""
    if transcript_kind(download) == TranscriptKind.NONE:
        return None
    try:
        return await store.load(download)
    except FileNotFoundError:
        return None


def _in_clip(transcript: Transcript | None, clip: Clip) -> list[Sentence]:
    """Pick the sentences of a transcript said in a clip; see ``said_in``."""
    if transcript is None:
        return []
    return [
        s
        for s in transcript.sentences
        if any(
            word.end > clip.start and word.start < clip.end for word in s.words or (s,)
        )
    ]


async def said_in(
    store: TranscriptStore, download: Download, clip: Clip
) -> list[Sentence]:
    """Read the sentences spoken in a clip, at least in part.

    The transcript is read each time rather than kept with the clip, so a
    corrected transcript shows in every clip cut from it.

    Args:
        store: Loads transcripts.
        download: The episode the clip was cut from.
        clip: The clip.

    Returns:
        Every sentence with a word in the clip, or, in a transcript that does
        not time its words, every sentence that ends after the clip starts and
        starts before it ends; none when the episode has no transcript.
    """
    return _in_clip(await _load(store, download), clip)


async def said_in_each(
    store: TranscriptStore,
    index: TranscriptIndex,
    clips: Sequence[tuple[Clip, Download]],
) -> list[list[str]]:
    """Read the text of the sentences spoken in each of many clips.

    Each clip's sentences come from the search index when it holds the
    episode as its transcript is now; otherwise the episode's transcript is
    loaded, once for all its clips.

    Args:
        store: Loads transcripts.
        index: The search index, which keeps every transcript's sentences.
        clips: Each clip, with the episode it was cut from.

    Returns:
        For each clip, the text of the sentences ``said_in`` returns.
    """
    indexed = await index.said(
        [(download, clip.start, clip.end) for clip, download in clips]
    )
    unindexed: dict[tuple[str, str], list[int]] = {}
    for i, ((_, download), texts) in enumerate(zip(clips, indexed, strict=True)):
        if texts is None:
            unindexed.setdefault((download.feed_id, download.id), []).append(i)
    said = [texts or [] for texts in indexed]
    for positions in unindexed.values():
        transcript = await _load(store, clips[positions[0]][1])
        for i in positions:
            said[i] = [s.text for s in _in_clip(transcript, clips[i][0])]
    logger.debug(
        "Read what clips say.",
        extra={
            "clips": len(clips),
            "from_index": len(clips) - sum(map(len, unindexed.values())),
            "transcripts_loaded": len(unindexed),
        },
    )
    return said
