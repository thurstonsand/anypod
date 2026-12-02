"""What is said in a clip, read from its episode's transcript as it is now."""

from ..db.types import Clip, Download
from ..transcripts import Sentence, TranscriptKind, TranscriptStore, transcript_kind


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
    if transcript_kind(download) == TranscriptKind.NONE:
        return []
    try:
        transcript = await store.load(download)
    except FileNotFoundError:
        return []
    return [
        s
        for s in transcript.sentences
        if any(
            word.end > clip.start and word.start < clip.end for word in s.words or (s,)
        )
    ]
