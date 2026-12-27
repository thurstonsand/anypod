"""Integration tests for youtube_transcript module with real YouTube transcripts."""

# pyright: reportPrivateUsage=false

from pathlib import Path

import pytest

from anypod.db.types import TranscriptSource
from anypod.ytdlp_wrapper.youtube_transcript import download_transcript

# Video with both creator subtitles (en, de) and auto-generated captions
# "Me at the zoo" - first video ever uploaded to YouTube
VIDEO_WITH_CREATOR_SUBS = "jNQXAC9IVRw"

# Video with auto-generated captions only (no creator subtitles)
# "VFX Artists React to Bad and Great CGi 173"
VIDEO_WITH_AUTO_SUBS_ONLY = "ZY6TS8Q4C8s"

# Video with no subtitles at all
# "Big Buck Bunny 60fps 4K"
VIDEO_WITH_NO_SUBS = "aqz-KE-bpKQ"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("lang", "path"),
    [("en", "transcript.vtt"), ("de", "nested/dirs/transcript.vtt")],
)
async def test_download_creator_transcript(
    tmp_path: Path, cookies_path: Path | None, lang: str, path: str
):
    """Creator subtitles are written as WebVTT, creating missing directories."""
    output_path = tmp_path / path

    result = await download_transcript(
        video_id=VIDEO_WITH_CREATOR_SUBS,
        lang=lang,
        source=TranscriptSource.CREATOR,
        output_path=output_path,
        cookies_path=cookies_path,
    )

    assert result is True
    content = output_path.read_text(encoding="utf-8")
    assert content.startswith("WEBVTT")
    assert "-->" in content


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("video_id", "lang", "source"),
    [
        (VIDEO_WITH_NO_SUBS, "en", TranscriptSource.AUTO),
        (VIDEO_WITH_AUTO_SUBS_ONLY, "en", TranscriptSource.CREATOR),
        (VIDEO_WITH_CREATOR_SUBS, "xyz", TranscriptSource.CREATOR),
        (VIDEO_WITH_CREATOR_SUBS, "en", TranscriptSource.NOT_AVAILABLE),
    ],
    ids=["no_captions", "only_auto_captions", "unknown_language", "not_available"],
)
async def test_download_transcript_returns_false_when_there_is_none(
    tmp_path: Path,
    cookies_path: Path | None,
    video_id: str,
    lang: str,
    source: TranscriptSource,
):
    """A transcript the video does not have returns False and writes no file."""
    output_path = tmp_path / "transcript.vtt"

    result = await download_transcript(
        video_id=video_id,
        lang=lang,
        source=source,
        output_path=output_path,
        cookies_path=cookies_path,
    )

    assert result is False
    assert not output_path.exists()
