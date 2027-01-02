"""Tests for MediaProcessor: which file comes out of it, and what ffmpeg is told to make it.

ffmpeg and ffprobe are stand-ins here. That the real ffmpeg makes the wanted
file from these arguments is checked in
``tests/integration/test_integration_media_processor.py``.
"""

import asyncio
import os
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from anypod.config.types import MediaConversionPreset
from anypod.exceptions import FFmpegError, FFProbeError, MediaProcessingError
from anypod.ffmpeg import FFmpeg
from anypod.ffprobe import FFProbe, MediaStreamInfo
from anypod.media_processor import (
    MediaProcessor,
    ProcessedMediaResult,
    default_format_for_preset,
)

OFF, LIGHT, OPTIMIZED, CUSTOM = (
    MediaConversionPreset.OFF,
    MediaConversionPreset.LIGHT,
    MediaConversionPreset.OPTIMIZED,
    MediaConversionPreset.CUSTOM,
)

QUIET = "-y -hide_banner -loglevel error "
AAC = "-c:a aac -b:a 128k"
X264 = "-c:v:0 libx264 -preset fast -crf 23 -pix_fmt yuv420p"
X265 = "-c:v:0 libx265 -preset medium -crf 28 -pix_fmt yuv420p -tag:v:0 hvc1"
COVER_0 = "-c:v:0 mjpeg -disposition:v:0 attached_pic"
COVER_1 = "-c:v:1 mjpeg -disposition:v:1 attached_pic"


class Staging:
    """A download's staging directory, and the processor that works in it.

    Attributes:
        fetched: The media as it was fetched.
        art: The episode's thumbnail.
        script: Where the custom conversion script goes.
        ffprobe: Reads the media's streams.
        ffmpeg: Writes ``converted`` to the output it is given.
    """

    def __init__(self, tmp_path: Path) -> None:
        self.directory = tmp_path / "staging"
        self.directory.mkdir()
        self.art = tmp_path / "art.jpg"
        self.art.write_bytes(b"art")
        self.script = tmp_path / "post_process.sh"

        async def convert(args: list[str]) -> str:
            Path(args[-1]).write_bytes(b"converted")
            return "ffmpeg log"

        self.ffprobe = MagicMock(spec=FFProbe)
        self.ffprobe.probe_media_streams = AsyncMock()
        self.ffmpeg = MagicMock(spec=FFmpeg)
        self.ffmpeg.run_conversion = AsyncMock(side_effect=convert)
        self._processor = MediaProcessor(self.ffmpeg, self.ffprobe, self.script)

    async def process(
        self,
        preset: MediaConversionPreset,
        media: str,
        *,
        art: bool = False,
        embed: bool = True,
        keep_delivered_audio: bool = False,
    ) -> ProcessedMediaResult:
        """Process media written as ``receive`` takes it."""
        self.receive(media)
        return await self._processor.process(
            feed_id="talk",
            download_id="ep",
            source_url="https://example.com/ep",
            media_path=self.fetched,
            preset=preset,
            embed_thumbnail=embed,
            keep_delivered_audio=keep_delivered_audio,
            thumbnail_path=self.art if art else None,
        )

    async def is_slow(self, preset: MediaConversionPreset, media: str) -> bool:
        """Ask whether processing media written as ``receive`` takes it is slow."""
        self.receive(media)
        return await self._processor.is_slow(
            feed_id="talk", download_id="ep", media_path=self.fetched, preset=preset
        )

    def receive(self, media: str) -> None:
        """Fetch media written as ``ext video/tag audio cover``, with ``-`` for a stream it lacks."""
        ext, video, audio, *cover = media.split()
        codec, _, tag = video.partition("/")
        self.ffprobe.probe_media_streams.return_value = MediaStreamInfo(
            video_codec=None if codec == "-" else codec,
            video_codec_tag=tag or None,
            display_size=None if codec == "-" else (1280, 720),
            audio_codec=None if audio == "-" else audio,
            has_attached_pic=bool(cover),
        )
        self.fetched = self.directory / f"ep.{ext}"
        self.fetched.write_bytes(b"fetched")

    def files(self) -> dict[str, bytes]:
        """Every file in the staging directory, by name."""
        return {file.name: file.read_bytes() for file in self.directory.iterdir()}

    def ffmpeg_args(self) -> str | None:
        """What ffmpeg was told, with IN, ART and OUT for the paths; None if it did not run."""
        if not self.ffmpeg.run_conversion.await_args:
            return None
        args: list[str] = self.ffmpeg.run_conversion.await_args.args[0]
        output = Path(args[-1])
        assert output.parent == self.directory
        names = {
            f"{self.fetched}": "IN",
            f"{self.art}": "ART",
            f"{output}": f"OUT{output.suffix}",
        }
        return " ".join(names.get(arg, arg) for arg in args).removeprefix(QUIET)

    def write_script(self, body: str, shebang: str = "#!/bin/bash -e") -> None:
        """Install the custom conversion script."""
        self.script.write_text(f"{shebang}\n{body}\n")
        self.script.chmod(0o755)


@pytest.fixture
def staging(tmp_path: Path) -> Staging:
    """A staging directory with nothing in it."""
    return Staging(tmp_path)


def test_presets_ask_ytdlp_for_the_format_they_can_copy() -> None:
    """LIGHT wants H.264 and OPTIMIZED AV1 before VP9; the others leave it to yt-dlp."""
    light = default_format_for_preset(LIGHT)
    optimized = default_format_for_preset(OPTIMIZED)

    assert light is not None
    assert optimized is not None
    assert light.index("avc1") < light.index("av01")
    assert optimized.index("av01") < optimized.index("vp9")
    assert default_format_for_preset(OFF) is None
    assert default_format_for_preset(CUSTOM) is None


@pytest.mark.parametrize(
    ("preset", "media", "art", "args"),
    [
        # Video that the preset plays as it is
        (LIGHT, "mp4 h264/avc1 aac", False, None),
        (LIGHT, "mp4 av1/av01 aac", False, None),
        (LIGHT, "mp4 h264/avc1 -", False, None),
        (OPTIMIZED, "mp4 hevc/hvc1 aac", False, None),
        (OPTIMIZED, "mp4 av1/av01 aac", False, None),
        (OPTIMIZED, "mp4 hevc/hvc1 aac cover", True, None),
        # One thing to change at a time
        (
            LIGHT,
            "mkv h264/avc1 aac",
            False,
            "-i IN -map 0:v:0 -map 0:a:0 -c:v:0 copy -c:a copy",
        ),
        (
            LIGHT,
            "mp4 h264/avc1 opus",
            False,
            f"-i IN -map 0:v:0 -map 0:a:0 -c:v:0 copy {AAC}",
        ),
        (
            LIGHT,
            "mp4 vp9/vp09 aac",
            False,
            f"-i IN -map 0:v:0 -map 0:a:0 {X264} -c:a copy",
        ),
        (
            OPTIMIZED,
            "mp4 h264/avc1 aac",
            False,
            f"-i IN -map 0:v:0 -map 0:a:0 {X265} -c:a copy",
        ),
        (
            LIGHT,
            "mp4 hevc/hev1 aac",
            False,
            "-i IN -map 0:v:0 -map 0:a:0 -c:v:0 copy -tag:v:0 hvc1 -c:a copy",
        ),
        (
            LIGHT,
            "mp4 h264/avc1 aac",
            True,
            f"-i IN -i ART -map 0:v:0 -map 0:a:0 -map 1:0 -c:v:0 copy -c:a copy {COVER_1}",
        ),
        # Video without sound, and video that has a cover already
        (LIGHT, "mkv vp9/vp09 -", False, f"-i IN -map 0:v:0 {X264}"),
        (
            LIGHT,
            "mkv h264/avc1 aac cover",
            True,
            "-i IN -map 0:v:0 -map 0:a:0 -map 0:v:1? -c:v:0 copy -c:a copy "
            "-c:v:1 copy -disposition:v:1 attached_pic",
        ),
        # Audio
        (LIGHT, "m4a - aac", False, None),
        (LIGHT, "webm - opus", False, f"-i IN -map 0:a:0 {AAC}"),
        (OPTIMIZED, "aac - aac", False, "-i IN -map 0:a:0 -c:a copy"),
        (
            LIGHT,
            "m4a - aac",
            True,
            f"-i IN -i ART -map 0:a:0 -map 1:0 -c:a copy {COVER_0}",
        ),
        (
            LIGHT,
            "mp3 - mp3 cover",
            True,
            f"-i IN -map 0:a:0 -map 0:v:0? {AAC} -c:v:0 copy -disposition:v:0 attached_pic",
        ),
        # Nothing to play
        (LIGHT, "mkv - -", True, None),
    ],
)
async def test_a_preset_changes_only_what_does_not_play(
    staging: Staging,
    preset: MediaConversionPreset,
    media: str,
    art: bool,
    args: str | None,
) -> None:
    """Every stream that plays is copied, and media that needs nothing is not touched."""
    result = await staging.process(preset, media, art=art)

    ext, video, _ = media.split()[:3]
    if args is None:
        assert staging.ffmpeg_args() is None
        assert staging.files() == {f"ep.{ext}": b"fetched"}
        file = f"ep.{ext}"
    else:
        file = "ep.m4a" if video == "-" else "ep.mp4"
        assert staging.ffmpeg_args() == (
            f"{args} -movflags +faststart OUT{Path(file).suffix}"
        )
        assert staging.files() == {file: b"converted"}
    assert result == ProcessedMediaResult(
        file_path=staging.directory / file,
        converted=args is not None,
        logs=args and "ffmpeg log",
    )


@pytest.mark.parametrize(
    ("preset", "media", "keep", "kept"),
    [
        (LIGHT, "mp3 - mp3", True, True),
        (OPTIMIZED, "aac - aac", True, True),
        (LIGHT, "ogg - opus", True, False),
        (LIGHT, "mp3 - mp3", False, False),
        (LIGHT, "mkv h264/avc1 aac", True, False),
    ],
)
async def test_audio_a_podcast_feed_delivers_is_kept_when_asked(
    staging: Staging, preset: MediaConversionPreset, media: str, keep: bool, kept: bool
) -> None:
    """MP3 and AAC play everywhere, so they stay as they are, artwork and all."""
    result = await staging.process(preset, media, art=True, keep_delivered_audio=keep)

    assert result.converted is not kept
    assert (staging.ffmpeg_args() is None) is kept
    assert result.file_path.read_bytes() == (b"fetched" if kept else b"converted")


@pytest.mark.parametrize(
    ("media", "args"),
    [
        (
            "mp4 vp9/vp09 opus",
            "-i IN -i ART -map 0:v:0 -map 0:a:0? -map 1:0 -c:v:0 copy -c:a copy "
            f"{COVER_1} -movflags +faststart OUT.mp4",
        ),
        (
            "m4a - aac",
            "-i IN -i ART -map 0:a:0 -map 1:0 -c:a copy "
            f"{COVER_0} -movflags +faststart OUT.m4a",
        ),
        ("mp4 h264/avc1 aac cover", None),
        ("webm vp9/vp09 opus", None),
    ],
)
async def test_without_a_preset_only_artwork_is_added(
    staging: Staging, media: str, args: str | None
) -> None:
    """A file that has a cover, or whose format cannot hold one, stays as it is."""
    result = await staging.process(OFF, media, art=True)

    file = f"ep.{media.split()[0]}"
    assert staging.ffmpeg_args() == args
    assert staging.files() == {file: b"converted" if args else b"fetched"}
    assert result == ProcessedMediaResult(
        file_path=staging.directory / file,
        converted=args is not None,
        logs=args and "ffmpeg log",
    )


@pytest.mark.parametrize(
    ("preset", "media", "slow"),
    [
        (OPTIMIZED, "mp4 h264/avc1 aac", True),
        (LIGHT, "mp4 h264/avc1 aac", False),
        (LIGHT, "webm vp9 opus", True),
        (OPTIMIZED, "webm av1 opus", False),
        (OPTIMIZED, "webm - opus", False),
        (OFF, "webm vp9 opus", False),
        (CUSTOM, "m4a - aac", True),
    ],
)
async def test_only_encoding_a_picture_or_a_script_is_slow(
    staging: Staging, preset: MediaConversionPreset, media: str, slow: bool
) -> None:
    """A copied picture, and audio however it is encoded, takes a run little time."""
    assert await staging.is_slow(preset, media) is slow


@pytest.mark.parametrize("why", ["not_wanted", "no_thumbnail", "file_missing"])
async def test_without_artwork_or_a_preset_nothing_runs(
    staging: Staging, why: str
) -> None:
    """The media is not even probed."""
    if why == "file_missing":
        staging.art.unlink()

    result = await staging.process(
        OFF, "mp4 h264/avc1 aac", art=why != "no_thumbnail", embed=why != "not_wanted"
    )

    assert result == ProcessedMediaResult(
        file_path=staging.directory / "ep.mp4", converted=False
    )
    staging.ffprobe.probe_media_streams.assert_not_awaited()


@pytest.mark.parametrize("preset", [OFF, LIGHT])
@pytest.mark.parametrize("tool", ["ffprobe", "ffmpeg"])
async def test_a_failure_names_the_episode_and_carries_the_tools_log(
    staging: Staging, preset: MediaConversionPreset, tool: str
) -> None:
    """The media is left as it was fetched."""
    if tool == "ffprobe":
        error = FFProbeError("no", stderr="why not")
        staging.ffprobe.probe_media_streams.side_effect = error
    else:
        error = FFmpegError("no", stderr="why not")
        staging.ffmpeg.run_conversion.side_effect = error

    with pytest.raises(MediaProcessingError) as raised:
        await staging.process(preset, "mp4 h264/avc1 aac", art=True)

    assert (raised.value.feed_id, raised.value.download_id) == ("talk", "ep")
    assert raised.value.logs == "why not"
    assert staging.files() == {"ep.mp4": b"fetched"}


async def test_a_conversion_without_an_output_fails(staging: Staging) -> None:
    """A clean exit of ffmpeg does not mean that it wrote anything."""
    staging.ffmpeg.run_conversion.side_effect = None

    with pytest.raises(MediaProcessingError) as raised:
        await staging.process(LIGHT, "mkv h264/avc1 aac")

    assert (raised.value.feed_id, raised.value.download_id) == ("talk", "ep")
    assert staging.files() == {"ep.mkv": b"fetched"}


# --- A script of the user's ---


async def test_a_script_replaces_the_media_with_the_file_it_leaves(
    staging: Staging,
) -> None:
    """It works in a directory of its own, is told the episode, and may change the format."""
    staging.write_script(
        """
        [ "$PWD" = "$ANYPOD_TMP_DIR" ]
        cat "$1" > new.MKV
        echo " $ANYPOD_FEED_ID $ANYPOD_DOWNLOAD_ID $ANYPOD_SOURCE_URL" >> new.MKV
        rm "$1"
        echo said
        echo warned >&2
        """
    )

    result = await staging.process(CUSTOM, "webm vp9/vp09 opus")

    media = staging.directory / "ep.mkv"
    assert media.read_text() == "fetched talk ep https://example.com/ep\n"
    assert not (staging.directory / "ep.webm").exists()
    assert result == ProcessedMediaResult(
        file_path=media,
        converted=True,
        logs="HOOK STDOUT:\nsaid\n\nHOOK STDERR:\nwarned",
    )
    assert staging.ffmpeg_args() is None


@pytest.mark.parametrize(
    ("media", "says", "logs", "content"),
    [
        (
            "mp4 h264/avc1 aac",
            "echo said",
            "HOOK STDOUT:\nsaid\n\nffmpeg log",
            b"converted",
        ),
        ("mp4 h264/avc1 aac", "true", "ffmpeg log", b"converted"),
        ("webm vp9/vp09 opus", "true", None, b"fetched"),
    ],
    ids=["both_logs", "quiet_script", "format_without_covers"],
)
async def test_artwork_is_added_to_what_a_script_made(
    staging: Staging, media: str, says: str, logs: str | None, content: bytes
) -> None:
    """The result counts as converted, whether or not its format can hold a cover."""
    staging.write_script(says)

    result = await staging.process(CUSTOM, media, art=True)

    assert result.file_path.read_bytes() == content
    assert (result.converted, result.logs) == (True, logs)
    args = staging.ffmpeg_args()
    assert args is None if content == b"fetched" else args and "-i ART" in args


@pytest.mark.parametrize(
    ("body", "logs"),
    [
        ("echo why >&2; exit 2", "HOOK STDERR:\nwhy"),
        ('echo gone; rm "$1"', "HOOK STDOUT:\ngone"),
        ("echo more; touch other.mp4", "HOOK STDOUT:\nmore"),
        ('echo bare; mv "$1" ep', "HOOK STDOUT:\nbare"),
    ],
    ids=["exit_code", "no_output", "two_outputs", "no_extension"],
)
async def test_a_script_that_does_not_leave_one_media_file_fails(
    staging: Staging, body: str, logs: str
) -> None:
    """The error names the episode and carries what the script printed."""
    staging.write_script(body)

    with pytest.raises(MediaProcessingError) as raised:
        await staging.process(CUSTOM, "mp4 h264/avc1 aac")

    assert (raised.value.feed_id, raised.value.download_id) == ("talk", "ep")
    assert raised.value.logs == logs


@pytest.mark.parametrize("why", ["missing", "not_executable", "no_interpreter"])
async def test_a_script_that_cannot_be_run_fails(staging: Staging, why: str) -> None:
    """The error names the episode."""
    if why != "missing":
        staging.write_script("true", shebang="#!/no/such/shell")
    if why == "not_executable":
        staging.script.chmod(0o644)

    with pytest.raises(MediaProcessingError) as raised:
        await staging.process(CUSTOM, "mp4 h264/avc1 aac")

    assert (raised.value.feed_id, raised.value.download_id) == ("talk", "ep")


async def test_a_script_is_killed_when_the_run_is_cancelled(
    staging: Staging, tmp_path: Path
) -> None:
    """A shutdown leaves no script behind."""
    started = tmp_path / "pid"
    staging.write_script(
        f'echo $$ > "{started}.new"\nmv "{started}.new" "{started}"\nexec sleep 60'
    )
    processing = asyncio.create_task(staging.process(CUSTOM, "mp4 h264/avc1 aac"))
    async with asyncio.timeout(10):
        while not started.exists():
            await asyncio.sleep(0.01)

    processing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await processing

    with pytest.raises(ProcessLookupError):
        os.kill(int(started.read_text()), 0)
