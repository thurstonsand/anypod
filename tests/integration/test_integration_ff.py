# pyright: reportPrivateUsage=false

"""Integration tests for FFProbe and FFmpeg utilities.

Covers real ffprobe format detection and ffmpeg image conversion, cutting
clips with burned-in captions, plus duration detection from direct media URLs
for individual YouTube videos.
"""

import json
from pathlib import Path
import shutil
import subprocess
from typing import Any

import numpy as np
import pytest

from anypod.clips.captions import FONTS_DIR, LEAST_CAPITAL, caption_script
from anypod.db.types import ClipCaptions
from anypod.exceptions import FFmpegError
from anypod.ffmpeg import BurnedCaptions, FFmpeg, SourcePicture, StillPicture
from anypod.ffprobe import FFProbe
from anypod.transcripts import Sentence, Transcript, TranscriptKind, Word
from anypod.ytdlp_wrapper.core import YtdlpArgs, YtdlpCore


def _create_synthetic_mp4(path: Path) -> None:
    """Create a tiny valid H.264 + AAC MP4 file for real ffmpeg remux testing."""
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=black:s=160x120:d=1",
            "-f",
            "lavfi",
            "-i",
            "anullsrc=r=44100:cl=mono",
            "-t",
            "1",
            "-c:v",
            "libx264",
            "-c:a",
            "aac",
            str(path),
        ],
        check=True,
        capture_output=True,
    )


def _probe_streams(path: Path) -> list[dict[str, object]]:
    """Return ffprobe stream dicts for a media file."""
    output = subprocess.check_output(
        [
            "ffprobe",
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_streams",
            str(path),
        ]
    )
    data = json.loads(output)
    return data["streams"]


BIG_BUCK_BUNNY_SHORT_URL = "https://youtu.be/aqz-KE-bpKQ"
BIG_BUCK_BUNNY_EXPECTED_DURATION_SECONDS = 635  # Retrieved via yt-dlp --print duration


@pytest.mark.asyncio
async def test_is_jpg_file_detects_jpg(
    ffprobe: FFProbe, test_images: dict[str, Path]
) -> None:
    """Format detection correctly identifies JPG files using real ffprobe."""
    result = await ffprobe.is_jpg_file(test_images["jpg"])
    assert result is True


@pytest.mark.asyncio
async def test_is_jpg_file_detects_non_jpg(
    ffprobe: FFProbe, test_images: dict[str, Path]
) -> None:
    """Format detection correctly identifies non-JPG files using real ffprobe."""
    result = await ffprobe.is_jpg_file(test_images["png"])
    assert result is False


@pytest.mark.asyncio
async def test_ffmpeg_convert_image_to_jpg(
    ffmpeg: FFmpeg, ffprobe: FFProbe, test_images: dict[str, Path], tmp_path: Path
) -> None:
    """Image conversion succeeds with real ffmpeg and results in a valid JPG file."""
    output_path = tmp_path / "converted.jpg"
    await ffmpeg.convert_image_to_jpg(test_images["png"], output_path)

    assert output_path.exists()
    assert output_path.stat().st_size > 0

    # Verify output is actually JPG
    is_jpg = await ffprobe.is_jpg_file(output_path)
    assert is_jpg is True


@pytest.mark.asyncio
async def test_ffmpeg_embed_subtitles_muxes_mov_text_and_replaces_existing_track(
    ffmpeg: FFmpeg, tmp_path: Path
) -> None:
    """embed_subtitles adds a mov_text track with ISO 639-2/T lang and replaces on re-run."""
    mp4_path = tmp_path / "episode.mp4"
    en_vtt = tmp_path / "episode.en.vtt"
    de_vtt = tmp_path / "episode.de.vtt"

    _create_synthetic_mp4(mp4_path)
    en_vtt.write_text(
        "WEBVTT\n\n00:00:00.000 --> 00:00:00.900\nHello world\n",
        encoding="utf-8",
    )
    de_vtt.write_text(
        "WEBVTT\n\n00:00:00.000 --> 00:00:00.900\nHallo Welt\n",
        encoding="utf-8",
    )

    await ffmpeg.embed_subtitles(mp4_path, en_vtt, "en")

    streams = _probe_streams(mp4_path)
    assert [s["codec_type"] for s in streams] == ["video", "audio", "subtitle"]
    assert streams[2]["codec_name"] == "mov_text"
    tags = streams[2]["tags"]
    assert isinstance(tags, dict)
    assert tags["language"] == "eng"
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "episode.de.vtt",
        "episode.en.vtt",
        "episode.mp4",
    ]

    # Re-embedding replaces the existing subtitle stream instead of stacking a second one
    await ffmpeg.embed_subtitles(mp4_path, de_vtt, "de")
    streams_after = _probe_streams(mp4_path)
    assert [s["codec_type"] for s in streams_after] == ["video", "audio", "subtitle"]
    tags_after = streams_after[2]["tags"]
    assert isinstance(tags_after, dict)
    assert tags_after["language"] == "deu"


@pytest.mark.asyncio
async def test_ffmpeg_embed_subtitles_failure_preserves_original(
    ffmpeg: FFmpeg, tmp_path: Path
) -> None:
    """embed_subtitles raises FFmpegError and keeps original MP4 untouched on invalid input."""
    mp4_path = tmp_path / "episode.mp4"
    bad_sub = tmp_path / "episode.bin"

    _create_synthetic_mp4(mp4_path)
    original_bytes = mp4_path.read_bytes()
    bad_sub.write_bytes(b"\x00\x01\x02\x03not-subtitles")

    with pytest.raises(FFmpegError):
        await ffmpeg.embed_subtitles(mp4_path, bad_sub, "en")

    assert mp4_path.read_bytes() == original_bytes
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "episode.bin",
        "episode.mp4",
    ]


@pytest.mark.asyncio
async def _get_direct_media_url_for_video(video_url: str) -> str:
    """Return a direct media URL for the given YouTube video using yt-dlp.

    Uses skip-download + dump-json and extracts the first format URL, which is
    sufficient for duration probing purposes.
    """
    args = YtdlpArgs().skip_download().dump_json()
    infos = (await YtdlpCore.extract_downloads_info(args, video_url)).payload.entries
    assert infos, "yt-dlp did not return any entries for the video URL"
    info = infos[0]
    formats = info.get("formats", list[dict[str, Any]])
    assert formats, "no formats found in yt-dlp output"

    candidates: list[str] = []
    for fmt in formats:  # type: ignore
        protocol = fmt.get("protocol")
        ext = fmt.get("ext")
        url = fmt.get("url")
        has_manifest = fmt.get("manifest_url") is not None
        # Prefer progressive HTTPS URLs (avoid HLS/DASH manifests)
        if (
            isinstance(url, str)
            and not has_manifest
            and protocol in ("https", "http")
            and isinstance(ext, str)
            and ext in ("mp4", "m4a", "webm")
        ):
            candidates.append(url)

    # Prefer MP4 if available for better container-level metadata
    mp4_candidates = [u for u in candidates if u.endswith(".mp4")]
    if mp4_candidates:
        return mp4_candidates[0]
    assert candidates, "no direct progressive media URL candidates found"
    return candidates[0]


@pytest.mark.asyncio
async def test_ffprobe_get_duration_from_url_basic(ffprobe: FFProbe) -> None:
    """FFProbe can obtain duration (in seconds) from a direct media URL."""
    direct_url = await _get_direct_media_url_for_video(BIG_BUCK_BUNNY_SHORT_URL)
    duration = await ffprobe.get_duration_seconds_from_url(direct_url)
    # ffprobe can report fractional seconds. Allow 1s tolerance.
    assert abs(duration - BIG_BUCK_BUNNY_EXPECTED_DURATION_SECONDS) <= 1


def _y_plane_mean(path: Path, at: float, size: int) -> float:
    """Return the mean luma of the frame shown at ``at`` seconds, from its Y plane."""
    raw = subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-ss",
            f"{at:.3f}",
            "-i",
            str(path),
            "-frames:v",
            "1",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "yuv420p",
            "-",
        ],
        check=True,
        capture_output=True,
    ).stdout
    return sum(raw[: size * size]) / (size * size)


@pytest.mark.asyncio
async def test_cut_clip_starts_and_ends_between_keyframes_where_asked(
    tmp_path: Path,
) -> None:
    """A cut between keyframes starts on the asked-for frame, not the keyframe before it.

    The source's luma is 40 times its time in seconds, with keyframes every two
    seconds, so the clip's first frame says where in the source it was cut. At
    25 frames a second the first frame after 1.3 s is the one at 1.32 s, which
    belongs 0.02 s into the clip.
    """
    size, source, clip = 64, tmp_path / "source.mp4", tmp_path / "clip.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"color=black:s={size}x{size}:r=25:d=6,geq=lum='min(255,T*40)':cb=128:cr=128",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=6",
            "-c:v",
            "libx264",
            "-g",
            "50",
            "-keyint_min",
            "50",
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            str(source),
        ],
        check=True,
        capture_output=True,
    )
    progress: list[float] = []

    await FFmpeg().cut_clip(
        source, clip, 1.3, 2.4, SourcePicture(64, 64), None, progress.append
    )

    streams = {s["codec_type"]: s for s in _probe_streams(clip)}
    first_video_packet = subprocess.check_output(
        [
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "packet=pts_time,flags",
            "-read_intervals",
            "%+#1",
            "-of",
            "csv=p=0",
            str(clip),
        ],
        text=True,
    ).split()[0]
    assert (streams["video"]["codec_name"], streams["audio"]["codec_name"]) == (
        "h264",
        "aac",
    )
    assert abs(float(str(streams["video"]["duration"])) - 2.4) < 0.05
    assert abs(float(str(streams["audio"]["duration"])) - 2.4) < 0.05
    assert first_video_packet == "0.020000,K__"
    assert float(str(streams["audio"]["start_time"])) == 0
    assert abs(_y_plane_mean(clip, 0, size) - 1.3 * 40) < 4
    assert abs(_y_plane_mean(clip, 2.36, size) - 3.66 * 40) < 4
    assert progress and progress[-1] > 2


def _frame(path: Path, at: float) -> np.ndarray[Any, np.dtype[np.uint8]]:
    """Return the frame shown at ``at`` seconds as rows of RGB pixels."""
    [stream] = [s for s in _probe_streams(path) if s["codec_type"] == "video"]
    width, height = int(str(stream["width"])), int(str(stream["height"]))
    raw = subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-ss",
            f"{at:.3f}",
            "-i",
            str(path),
            "-frames:v",
            "1",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "rgb24",
            "-",
        ],
        check=True,
        capture_output=True,
    ).stdout
    return np.frombuffer(raw, np.uint8).reshape(height, width, 3)


def _rows(mask: np.ndarray[Any, np.dtype[np.bool_]]) -> tuple[int, int] | None:
    """Return the first and last row with any pixel set, or None."""
    rows = np.flatnonzero(mask.any(axis=1))
    return (int(rows[0]), int(rows[-1])) if rows.size else None


def _lavfi_media(path: Path, video: str, seconds: float) -> None:
    """Write an H.264 and AAC MP4 of a lavfi picture and a tone."""
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"{video}:d={seconds}",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency=440:sample_rate=48000:duration={seconds}",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            str(path),
        ],
        check=True,
        capture_output=True,
    )


@pytest.mark.asyncio
async def test_cut_clip_burns_captions_in_anypods_fonts_and_never_reads_text_as_markup(
    tmp_path: Path,
) -> None:
    r"""The spoken word is yellow low in the frame, at the font's size, and gone in the silence.

    On black, only the letters' fill shows. "HIHI" in Montserrat ExtraBold has
    capitals ``LEAST_CAPITAL`` of the frame's width tall (54 px of 1280); a
    fallback font draws them about 40 % taller. The next word holds a tag and ``\n``, which
    capitals make a line break; drawn as text, the line stays one capital tall
    plus the braces. The script and the fonts sit in a directory whose name
    needs filtergraph escaping.
    """
    odd = tmp_path / "a:b,c'd [e];f\\g"
    fonts = odd / "fonts"
    shutil.copytree(FONTS_DIR, fonts)
    source, clip = tmp_path / "source.mp4", odd / "clip.mp4"
    _lavfi_media(source, "color=black:s=1280x720:r=25", 4)
    transcript = Transcript(
        kind=TranscriptKind.ANYPOD,
        tenths=True,
        sentences=(
            Sentence(
                0.4,
                1.2,
                "Speaker 1",
                "HIHI {\\b0}A\\nB",
                (Word(0.4, 0.8, "HIHI"), Word(0.8, 1.2, "{\\b0}A\\nB")),
            ),
        ),
    )
    script = odd / "captions.ass"
    script.write_text(
        caption_script(
            ClipCaptions.HIGHLIGHT, transcript, 0, 4, 1280, 720, shaded=False
        )
    )

    await FFmpeg().cut_clip(
        source,
        clip,
        0,
        4,
        SourcePicture(1280, 720),
        BurnedCaptions(script, fonts),
        lambda _: None,
    )

    spoken, silence = _frame(clip, 0.6).astype(int), _frame(clip, 2.5)
    red, green, blue = spoken[..., 0], spoken[..., 1], spoken[..., 2]
    yellow = (red > 200) & (green > 180) & (blue < 90)
    lit = (red > 150) & (green > 150)
    yellow_rows, lit_rows = _rows(yellow), _rows(lit)
    assert yellow_rows is not None and lit_rows is not None
    assert abs(yellow_rows[1] - yellow_rows[0] + 1 - LEAST_CAPITAL * 1280) <= 3
    assert lit_rows[0] > 720 * 0.6
    assert lit_rows[1] - lit_rows[0] < LEAST_CAPITAL * 1280 * 1.6
    assert not _frame(clip, 0.6)[:360].any(axis=2).any()
    assert int(silence.max()) < 40


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored", "pixels", "rotation", "shown", "band"),
    [
        # Stored 320x180 and turned a quarter turn by its display matrix: the
        # white third of the width becomes a third of the height, full width.
        ("320x180", "1", "90", (180, 320), "rows"),
        # Stored 240x180 with pixels twice as wide as tall: shown 480x180, the
        # white third twice as wide as stored.
        ("240x180", "2", "0", (480, 180), "columns"),
    ],
    ids=["rotated", "anamorphic"],
)
async def test_cut_clip_keeps_the_shape_a_source_is_shown_in(
    tmp_path: Path,
    ffprobe: FFProbe,
    stored: str,
    pixels: str,
    rotation: str,
    shown: tuple[int, int],
    band: str,
) -> None:
    """A source whose display geometry differs from its stored size is cut as it is shown, not stretched back."""
    width = int(stored.split("x")[0])
    plain, source, clip = tmp_path / "plain.mp4", tmp_path / "s.mp4", tmp_path / "c.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"color=gray:s={stored}:r=25:d=2,"
            f"drawbox=x=0:y=0:w={width // 3}:h=ih:color=white:t=fill,"
            f"setsar={pixels}",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            str(plain),
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-display_rotation",
            rotation,
            "-i",
            str(plain),
            "-c",
            "copy",
            str(source),
        ],
        check=True,
        capture_output=True,
    )
    size = (await ffprobe.probe_media_streams(source)).display_size
    assert size is not None and size == shown

    await FFmpeg().cut_clip(
        source, clip, 0, 1, SourcePicture.fitting(*size), None, lambda _: None
    )

    frame = _frame(clip, 0.5).astype(int)
    assert (frame.shape[1], frame.shape[0]) == shown
    white = frame.min(axis=2) > 200
    lines = white.all(axis=1) if band == "rows" else white.all(axis=0)
    across = shown[1] if band == "rows" else shown[0]
    assert abs(int(lines.sum()) - across / 3) <= 3


@pytest.mark.asyncio
async def test_cut_clip_of_artwork_fits_the_image_into_a_square_with_the_sound(
    tmp_path: Path,
) -> None:
    """A 3:2 image fills the middle of a 720 px square, black above and below, for the clip's length."""
    source, image, clip = tmp_path / "s.m4a", tmp_path / "art.png", tmp_path / "c.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=5",
            "-c:a",
            "aac",
            str(source),
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=red:s=300x200",
            "-frames:v",
            "1",
            str(image),
        ],
        check=True,
        capture_output=True,
    )

    await FFmpeg().cut_clip(
        source, clip, 1, 2.5, StillPicture(image, 720), None, lambda _: None
    )

    streams = {s["codec_type"]: s for s in _probe_streams(clip)}
    frame = _frame(clip, 1).astype(int)
    assert (streams["video"]["width"], streams["video"]["height"]) == (720, 720)
    assert abs(float(str(streams["audio"]["duration"])) - 2.5) < 0.05
    assert abs(float(str(streams["video"]["duration"])) - 2.5) < 0.1
    assert frame[360, 360, 0] > 200 and frame[360, 360, 1] < 60
    assert frame[60, 360].max() < 30 and frame[660, 360].max() < 30


@pytest.mark.asyncio
async def test_cut_clip_draws_speakers_in_two_lines_at_most_under_the_name(
    tmp_path: Path,
) -> None:
    """A name and two lines of words stay in the lower third of a 16:9 frame, and libass adds no line.

    libass breaks a line wider than the frame on its own. These words, from
    a real clip, were once broken into two lines of 33 and 30 letters, and
    the first, too wide, into two more. The letters are as large as the
    third allows, so the name's capitals reach close to its top.
    """
    source, clip = tmp_path / "source.mp4", tmp_path / "clip.mp4"
    _lavfi_media(source, "color=black:s=1280x720:r=25", 3)
    said = "You nodded. Do you know what it's a I think we both know because"
    words = tuple(
        Word(0.2 + i * 0.1, 0.3 + i * 0.1, text) for i, text in enumerate(said.split())
    )
    transcript = Transcript(
        kind=TranscriptKind.ANYPOD,
        tenths=True,
        sentences=(Sentence(0.2, words[-1].end, "David Pierce", said, words),),
    )
    script = tmp_path / "captions.ass"
    script.write_text(
        caption_script(ClipCaptions.SPEAKERS, transcript, 0, 3, 1280, 720, shaded=False)
    )

    await FFmpeg().cut_clip(
        source,
        clip,
        0,
        3,
        SourcePicture(1280, 720),
        BurnedCaptions(script, FONTS_DIR),
        lambda _: None,
    )

    tops: list[int] = []
    for at in (0.25, 0.75, 1.25, 1.75):
        frame = _frame(clip, at)
        lit = np.flatnonzero((frame > 150).any(axis=(1, 2)))
        # A gap of a few rows is within a line, as between an i and its dot.
        rows = 1 + int(np.count_nonzero(np.diff(lit) > 15))
        assert 2 <= rows <= 3, at
        tops.append(int(np.flatnonzero((frame > 40).any(axis=(1, 2)))[0]))
    assert 720 * 2 / 3 <= min(tops) <= 720 * 2 / 3 + 12


@pytest.mark.asyncio
async def test_cut_clip_draws_a_speakers_name_too_wide_for_the_frame_on_one_line(
    tmp_path: Path,
) -> None:
    """A 55-letter name in a square frame 720 px wide is drawn smaller, on one line over its caption."""
    source, clip = tmp_path / "source.mp4", tmp_path / "clip.mp4"
    _lavfi_media(source, "color=black:s=720x720:r=25", 2)
    words = (Word(0.2, 0.6, "Keep"), Word(0.6, 1.0, "this"), Word(1.0, 1.6, "clear."))
    name = "Alexandra Katherine Montgomery-Westbrook of Ravensworth"
    transcript = Transcript(
        kind=TranscriptKind.ANYPOD,
        tenths=True,
        sentences=(Sentence(0.2, 1.6, name, "Keep this clear.", words),),
    )
    script = tmp_path / "captions.ass"
    script.write_text(
        caption_script(ClipCaptions.SPEAKERS, transcript, 0, 2, 720, 720, shaded=False)
    )

    await FFmpeg().cut_clip(
        source,
        clip,
        0,
        2,
        SourcePicture(720, 720),
        BurnedCaptions(script, FONTS_DIR),
        lambda _: None,
    )

    lit = np.flatnonzero((_frame(clip, 1.2) > 150).any(axis=(1, 2)))
    assert 1 + int(np.count_nonzero(np.diff(lit) > 15)) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "captions", [ClipCaptions.HIGHLIGHT, ClipCaptions.SPEAKERS, ClipCaptions.POP]
)
async def test_cut_clip_of_artwork_shades_its_captions_from_a_cover_as_light_as_they_are(
    tmp_path: Path, captions: ClipCaptions
) -> None:
    """On a white cover, white captions sit on a dark shade low in the frame; the cover above stays white."""
    source, image, clip = tmp_path / "s.m4a", tmp_path / "art.png", tmp_path / "c.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=3",
            "-c:a",
            "aac",
            str(source),
        ],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=white:s=720x720",
            "-frames:v",
            "1",
            str(image),
        ],
        check=True,
        capture_output=True,
    )
    words = (Word(0.2, 0.6, "Keep"), Word(0.6, 1.0, "this"), Word(1.0, 1.6, "clear."))
    transcript = Transcript(
        kind=TranscriptKind.ANYPOD,
        tenths=True,
        sentences=(Sentence(0.2, 1.6, "Speaker 1", "Keep this clear.", words),),
    )
    script = tmp_path / "captions.ass"
    script.write_text(caption_script(captions, transcript, 0, 3, 720, 720, shaded=True))

    await FFmpeg().cut_clip(
        source,
        clip,
        0,
        3,
        StillPicture(image, 720),
        BurnedCaptions(script, FONTS_DIR),
        lambda _: None,
    )

    shown = _frame(clip, 1.2).mean(axis=2)
    low = shown[540:]
    assert np.mean(low < 80) > 0.6
    assert np.mean(low > 200) > 0.01
    assert shown[:300].min() > 240
