"""Thin async wrapper around ffmpeg for simple media conversions.

Provides helpers for image conversion, soft-subtitle muxing into MP4
containers, and cutting clips.
"""

import asyncio
from collections.abc import Callable
import contextlib
from pathlib import Path
from typing import cast
import uuid

import aiofiles.os
import pycountry

from .exceptions import FFmpegError, FFmpegInterruptedError

CLIP_THREADS = 2
"""Threads cutting a clip may use to decode, and as many again to encode."""


def _stopped(returncode: int) -> bool:
    """Whether ffmpeg was stopped by a signal: it exits 255 on SIGINT or SIGTERM."""
    return returncode < 0 or returncode == 255


def _to_iso639_2(lang: str) -> str | None:
    """Convert an ISO 639-1 or ISO 639-2/3 language code to an ISO 639-2/T code.

    MP4 container language metadata (ISO 14496-12) requires 3-letter ISO 639-2/T
    codes (e.g., ``eng``, ``deu``, ``fra``) rather than 2-letter ISO 639-1 codes.

    Args:
        lang: Language code string (e.g., ``"en"``, ``"de"``, ``"eng"``).

    Returns:
        Lowercase 3-letter ISO 639-2/T code if recognized, or None otherwise.
    """
    normalized = lang.strip().lower()
    if not normalized:
        return None
    language = cast(
        object,
        pycountry.languages.get(  # pyright: ignore[reportUnknownMemberType]
            alpha_2=normalized
        )
        or pycountry.languages.get(  # pyright: ignore[reportUnknownMemberType]
            alpha_3=normalized
        ),
    )
    alpha_3: object = getattr(language, "alpha_3", None)
    return alpha_3 if isinstance(alpha_3, str) and len(alpha_3) == 3 else None


class FFmpeg:
    """Run ffmpeg commands for media processing.

    Provides minimal helpers for specific conversions needed by the codebase.
    """

    async def _run(self, *args: str) -> tuple[int, bytes, bytes]:
        try:
            process = await asyncio.create_subprocess_exec(
                "ffmpeg",
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as e:
            raise FFmpegError("ffmpeg executable not found") from e
        except OSError as e:
            raise FFmpegError("Failed to execute ffmpeg") from e

        try:
            stdout, stderr = await process.communicate()
        except asyncio.CancelledError:
            # Ensure subprocess cleanup on cancellation
            process.kill()
            await process.wait()
            raise

        return process.returncode or 0, stdout or b"", stderr or b""

    async def convert_image_to_jpg(self, input_path: Path, output_path: Path) -> None:
        """Convert an image file to a JPG using ffmpeg (MJPEG).

        Raises:
            FFmpegError: When conversion fails.
        """
        rc, _, stderr = await self._run(
            "-i",
            str(input_path),
            "-f",
            "mjpeg",
            "-y",
            str(output_path),
        )
        if rc != 0:
            raise FFmpegError(
                "Image conversion to JPG failed",
                stderr=stderr.decode(errors="replace") if stderr else None,
            )

    async def embed_subtitles(
        self,
        media_path: Path,
        subtitle_path: Path,
        lang: str,
    ) -> None:
        """Soft-mux a subtitle file into an MP4-family container in place.

        Stream-copies video and audio without re-encoding, converts subtitles to
        ``mov_text``, replaces any existing subtitle stream, preserves faststart
        atom placement, and atomically swaps the remuxed file into ``media_path``.

        Args:
            media_path: Path to the target MP4/M4V/MOV file to update in place.
            subtitle_path: Path to the subtitle file (e.g., WebVTT).
            lang: Language code for the subtitle track (ISO 639-1 or 639-2/T).

        Raises:
            FFmpegError: If ffmpeg fails or the atomic file swap fails.
        """
        temp_path = media_path.with_name(
            f".{media_path.stem}.{uuid.uuid4().hex[:8]}.tmp{media_path.suffix}"
        )
        args: list[str] = [
            "-i",
            str(media_path),
            "-i",
            str(subtitle_path),
            "-map",
            "0:v?",
            "-map",
            "0:a?",
            "-map",
            "1:s:0",
            "-c:v",
            "copy",
            "-c:a",
            "copy",
            "-c:s",
            "mov_text",
        ]
        iso_lang = _to_iso639_2(lang)
        if iso_lang:
            args.extend(["-metadata:s:s:0", f"language={iso_lang}"])
        args.extend(["-movflags", "+faststart", "-y", str(temp_path)])

        try:
            rc, _, stderr = await self._run(*args)
            if rc != 0:
                raise FFmpegError(
                    "Embedding subtitles into media container failed",
                    stderr=stderr.decode(errors="replace") if stderr else None,
                )
            try:
                await aiofiles.os.replace(temp_path, media_path)
            except OSError as e:
                raise FFmpegError(
                    "Failed to replace media file after embedding subtitles"
                ) from e
        except BaseException:
            if await aiofiles.os.path.exists(temp_path):
                with contextlib.suppress(OSError):
                    await aiofiles.os.remove(temp_path)
            raise

    async def cut_clip(
        self,
        source: Path,
        output: Path,
        start: float,
        duration: float,
        video: bool,
        on_progress: Callable[[float], None],
    ) -> None:
        """Cut a stretch of a media file into an MP4 that plays in any browser.

        Both streams are encoded again, so the cut starts and ends where it
        is asked to rather than on a keyframe: video as H.264 at 720p at
        most, sound as AAC, with the index at the front so playback can
        start before the whole file arrives. Decoding and encoding use two
        threads each and scaling one, which keeps the whole cut to about four
        cores.

        Args:
            source: The episode's media file.
            output: Where to write the clip; replaced if it exists.
            start: Where the clip starts in the source, in seconds.
            duration: How long the clip is, in seconds.
            video: Whether to keep the picture; False keeps the sound alone.
            on_progress: Called with how many seconds of the clip are
                written, as ffmpeg reports them.

        Raises:
            FFmpegInterruptedError: If a signal stopped ffmpeg.
            FFmpegError: If ffmpeg is unavailable or fails.
        """
        streams = (
            [
                "-map",
                "0:V:0",
                "-map",
                "0:a:0?",
                "-vf",
                "scale=-2:'min(720,ih)'",
                "-filter_threads",
                "1",
                "-c:v",
                "libx264",
                "-preset",
                "veryfast",
                "-crf",
                "23",
                "-pix_fmt",
                "yuv420p",
            ]
            if video
            else ["-map", "0:a:0", "-vn"]
        )
        args = [
            "-nostdin",
            "-hide_banner",
            "-loglevel",
            "error",
            "-threads",
            str(CLIP_THREADS),
            "-ss",
            f"{start:.3f}",
            "-i",
            str(source),
            "-t",
            f"{duration:.3f}",
            *streams,
            "-c:a",
            "aac",
            "-aac_coder",
            "fast",
            "-b:a",
            "128k",
            "-threads",
            str(CLIP_THREADS),
            "-sn",
            "-dn",
            "-map_metadata",
            "-1",
            "-map_chapters",
            "-1",
            "-movflags",
            "+faststart",
            "-f",
            "mp4",
            "-progress",
            "pipe:1",
            "-nostats",
            "-y",
            str(output),
        ]
        try:
            process = await asyncio.create_subprocess_exec(
                "ffmpeg",
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as e:
            raise FFmpegError("ffmpeg executable not found") from e
        except OSError as e:
            raise FFmpegError("Failed to execute ffmpeg") from e

        assert process.stdout is not None and process.stderr is not None
        stderr = asyncio.create_task(process.stderr.read())
        try:
            async for line in process.stdout:
                key, _, value = line.decode(errors="replace").strip().partition("=")
                if key == "out_time_us" and value.isdigit():
                    on_progress(int(value) / 1_000_000)
            rc = await process.wait()
        except BaseException:
            # Cancelled, such as when the clip is removed while it renders.
            process.kill()
            await process.wait()
            stderr.cancel()
            raise
        if _stopped(rc):
            stderr.cancel()
            raise FFmpegInterruptedError(f"Cutting the clip was stopped ({rc})")
        if rc != 0:
            raise FFmpegError(
                f"Cutting the clip failed with exit code {rc}",
                stderr=(await stderr).decode(errors="replace") or None,
            )
        await stderr

    async def extract_frame(self, source: Path, output: Path, at: float) -> None:
        """Write one frame of a video as a JPG.

        Args:
            source: The video.
            output: Where to write the frame.
            at: Which moment of the video, in seconds.

        Raises:
            FFmpegInterruptedError: If a signal stopped ffmpeg.
            FFmpegError: If ffmpeg is unavailable or fails.
        """
        rc, _, stderr = await self._run(
            "-nostdin",
            "-threads",
            str(CLIP_THREADS),
            "-ss",
            f"{at:.3f}",
            "-i",
            str(source),
            "-frames:v",
            "1",
            "-q:v",
            "3",
            "-f",
            "image2",
            "-update",
            "1",
            "-y",
            str(output),
        )
        if _stopped(rc):
            raise FFmpegInterruptedError(f"Extracting a frame was stopped ({rc})")
        if rc != 0:
            raise FFmpegError(
                "Extracting a frame failed",
                stderr=stderr.decode(errors="replace") if stderr else None,
            )

    async def run_conversion(self, args: list[str]) -> str:
        """Execute an ffmpeg media conversion command.

        Args:
            args: Full list of arguments passed after ``ffmpeg``.

        Returns:
            Decoded stderr output (if any) for diagnostic logging.

        Raises:
            FFmpegError: When ffmpeg is unavailable or exits with a non-zero code.
        """
        rc, _, stderr = await self._run(*args)
        stderr_text = stderr.decode(errors="replace") if stderr else ""
        if rc != 0:
            raise FFmpegError(
                f"Media conversion failed with exit code {rc}",
                stderr=stderr_text or None,
            )
        return stderr_text
