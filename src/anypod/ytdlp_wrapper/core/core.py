"""Core yt-dlp wrapper functionality and typed data access."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date
import json
import logging
from pathlib import Path
import re
import secrets
from typing import Any, cast

from ...exceptions import YtdlpApiError, YtdlpDataError, YtdlpProcessError
from .args import YtdlpArgs
from .info import YtdlpInfo

logger = logging.getLogger(__name__)


def _format_run_output(stdout: str, stderr: str) -> str:
    """Format stdout and stderr content with section headers."""
    sections: list[str] = []
    if stdout:
        sections.append(f"STDOUT:\n{stdout}")
    if stderr:
        sections.append(f"STDERR:\n{stderr}")
    return "\n\n".join(sections)


_DNS_RESOLUTION_ERROR_MARKERS = ("[Errno -3] Temporary failure in name resolution",)


def _looks_like_dns_resolution_error(stderr: str) -> bool:
    """Return true for yt-dlp DNS-resolution failures.

    This intentionally matches the concrete socket.gaierror text observed from
    yt-dlp when YouTube metadata extraction cannot resolve a hostname. Other
    non-network yt-dlp errors are left as non-fatal so playlist processing can
    continue to tolerate private, deleted, filtered, or otherwise unavailable
    entries.

    Args:
        stderr: The raw stderr text from the yt-dlp subprocess.

    Returns:
        True if stderr contains a known DNS-resolution marker; otherwise False.
    """
    return any(marker in stderr for marker in _DNS_RESOLUTION_ERROR_MARKERS)


# A line yt-dlp prints for one entry can run to megabytes, such as a YouTube
# video's automatic captions; the stream reader refuses longer lines.
_MAX_LINE_BYTES = 256 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class YtdlpRunResult[T]:
    """Container for yt-dlp subprocess payloads and raw log output."""

    payload: T
    logs: str | None


@dataclass(frozen=True, slots=True)
class SourceListing:
    """Everything one yt-dlp listing of a source reported.

    Attributes:
        entries: The entries yt-dlp printed, which passed its filters, in source order.
        observed: Every entry that reached yt-dlp's ``pre_process`` stage, before
            its match filters, in source order. A lazy ``--break-match-filters``
            ends it at the entry that broke the listing and ``--playlist-items``
            at the last item listed. An entry that failed extraction, or that a
            match filter rejected on the playlist's own fields before
            extraction, is not in it.
        errors: The message of each ``ERROR: [extractor] <id>:`` line yt-dlp
            printed, by that ID: an entry's, or the listing's own.
        cancelled: Whether yt-dlp ended the listing early, as a
            ``--break-match-filters`` does at the first entry it rejects.
    """

    entries: list[YtdlpInfo]
    observed: list[YtdlpInfo]
    errors: dict[str, str]
    cancelled: bool


# What anypod observes travels on stdout beside the selected entries, as lines
# a tag sets apart from the entries' JSON objects. A file would take a path,
# which yt-dlp expands as an output template that a feed's yt_args, such as
# --trim-filenames, can rewrite. The tag is new for each listing, so nothing
# a feed's own --print writes can pass for an observation. The observed fields
# are what anypod's own checks need, and none of the formats, which run to
# megabytes per playlist.
_OBSERVED_FIELDS = "%(.{id,title,webpage_url,upload_date,playlist_id})j"

_EXTRACTOR_ERROR = re.compile(r"^ERROR: \[[^\]]+\] ([^\s:]+): (.+)$")


def _entry_errors(stderr: str) -> dict[str, str]:
    """Return the message of each ``ERROR: [extractor] <id>: ...`` line.

    The ID may be the listing's own rather than an entry's; the caller,
    which knows the listing, tells them apart.

    Args:
        stderr: yt-dlp's stderr.

    Returns:
        The first error of each entry, by entry ID.
    """
    errors: dict[str, str] = {}
    for line in stderr.splitlines():
        match = _EXTRACTOR_ERROR.match(line.strip())
        if match:
            errors.setdefault(match.group(1), match.group(2).strip())
    return errors


# yt-dlp exits with 1 when some entries fail, each failure an ERROR line,
# and with 101 when a break filter ends the listing; a crash prints a
# traceback and exits with 1 too.
_ENTRIES_FAILED = 1
_CANCELLED = 101
_TRACEBACK = "Traceback (most recent call last):"
_FAILURE_LINES = 3


def _process_failure(
    returncode: int, stderr: str, url: str | None, logs: str
) -> YtdlpProcessError | None:
    """Return the error of a yt-dlp process that failed as a whole, if it did.

    Success, an intentional stop and failures of recognized entries are
    results; a signal, a usage error (exit 2), a crash and any other
    nonzero exit are not.

    Args:
        returncode: The process's return code, negative for a signal.
        stderr: yt-dlp's stderr.
        url: The URL being listed, if any, for the error.
        logs: The run's output, for the error.

    Returns:
        The error, carrying yt-dlp's last lines, or None for a result.
    """
    if returncode in (0, _CANCELLED) or (
        returncode == _ENTRIES_FAILED
        and _TRACEBACK not in stderr
        and _entry_errors(stderr)
    ):
        return None
    lines = [line.strip() for line in stderr.splitlines() if line.strip()]
    said = " ".join(lines[-_FAILURE_LINES:]) or "nothing on stderr"
    if returncode < 0:
        return YtdlpProcessError(
            f"yt-dlp was killed by signal {-returncode}: {said}",
            exit_status=None,
            url=url,
            logs=logs,
        )
    return YtdlpProcessError(
        f"yt-dlp failed with exit status {returncode}: {said}",
        exit_status=returncode,
        url=url,
        logs=logs,
    )


def _observation(line: str) -> YtdlpInfo | None:
    """Return the entry an observation line describes, or None if it is not one.

    An observation that does not parse, names no ID, or carries a field the
    history reads in the wrong shape is left out, so a problem recording what
    anypod observed never changes what a sync selects.
    """
    try:
        value = json.loads(line)
        if not isinstance(value, dict):
            raise ValueError("not an object")
        info = YtdlpInfo(cast(dict[str, Any], value))
        info.required("id", str)
        for field in ("title", "webpage_url", "playlist_id"):
            info.get(field, str)
        if (upload_date := info.get("upload_date", str)) is not None:
            date.fromisoformat(upload_date)
    except ValueError, YtdlpDataError:
        logger.warning(f"Dropped an unreadable observation: {line[:100]}")
        return None
    return info


def _listing_lines(text: str, tag: str) -> tuple[list[YtdlpInfo], list[YtdlpInfo]]:
    """Split a listing's stdout into the selected entries and the observed ones.

    Args:
        text: yt-dlp's stdout.
        tag: The prefix of this listing's observation lines.

    Returns:
        The selected entries and the observed entries, each in order.
    """
    selected: list[str] = []
    observed: list[YtdlpInfo] = []
    for line in text.splitlines():
        if line.startswith(tag):
            if (info := _observation(line.removeprefix(tag))) is not None:
                observed.append(info)
        else:
            selected.append(line)
    return _json_lines("\n".join(selected)), observed


def _json_lines(text: str) -> list[YtdlpInfo]:
    """Parse one JSON object per non-empty line, skipping lines that are not JSON.

    Args:
        text: The lines.

    Returns:
        The parsed entries, in order.
    """
    entries: list[YtdlpInfo] = []
    for line in text.splitlines():
        stripped_line = line.strip()
        if not stripped_line:
            continue
        try:
            entries.append(YtdlpInfo(json.loads(stripped_line)))
        except json.JSONDecodeError:
            logger.warning(f"Failed to parse JSON line: {stripped_line[:100]}")
    return entries


class YtdlpCore:
    """Static methods for core yt-dlp operations.

    Provides a clean interface to yt-dlp functionality including option
    parsing, metadata extraction, and media downloading with proper
    error handling and conversion to application-specific exceptions.
    """

    @staticmethod
    async def extract_playlist_info(
        args: YtdlpArgs, url: str
    ) -> YtdlpRunResult[YtdlpInfo]:
        """Extract playlist metadata without downloading media.

        Args:
            args: YtdlpArgs object containing command-line arguments for yt-dlp.
            url: URL to extract information from.

        Returns:
            YtdlpRunResult containing playlist metadata and raw yt-dlp logs.

        Raises:
            YtdlpProcessError: If yt-dlp exits with an error.
            YtdlpApiError: If extraction fails or an unexpected error occurs.
        """
        cli_cmd_prefix = (
            args.quiet()
            .no_warnings()
            .dump_single_json()
            .flat_playlist()
            .skip_download()
            .to_list()
        )
        cmd = [*cli_cmd_prefix, url]

        logger.debug(
            "Running yt-dlp for playlist metadata extraction", extra={"cmd": cmd}
        )

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as e:
            raise YtdlpApiError(
                message="yt-dlp executable not found. Please ensure yt-dlp is installed and in PATH.",
                url=url,
            ) from e

        try:
            stdout, stderr = await proc.communicate()
        except asyncio.CancelledError:
            proc.kill()
            raise
        finally:
            returncode = await proc.wait()

        logger.debug(
            "yt-dlp process completed.",
            extra={
                "exit_code": returncode,
                "stdout_length": len(stdout) if stdout else 0,
                "stderr_length": len(stderr) if stderr else 0,
                "has_stdout": bool(stdout),
            },
        )

        stdout_text = stdout.decode("utf-8", errors="replace") if stdout else ""
        stderr_text = stderr.decode("utf-8", errors="replace") if stderr else ""
        combined_logs = _format_run_output(stdout_text, stderr_text)

        if returncode != 0 and returncode != _CANCELLED:
            raise YtdlpProcessError(
                f"yt-dlp completed with error {returncode}: {stderr_text}",
                exit_status=returncode if returncode > 0 else None,
                url=url,
                logs=combined_logs,
            )
        if not stdout_text:
            raise YtdlpApiError(
                message="yt-dlp did not produce any output",
                url=url,
                logs=combined_logs,
            )

        try:
            extracted_info = json.loads(stdout_text)
        except json.JSONDecodeError as e:
            raise YtdlpApiError(
                message="Failed to parse yt-dlp JSON output",
                url=url,
                logs=combined_logs,
            ) from e

        return YtdlpRunResult(
            payload=YtdlpInfo(extracted_info),
            logs=combined_logs,
        )

    @staticmethod
    async def extract_downloads_info(
        args: YtdlpArgs, url: str
    ) -> YtdlpRunResult[SourceListing]:
        """Extract download metadata without downloading media content.

        Besides the entries it selects, yt-dlp prints every entry it extracts
        before its match filters run. That adds no request: the entries are
        the ones the listing extracts anyway.

        Args:
            args: YtdlpArgs object containing command-line arguments for yt-dlp.
            url: URL to extract information from.

        Returns:
            YtdlpRunResult containing what the listing reported and raw yt-dlp logs.

        Raises:
            YtdlpApiError: If extraction fails or an unexpected error occurs.
        """
        listing, _ = await YtdlpCore._list_downloads(args, [url], url)
        return listing

    @staticmethod
    async def replay_downloads_info(
        args: YtdlpArgs, info_json: Path, url: str
    ) -> YtdlpRunResult[SourceListing]:
        """List the entries of a stored info JSON as :meth:`extract_downloads_info` lists a source.

        The entries are complete, so yt-dlp makes no request, and it
        simulates whatever ``args`` say, so it writes no file.

        Args:
            args: The arguments a listing of the source would have.
            info_json: The stored listing, with every entry extracted in full.
            url: The URL the listing was taken from, for errors.

        Returns:
            What the listing reported, and raw yt-dlp logs.

        Raises:
            YtdlpProcessError: If yt-dlp failed as a whole, as on a usage
                error, a crash or a signal, rather than on some entries.
            YtdlpApiError: If yt-dlp is missing.
        """
        listing, failure = await YtdlpCore._list_downloads(
            args.simulate().load_info_json(info_json), [], url
        )
        if failure is not None:
            raise failure
        return listing

    @staticmethod
    async def _list_downloads(
        args: YtdlpArgs, inputs: list[str], url: str
    ) -> tuple[YtdlpRunResult[SourceListing], YtdlpProcessError | None]:
        """Run a listing and report what yt-dlp printed and observed.

        A sync reads whatever the listing printed, whatever its exit; the
        process failure is returned beside it for callers that refuse one.

        Args:
            args: The listing's arguments.
            inputs: The URLs yt-dlp lists, beside any info JSON ``args`` loads.
            url: The URL being listed, for errors.

        Returns:
            What the listing reported with raw yt-dlp logs, and how the
            process failed as a whole, if it did.

        Raises:
            YtdlpApiError: If yt-dlp is missing or fails on DNS resolution.
        """
        tag = f"anypod-{secrets.token_hex(8)} "
        cli_cmd_prefix = (
            args.quiet()
            .no_warnings()
            .dump_json()
            .skip_download()
            .print_template("pre_process", tag + _OBSERVED_FIELDS)
            .to_list()
        )
        cmd = [*cli_cmd_prefix, *inputs]

        logger.debug(
            "Running yt-dlp for filtered downloads extraction", extra={"cmd": cmd}
        )

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as e:
            raise YtdlpApiError(
                message="yt-dlp executable not found. Please ensure yt-dlp is installed and in PATH.",
                url=url,
            ) from e

        try:
            stdout, stderr = await proc.communicate()
        except asyncio.CancelledError:
            proc.kill()
            raise
        finally:
            await proc.wait()

        logger.debug(
            "yt-dlp process completed.",
            extra={
                "exit_code": proc.returncode,
                "stdout_length": len(stdout) if stdout else 0,
                "stderr_length": len(stderr) if stderr else 0,
                "has_stdout": bool(stdout),
            },
        )

        stdout_text = stdout.decode("utf-8", errors="replace").strip()
        stderr_text = stderr.decode("utf-8", errors="replace") if stderr else ""
        combined_logs = _format_run_output(stdout_text, stderr_text)

        entries, observed = _listing_lines(stdout_text, tag)

        if proc.returncode != 0:
            if stderr_text.strip():
                for line in stderr_text.strip().splitlines():
                    clean_line = line.strip()
                    if clean_line:
                        logger.warning(
                            f"yt-dlp error: {clean_line}",
                            extra={
                                "exit_code": proc.returncode,
                            },
                        )
            if _looks_like_dns_resolution_error(stderr_text):
                raise YtdlpApiError(
                    message=(
                        "yt-dlp downloads metadata extraction failed due to a "
                        "DNS resolution error."
                    ),
                    url=url,
                    logs=combined_logs,
                )
            if not entries and proc.returncode != 101:  # 101 == filtered out
                logger.warning(
                    "yt-dlp completed with errors and extracted no entries.",
                    extra={
                        "exit_code": proc.returncode,
                        "url": url,
                    },
                )

        assert proc.returncode is not None
        return YtdlpRunResult(
            payload=SourceListing(
                entries=entries,
                observed=observed,
                errors=_entry_errors(stderr_text),
                cancelled=proc.returncode == _CANCELLED,
            ),
            logs=combined_logs,
        ), _process_failure(proc.returncode, stderr_text, url, combined_logs)

    @staticmethod
    async def process_info_json(
        args: YtdlpArgs, on_entry: Callable[[dict[str, Any]], Awaitable[None]]
    ) -> dict[str, str]:
        """Process a loaded info JSON and hand each entry yt-dlp prints to ``on_entry``.

        ``args`` names the file with ``--load-info-json``. Entries are handed
        over as yt-dlp prints them, one JSON object per line, so a listing of
        hundreds of entries is never held whole.

        Args:
            args: Arguments for yt-dlp, including the info JSON to load.
            on_entry: Called with each printed entry, in order.

        Returns:
            The error yt-dlp printed for each entry it could not process,
            by the entry's ID.

        Raises:
            YtdlpProcessError: If yt-dlp failed as a whole, as on a signal,
                a usage error or a crash, rather than on some entries.
            YtdlpApiError: If yt-dlp is missing.
        """
        cmd = args.quiet().no_warnings().dump_json().skip_download().to_list()
        logger.debug("Running yt-dlp over an info JSON", extra={"cmd": cmd})
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                limit=_MAX_LINE_BYTES,
            )
        except FileNotFoundError as e:
            raise YtdlpApiError(
                message="yt-dlp executable not found. Please ensure yt-dlp is installed and in PATH.",
            ) from e
        assert proc.stdout is not None and proc.stderr is not None

        async def read_entries(stdout: asyncio.StreamReader) -> None:
            while line := await stdout.readline():
                if not line.strip():
                    continue
                # A feed's own --print in yt_args can write other lines.
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    logger.warning(f"Failed to parse JSON line: {line[:100]!r}")
                    continue
                await on_entry(entry)

        try:
            _, stderr = await asyncio.gather(
                read_entries(proc.stdout), proc.stderr.read()
            )
        except BaseException:
            proc.kill()
            raise
        finally:
            await proc.wait()

        stderr_text = stderr.decode("utf-8", errors="replace")
        assert proc.returncode is not None
        failure = _process_failure(
            proc.returncode, stderr_text, None, _format_run_output("", stderr_text)
        )
        if failure is not None:
            raise failure
        return _entry_errors(stderr_text)

    @staticmethod
    async def download(args: YtdlpArgs, url: str) -> str:
        """Download media from a URL using yt-dlp subprocess.

        Args:
            args: YtdlpArgs object containing command-line arguments for yt-dlp.
            url: URL to download media from.

        Returns:
            Combined stdout/stderr log text emitted by yt-dlp.

        Raises:
            YtdlpApiError: If download fails or returns a non-zero exit code.
        """
        # Build subprocess command:
        cli_cmd_prefix = args.no_warnings().no_progress().to_list()
        cmd = [*cli_cmd_prefix, url]

        logger.debug("Running yt-dlp for download", extra={"cmd": cmd})

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as e:
            raise YtdlpApiError(
                message="yt-dlp executable not found. Please ensure yt-dlp is installed and in PATH.",
                url=url,
            ) from e

        try:
            stdout, stderr = await proc.communicate()
        except asyncio.CancelledError:
            # Ensure subprocess cleanup on cancellation
            proc.kill()
            raise
        finally:
            await proc.wait()

        stdout_text = stdout.decode("utf-8", errors="replace") if stdout else ""
        stderr_text = stderr.decode("utf-8", errors="replace") if stderr else ""
        combined_logs = _format_run_output(stdout_text, stderr_text)

        if proc.returncode != 0:
            raise YtdlpApiError(
                message=(
                    f"Download failed with exit code {proc.returncode}: {stderr_text}"
                ),
                url=url,
                logs=combined_logs or None,
            )
        return combined_logs

    @staticmethod
    async def version() -> str:
        """Return the version of the installed yt-dlp.

        Returns:
            The version yt-dlp reports, such as ``2026.11.23``.

        Raises:
            YtdlpApiError: If yt-dlp is missing or exits non-zero.
        """
        cmd = YtdlpArgs(["--version"]).to_list()
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as e:
            raise YtdlpApiError(
                message="yt-dlp executable not found. Please ensure yt-dlp is installed and in PATH.",
            ) from e

        try:
            stdout, stderr = await proc.communicate()
        except asyncio.CancelledError:
            proc.kill()
            raise
        finally:
            await proc.wait()

        if proc.returncode != 0:
            raise YtdlpApiError(
                message=(
                    f"yt-dlp --version failed with exit code {proc.returncode}: "
                    f"{stderr.decode('utf-8', errors='replace')}"
                ),
            )
        return stdout.decode("utf-8", errors="replace").strip()

    @staticmethod
    async def update(channel: str) -> str:
        """Run a standalone yt-dlp self-update against the given channel.

        Args:
            channel: Target update channel or version (e.g., 'stable', 'nightly').

        Returns:
            Combined stdout/stderr output from yt-dlp.

        Raises:
            YtdlpApiError: If yt-dlp is missing or exits non-zero.
        """
        cmd = YtdlpArgs().update_to(channel).to_list()
        if "--update-to" not in cmd:
            return ""

        logger.debug("Running standalone yt-dlp self-update.", extra={"cmd": cmd})

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as e:
            raise YtdlpApiError(
                message="yt-dlp executable not found. Please ensure yt-dlp is installed and in PATH.",
            ) from e

        try:
            stdout, stderr = await proc.communicate()
        except asyncio.CancelledError:
            proc.kill()
            raise
        finally:
            await proc.wait()

        stdout_text = stdout.decode("utf-8", errors="replace") if stdout else ""
        stderr_text = stderr.decode("utf-8", errors="replace") if stderr else ""
        combined_logs = _format_run_output(stdout_text, stderr_text)

        if proc.returncode != 0:
            raise YtdlpApiError(
                message=(
                    f"yt-dlp self-update failed with exit code {proc.returncode}: {stderr_text}"
                ),
                logs=combined_logs or None,
            )
        return combined_logs
