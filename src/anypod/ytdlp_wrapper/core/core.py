"""Core yt-dlp wrapper functionality and typed data access."""

import asyncio
from dataclasses import dataclass
import json
import logging
import re
from typing import Any, cast

from ...exceptions import YtdlpApiError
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
        listings: The IDs of the playlists yt-dlp finished listing, even when
            every entry in them failed. A listing that failed itself, or that
            a ``--break-match-filters`` ended, has none.
    """

    entries: list[YtdlpInfo]
    observed: list[YtdlpInfo]
    errors: dict[str, str]
    listings: set[str]


# What anypod observes travels on stdout beside the selected entries, as lines
# a tag sets apart from the entries' JSON objects. A file would take a path,
# which yt-dlp expands as an output template that a feed's yt_args, such as
# --trim-filenames, can rewrite. The observed fields are what anypod's own
# checks need, and none of the formats, which run to megabytes per playlist.
_OBSERVED_TAG = "anypod-observed "
_OBSERVED_TEMPLATE = (
    _OBSERVED_TAG + "%(.{id,title,webpage_url,upload_date,playlist_id})j"
)
_LISTING_TAG = "anypod-listing "
_LISTING_TEMPLATE = _LISTING_TAG + "%(id)j"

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


def _tagged(line: str, tag: str) -> Any | None:
    """Return the JSON value of a line yt-dlp printed with ``tag``, if it parses.

    A record that does not parse is left out, so a problem recording what
    anypod observed never changes what a sync selects.
    """
    try:
        return json.loads(line.removeprefix(tag))
    except json.JSONDecodeError:
        logger.warning(f"Failed to parse observation: {line[:100]}")
        return None


def _listing_lines(
    text: str,
) -> tuple[list[YtdlpInfo], list[YtdlpInfo], set[str]]:
    """Split a listing's stdout into selected entries, observed entries and listings.

    Args:
        text: yt-dlp's stdout.

    Returns:
        The selected entries and the observed entries, each in order, and
        the IDs of the playlists listed.
    """
    selected: list[str] = []
    observed: list[YtdlpInfo] = []
    listings: set[str] = set()
    for line in text.splitlines():
        if line.startswith(_OBSERVED_TAG):
            value = _tagged(line, _OBSERVED_TAG)
            if isinstance(value, dict):
                observed.append(YtdlpInfo(cast(dict[str, Any], value)))
        elif line.startswith(_LISTING_TAG):
            value = _tagged(line, _LISTING_TAG)
            if isinstance(value, str):
                listings.add(value)
        else:
            selected.append(line)
    return _json_lines("\n".join(selected)), observed, listings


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

        stdout_text = stdout.decode("utf-8", errors="replace") if stdout else ""
        stderr_text = stderr.decode("utf-8", errors="replace") if stderr else ""
        combined_logs = _format_run_output(stdout_text, stderr_text)

        if proc.returncode != 0 and proc.returncode != 101:
            raise YtdlpApiError(
                message=f"yt-dlp completed with error {proc.returncode}: {stderr_text}",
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
        before its match filters run, and each playlist it finishes. That adds
        no request: the entries are the ones the listing extracts anyway.

        Args:
            args: YtdlpArgs object containing command-line arguments for yt-dlp.
            url: URL to extract information from.

        Returns:
            YtdlpRunResult containing what the listing reported and raw yt-dlp logs.

        Raises:
            YtdlpApiError: If extraction fails or an unexpected error occurs.
        """
        cli_cmd_prefix = (
            args.quiet()
            .no_warnings()
            .dump_json()
            .skip_download()
            .print_template("pre_process", _OBSERVED_TEMPLATE)
            .print_template("playlist", _LISTING_TEMPLATE)
            .to_list()
        )
        cmd = [*cli_cmd_prefix, url]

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

        entries, observed, listings = _listing_lines(stdout_text)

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

        return YtdlpRunResult(
            payload=SourceListing(
                entries=entries,
                observed=observed,
                errors=_entry_errors(stderr_text),
                listings=listings,
            ),
            logs=combined_logs,
        )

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
