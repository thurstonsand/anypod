"""Feed configuration models for Anypod.

This module provides configuration models for podcast feeds, including
metadata definitions, category validation, and feed-specific settings
that control how content is fetched and processed.
"""

from datetime import UTC, date, datetime, timedelta, tzinfo
import os
import shlex
from typing import Any, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pycountry
from pydantic import BaseModel, Field, field_validator, model_validator
import pytimeparse2  # pyright: ignore[reportMissingTypeStubs]

from ..db.types.transcript_source import TranscriptSource
from ..ytdlp_grammar import UnreadableYtArgsError, parse_yt_args
from .types import (
    CronExpression,
    Editor,
    FeedMetadataOverrides,
    MediaConversionPreset,
)

# yt-dlp options anypod passes itself, and the config field that controls each
# where one exists.
_RESERVED_YT_ARGS: dict[str, str | None] = {
    "--break-match-filters": "since",
    "--playlist-items": "keep_last",
    "--lazy-playlist": None,
    "--flat-playlist": None,
    "--dump-json": None,
    "--dump-single-json": None,
    "--print": None,
    "--skip-download": None,
    "--paths": None,
    "--output": None,
    "--update": None,
}


def _reserved_option(args: list[str]) -> str | None:
    """Return the reserved option that yt-dlp reads from ``args``, or None.

    yt-dlp's own parser reads the arguments, so aliases, abbreviations, short
    clusters and option values are understood as yt-dlp understands them. Each
    reserved option is off when its value is falsy, as its default and its
    negation (such as ``--no-update``) are.

    Raises:
        UnreadableYtArgsError: If yt-dlp cannot parse ``args``, or an option
            in them makes it print and exit, as ``--version`` does.
    """
    values = parse_yt_args(args).values
    return next((name for name in _RESERVED_YT_ARGS if values[name]), None)


def _parses(args: list[str]) -> bool:
    """Return whether yt-dlp can parse ``args``."""
    try:
        _reserved_option(args)
    except UnreadableYtArgsError:
        return False
    return True


BLOCKS: dict[str, type[BaseModel]] = {
    "metadata": FeedMetadataOverrides,
    "editor": Editor,
}
"""The feed keys whose value is a block of keys, each set and reported on its
own as ``metadata.title``."""


class FeedConfig(BaseModel):
    """Configuration for a single podcast feed.

    Attributes:
        url: Feed source URL (e.g., YouTube channel, playlist).
        yt_args: Command-line arguments for yt-dlp from user-provided string.
        schedule: Cron schedule expression for feed processing.
        keep_last: Number of latest downloads to keep (prune policy).
        since: Only download newer downloads since this ISO8601 timestamp (prune policy).
        max_errors: Max attempts for downloading before marking as ERROR.
        editor: The editor of this feed's transcripts and chapters, in
            place of the server's whole; None for the server's.
        metadata: Podcast metadata overrides for RSS feed generation.
                  Any values not specified here will be extracted from
                  the source content where possible.
    """

    enabled: bool = Field(
        default=True,
        description=(
            "`false` pauses syncing and keeps the feed's downloads and RSS. Turning "
            "it back on resets the sync cursor to `since`."
        ),
    )
    url: str | None = Field(
        default=None,
        description=(
            "The source to follow: a YouTube channel, channel tab or playlist, a "
            "Patreon creator page, or anything else yt-dlp can list. Leave out only "
            "when `schedule` is `manual`. Changing it keeps the feed's downloads and "
            "resets the sync cursor to `since`, so the next sync reconsiders "
            "everything in range."
        ),
        min_length=1,
    )
    yt_args: list[str] = Field(
        default_factory=list[str],
        description=(
            "Extra yt-dlp arguments, as one string. Use for filters "
            "(`--match-filters`), format choice (`-f`, `-S`) and extractor options. "
            "anypod reserves the following: `--break-match-filters`, "
            "`--lazy-playlist`, `--playlist-items`, `--flat-playlist`, "
            "`--dump-json`, `--dump-single-json`, `--print`, `--skip-download`, "
            "`--paths`, `--output`, `-U`."
        ),
    )
    schedule: CronExpression | None = Field(
        ...,
        description=(
            "When to sync: a cron expression such as `0 3 * * *`, a shortcut such as "
            "`@daily`, or `manual` for a feed that only gets episodes through "
            "add_download."
        ),
    )
    keep_last: int | None = Field(
        None,
        ge=1,
        description=(
            "Keep only the newest N downloads; older ones are archived and their "
            "media deleted. Raising it restores archived downloads up to the new N."
        ),
    )
    since: datetime | None = Field(
        None,
        description=(
            "Take only entries published on or after this date. Moving it earlier "
            "restores archived downloads in the new range; moving it later archives "
            "the ones that fall out."
        ),
    )
    max_errors: int = Field(
        default=3,
        ge=1,
        description=(
            "Attempts before a failing download is marked `ERROR` and left alone "
            "until retried."
        ),
    )
    transcript_lang: str | None = Field(
        default=None,
        description=(
            "Download transcripts in this language, such as `en`. Unset or `null` "
            "means no transcripts."
        ),
    )
    transcript_source_priority: list[TranscriptSource] | None = Field(
        default=None,
        description=(
            "Which transcripts to try, in order: `creator` (uploaded by the "
            "creator), `auto` (machine-generated)."
        ),
    )
    transcribe: bool = Field(
        default=False,
        description=(
            "Transcribe each new episode on this server, with a time for every word "
            "and a name or number for every speaker. The result replaces the "
            "source's captions in the RSS, and the episode gets chapters. Episodes "
            "downloaded earlier are transcribed when `refresh_metadata` is asked "
            "for their transcript."
        ),
    )
    remember_spellings: bool = Field(
        default=True,
        description=(
            "Whether spellings fixed in one episode may be remembered and applied "
            "to every episode of this feed. Turn off for a feed that collects "
            "unrelated shows."
        ),
    )
    editor: Editor | None = Field(
        default=None,
        description=(
            "The editor for this feed, in place of the server's `editor`. Written "
            "the same way."
        ),
    )
    download_delay: timedelta | None = Field(
        default=None,
        description=(
            "Wait this long after publication before downloading, such as `24h` or "
            "`3d`, so titles and descriptions the creator edits afterwards are "
            "picked up."
        ),
    )
    media_conversion: MediaConversionPreset = Field(
        default=MediaConversionPreset.LIGHT,
        description=(
            "What to do to media after download: `off`, `light`, `optimized`, or "
            "`custom` (the server's own script)."
        ),
    )
    embed_thumbnail: bool | None = Field(
        default=None,
        description=(
            "Embed the episode artwork in the media file. On by default for `light` "
            "and `optimized`."
        ),
    )
    metadata: FeedMetadataOverrides | None = Field(
        None,
        description=(
            "Overrides for what the RSS says about the podcast. Anything unset comes "
            "from the source. `image_url` must be at least 1400\N{MULTIPLICATION SIGN}1400. `category` "
            "takes up to two Apple Podcasts categories. A manual feed needs at least "
            "`metadata.title`."
        ),
    )

    @field_validator("media_conversion", mode="before")
    @classmethod
    def parse_media_conversion(cls, v: Any) -> MediaConversionPreset:
        """Parse media_conversion case-insensitively."""
        match v:
            case None:
                return MediaConversionPreset.LIGHT
            case MediaConversionPreset():
                return v
            case str() as s:
                normalized = s.strip().lower()
                if not normalized:
                    return MediaConversionPreset.LIGHT
                try:
                    return MediaConversionPreset(normalized)
                except ValueError as e:
                    valid = ", ".join(p.value for p in MediaConversionPreset)
                    raise ValueError(
                        f"Invalid media_conversion '{s}'. Valid presets: {valid}"
                    ) from e
            case _:
                raise TypeError(
                    f"media_conversion must be a string or MediaConversionPreset, got {type(v).__name__}"
                )

    @field_validator("yt_args", mode="before")
    @classmethod
    def parse_yt_args_string(cls, v: Any) -> list[str]:
        """Parse yt_args string into a list of command-line arguments.

        Args:
            v: Value to parse, can be string, list of strings, or None.

        Returns:
            List of command-line arguments for yt-dlp.

        Raises:
            ValueError: If the string cannot be parsed.
            TypeError: If the value is not a string or list of strings.
        """
        match v:
            case None:
                return []
            case str() as s:
                try:
                    return shlex.split(s.strip())
                except ValueError as e:
                    raise ValueError(
                        "yt_args cannot be split into arguments: "
                        + (
                            "a quote is not closed."
                            if str(e) == "No closing quotation"
                            else "it ends in a lone backslash."
                        )
                    ) from e
            case list() as l if all(isinstance(arg, str) for arg in l):  # type: ignore
                return l  # type: ignore # confirmed that it is a list of strings
            case other:
                raise TypeError(
                    f"yt_args must be a string or list of strings, got {type(other).__name__}"
                )

    @field_validator("yt_args", mode="after")
    @classmethod
    def reject_reserved_yt_args(cls, args: list[str]) -> list[str]:
        """Reject yt-dlp arguments that anypod sets itself.

        Args:
            args: The parsed yt-dlp arguments.

        Returns:
            The arguments, unchanged.

        Raises:
            ValueError: If yt-dlp cannot parse the arguments, or they set an
                option anypod reserves.
        """
        try:
            name = _reserved_option(args)
        except UnreadableYtArgsError as e:
            raise ValueError(f"yt-dlp cannot read yt_args: {e.reason}") from e
        if name is None:
            return args
        # Name the argument as written: the shortest prefix of args that sets
        # the option ends in it, or in the value that completes it.
        end = next(
            end
            for end in range(1, len(args) + 1)
            if _parses(args[:end]) and _reserved_option(args[:end])
        )
        start = end - 1
        while start > 0 and not _parses(args[:start]):
            start -= 1
        field = _RESERVED_YT_ARGS[name]
        instead = f" Set {field} instead." if field else ""
        raise ValueError(
            f"yt_args cannot contain {args[start]}: anypod sets {name} itself.{instead}"
        )

    @field_validator("schedule", mode="before")
    @classmethod
    def parse_schedule(cls, v: Any) -> CronExpression | None:
        """Parse schedule into a CronExpression.

        Args:
            v: Value to parse, can be string, CronExpression, or None.

        Returns:
            CronExpression instance.

        Raises:
            ValueError: If the schedule cannot be parsed.
            TypeError: If the value is not a string or CronExpression.
        """
        match v:
            case CronExpression():
                return v
            case str() if v.strip() == "manual":
                return None
            case str() if v.strip():
                return CronExpression(v.strip())
            case str():  # Empty string
                raise ValueError("Schedule cannot be empty")
            case None:
                raise ValueError("Schedule is required")
            case _:
                raise TypeError(
                    f"schedule must be 'manual', a string cron expression, or CronExpression, got {type(v).__name__}"
                )

    @staticmethod
    def _get_local_timezone() -> tzinfo:
        """Get local timezone using tiered lookup.

        Tiered timezone lookup:
        1. TZ environment variable
        2. System's local timezone (from /etc/localtime on Unix)

        Returns:
            Timezone info object for the local timezone.

        Raises:
            ValueError: If timezone could not be determined.
        """
        # 1. Check for the TZ environment variable
        tz_env = os.environ.get("TZ")
        if tz_env:
            try:
                return ZoneInfo(tz_env)
            except ZoneInfoNotFoundError as e:
                raise ValueError(
                    f"Invalid timezone specified in TZ environment variable: {tz_env}"
                ) from e

        # 2. Fallback to the system's local timezone
        # On Unix-like systems, this resolves /etc/localtime.
        # On Windows, it uses the Windows registry.
        return datetime.now().astimezone().tzinfo or ZoneInfo("UTC")

    @field_validator("since", mode="before")
    @classmethod
    def parse_since_date(cls, v: Any) -> datetime | None:
        """Parse since date into a UTC datetime representing 00:00 local time.

        Accepts:
        - ``YYYYMMDD`` strings (e.g. ``"20250101"``)
        - ``YYYY-MM-DD`` ISO date strings (e.g. ``"2025-01-01"``)
        - 8-digit integers from unquoted YAML (e.g. ``20250101``)
        - ``datetime.date`` objects from unquoted ISO YAML dates (e.g. ``2025-01-01``)
        - ``datetime.datetime`` objects

        Local timezone is resolved via TZ env var, falling back to system timezone.

        Args:
            v: Value to parse.

        Returns:
            UTC datetime object representing 00:00 local time, or None if not provided.

        Raises:
            ValueError: If the date format or calendar date is invalid.
            TypeError: If the value type is unsupported.
        """
        match v:
            case None:
                return None
            case bool():
                raise TypeError(
                    "since must be a date (YYYY-MM-DD or YYYYMMDD) or None, got bool"
                )
            case datetime():
                return v.astimezone(UTC)
            case date() as d:
                naive_dt = datetime(d.year, d.month, d.day)  # noqa: DTZ001
                return naive_dt.replace(
                    tzinfo=FeedConfig._get_local_timezone()
                ).astimezone(UTC)
            case int() as n:
                date_string = str(n)
                try:
                    naive_dt = datetime.strptime(date_string, "%Y%m%d")  # noqa: DTZ007
                except ValueError as e:
                    raise ValueError(
                        f"Invalid date '{n}' must be in YYYYMMDD or YYYY-MM-DD format"
                    ) from e
                return naive_dt.replace(
                    tzinfo=FeedConfig._get_local_timezone()
                ).astimezone(UTC)
            case str() as s if not s.strip():  # Handle empty string
                return None
            case str() as s:
                date_string = s.strip()
                naive_dt = None
                for fmt in ("%Y%m%d", "%Y-%m-%d"):
                    try:
                        naive_dt = datetime.strptime(date_string, fmt)  # noqa: DTZ007
                        break
                    except ValueError:
                        continue
                if naive_dt is None:
                    raise ValueError(
                        f"Invalid date '{date_string}' must be in YYYYMMDD or YYYY-MM-DD format"
                    )
                return naive_dt.replace(
                    tzinfo=FeedConfig._get_local_timezone()
                ).astimezone(UTC)
            case _:
                raise TypeError(
                    f"since must be a date (YYYY-MM-DD or YYYYMMDD) or None, got {type(v).__name__}"
                )

    @field_validator("transcript_lang", mode="before")
    @classmethod
    def validate_transcript_lang(cls, v: Any) -> str | None:
        """Validate transcript language code as ISO 639-1.

        Accepts standard ISO 639-1 two-letter language codes (e.g., 'en', 'fr', 'de').
        The value is passed directly to yt-dlp's --sub-langs option.

        Args:
            v: Value to validate, can be string or None.

        Returns:
            Lowercase ISO 639-1 language code, or None if not provided.

        Raises:
            ValueError: If the language code is not a valid ISO 639-1 code.
            TypeError: If the value is not a string or None.
        """
        match v:
            case None:
                return None
            case str() as s if not s.strip():
                return None
            case str() as s:
                code = s.strip().lower()
                if not pycountry.languages.get(alpha_2=code):  # pyright: ignore[reportUnknownMemberType]
                    raise ValueError(
                        f"Invalid ISO 639-1 language code '{s}'. "
                        "Use two-letter codes like 'en', 'fr', 'de'."
                    )
                return code
            case _:
                raise TypeError(
                    f"transcript_lang must be an ISO 639-1 language code string or None, got {type(v).__name__}"
                )

    @staticmethod
    def _validate_transcript_source(item: Any) -> TranscriptSource:
        """Validate and convert a single transcript source value.

        Args:
            item: Value to validate (string or TranscriptSource enum).

        Returns:
            Validated TranscriptSource enum value.

        Raises:
            ValueError: If the value is not a valid transcript source.
            TypeError: If the value is not a string or TranscriptSource.
        """
        valid_sources = {TranscriptSource.CREATOR, TranscriptSource.AUTO}

        match item:
            case TranscriptSource() as source:
                pass
            case str() as s:
                try:
                    source = TranscriptSource(s.lower())
                except ValueError as e:
                    raise ValueError(
                        f"Invalid transcript source '{s}'. "
                        f"Valid values: {[src.value for src in valid_sources]}"
                    ) from e
            case _:
                raise TypeError(
                    f"transcript_source_priority items must be strings or "
                    f"TranscriptSource, got {type(item).__name__}"
                )

        if source not in valid_sources:
            raise ValueError(
                f"Invalid transcript source '{source.value}'. "
                f"Valid values: {[src.value for src in valid_sources]}"
            )
        return source

    @field_validator("transcript_source_priority", mode="before")
    @classmethod
    def validate_transcript_source_priority(
        cls, v: Any
    ) -> list[TranscriptSource] | None:
        """Validate and convert transcript source priority list.

        Accepts a list of strings or TranscriptSource enum values.
        Only CREATOR and AUTO are valid choices (NOT_AVAILABLE is not a valid priority).

        Args:
            v: Value to validate, can be list of strings/enums or None.

        Returns:
            List of TranscriptSource enum values, or None if not provided.

        Raises:
            ValueError: If invalid source values are provided or duplicates exist.
            TypeError: If the value is not a list or None.
        """
        match v:
            case None:
                return None
            case list():
                items = cast(list[Any], v)
                if len(items) == 0:
                    return None
            case _:
                raise TypeError(
                    f"transcript_source_priority must be a list or None, "
                    f"got {type(v).__name__}"
                )

        result: list[TranscriptSource] = []
        seen: set[TranscriptSource] = set()
        for item in items:
            source = FeedConfig._validate_transcript_source(item)
            if source in seen:
                raise ValueError(
                    f"Duplicate transcript source '{source.value}' in priority list."
                )
            seen.add(source)
            result.append(source)
        return result

    @field_validator("download_delay", mode="before")
    @classmethod
    def parse_download_delay(cls, v: Any) -> timedelta | None:
        """Parse download_delay string into a timedelta object.

        Args:
            v: Value to parse, can be string, timedelta, or None.

        Returns:
            timedelta instance or None if not provided.

        Raises:
            ValueError: If the duration string format is invalid.
            TypeError: If the value is not a string, timedelta, or None.
        """
        match v:
            case None:
                return None
            case str() as s if not s.strip():
                return None
            case str() as s:
                seconds = cast(
                    int | float | None,
                    pytimeparse2.parse(s),  # pyright: ignore[reportUnknownMemberType]
                )
                if seconds is None:
                    raise ValueError(
                        f"Invalid duration format: '{s}'. "
                        "Expected format: '<number><unit>' where unit is h, d, w, etc. "
                        "Examples: '1h', '24h', '3d', '1w', '2 hours', '1 day'"
                    )
                if seconds < 0:
                    raise ValueError(f"download_delay must be non-negative, got '{s}'")
                return timedelta(seconds=seconds)
            case timedelta():
                return v
            case _:
                raise TypeError(
                    f"download_delay must be a duration string (e.g., '24h', '3d', '1w') or None, "
                    f"got {type(v).__name__}"
                )

    @model_validator(mode="after")
    def validate_feed_config(self) -> FeedConfig:
        """Validate feed configuration and apply defaults."""
        if self.schedule is None:
            title_override = (
                self.metadata.title if self.metadata and self.metadata.title else None
            )
            if not title_override:
                raise ValueError(
                    "Manual feeds require metadata.title when schedule is set to 'manual'."
                )
        elif not self.url:
            raise ValueError("Feed URL is required for scheduled feeds.")

        if self.transcript_lang and self.transcript_source_priority is None:
            self.transcript_source_priority = [
                TranscriptSource.CREATOR,
                TranscriptSource.AUTO,
            ]

        return self

    @property
    def is_manual(self) -> bool:
        """Return True when the feed runs via manual submissions only."""
        return self.schedule is None

    @property
    def effective_embed_thumbnail(self) -> bool:
        """Return whether episode artwork should be embedded into media files."""
        if self.embed_thumbnail is not None:
            return self.embed_thumbnail
        return self.media_conversion in (
            MediaConversionPreset.LIGHT,
            MediaConversionPreset.OPTIMIZED,
        )
