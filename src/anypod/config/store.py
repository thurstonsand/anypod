"""Ownership of ``feeds.yaml`` for a running Anypod process.

This module provides the ConfigStore, the only code that reads or writes
``feeds.yaml``. It holds the last valid configuration, validates candidate
text through the same loading path as boot, writes accepted text atomically,
and watches the file for hand edits.
"""

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from functools import cached_property
import hashlib
import logging
import os
from pathlib import Path
import re
import stat
import tempfile
from typing import Any, cast

from pydantic import ValidationError
import yaml

from ..db.types.config_source import ConfigSource
from ..exceptions import (
    ConfigLoadError,
    FileOperationError,
    InvalidArgumentsError,
    OperationRefusedError,
    UnknownFeedError,
)
from ..metrics import MetricEvent, error_field
from ..validation_sentences import describe_invalid_arguments, describe_yaml_error
from . import yaml_edit
from .config import AppSettings, load_settings_from_text
from .feed_config import BLOCKS, FeedConfig
from .types import FeedMetadataOverrides

logger = logging.getLogger(__name__)

_MOUNTINFO = Path("/proc/self/mountinfo")
_OCTAL_ESCAPE = re.compile(r"\\([0-7]{3})")


class ConfigValidationError(InvalidArgumentsError):
    """Raised when candidate config text is not a valid configuration.

    The message names each field that is wrong and what is wrong with it.

    Attributes:
        config_file: Path to the config file the text was meant for.
    """

    def __init__(self, message: str, config_file: str):
        super().__init__(message)
        self.config_file = config_file


class ConfigWriteError(OperationRefusedError):
    """Raised when the store refuses to write the config file.

    It refuses when it cannot replace the file, and while the file on disk is
    invalid, for every write but a whole-file replace.

    Attributes:
        config_file: Path to the config file.
    """

    def __init__(self, message: str, config_file: str):
        super().__init__(message)
        self.config_file = config_file


class ConfigStatus(StrEnum):
    """Whether the file on disk matches the configuration in force."""

    OK = "ok"
    INVALID_ON_DISK = "invalid_on_disk"


class SettingSource(StrEnum):
    """Where a server setting's value comes from."""

    YAML = "yaml"
    ENV = "env"
    DEFAULT = "default"


def config_revision(text: str) -> str:
    """Return the revision of config text: the SHA-256 of the file's bytes."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


LIVE_SETTINGS = frozenset({"editor", "openai_compatible_base_url"})
"""Server settings the running server reads from the store as it works, so a
change takes effect at once rather than at the next restart."""


def _server_setting_names() -> list[str]:
    """Return the names of every setting other than the feeds."""
    return [name for name in AppSettings.model_fields if name != "feeds"]


def _raw(text: str) -> dict[str, Any]:
    """Return the data of config text before defaults are merged into feeds."""
    data = yaml.safe_load(text)
    return {} if data is None else cast(dict[str, Any], data)


def feed_changed_keys(previous: FeedConfig, current: FeedConfig) -> frozenset[str]:
    """Return the effective keys that differ between two configs of one feed.

    The keys of a block are reported one by one, as ``metadata.title`` and
    ``editor.model``.
    """
    before, after = previous.model_dump(), current.model_dump()
    keys = {key for key in before if key not in BLOCKS and before[key] != after[key]}
    for name, block in BLOCKS.items():
        block_before = cast(dict[str, Any], before[name] or {})
        block_after = cast(dict[str, Any], after[name] or {})
        keys |= {
            f"{name}.{key}"
            for key in block.model_fields
            if block_before.get(key) != block_after.get(key)
        }
    return frozenset(keys)


@dataclass(frozen=True)
class ConfigDiff:
    """What differs between two configurations.

    Attributes:
        feeds_added: Feeds only the newer configuration has.
        feeds_removed: Feeds only the older configuration has.
        feeds_changed: For each feed in both whose effective config differs,
            the keys that differ, with metadata keys as ``metadata.title``. A
            change to ``defaults`` shows here on every feed it reaches.
        defaults_changed: Whether the ``defaults`` block differs.
        settings_changed: Server settings whose effective value differs.
    """

    feeds_added: frozenset[str]
    feeds_removed: frozenset[str]
    feeds_changed: Mapping[str, frozenset[str]]
    defaults_changed: bool
    settings_changed: frozenset[str]

    @classmethod
    def between(cls, previous: AppSettings, current: AppSettings) -> ConfigDiff:
        """Compare two configurations.

        Args:
            previous: The older configuration.
            current: The newer configuration.

        Returns:
            What differs between them.
        """
        shared = previous.feeds.keys() & current.feeds.keys()
        changed = {
            feed_id: keys
            for feed_id in sorted(shared)
            if (
                keys := feed_changed_keys(
                    previous.feeds[feed_id], current.feeds[feed_id]
                )
            )
        }
        return cls(
            feeds_added=frozenset(current.feeds.keys() - previous.feeds.keys()),
            feeds_removed=frozenset(previous.feeds.keys() - current.feeds.keys()),
            feeds_changed=changed,
            defaults_changed=_raw(previous.config_text).get("defaults")
            != _raw(current.config_text).get("defaults"),
            settings_changed=frozenset(
                name
                for name in _server_setting_names()
                if getattr(previous, name) != getattr(current, name)
            ),
        )


@dataclass(frozen=True)
class ConfigChange:
    """One accepted change of configuration.

    Attributes:
        source: Who made the change.
        at: When the store took the change.
        previous: The configuration before the change.
        current: The configuration after the change.
        diff: What differs between the two.
    """

    source: ConfigSource
    at: datetime
    previous: AppSettings
    current: AppSettings
    diff: ConfigDiff

    @property
    def previous_revision(self) -> str:
        """Return the revision of the file before the change."""
        return config_revision(self.previous.config_text)

    @property
    def revision(self) -> str:
        """Return the revision of the file after the change."""
        return config_revision(self.current.config_text)


@dataclass(frozen=True)
class FeedEntry:
    """One feed as configured.

    Attributes:
        feed_id: The feed's key in ``feeds.yaml``.
        yaml: The feed's block as written, without the feed ID line.
        config: The effective config after defaults.
        from_defaults: Keys the block does not set, so their values come from
            ``defaults`` or the built-in defaults. A block without ``metadata``
            lists ``metadata``; one with it lists each metadata key it leaves out.
    """

    feed_id: str
    yaml: str
    config: FeedConfig
    from_defaults: tuple[str, ...]


@dataclass(frozen=True)
class SettingInfo:
    """One server setting, as ``get_config`` reports it.

    Attributes:
        name: The setting's name.
        value: The value in the current configuration, as JSON.
        source: Where the value comes from.
        default: The value when nothing sets it, as JSON.
        description: What the setting does.
        restart_required: Whether a change takes effect only after a restart.
        shadowed_by_env: Whether an environment variable or command-line flag
            overrides a value ``feeds.yaml`` sets.
    """

    name: str
    value: Any
    source: SettingSource
    default: Any
    description: str
    restart_required: bool
    shadowed_by_env: bool


def _unescape_mount_point(field: str) -> str:
    r"""Decode the octal escapes (``\040`` for a space) in a mountinfo path."""
    return _OCTAL_ESCAPE.sub(lambda match: chr(int(match[1], 8)), field)


def _is_mount_point(path: Path) -> bool:
    """Return whether ``path`` itself is mounted, as a single-file bind mount is."""
    resolved = str(path.resolve())
    try:
        mountinfo = _MOUNTINFO.read_text(encoding="utf-8")
    except FileNotFoundError:
        return os.path.ismount(resolved)
    return any(
        _unescape_mount_point(line.split()[4]) == resolved
        for line in mountinfo.splitlines()
    )


def _describe(error: ValidationError) -> str:
    """Describe a validation error as one line per problem, naming each field.

    A validator's own message, which anypod wrote, is kept as ``where: what``;
    pydantic's built-in checks are rewritten into anypod's sentences.
    """
    problems: list[str] = []
    for detail in error.errors():
        if detail["type"] == "value_error":
            where = ".".join(str(part) for part in detail["loc"])
            what = detail["msg"].removeprefix("Value error, ")
            problems.append(f"{where}: {what}" if where else what)
        else:
            problems.append(describe_invalid_arguments([detail], ()))
    return "\n".join(dict.fromkeys(problems))


class ConfigStore:
    """Own ``feeds.yaml`` and hold the configuration in force.

    The store is the only code that reads or writes the config file.
    Components that act on a feed look its configuration up here when they
    start work instead of keeping their own copy, so every run uses the
    configuration the store holds at that moment.

    Every accepted change, written through the store or saved by hand, swaps in
    the new settings. Feeds and defaults take effect from then on; the process
    keeps running with the server settings it booted with until it restarts,
    and ``restart_pending`` names the ones that differ, apart from the
    ``LIVE_SETTINGS``, which take effect at once.

    Attributes:
        _settings: The configuration in force, with the text it came from.
        _source: Who made the change that put the configuration's text in
            force; a write of the same text keeps it.
        _boot_settings: The configuration the process booted with.
        _path: The config file.
        _writable: Whether the store can replace the config file.
        _status: Whether the file on disk matches the configuration in force.
        _error: Why the file on disk was refused, while it is invalid.
        _seen: Modification time and size of the file when last read.
        _file_changes: Hand edits taken but not yet delivered by ``watch``.
    """

    def __init__(self, settings: AppSettings) -> None:
        self._settings = settings
        self._source = ConfigSource.BOOT
        self._boot_settings = settings
        self._path = settings.config_file.expanduser()
        target = self._path.resolve()
        self._writable = os.access(target.parent, os.W_OK) and not _is_mount_point(
            target
        )
        self._status = ConfigStatus.OK
        self._error: str | None = None
        self._seen: tuple[int, int] | None = None
        self._file_changes: deque[ConfigChange] = deque()

    @classmethod
    def load(cls) -> ConfigStore:
        """Load settings from the environment, the command line, and the config file.

        Returns:
            A store holding the loaded settings.

        Raises:
            ConfigLoadError: If the config file cannot be read or parsed.
            ValidationError: If the configuration is invalid.
            TypeError: If a value has the wrong type.
        """
        return cls(AppSettings())

    @property
    def settings(self) -> AppSettings:
        """Return the validated settings, including every feed configuration."""
        return self._settings

    @property
    def feeds(self) -> Mapping[str, FeedConfig]:
        """Return the current configuration of every feed, keyed by feed ID."""
        return self._settings.feeds

    @property
    def path(self) -> Path:
        """Return the config file's path."""
        return self._path

    @property
    def text(self) -> str:
        """Return the text of the configuration in force."""
        return self._settings.config_text

    @property
    def source(self) -> ConfigSource:
        """Return who made the change that put the configuration in force."""
        return self._source

    @property
    def revision(self) -> str:
        """Return the revision of the configuration in force."""
        return config_revision(self.text)

    @property
    def writable(self) -> bool:
        """Return whether the store can replace the config file.

        It cannot when the file is mounted on its own rather than through its
        directory, or the directory is read-only.
        """
        return self._writable

    @property
    def status(self) -> ConfigStatus:
        """Return whether the file on disk matches the configuration in force."""
        return self._status

    @property
    def error(self) -> str | None:
        """Return why the file on disk was refused, or None when it was not."""
        return self._error

    @property
    def restart_pending(self) -> tuple[str, ...]:
        """Return the server settings whose value differs from the one booted with."""
        return tuple(
            name
            for name in _server_setting_names()
            if name not in LIVE_SETTINGS
            and getattr(self._settings, name) != getattr(self._boot_settings, name)
        )

    def feed(self, feed_id: str) -> FeedEntry:
        """Return one feed's block as written and its effective config.

        Args:
            feed_id: The feed identifier.

        Returns:
            The feed as configured.

        Raises:
            UnknownFeedError: If the configuration does not define the feed.
            YamlEditError: If the feed is a YAML alias of a mapping written
                elsewhere, so it has no block of its own.
        """
        config = self._settings.feeds.get(feed_id)
        if config is None:
            raise UnknownFeedError(f'No feed "{feed_id}".', feed_id=feed_id)
        block = cast(dict[str, Any], _raw(self.text)["feeds"][feed_id] or {})
        from_defaults = [
            key
            for key in FeedConfig.model_fields
            if key not in block and not (key == "metadata" and "metadata" in block)
        ]
        block_metadata = block.get("metadata")
        if isinstance(block_metadata, dict):
            from_defaults += [
                f"metadata.{key}"
                for key in FeedMetadataOverrides.model_fields
                if key not in block_metadata
            ]
        return FeedEntry(
            feed_id=feed_id,
            yaml=yaml_edit.feed_block(self.text, feed_id),
            config=config,
            from_defaults=tuple(from_defaults),
        )

    @cached_property
    def _env_settings(self) -> frozenset[str]:
        """Return the settings that environment variables or flags provide.

        The config is loaded again with every server setting removed from the
        YAML, so the settings still set came from elsewhere. The feeds stay, so
        an environment variable that sets part of a feed still validates,
        without their ``editor``, which needs the server's.
        """
        feeds_only = {
            key: value
            for key, value in _raw(self.text).items()
            if key in ("feeds", "defaults")
        }
        feeds = cast(dict[str, Any], feeds_only.get("feeds") or {})
        for block in (feeds_only.get("defaults"), *feeds.values()):
            if isinstance(block, dict):
                cast(dict[str, Any], block).pop("editor", None)
        return frozenset(
            load_settings_from_text(yaml.safe_dump(feeds_only)).model_fields_set
        )

    def settings_info(self) -> list[SettingInfo]:
        """Return every server setting with its value, source and description.

        Returns:
            One entry per server setting, in declaration order.
        """
        aliases: dict[str, str] = {}
        for name, field in AppSettings.model_fields.items():
            aliases[name.lower()] = name
            if isinstance(field.validation_alias, str):
                aliases[field.validation_alias.lower()] = name
        # The loader ignores a config file path set inside the file.
        in_yaml = {
            aliases[key.lower()] for key in _raw(self.text) if key.lower() in aliases
        } - {"config_file"}
        values = self._settings.model_dump(mode="json", exclude={"feeds"})
        defaults = AppSettings.model_construct().model_dump(
            mode="json", exclude={"feeds"}
        )
        infos: list[SettingInfo] = []
        for name in _server_setting_names():
            from_env = name in self._env_settings
            if from_env:
                source = SettingSource.ENV
            elif name in in_yaml:
                source = SettingSource.YAML
            else:
                source = SettingSource.DEFAULT
            infos.append(
                SettingInfo(
                    name=name,
                    value=values[name],
                    source=source,
                    default=defaults[name],
                    description=AppSettings.model_fields[name].description or "",
                    restart_required=name not in LIVE_SETTINGS,
                    shadowed_by_env=from_env and name in in_yaml,
                )
            )
        return infos

    def validate(self, text: str) -> AppSettings:
        """Validate candidate config text without applying it.

        Args:
            text: The candidate text of ``feeds.yaml``.

        Returns:
            The settings the text would produce.

        Raises:
            ConfigValidationError: If the text is not YAML or not a valid
                configuration.
        """
        try:
            return load_settings_from_text(text)
        except ConfigLoadError as e:
            message = (
                str(e)
                if e.__cause__ is None
                else f"{self._path.name} is not valid YAML: {describe_yaml_error(e.__cause__)}"
            )
            raise ConfigValidationError(message, config_file=str(self._path)) from e
        except ValidationError as e:
            raise ConfigValidationError(
                _describe(e), config_file=str(self._path)
            ) from e
        # Field validators raise TypeError for a value of the wrong type, and
        # converting a huge or infinite number raises OverflowError; pydantic
        # wraps neither in a ValidationError.
        except (TypeError, ArithmeticError) as e:
            raise ConfigValidationError(str(e), config_file=str(self._path)) from e

    def edit(self, splice: Callable[[str], str], source: ConfigSource) -> ConfigChange:
        """Apply an edit to the file as it stands and swap in the result.

        A hand edit saved since the last check is taken first, as its own
        change that ``watch`` delivers, so the edit splices into it rather than
        over it.

        Args:
            splice: Turns the current file text into the candidate text, such
                as a function from ``yaml_edit``.
            source: Who is making the change.

        Returns:
            The change.

        Raises:
            ConfigWriteError: If the file cannot be replaced or the file on disk
                is invalid.
            FileOperationError: If writing fails.
            YamlEditError: If the splice fails.
            ConfigValidationError: If the result is not a valid configuration.
        """
        self._require_writable()
        self._check_file()
        if self._status is ConfigStatus.INVALID_ON_DISK:
            raise ConfigWriteError(
                f"{self._path} is invalid on disk, so anypod is still running its "
                f"last valid version: {self._error} Fix the file, or replace it "
                "whole.",
                config_file=str(self._path),
            )
        return self._commit(splice(self.text), source)

    def replace(self, text: str, source: ConfigSource) -> ConfigChange:
        """Replace the whole file with ``text`` and swap in the result.

        This is the one write allowed while the file on disk is invalid.

        Args:
            text: The new text of ``feeds.yaml``.
            source: Who is making the change.

        Returns:
            The change.

        Raises:
            ConfigWriteError: If the file cannot be replaced.
            FileOperationError: If writing fails.
            ConfigValidationError: If ``text`` is not a valid configuration.
        """
        self._require_writable()
        self._check_file()
        return self._commit(text, source)

    async def watch(self, interval: timedelta) -> AsyncIterator[ConfigChange]:
        """Yield each hand edit of the file once the store has taken it.

        The file's modification time and size are checked every ``interval``.
        A changed file that is valid is swapped in with source ``file``. One
        that is invalid leaves the configuration in force, sets ``status`` to
        ``invalid_on_disk`` and ``error`` to the reason, and yields nothing.

        Args:
            interval: Time between checks.

        Yields:
            Each change taken from the file, including ones taken by ``edit``
            or ``replace`` just before they wrote.
        """
        while True:
            self._check_file()
            while self._file_changes:
                yield self._file_changes.popleft()
            await asyncio.sleep(interval.total_seconds())

    def _require_writable(self) -> None:
        """Refuse a write the store cannot make.

        Raises:
            ConfigWriteError: If the file cannot be replaced.
        """
        if not self._writable:
            raise ConfigWriteError(
                f"anypod cannot replace {self._path}. It writes the config by "
                "renaming a new file into place, which needs the file's directory "
                f"mounted read-write, such as ./config:{self._path.parent}, rather "
                "than the file on its own.",
                config_file=str(self._path),
            )

    def _refuse_file(self, error: str) -> None:
        """Keep the configuration in force and record why the file was refused."""
        if (self._status, self._error) != (ConfigStatus.INVALID_ON_DISK, error):
            logger.warning(
                "Config file is invalid; keeping the last valid configuration.",
                extra={
                    "event": MetricEvent.CONFIG_CHANGE,
                    "outcome": "invalid",
                    "source": ConfigSource.FILE,
                    "config_file": str(self._path),
                    "error": error_field(error),
                },
            )
        self._status = ConfigStatus.INVALID_ON_DISK
        self._error = error

    def _check_file(self) -> None:
        """Take a hand edit of the file, if one was saved since the last check."""
        try:
            file_stat = self._path.stat()
            seen = (file_stat.st_mtime_ns, file_stat.st_size)
            if seen == self._seen:
                return
            text = self._path.read_text(encoding="utf-8", newline="")
        except (OSError, UnicodeDecodeError) as e:
            # Forget the file so a fix that keeps its size and mtime, such as
            # a chmod, is read on the next check.
            self._seen = None
            self._refuse_file(f"{self._path} cannot be read: {e}")
            return
        self._seen = seen
        if text == self.text:
            self._status, self._error = ConfigStatus.OK, None
            return
        try:
            current = self.validate(text)
        except ConfigValidationError as e:
            self._refuse_file(str(e))
            return
        change = self._swap(current, ConfigSource.FILE)
        logger.info(
            "Took a hand edit of the config file.",
            extra={"config_file": str(self._path), "revision": change.revision},
        )
        self._file_changes.append(change)

    def _commit(self, text: str, source: ConfigSource) -> ConfigChange:
        """Validate ``text``, write it when it differs from the file, and swap it in."""
        current = self.validate(text)
        if text != self.text or self._status is ConfigStatus.INVALID_ON_DISK:
            self._write(text)
        return self._swap(current, source)

    def _swap(self, current: AppSettings, source: ConfigSource) -> ConfigChange:
        """Put ``current`` in force and return the change from the settings before."""
        change = ConfigChange(
            source=source,
            at=datetime.now(UTC),
            previous=self._settings,
            current=current,
            diff=ConfigDiff.between(self._settings, current),
        )
        if current.config_text != self._settings.config_text:
            self._source = source
        self._settings = current
        self._status, self._error = ConfigStatus.OK, None
        return change

    def _write(self, text: str) -> None:
        """Replace the file with ``text`` atomically: temp file, fsync, rename.

        A symlinked path is resolved here, at each write, so the rename
        replaces the file the link points to now and the link itself stays.
        Reads go through the link, so a link switched to another file is
        followed.

        Raises:
            FileOperationError: If writing fails.
        """
        target = self._path.resolve()
        directory = target.parent
        try:
            try:
                mode = stat.S_IMODE(target.stat().st_mode)
            except FileNotFoundError:
                mode = 0o644
            fd, temp_name = tempfile.mkstemp(
                dir=directory, prefix=f".{target.name}.", suffix=".tmp"
            )
            temp = Path(temp_name)
            try:
                with os.fdopen(fd, "w", encoding="utf-8", newline="") as temp_file:
                    temp_file.write(text)
                    temp_file.flush()
                    os.fsync(temp_file.fileno())
                temp.chmod(mode)
                temp.replace(target)
            except BaseException:
                temp.unlink(missing_ok=True)
                raise
            directory_fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError as e:
            raise FileOperationError(
                f"Failed to write {self._path}: {e}", file_name=str(self._path)
            ) from e
        # The next check reads the file back rather than trusting a stamp taken
        # now, which could belong to a save that landed after the rename.
        self._seen = None
