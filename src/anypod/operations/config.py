"""Config operations: read ``feeds.yaml`` and its history, and change it.

Every write splices into the file as it stands, records the version it put
in force, and starts an apply run for each feed the change reaches. A write
returns the revision before and after, a unified diff of the file, the runs,
and any warning the new configuration raised that the old one did not.
"""

import asyncio
from collections.abc import Mapping, Sequence
from datetime import datetime
import difflib
from typing import Any, cast

from pydantic import BaseModel
import yaml

from ..config import (
    AppSettings,
    ConfigChange,
    ConfigSource,
    ConfigStatus,
    ConfigStore,
    FeedConfig,
    Section,
    SettingSource,
    yaml_edit,
)
from ..config.feed_config import BLOCKS
from ..config.types import EditorModel, FeedMetadataOverrides
from ..config_applier import ConfigApplier
from ..db import ConfigRevisionDatabase, EventDatabase
from ..db.types import Run, RunTrigger
from ..editor.models import check_model
from ..exceptions import (
    ConfigRevisionNotFoundError,
    InvalidArgumentsError,
    UnknownRevisionError,
)
from ..run_manager import RunManager
from .run_result import RunResult, run_result

CONFIG_FILE_NAME = "feeds.yaml"
RECENT_REVISIONS = 10


def trigger_for(source: ConfigSource) -> RunTrigger:
    """Return the trigger of the runs a config change from ``source`` starts."""
    return RunTrigger(source.value)


def unified_diff(previous: str, current: str) -> str:
    """Return a unified diff of two texts of ``feeds.yaml``, empty when they match."""
    lines = difflib.unified_diff(
        previous.splitlines(keepends=True),
        current.splitlines(keepends=True),
        fromfile=f"a/{CONFIG_FILE_NAME}",
        tofile=f"b/{CONFIG_FILE_NAME}",
    )
    return "".join(line if line.endswith("\n") else line + "\n" for line in lines)


def new_warnings(change: ConfigChange) -> list[str]:
    """Return the warnings the new configuration raises that the old one did not."""
    before = set(change.previous.config_warnings)
    return [w for w in change.current.config_warnings if w not in before]


def _quoted(values: Sequence[str]) -> str:
    """Join names as a comma-separated list."""
    return ", ".join(values)


def require_feed_keys(keys: Sequence[str], allow_url: bool) -> None:
    """Refuse keys that are not feed settings.

    A key is a feed setting, or a block's name and one of its settings, as
    ``metadata.title`` or ``editor.model``.

    Args:
        keys: The keys an edit sets.
        allow_url: Whether ``url`` is accepted, which it is not in ``defaults``.

    Raises:
        InvalidArgumentsError: If a key is not a feed setting.
    """
    fields = [name for name in FeedConfig.model_fields if allow_url or name != "url"]
    metadata = list(FeedMetadataOverrides.model_fields)
    for key in keys:
        head, _, rest = key.partition(".")
        if not rest and head in fields:
            continue
        if head in BLOCKS and rest in BLOCKS[head].model_fields:
            continue
        if head == "url" and not allow_url:
            raise InvalidArgumentsError(
                "url cannot be a default; set it on each feed instead."
            )
        if head == "metadata" and rest:
            raise InvalidArgumentsError(
                f"{key} is not a metadata setting. Metadata settings: "
                f"{_quoted([f'metadata.{name}' for name in metadata])}."
            )
        raise InvalidArgumentsError(
            f"{key} is not a feed setting. Settings: {_quoted(fields)}."
        )


def _editor_models(settings: AppSettings) -> set[EditorModel]:
    """Return every ``editor.model`` a configuration names: the server's and its feeds'."""
    named = [settings.editor, *(f.editor for f in settings.feeds.values())]
    return {editor.model for editor in named if editor is not None}


async def check_editor_models(config_store: ConfigStore, text: str) -> None:
    """Refuse an ``editor.model`` its provider does not have, before writing it.

    Each model the text names that the configuration in force does not is
    checked with its provider, whether the server's or a feed's, at the
    ``openai_compatible_base_url`` the text puts in force.

    Args:
        config_store: Holds the configuration in force.
        text: The text of ``feeds.yaml`` the write would put in force.

    Raises:
        ConfigValidationError: If the text is not a valid configuration.
        InvalidArgumentsError: If the server cannot use a new model's
            provider, or the provider has no such model.
        OperationRefusedError: If the provider could not be asked.
    """
    candidate = config_store.validate(text)
    new = _editor_models(candidate) - _editor_models(config_store.settings)
    for model in sorted(new, key=str):
        await check_model(model, candidate.openai_compatible_base_url)


def _setting_names_by_key() -> dict[str, str]:
    """Map each spelling of a server setting's key, lowercased, to its name."""
    names: dict[str, str] = {}
    for name, field in AppSettings.model_fields.items():
        if name == "feeds":
            continue
        names[name.lower()] = name
        if isinstance(field.validation_alias, str):
            names[field.validation_alias.lower()] = name
    return names


def _raw(text: str) -> dict[str, Any]:
    """Return the top-level mapping of config text."""
    data = yaml.safe_load(text)
    return {} if data is None else cast(dict[str, Any], data)


def _settings_in(text: str) -> dict[str, Any]:
    """Return the server settings a config text sets, by setting name."""
    names = _setting_names_by_key()
    return {
        names[str(key).lower()]: value
        for key, value in _raw(text).items()
        if str(key).lower() in names
    }


async def wait_for_runs(
    run_manager: RunManager,
    event_db: EventDatabase,
    runs: Sequence[Run],
    wait_seconds: float,
) -> list[RunResult]:
    """Hold up to ``wait_seconds`` in total for runs to finish, then return them.

    Args:
        run_manager: Executes the runs.
        event_db: Event database.
        runs: The runs, as started.
        wait_seconds: Seconds to hold in total for all of them.

    Returns:
        Each run in whatever state it reached, in the order given.

    Raises:
        DatabaseOperationError: If reading a run or its events fails.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait_seconds
    results: list[RunResult] = []
    for run in runs:
        remaining = max(0.0, deadline - loop.time())
        finished = await run_manager.wait(run.id, remaining)
        results.append(await run_result(event_db, finished, run_manager.running_id))
    return results


class ConfigWriteResult(BaseModel):
    """What a write of the defaults, the server settings or the whole file did.

    Attributes:
        revision: The revision of ``feeds.yaml`` after the write.
        previous_revision: The revision the write replaced.
        diff: A unified diff of ``feeds.yaml``; empty when nothing changed.
        runs: One apply run per feed the change reached.
        warnings: Warnings the new configuration raises that the old one did not.
        restart_required: Server settings the write changed, which take
            effect at the next restart.
        shadowed_by_env: Server settings the write changed that an environment
            variable or command-line flag overrides, so the change has no effect.
    """

    revision: str
    previous_revision: str
    diff: str
    runs: list[RunResult]
    warnings: list[str]
    restart_required: list[str]
    shadowed_by_env: list[str]


class SettingView(BaseModel):
    """One server setting.

    Attributes:
        name: The setting's name.
        value: Its value in the running configuration.
        source: Where the value comes from.
        default: Its value when nothing sets it.
        description: What it does.
        restart_required: Whether a change takes effect only after a restart.
        shadowed_by_env: Whether an environment variable or command-line flag
            overrides the value ``feeds.yaml`` sets.
    """

    name: str
    value: Any
    source: SettingSource
    default: Any
    description: str
    restart_required: bool
    shadowed_by_env: bool


class RevisionSummary(BaseModel):
    """One version of ``feeds.yaml`` that took effect.

    Attributes:
        revision: The revision.
        at: When it took effect.
        source: Who made it.
        reason: Why, as its maker gave it.
    """

    revision: str
    at: datetime
    source: ConfigSource
    reason: str | None


class RevisionList(BaseModel):
    """Versions of ``feeds.yaml`` that took effect, newest first.

    Attributes:
        revisions: The versions.
    """

    revisions: list[RevisionSummary]


class ConfigView(BaseModel):
    """``feeds.yaml``, the defaults every feed inherits, and the server settings.

    Attributes:
        revision: The revision of ``yaml``.
        yaml: The file's text, at the revision asked for.
        status: Whether the file on disk is the configuration in force.
        error: Why the file on disk was refused, while it is invalid.
        writable: Whether anypod can write the file.
        defaults: The ``defaults`` block of ``yaml``.
        settings: Every server setting, as the server runs now.
        revisions: The versions that took effect most recently, newest first.
    """

    revision: str
    yaml: str
    status: ConfigStatus
    error: str | None
    writable: bool
    defaults: dict[str, Any]
    settings: list[SettingView]
    revisions: list[RevisionSummary]


async def _recent_revisions(
    revision_db: ConfigRevisionDatabase, limit: int
) -> list[RevisionSummary]:
    """Return the versions that took effect most recently, newest first."""
    return [
        RevisionSummary(
            revision=row.revision, at=row.at, source=row.source, reason=row.reason
        )
        for row in await revision_db.list_revisions(limit=limit)
    ]


class GetConfig:
    """Read ``feeds.yaml``, now or at an earlier revision, with the server settings.

    Attributes:
        _config_store: Holds the configuration in force.
        _revision_db: Records each version of the file that took effect.
    """

    def __init__(
        self, config_store: ConfigStore, revision_db: ConfigRevisionDatabase
    ) -> None:
        self._config_store = config_store
        self._revision_db = revision_db

    async def __call__(self, revision: str | None) -> ConfigView:
        """Return the config.

        Args:
            revision: An earlier revision to read; None for the one in force.
                The status, settings and revisions always describe the server
                as it runs now.

        Returns:
            The file's text at the revision, its defaults, and the server's state.

        Raises:
            UnknownRevisionError: If ``revision`` was never recorded.
            DatabaseOperationError: If reading revisions fails.
        """
        store = self._config_store
        if revision is None or revision == store.revision:
            text, revision = store.text, store.revision
        else:
            try:
                text = (await self._revision_db.get_revision(revision)).text
            except ConfigRevisionNotFoundError as e:
                raise UnknownRevisionError(
                    f'No revision "{revision}" of {CONFIG_FILE_NAME} is recorded. '
                    "The config's revisions list the most recent ones.",
                    revision=revision,
                ) from e
        defaults = _raw(text).get("defaults")
        return ConfigView(
            revision=revision,
            yaml=text,
            status=store.status,
            error=store.error,
            writable=store.writable,
            defaults=cast(dict[str, Any], defaults)
            if isinstance(defaults, dict)
            else {},
            settings=[
                SettingView(
                    name=info.name,
                    value=info.value,
                    source=info.source,
                    default=info.default,
                    description=info.description,
                    restart_required=info.restart_required,
                    shadowed_by_env=info.shadowed_by_env,
                )
                for info in store.settings_info()
            ],
            revisions=await _recent_revisions(self._revision_db, RECENT_REVISIONS),
        )


class ListConfigRevisions:
    """List the versions of ``feeds.yaml`` that took effect, newest first.

    Attributes:
        _revision_db: Records each version of the file that took effect.
    """

    def __init__(self, revision_db: ConfigRevisionDatabase) -> None:
        self._revision_db = revision_db

    async def __call__(self, limit: int) -> RevisionList:
        """Return the most recent versions.

        Args:
            limit: Maximum number of versions to return.

        Returns:
            The versions, newest first.

        Raises:
            DatabaseOperationError: If reading revisions fails.
        """
        return RevisionList(revisions=await _recent_revisions(self._revision_db, limit))


class _ConfigWriter:
    """Take a change of the whole file, apply it, and describe what it did.

    Attributes:
        _config_store: Holds the configuration in force.
        _event_db: Event database.
        _config_applier: Records the change and starts its apply runs.
        _run_manager: Executes the runs.
    """

    def __init__(
        self,
        config_store: ConfigStore,
        event_db: EventDatabase,
        config_applier: ConfigApplier,
        run_manager: RunManager,
    ) -> None:
        self._config_store = config_store
        self._event_db = event_db
        self._config_applier = config_applier
        self._run_manager = run_manager

    async def _result(
        self, change: ConfigChange, reason: str | None, wait_seconds: float
    ) -> ConfigWriteResult:
        """Apply a change and return what it did."""
        runs = await self._config_applier.apply(change, reason)
        before = _settings_in(change.previous.config_text)
        after = _settings_in(change.current.config_text)
        # A setting written as null differs from one not written at all, whose
        # default applies.
        touched = {
            name
            for name in before.keys() | after.keys()
            if name not in before or name not in after or before[name] != after[name]
        }
        pending = set(self._config_store.restart_pending)
        from_env = {
            info.name
            for info in self._config_store.settings_info()
            if info.source is SettingSource.ENV
        }
        return ConfigWriteResult(
            revision=change.revision,
            previous_revision=change.previous_revision,
            diff=unified_diff(change.previous.config_text, change.current.config_text),
            runs=await wait_for_runs(
                self._run_manager, self._event_db, runs, wait_seconds
            ),
            warnings=new_warnings(change),
            restart_required=sorted(touched & pending),
            shadowed_by_env=sorted(touched & from_env),
        )


class SetConfig(_ConfigWriter):
    """Change the defaults every feed inherits, or the server settings."""

    async def __call__(
        self,
        section: Section,
        values: Mapping[str, Any],
        unset: Sequence[str],
        source: ConfigSource,
        reason: str | None,
        wait_seconds: float,
    ) -> ConfigWriteResult:
        """Set and unset keys in one section of ``feeds.yaml``.

        Defaults take effect at once, through an apply run for each feed they
        reach; a server setting takes effect at the next restart, except
        ``editor`` and ``openai_compatible_base_url``, which take effect at
        once; a new ``editor.model`` is checked with its provider first.

        Args:
            section: The section to edit.
            values: Keys to set, with their values; ``None`` writes a null.
            unset: Keys to remove, so their defaults apply.
            source: Who is making the change.
            reason: Why, in one sentence.
            wait_seconds: Seconds to hold in total for the apply runs.

        Returns:
            What the write did.

        Raises:
            InvalidArgumentsError: If the edit is empty, names a key that is
                not in the section, the result is not a valid configuration,
                or it sets an ``editor.model`` the server cannot use.
            OperationRefusedError: If the file cannot be written now, the
                edit cannot be spliced, or the provider of a new
                ``editor.model`` could not be asked about it.
            FileOperationError: If writing the file fails.
            DatabaseOperationError: If recording the change or a run fails.
        """
        if not values and not unset:
            raise InvalidArgumentsError("The edit is empty. Send set, unset or both.")
        if section is Section.DEFAULTS:
            require_feed_keys(list(values), allow_url=False)
        else:
            names = _setting_names_by_key()
            known = sorted(set(names.values()))
            for key in [*values, *unset]:
                if key.lower() not in names:
                    raise InvalidArgumentsError(
                        f"{key} is not a server setting. Settings: {_quoted(known)}."
                    )

        def splice(text: str) -> str:
            return yaml_edit.set_section_keys(text, section, values, unset)

        await check_editor_models(self._config_store, splice(self._config_store.text))
        change = self._config_store.edit(splice, source)
        return await self._result(change, reason, wait_seconds)


class ReplaceConfig(_ConfigWriter):
    """Replace ``feeds.yaml`` whole, the one write allowed while the file is invalid."""

    async def __call__(
        self, text: str, source: ConfigSource, reason: str | None, wait_seconds: float
    ) -> ConfigWriteResult:
        """Replace the file with ``text``.

        Args:
            text: The new text of ``feeds.yaml``.
            source: Who is making the change.
            reason: Why, in one sentence.
            wait_seconds: Seconds to hold in total for the apply runs.

        Returns:
            What the write did.

        Raises:
            InvalidArgumentsError: If ``text`` is not a valid configuration,
                or sets an ``editor.model`` the server cannot use.
            OperationRefusedError: If the file cannot be written, or the
                provider of a new ``editor.model`` could not be asked about it.
            FileOperationError: If writing the file fails.
            DatabaseOperationError: If recording the change or a run fails.
        """
        await check_editor_models(self._config_store, text)
        change = self._config_store.replace(text, source)
        return await self._result(change, reason, wait_seconds)
