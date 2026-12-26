# pyright: reportPrivateUsage=false

"""Tests for the ConfigStore's ownership of feeds.yaml."""

import asyncio
from collections.abc import Callable, Iterator
from datetime import timedelta
import hashlib
import os
from pathlib import Path
import stat

import pytest

from anypod.config import (
    ConfigDiff,
    ConfigSource,
    ConfigStatus,
    ConfigStore,
    ConfigValidationError,
    ConfigWriteError,
    Section,
    SettingSource,
)
from anypod.config.config import DynamicYamlConfigSettingsSource
from anypod.config.yaml_edit import remove_feed, set_feed_keys, set_section_keys
from anypod.exceptions import FileOperationError, UnknownFeedError

CONFIG = """\
defaults:
    transcript_lang: en

feeds:
    channel:
        url: "https://www.youtube.com/@channel"
        schedule: "0 4 * * *"
        keep_last: 5
        transcript_lang: null

    other:
        url: "https://www.youtube.com/@other"
        schedule: "0 5 * * *"
        since: "2025-01-01"
"""

NO_WATCH = timedelta(0)


def sha256(data: bytes) -> str:
    """Return the SHA-256 of bytes as hex."""
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def config_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Write CONFIG to a config directory and point CONFIG_FILE at it."""
    path = tmp_path / "config" / "feeds.yaml"
    path.parent.mkdir()
    path.write_text(CONFIG, encoding="utf-8")
    monkeypatch.setenv("CONFIG_FILE", str(path))
    for name in ("LOG_LEVEL", "BASE_URL", "SERVER_PORT"):
        monkeypatch.delenv(name, raising=False)
    return path


@pytest.fixture
def store(config_path: Path) -> ConfigStore:
    """Load a store from the config file."""
    return ConfigStore.load()


@pytest.fixture
def read_only_dir(config_path: Path) -> Iterator[Path]:
    """Make the config directory read-only for the test's duration."""
    config_path.parent.chmod(0o555)
    yield config_path.parent
    config_path.parent.chmod(0o755)


def set_keep_last(value: int) -> Callable[[str], str]:
    """Return a splice that sets channel's keep_last."""

    def splice(text: str) -> str:
        return set_feed_keys(text, "channel", {"keep_last": value}, [])

    return splice


def hand_edit_other_since(config_path: Path) -> None:
    """Save a hand edit that moves other's since."""
    text = config_path.read_text(encoding="utf-8")
    config_path.write_text(
        text.replace('since: "2025-01-01"', 'since: "2025-03-01"'), encoding="utf-8"
    )


# --- reading ---


def test_config_file_set_inside_the_file_is_ignored(
    config_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """The store owns the file it loaded, whatever path the file names.

    The file is read from the default path, the one case where a path inside
    it is not outranked by the environment or the command line.
    """
    config_path.write_text("config_file: /elsewhere/feeds.yaml\n" + CONFIG)
    monkeypatch.delenv("CONFIG_FILE")

    def resolve_to_fixture(_source: DynamicYamlConfigSettingsSource) -> Path:
        return config_path

    monkeypatch.setattr(
        DynamicYamlConfigSettingsSource, "_resolve_config_path", resolve_to_fixture
    )

    store = ConfigStore.load()

    assert store.path == Path("/config/feeds.yaml")
    assert any("config_file" in w for w in store.settings.config_warnings)
    infos = {info.name: info for info in store.settings_info()}
    assert infos["config_file"].source is SettingSource.DEFAULT


def test_load_holds_file_text_and_revision(store: ConfigStore, config_path: Path):
    """The store holds the file's exact text, its SHA-256, and a writable status."""
    assert store.text == CONFIG
    assert store.revision == sha256(config_path.read_bytes())
    assert store.status is ConfigStatus.OK
    assert store.error is None
    assert store.writable is True


def test_feed_returns_block_effective_config_and_keys_from_defaults(
    store: ConfigStore,
):
    """A feed reads back as its own block, its effective config, and what it inherits."""
    channel = store.feed("channel")

    assert channel.yaml == (
        'url: "https://www.youtube.com/@channel"\n'
        'schedule: "0 4 * * *"\n'
        "keep_last: 5\n"
        "transcript_lang: null\n"
    )
    assert channel.config.transcript_lang is None
    assert store.feed("other").config.transcript_lang == "en"
    assert channel.from_defaults == (
        "enabled",
        "yt_args",
        "since",
        "max_errors",
        "transcript_source_priority",
        "transcribe",
        "remember_spellings",
        "editor_model",
        "download_delay",
        "media_conversion",
        "embed_thumbnail",
        "metadata",
    )


def test_feed_from_defaults_lists_metadata_keys_the_block_leaves_out(
    config_path: Path,
):
    """A block with some metadata lists each metadata key it does not set."""
    config_path.write_text(
        "feeds:\n  m:\n    schedule: manual\n    metadata:\n      title: M\n",
        encoding="utf-8",
    )

    entry = ConfigStore.load().feed("m")

    assert "metadata" not in entry.from_defaults
    assert "metadata.title" not in entry.from_defaults
    assert "metadata.author" in entry.from_defaults


def test_feed_unknown_raises(store: ConfigStore):
    """Asking for a feed the config does not define is refused."""
    with pytest.raises(UnknownFeedError):
        store.feed("missing")


# --- validating ---


def test_validate_returns_settings_without_applying_them(
    store: ConfigStore, config_path: Path
):
    """Validation parses a candidate through the boot path and changes nothing."""
    candidate = set_keep_last(9)(store.text)

    settings = store.validate(candidate)

    assert settings.feeds["channel"].keep_last == 9
    assert settings.config_text == candidate
    assert store.feeds["channel"].keep_last == 5
    assert config_path.read_text(encoding="utf-8") == CONFIG


@pytest.mark.parametrize(
    "candidate",
    [
        CONFIG.replace("keep_last: 5", "keep_last: 0"),
        CONFIG.replace("keep_last: 5", "yt_args: --playlist-items 1-3"),
        CONFIG.replace('schedule: "0 5 * * *"', "schedule: [nope"),
    ],
)
def test_validate_rejects_invalid_candidates(store: ConfigStore, candidate: str):
    """Invalid values, reserved yt-dlp arguments and broken YAML are refused."""
    with pytest.raises(ConfigValidationError):
        store.validate(candidate)


# --- writing ---


def test_edit_writes_file_and_swaps_settings(store: ConfigStore, config_path: Path):
    """An edit lands in the file and in the store, and reports what changed."""
    change = store.edit(set_keep_last(9), ConfigSource.API)

    written = config_path.read_bytes()
    assert written.decode() == CONFIG.replace("keep_last: 5", "keep_last: 9")
    assert store.feeds["channel"].keep_last == 9
    assert store.text == written.decode()
    assert change.source is ConfigSource.API
    assert change.previous_revision == sha256(CONFIG.encode())
    assert change.revision == sha256(written)
    assert change.diff == ConfigDiff(
        feeds_added=frozenset(),
        feeds_removed=frozenset(),
        feeds_changed={"channel": frozenset({"keep_last"})},
        defaults_changed=False,
        settings_changed=frozenset(),
    )


def test_edit_keeps_file_mode_and_leaves_no_temp_file(
    store: ConfigStore, config_path: Path
):
    """The atomic write keeps the file's permissions and cleans up after itself."""
    config_path.chmod(0o640)

    store.edit(set_keep_last(9), ConfigSource.API)

    assert stat.S_IMODE(config_path.stat().st_mode) == 0o640
    assert [p.name for p in config_path.parent.iterdir()] == ["feeds.yaml"]


def test_edit_with_invalid_result_changes_nothing(
    store: ConfigStore, config_path: Path
):
    """A candidate that fails validation is neither written nor applied."""
    with pytest.raises(ConfigValidationError):
        store.edit(set_keep_last(0), ConfigSource.API)

    assert config_path.read_text(encoding="utf-8") == CONFIG
    assert store.feeds["channel"].keep_last == 5


def test_noop_edit_leaves_file_untouched(store: ConfigStore, config_path: Path):
    """An edit that changes no byte does not rewrite the file."""
    mtime = config_path.stat().st_mtime_ns

    change = store.edit(set_keep_last(5), ConfigSource.API)

    assert config_path.stat().st_mtime_ns == mtime
    assert change.revision == change.previous_revision
    assert change.diff.feeds_changed == {}


def test_defaults_change_reaches_only_feeds_that_inherit_it(store: ConfigStore):
    """A defaults edit changes the feeds without their own value, not the override."""
    change = store.edit(
        lambda text: set_section_keys(
            text, Section.DEFAULTS, {"transcript_lang": "fr"}, []
        ),
        ConfigSource.API,
    )

    assert change.diff.defaults_changed is True
    assert change.diff.feeds_changed == {"other": frozenset({"transcript_lang"})}
    assert store.feeds["other"].transcript_lang == "fr"
    assert store.feeds["channel"].transcript_lang is None


def test_unset_override_lets_default_apply(store: ConfigStore):
    """Unsetting a feed's null brings back the default; null kept it off."""
    store.edit(
        lambda text: set_feed_keys(text, "channel", {}, ["transcript_lang"]),
        ConfigSource.API,
    )

    assert store.feeds["channel"].transcript_lang == "en"


def test_added_and_removed_feeds_are_reported(store: ConfigStore):
    """Creating and removing feeds show up as added and removed."""
    added = store.edit(
        lambda text: set_feed_keys(
            text, "new", {"url": "https://x.test", "schedule": "@daily"}, []
        ),
        ConfigSource.MCP,
    )
    removed = store.edit(lambda text: remove_feed(text, "other"), ConfigSource.MCP)

    assert added.diff.feeds_added == frozenset({"new"})
    assert removed.diff.feeds_removed == frozenset({"other"})
    assert set(store.feeds) == {"channel", "new"}


def test_removing_every_feed_leaves_a_valid_config(store: ConfigStore):
    """A file whose feeds key has no feeds under it loads as no feeds."""
    store.edit(lambda text: remove_feed(text, "other"), ConfigSource.API)
    store.edit(lambda text: remove_feed(text, "channel"), ConfigSource.API)

    assert dict(store.feeds) == {}


def test_server_setting_change_is_pending_until_restart(store: ConfigStore):
    """A server setting edit is reported and stays pending a restart."""
    change = store.edit(
        lambda text: set_section_keys(
            text, Section.SETTINGS, {"log_level": "DEBUG"}, []
        ),
        ConfigSource.API,
    )

    assert change.diff.settings_changed == frozenset({"log_level"})
    assert store.settings.log_level == "DEBUG"
    assert store.restart_pending == ("log_level",)


def test_replace_writes_whole_file(store: ConfigStore, config_path: Path):
    """A whole-file replace writes the text as given."""
    text = "feeds:\n  solo:\n    url: https://x.test\n    schedule: '@daily'\n"

    change = store.replace(text, ConfigSource.API)

    assert config_path.read_text(encoding="utf-8") == text
    assert change.diff.feeds_removed == frozenset({"channel", "other"})
    assert change.diff.feeds_added == frozenset({"solo"})


@pytest.mark.usefixtures("read_only_dir")
def test_read_only_directory_refuses_writes(config_path: Path):
    """A store that cannot replace the file says so and refuses to write."""
    if os.access(config_path.parent, os.W_OK):
        pytest.skip("permissions do not bind this user, such as root")
    store = ConfigStore.load()

    assert store.writable is False
    with pytest.raises(ConfigWriteError):
        store.edit(set_keep_last(9), ConfigSource.API)
    with pytest.raises(ConfigWriteError):
        store.replace(CONFIG, ConfigSource.API)
    assert config_path.read_text(encoding="utf-8") == CONFIG


def test_replace_reports_a_lost_directory_permission_as_a_write_failure(
    store: ConfigStore, config_path: Path
):
    """A directory that became unsearchable after load fails as FileOperationError."""
    config_path.parent.chmod(0o600)
    try:
        if os.access(config_path, os.R_OK):
            pytest.skip("permissions do not bind this user, such as root")
        with pytest.raises(FileOperationError):
            store.replace(
                CONFIG.replace("keep_last: 5", "keep_last: 9"), ConfigSource.API
            )
    finally:
        config_path.parent.chmod(0o755)


def test_write_through_a_symlink_replaces_its_target(
    tmp_path: Path, config_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A symlinked config file stays a symlink; the file it points to changes."""
    link = tmp_path / "link" / "feeds.yaml"
    link.parent.mkdir()
    link.symlink_to(config_path)
    monkeypatch.setenv("CONFIG_FILE", str(link))

    ConfigStore.load().edit(set_keep_last(9), ConfigSource.API)

    assert link.is_symlink()
    assert "keep_last: 9" in config_path.read_text(encoding="utf-8")


def test_unsetting_a_feeds_last_key_leaves_it_on_defaults(config_path: Path):
    """A feed with no keys of its own is valid when defaults supply them."""
    config_path.write_text(
        "defaults:\n  schedule: manual\n  metadata:\n    title: T\n"
        "feeds:\n  only:\n    keep_last: 5\n",
        encoding="utf-8",
    )
    store = ConfigStore.load()

    store.edit(
        lambda text: set_feed_keys(text, "only", {}, ["keep_last"]), ConfigSource.API
    )

    assert store.feeds["only"].keep_last is None
    assert store.feeds["only"].is_manual


@pytest.mark.asyncio
async def test_watch_follows_a_symlink_switched_to_another_file(
    tmp_path: Path, config_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A link switched to a new file, as a Kubernetes ConfigMap update does, is read."""
    link = tmp_path / "link" / "feeds.yaml"
    link.parent.mkdir()
    link.symlink_to(config_path)
    monkeypatch.setenv("CONFIG_FILE", str(link))
    store = ConfigStore.load()
    updated = tmp_path / "config" / "feeds.v2.yaml"
    updated.write_text(CONFIG.replace("keep_last: 5", "keep_last: 7"), encoding="utf-8")
    link.unlink()
    link.symlink_to(updated)

    change = await asyncio.wait_for(anext(store.watch(NO_WATCH)), timeout=1)

    assert change.diff.feeds_changed == {"channel": frozenset({"keep_last"})}
    assert store.path == link


# --- hand edits ---


@pytest.mark.asyncio
async def test_valid_hand_edit_is_taken_with_source_file(
    store: ConfigStore, config_path: Path
):
    """A saved hand edit is validated, swapped in, and delivered by watch."""
    hand_edit_other_since(config_path)

    change = await anext(store.watch(NO_WATCH))

    assert change.source is ConfigSource.FILE
    assert change.diff.feeds_changed == {"other": frozenset({"since"})}
    assert store.text == config_path.read_text(encoding="utf-8")
    assert store.status is ConfigStatus.OK


@pytest.mark.asyncio
async def test_a_write_of_the_same_text_keeps_the_source_of_a_hand_edit(
    store: ConfigStore, config_path: Path
):
    """The revision a hand edit made stays the hand edit's when an API write repeats it."""
    hand_edit_other_since(config_path)
    await anext(store.watch(NO_WATCH))
    after_hand_edit = store.source

    store.edit(lambda text: text, ConfigSource.API)
    after_repeat = store.source
    store.edit(set_keep_last(9), ConfigSource.API)

    assert (after_hand_edit, after_repeat, store.source) == (
        ConfigSource.FILE,
        ConfigSource.FILE,
        ConfigSource.API,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid",
    [
        CONFIG.replace("keep_last: 5", "keep_last: -1"),
        "tz: 42\n" + CONFIG,
        "on: true\n",
        "on: true\n" + CONFIG,
        CONFIG.replace('since: "2025-01-01"', "since: 2025-13-01"),
        "yt_dlp_update_freq: .inf\n" + CONFIG,
        CONFIG.replace("feeds:", "Feeds:"),
        CONFIG.replace("defaults:", "DEFAULTS:"),
        CONFIG.replace("defaults:", "defaults:\n    extra: &r {self: *r}"),
        "[]\n",
        "feeds: [\n",
        CONFIG.replace(
            "keep_last: 5",
            "keep_last: 5\n        metadata: {category: [{main: [Arts]}]}",
        ),
        CONFIG.replace(
            "keep_last: 5",
            "keep_last: 5\n        metadata: {category: [{main: Arts, sub: [Books]}]}",
        ),
    ],
)
async def test_invalid_hand_edit_keeps_last_good_config(
    store: ConfigStore, config_path: Path, invalid: str
):
    """An invalid file leaves the config in force and blocks key edits, not replace."""
    config_path.write_text(invalid, encoding="utf-8")

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(anext(store.watch(NO_WATCH)), timeout=0.1)

    assert store.status is ConfigStatus.INVALID_ON_DISK
    assert store.error
    assert store.feeds["channel"].keep_last == 5
    assert store.text == CONFIG
    with pytest.raises(ConfigWriteError):
        store.edit(set_keep_last(9), ConfigSource.API)

    store.replace(CONFIG, ConfigSource.API)

    assert store.status is ConfigStatus.OK
    assert store.error is None
    assert config_path.read_text(encoding="utf-8") == CONFIG


@pytest.mark.asyncio
async def test_edit_splices_into_a_hand_edit_not_yet_watched(
    store: ConfigStore, config_path: Path
):
    """An edit right after a hand save keeps the hand edit, which watch still delivers."""
    hand_edit_other_since(config_path)

    change = store.edit(set_keep_last(9), ConfigSource.API)
    file_change = await anext(store.watch(NO_WATCH))

    text = config_path.read_text(encoding="utf-8")
    assert 'since: "2025-03-01"' in text
    assert "keep_last: 9" in text
    assert change.diff.feeds_changed == {"channel": frozenset({"keep_last"})}
    assert file_change.source is ConfigSource.FILE
    assert file_change.diff.feeds_changed == {"other": frozenset({"since"})}
    assert file_change.revision == change.previous_revision


@pytest.mark.asyncio
async def test_unreadable_file_is_retried_once_readable(
    store: ConfigStore, config_path: Path
):
    """A hand edit that cannot be read yet is taken once it can be."""
    hand_edit_other_since(config_path)
    config_path.chmod(0o000)
    if os.access(config_path, os.R_OK):
        config_path.chmod(0o644)
        pytest.skip("permissions do not bind this user, such as root")

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(anext(store.watch(NO_WATCH)), timeout=0.1)
    assert store.status is ConfigStatus.INVALID_ON_DISK

    config_path.chmod(0o644)
    change = await asyncio.wait_for(anext(store.watch(NO_WATCH)), timeout=1)

    assert change.diff.feeds_changed == {"other": frozenset({"since"})}
    assert store.status is ConfigStatus.OK


@pytest.mark.asyncio
async def test_hand_save_landing_just_after_a_write_is_taken(
    store: ConfigStore, config_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A save that lands while the store finishes its own write is still delivered."""
    real_fsync = os.fsync

    def fsync_then_hand_save(fd: int) -> None:
        real_fsync(fd)
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            hand_edit_other_since(config_path)

    monkeypatch.setattr(os, "fsync", fsync_then_hand_save)
    store.edit(set_keep_last(9), ConfigSource.API)
    monkeypatch.setattr(os, "fsync", real_fsync)

    change = await asyncio.wait_for(anext(store.watch(NO_WATCH)), timeout=1)

    assert change.source is ConfigSource.FILE
    assert change.diff.feeds_changed == {"other": frozenset({"since"})}
    assert store.feeds["channel"].keep_last == 9


@pytest.mark.asyncio
async def test_own_write_is_not_delivered_as_a_hand_edit(store: ConfigStore):
    """The store's own write produces no watch event."""
    store.edit(set_keep_last(9), ConfigSource.API)

    with pytest.raises(TimeoutError):
        await asyncio.wait_for(anext(store.watch(NO_WATCH)), timeout=0.1)

    assert store.status is ConfigStatus.OK


# --- settings ---


def test_settings_info_reports_value_source_and_shadowing(
    config_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Each setting says where its value comes from and whether env overrides YAML."""
    config_path.write_text(
        "Log_Level: DEBUG\nBASE_URL: http://yaml.test\n\n" + CONFIG, encoding="utf-8"
    )
    monkeypatch.setenv("LOG_LEVEL", "WARNING")

    infos = {info.name: info for info in ConfigStore.load().settings_info()}

    assert "feeds" not in infos
    log_level = infos["log_level"]
    assert (log_level.value, log_level.source, log_level.default) == (
        "WARNING",
        SettingSource.ENV,
        "INFO",
    )
    assert log_level.shadowed_by_env is True
    base_url = infos["base_url"]
    assert (base_url.value, base_url.source, base_url.shadowed_by_env) == (
        "http://yaml.test",
        SettingSource.YAML,
        False,
    )
    server_port = infos["server_port"]
    assert (server_port.value, server_port.source, server_port.default) == (
        8024,
        SettingSource.DEFAULT,
        8024,
    )
    assert all(info.description for info in infos.values())
    assert [name for name, info in infos.items() if not info.restart_required] == [
        "editor_model",
        "openai_compatible_base_url",
    ]


def test_settings_info_with_env_setting_part_of_a_feed(
    config_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """An environment variable that sets one key of a feed does not break the report."""
    monkeypatch.setenv("FEEDS__channel__enabled", "false")
    store = ConfigStore.load()

    infos = {info.name: info for info in store.settings_info()}

    assert store.feeds["channel"].enabled is False
    assert infos["log_level"].source is SettingSource.DEFAULT
