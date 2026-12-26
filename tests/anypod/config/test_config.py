"""Tests for AppSettings fields parsed from the config file and the environment."""

from datetime import timedelta

from pydantic import ValidationError
import pytest

from anypod.config.config import load_settings_from_text
from anypod.config.types import EditorModel, EditorProvider


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        ("call_retention: 90d", timedelta(days=90)),
        ("call_retention: 36h", timedelta(hours=36)),
        ("call_retention: null", None),
        ("", timedelta(days=90)),
    ],
)
def test_call_retention_is_a_duration_or_null(
    line: str, expected: timedelta | None
) -> None:
    """A duration bounds how long calls are kept; null keeps them forever."""
    settings = load_settings_from_text(f"{line}\nfeeds: {{}}\n")

    assert settings.call_retention == expected


def test_call_retention_null_from_the_environment_keeps_calls_forever(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An environment variable can only say null as text, which means None."""
    monkeypatch.setenv("CALL_RETENTION", "null")

    settings = load_settings_from_text("call_retention: 90d\nfeeds: {}\n")

    assert settings.call_retention is None


@pytest.mark.parametrize("value", ["0", "-1d", "soon"])
@pytest.mark.parametrize("setting", ["call_retention", "history_retention"])
def test_a_retention_refuses_what_is_not_a_positive_duration(
    setting: str, value: str
) -> None:
    """Zero, a negative duration and text that is no duration are refused."""
    with pytest.raises(ValidationError):
        load_settings_from_text(f"{setting}: {value}\nfeeds: {{}}\n")


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        ("history_retention: 30d", timedelta(days=30)),
        ("history_retention: null", None),
        ("", timedelta(days=365)),
    ],
)
def test_history_retention_is_a_duration_or_null(
    line: str, expected: timedelta | None
) -> None:
    """A duration bounds how long runs and events are kept; null keeps them forever."""
    settings = load_settings_from_text(f"{line}\nfeeds: {{}}\n")

    assert settings.history_retention == expected


@pytest.mark.parametrize(
    ("block", "expected"),
    [
        (
            "editor:\n  model: anthropic:claude-sonnet-5-5",
            EditorModel(EditorProvider.ANTHROPIC, "claude-sonnet-5-5"),
        ),
        (
            "editor:\n  model: google:gemini-4.0:latest",
            EditorModel(EditorProvider.GOOGLE, "gemini-4.0:latest"),
        ),
        (
            "editor:\n  model: openai-compatible:moonshotai/kimi-k3.1-pro",
            EditorModel(EditorProvider.OPENAI_COMPATIBLE, "moonshotai/kimi-k3.1-pro"),
        ),
        ("editor: null", None),
        ("", None),
    ],
)
def test_editor_model_is_a_provider_and_its_model_or_unset(
    block: str, expected: EditorModel | None
) -> None:
    """The text after the first colon is the provider's own name for the model."""
    settings = load_settings_from_text(f"{block}\nfeeds: {{}}\n")

    assert (None if settings.editor is None else settings.editor.model) == expected


@pytest.mark.parametrize(
    "value",
    [
        "'gpt-6.2-sol'",
        "'mistral:large'",
        "'openai-chat:x'",
        "'openai:'",
        "':gpt'",
        "'openai:gpt 6'",
        "null",
    ],
)
def test_editor_model_refuses_what_is_not_one_of_the_providers_and_a_model(
    value: str,
) -> None:
    """Without a provider, with another provider or without a model, it is refused."""
    with pytest.raises(ValidationError):
        load_settings_from_text(f"editor:\n  model: {value}\nfeeds: {{}}\n")


def test_an_editor_without_a_model_is_refused() -> None:
    """The block names its model."""
    with pytest.raises(ValidationError):
        load_settings_from_text("editor: {}\nfeeds: {}\n")


@pytest.mark.parametrize(
    ("effort", "expected"),
    [("minimal", "minimal"), ("max", "max"), ("null", None), (None, None)],
)
def test_reasoning_effort_is_one_of_six_levels_or_unset(
    effort: str | None, expected: str | None
) -> None:
    """Written beside the model; leaving it out is the same as null."""
    line = "" if effort is None else f"  reasoning_effort: {effort}\n"
    settings = load_settings_from_text(
        f"editor:\n  model: openai:gpt-6.2-sol\n{line}feeds: {{}}\n"
    )

    assert settings.editor is not None
    assert settings.editor.reasoning_effort == expected


@pytest.mark.parametrize("effort", ["extreme", "High", "none", "true"])
def test_reasoning_effort_refuses_what_is_not_one_of_the_six(effort: str) -> None:
    """Another word, another case, OpenAI's none and a boolean are refused."""
    with pytest.raises(ValidationError):
        load_settings_from_text(
            "editor:\n  model: openai:gpt-6.2-sol\n"
            f"  reasoning_effort: {effort}\nfeeds: {{}}\n"
        )


def test_a_feeds_editor_does_not_take_the_servers_reasoning_effort() -> None:
    """A feed's block replaces the server's whole, effort included."""
    settings = load_settings_from_text(
        "editor:\n"
        "  model: openai:gpt-6.2-sol\n"
        "  reasoning_effort: low\n"
        "feeds:\n"
        "  hacking:\n"
        "    url: https://example.com/hacking\n"
        "    schedule: '@daily'\n"
        "    editor:\n"
        "      model: openai-compatible:kimi-k3.1-pro\n"
    )

    hacking = settings.editor_for("hacking")
    assert hacking is not None
    assert hacking.reasoning_effort is None


def test_editor_is_read_from_the_config_file_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """EDITOR, which names a text editor, and EDITOR__MODEL set nothing."""
    monkeypatch.setenv("EDITOR", "vim")
    monkeypatch.setenv("EDITOR__MODEL", "anthropic:claude-sonnet-5-5")

    unset = load_settings_from_text("feeds: {}\n")
    written = load_settings_from_text(
        "editor:\n  model: openai:gpt-6.2-sol\nfeeds: {}\n"
    )

    assert unset.editor is None
    assert written.editor is not None
    assert str(written.editor.model) == "openai:gpt-6.2-sol"


def test_a_feeds_editor_replaces_the_servers_for_its_episodes() -> None:
    """A feed without one, and a feed not configured, get the server's."""
    settings = load_settings_from_text(
        "editor:\n"
        "  model: openai:gpt-6.2-sol\n"
        "feeds:\n"
        "  hacking:\n"
        "    url: https://example.com/hacking\n"
        "    schedule: '@daily'\n"
        "    editor:\n"
        "      model: openai-compatible:kimi-k3.1-pro\n"
        "  cooking:\n"
        "    url: https://example.com/cooking\n"
        "    schedule: '@daily'\n"
    )

    assert [
        str(editor.model) if (editor := settings.editor_for(feed_id)) else None
        for feed_id in ("hacking", "cooking", "retired")
    ] == ["openai-compatible:kimi-k3.1-pro", "openai:gpt-6.2-sol", "openai:gpt-6.2-sol"]


@pytest.mark.parametrize("where", ["feeds.hacking", "defaults"])
def test_a_feeds_editor_without_the_servers_is_refused(where: str) -> None:
    """Only the server's editor turns the editor on."""
    block = "    editor:\n      model: openai:gpt-6.2-sol\n"
    text = (
        ("defaults:\n" + block if where == "defaults" else "")
        + "feeds:\n  hacking:\n    url: https://example.com/hacking\n"
        + "    schedule: '@daily'\n"
        + (block if where != "defaults" else "")
    )

    with pytest.raises(ValidationError):
        load_settings_from_text(text)
