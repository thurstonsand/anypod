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
    ("line", "expected"),
    [
        (
            "editor_model: anthropic:claude-sonnet-5-5",
            EditorModel(EditorProvider.ANTHROPIC, "claude-sonnet-5-5"),
        ),
        (
            "editor_model: google:gemini-4.0:latest",
            EditorModel(EditorProvider.GOOGLE, "gemini-4.0:latest"),
        ),
        (
            "editor_model: openai-compatible:moonshotai/kimi-k3.1-pro",
            EditorModel(EditorProvider.OPENAI_COMPATIBLE, "moonshotai/kimi-k3.1-pro"),
        ),
        ("editor_model: null", None),
        ("", None),
    ],
)
def test_editor_model_is_a_provider_and_its_model_or_unset(
    line: str, expected: EditorModel | None
) -> None:
    """The text after the first colon is the provider's own name for the model."""
    settings = load_settings_from_text(f"{line}\nfeeds: {{}}\n")

    assert settings.editor_model == expected


@pytest.mark.parametrize(
    "value",
    [
        "gpt-6.2-sol",
        "mistral:large",
        "openai-chat:x",
        "openai:",
        ":gpt",
        "openai:gpt 6",
    ],
)
def test_editor_model_refuses_what_is_not_one_of_the_providers_and_a_model(
    value: str,
) -> None:
    """Without a provider, with another provider or without a model, it is refused."""
    with pytest.raises(ValidationError):
        load_settings_from_text(f"editor_model: '{value}'\nfeeds: {{}}\n")


def test_a_feeds_editor_model_replaces_the_servers_for_its_episodes() -> None:
    """A feed without one, and a feed not configured, get the server's."""
    settings = load_settings_from_text(
        "editor_model: openai:gpt-6.2-sol\n"
        "feeds:\n"
        "  hacking:\n"
        "    url: https://example.com/hacking\n"
        "    schedule: '@daily'\n"
        "    editor_model: openai-compatible:kimi-k3.1-pro\n"
        "  cooking:\n"
        "    url: https://example.com/cooking\n"
        "    schedule: '@daily'\n"
    )

    assert [
        str(settings.editor_model_for(feed_id))
        for feed_id in ("hacking", "cooking", "retired")
    ] == ["openai-compatible:kimi-k3.1-pro", "openai:gpt-6.2-sol", "openai:gpt-6.2-sol"]


@pytest.mark.parametrize("where", ["feeds.hacking", "defaults"])
def test_a_feeds_editor_model_without_the_servers_is_refused(where: str) -> None:
    """Only the server's editor_model turns the editor on."""
    block = "    editor_model: openai:gpt-6.2-sol\n"
    text = (
        ("defaults:\n" + block if where == "defaults" else "")
        + "feeds:\n  hacking:\n    url: https://example.com/hacking\n"
        + "    schedule: '@daily'\n"
        + (block if where != "defaults" else "")
    )

    with pytest.raises(ValidationError):
        load_settings_from_text(text)
