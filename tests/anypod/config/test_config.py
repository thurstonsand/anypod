"""Tests for AppSettings fields parsed from the config file and the environment."""

from datetime import timedelta

from pydantic import ValidationError
import pytest

from anypod.config.config import load_settings_from_text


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
