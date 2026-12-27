"""Unit tests for ``YtdlpInfo`` utility methods."""

from typing import Any

import pytest

from anypod.db.types import TranscriptSource
from anypod.exceptions import YtdlpFieldInvalidError
from anypod.ytdlp_wrapper.core import YtdlpInfo

# --- Tests for YtdlpInfo.entries ---


def test_entries_returns_none_when_no_entries():
    """If ``entries`` field is missing, ``None`` is returned."""
    info = YtdlpInfo({})
    assert info.entries() is None


def test_entries_handles_none_entries_and_dicts():
    """``entries`` should return ``YtdlpInfo`` instances while preserving ``None``."""
    info_dict = {
        "entries": [
            {"id": "1"},
            None,
            {"id": "2"},
        ]
    }
    info = YtdlpInfo(info_dict)
    entries = info.entries()
    assert entries is not None
    assert len(entries) == 3
    assert isinstance(entries[0], YtdlpInfo)
    assert entries[1] is None
    assert isinstance(entries[2], YtdlpInfo)


def test_entries_invalid_entry_type_raises():
    """Non-dict, non-``None`` entries should raise ``YtdlpFieldInvalidError``."""
    info_dict = {"entries": ["bad"]}
    info = YtdlpInfo(info_dict)
    with pytest.raises(YtdlpFieldInvalidError):
        info.entries()


# --- Tests for YtdlpInfo.transcript_source ---


_EN = {"en": [{"ext": "vtt", "url": "subs.vtt"}]}
_CREATOR, _AUTO = TranscriptSource.CREATOR, TranscriptSource.AUTO
_NONE = TranscriptSource.NOT_AVAILABLE


@pytest.mark.parametrize(
    ("info", "priority", "expected"),
    [
        ({}, [_CREATOR, _AUTO], _NONE),
        ({"subtitles": _EN, "automatic_captions": _EN}, [_CREATOR, _AUTO], _CREATOR),
        ({"subtitles": _EN, "automatic_captions": _EN}, [_AUTO, _CREATOR], _AUTO),
        ({"automatic_captions": _EN}, [_CREATOR, _AUTO], _AUTO),
        ({"subtitles": _EN}, [_AUTO], _NONE),
        ({"subtitles": {"fr": _EN["en"]}}, [_CREATOR, _AUTO], _NONE),
        ({"automatic_captions": {"de": _EN["en"]}}, [_CREATOR, _AUTO], _NONE),
    ],
    ids=["none", "creator", "auto", "fallback", "unlisted", "french", "german"],
)
def test_transcript_source_takes_the_first_available_source(
    info: dict[str, Any],
    priority: list[TranscriptSource],
    expected: TranscriptSource,
):
    """The first prioritized source that has the language wins."""
    assert YtdlpInfo(info).transcript_source("en", priority) == expected
