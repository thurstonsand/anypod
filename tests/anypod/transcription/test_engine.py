# pyright: reportPrivateUsage=false

"""Tests for how the engine feeds audio to the recogniser, with one that loads no model."""

from pathlib import Path
from types import SimpleNamespace
from typing import cast

import numpy as np
from numpy.typing import NDArray
import pytest
import sherpa_onnx

from anypod.transcription import engine


class _Stream:
    def __init__(self, heard: list[float]) -> None:
        self._heard = heard
        self.result = SimpleNamespace(tokens=[], timestamps=[])

    def accept_waveform(self, sample_rate: int, samples: NDArray[np.float32]) -> None:
        self._heard.append(len(samples) / sample_rate)


class _Recognizer:
    """Hears nothing, and notes how many seconds of audio each decode is given."""

    def __init__(self) -> None:
        self.heard: list[float] = []

    def create_stream(self) -> _Stream:
        return _Stream(self.heard)

    def decode_stream(self, stream: _Stream) -> None:
        pass


def _silence(tmp_path: Path, seconds: int) -> engine.Audio:
    pcm = tmp_path / "audio.pcm"
    with pcm.open("wb") as f:
        f.truncate(seconds * 16_000 * 2)
    return engine.Audio(pcm)


@pytest.mark.unit
def test_a_long_stretch_is_decoded_a_chunk_at_a_time(tmp_path: Path) -> None:
    """Twenty minutes of a second look reach the recogniser as minute-long chunks."""
    recognizer = _Recognizer()
    audio = _silence(tmp_path, 1500)

    engine._decode(
        cast(sherpa_onnx.OfflineRecognizer, recognizer),
        audio,
        100.0,
        1300.0,
        lambda _: None,
    )

    assert max(recognizer.heard) == 60.0
    assert len(recognizer.heard) == 24


@pytest.mark.unit
def test_a_stretch_no_longer_than_a_chunk_is_decoded_whole(tmp_path: Path) -> None:
    """A usual second look, a blank and ten seconds either side, is one decode."""
    recognizer = _Recognizer()
    audio = _silence(tmp_path, 120)

    engine._decode(
        cast(sherpa_onnx.OfflineRecognizer, recognizer),
        audio,
        30.0,
        72.5,
        lambda _: None,
    )

    assert recognizer.heard == [42.5]
