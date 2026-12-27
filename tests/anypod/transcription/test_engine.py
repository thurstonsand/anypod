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


@pytest.mark.parametrize(
    ("seconds", "start", "end", "heard"),
    [(1500, 100.0, 1300.0, [60.0] * 23 + [50.0]), (120, 30.0, 72.5, [42.5])],
    ids=["twenty minutes in chunks", "a usual second look whole"],
)
def test_a_stretch_is_decoded_a_chunk_at_a_time(
    tmp_path: Path, seconds: int, start: float, end: float, heard: list[float]
) -> None:
    """Only a stretch longer than a minute reaches the recogniser in chunks."""
    recognizer = _Recognizer()

    engine._decode(
        cast(sherpa_onnx.OfflineRecognizer, recognizer),
        _silence(tmp_path, seconds),
        start,
        end,
        lambda _: None,
    )

    assert recognizer.heard == heard
