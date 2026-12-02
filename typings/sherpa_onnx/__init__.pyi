"""Types for the parts of sherpa-onnx that anypod's transcription uses.

sherpa-onnx ships a compiled extension with no type information.
"""

from collections.abc import Sequence

import numpy as np
from numpy.typing import NDArray

class OfflineRecognitionResult:
    tokens: list[str]
    timestamps: list[float]

class OfflineStream:
    def accept_waveform(
        self, sample_rate: int, waveform: NDArray[np.float32]
    ) -> None: ...
    @property
    def result(self) -> OfflineRecognitionResult: ...

class OfflineRecognizer:
    @classmethod
    def from_transducer(
        cls,
        encoder: str,
        decoder: str,
        joiner: str,
        tokens: str,
        num_threads: int = 1,
        model_type: str = "transducer",
    ) -> OfflineRecognizer: ...
    def create_stream(self) -> OfflineStream: ...
    def decode_stream(self, s: OfflineStream) -> None: ...

class OnlineStream:
    def accept_waveform(
        self, sample_rate: int, waveform: NDArray[np.float32]
    ) -> None: ...
    def input_finished(self) -> None: ...

class SpeakerEmbeddingExtractorConfig:
    def __init__(self, model: str, num_threads: int = 1) -> None: ...

class SpeakerEmbeddingExtractor:
    def __init__(self, config: SpeakerEmbeddingExtractorConfig) -> None: ...
    def create_stream(self) -> OnlineStream: ...
    def compute(self, s: OnlineStream) -> list[float]: ...

class OfflineSpeakerSegmentationPyannoteModelConfig:
    def __init__(self, model: str) -> None: ...

class OfflineSpeakerSegmentationModelConfig:
    def __init__(
        self,
        pyannote: OfflineSpeakerSegmentationPyannoteModelConfig,
        num_threads: int = 1,
    ) -> None: ...

class FastClusteringConfig:
    def __init__(self, num_clusters: int = -1, threshold: float = 0.5) -> None: ...

class OfflineSpeakerDiarizationConfig:
    def __init__(
        self,
        segmentation: OfflineSpeakerSegmentationModelConfig,
        embedding: SpeakerEmbeddingExtractorConfig,
        clustering: FastClusteringConfig,
        min_duration_on: float = 0.3,
        min_duration_off: float = 0.5,
    ) -> None: ...

class OfflineSpeakerDiarizationSegment:
    start: float
    end: float
    speaker: int

class OfflineSpeakerDiarizationResult:
    def sort_by_start_time(self) -> Sequence[OfflineSpeakerDiarizationSegment]: ...

class OfflineSpeakerDiarization:
    def __init__(self, config: OfflineSpeakerDiarizationConfig) -> None: ...
    @property
    def sample_rate(self) -> int: ...
    def process(
        self, samples: NDArray[np.float32]
    ) -> OfflineSpeakerDiarizationResult: ...
