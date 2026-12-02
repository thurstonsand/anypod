"""Run the speech models over one episode's audio and write its raw transcript.

This runs in a process of its own, one per episode (see ``worker``), so the
models' memory is given back when the episode is done and a crash takes only
that process with it. Each stage frees its model before the next loads one,
which keeps the peak to the largest stage: the diarizer hearing one window.
"""

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
import gc
from pathlib import Path
import subprocess

import numpy as np
from numpy.typing import NDArray
import sherpa_onnx

from ..transcripts.raw import RAW_VERSION, RawTranscript, RawTurn, RawVoice, RawWord
from . import pipeline
from .models import ModelPaths


class TranscriptionFailure(Exception):
    """An episode that cannot be transcribed, and why, as the event says it.

    Attributes:
        reason: A clause ending in a full stop, such as ``the media file has
            no audio stream.``
    """

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


_NO_AUDIO_MARKERS = (
    "does not contain any stream",
    "matches no streams",
    "Output file is empty",
)


def decode_audio(media: Path, pcm: Path, threads: int) -> None:
    """Decode a media file's sound to 16 kHz mono 16-bit samples in a raw file.

    Args:
        media: The episode's media file.
        pcm: Where to write the samples.
        threads: CPU threads ffmpeg may use.

    Raises:
        TranscriptionFailure: If the file has no sound, or ffmpeg cannot read it.
    """
    result = subprocess.run(
        [
            "ffmpeg",
            "-nostdin",
            "-v",
            "error",
            "-y",
            "-threads",
            str(threads),
            "-i",
            str(media),
            "-vn",
            "-ac",
            "1",
            "-ar",
            str(pipeline.SAMPLE_RATE),
            "-f",
            "s16le",
            str(pcm),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    error = result.stderr.strip()
    if any(marker in error for marker in _NO_AUDIO_MARKERS) or (
        result.returncode == 0 and pcm.stat().st_size == 0
    ):
        raise TranscriptionFailure("the media file has no audio stream.")
    if result.returncode != 0:
        last = error.splitlines()[-1] if error else f"exit code {result.returncode}"
        raise TranscriptionFailure(f"ffmpeg could not decode the media: {last}.")


class Audio:
    """An episode's samples, read from disk a stretch at a time.

    Attributes:
        _samples: The 16-bit samples, mapped from their file.
    """

    def __init__(self, pcm: Path):
        self._samples = np.memmap(pcm, dtype=np.int16, mode="r")

    @property
    def duration(self) -> float:
        """How long the audio is, in seconds."""
        return len(self._samples) / pipeline.SAMPLE_RATE

    def read(self, start: float, end: float) -> NDArray[np.float32]:
        """Return the samples from ``start`` to ``end`` seconds, scaled to [-1, 1)."""
        low = int(start * pipeline.SAMPLE_RATE)
        high = int(end * pipeline.SAMPLE_RATE)
        samples = self._samples[low:high].astype(np.float32)
        samples /= 32768
        return samples


@dataclass(frozen=True, slots=True)
class Diarization:
    """Who spoke when, with each voice's stretches linked across windows.

    Attributes:
        turns: Every stretch of speech, in order of start, under its voice's
            final label.
    """

    turns: list[RawTurn]


def _embed(
    extractor: sherpa_onnx.SpeakerEmbeddingExtractor,
    audio: Audio,
    spans: list[pipeline.Span],
) -> NDArray[np.float64]:
    """Make a voice print from stretches of one voice's audio."""
    embeddings: list[list[float]] = []
    for span in spans:
        stream = extractor.create_stream()
        stream.accept_waveform(pipeline.SAMPLE_RATE, audio.read(span.start, span.end))
        stream.input_finished()
        embeddings.append(extractor.compute(stream))
    return pipeline.mean_print(embeddings)


def diarize(
    audio: Audio, models: ModelPaths, threads: int, log: Callable[[str], None]
) -> Diarization:
    """Find who spoke when, one window at a time, then link the windows' voices.

    Args:
        audio: The episode's samples.
        models: Where the models are.
        threads: CPU threads to use.
        log: Reports progress.

    Returns:
        Every stretch of speech under its voice's label.
    """
    embedding = sherpa_onnx.SpeakerEmbeddingExtractorConfig(
        model=str(models.diarizer_embedding), num_threads=threads
    )
    diarizer = sherpa_onnx.OfflineSpeakerDiarization(
        sherpa_onnx.OfflineSpeakerDiarizationConfig(
            segmentation=sherpa_onnx.OfflineSpeakerSegmentationModelConfig(
                pyannote=sherpa_onnx.OfflineSpeakerSegmentationPyannoteModelConfig(
                    model=str(models.segmentation)
                ),
                num_threads=threads,
            ),
            embedding=embedding,
            clustering=sherpa_onnx.FastClusteringConfig(
                num_clusters=-1, threshold=pipeline.CLUSTER_THRESHOLD
            ),
            min_duration_on=0.3,
            min_duration_off=0.5,
        )
    )
    extractor = sherpa_onnx.SpeakerEmbeddingExtractor(embedding)
    turns: list[RawTurn] = []
    prints: dict[str, NDArray[np.float64]] = {}
    seconds: dict[str, float] = {}
    window = 0
    while (offset := window * pipeline.WINDOW_SECONDS) < audio.duration:
        samples = audio.read(offset, offset + pipeline.WINDOW_SECONDS)
        found = diarizer.process(samples).sort_by_start_time()
        del samples
        by_label: defaultdict[str, list[RawTurn]] = defaultdict(list)
        for segment in found:
            turn = RawTurn(
                start=offset + segment.start,
                end=offset + segment.end,
                label=f"w{window:02d}_spk{segment.speaker}",
            )
            turns.append(turn)
            by_label[turn.label].append(turn)
        for label, voice_turns in by_label.items():
            if spans := pipeline.print_spans(voice_turns):
                prints[label] = _embed(extractor, audio, spans)
                seconds[label] = sum(turn.end - turn.start for turn in voice_turns)
        log(f"diarized window {window + 1}: {len(found)} turns, {len(by_label)} voices")
        window += 1
        gc.collect()
    del diarizer, extractor
    gc.collect()

    merged = pipeline.merge_voices(prints, seconds)
    linked = [
        turn.model_copy(update={"label": merged.get(turn.label, turn.label)})
        for turn in turns
    ]
    return Diarization(turns=pipeline.renumber(linked))


def _decode(
    recognizer: sherpa_onnx.OfflineRecognizer,
    audio: Audio,
    start: float,
    end: float,
    log: Callable[[str], None],
) -> list[RawWord]:
    """Decode a stretch of audio into words timed from the start of the episode.

    However long the stretch, it is decoded in overlapping chunks of
    ``CHUNK_SECONDS``, so memory stays bounded; one no longer than a chunk
    is decoded whole.
    """
    starts = [start + offset for offset in pipeline.chunk_starts(end - start)]
    words: list[RawWord] = []
    for index, chunk_start in enumerate(starts):
        stream = recognizer.create_stream()
        stream.accept_waveform(
            pipeline.SAMPLE_RATE,
            audio.read(chunk_start, min(end, chunk_start + pipeline.CHUNK_SECONDS)),
        )
        recognizer.decode_stream(stream)
        result = stream.result
        decoded = pipeline.words_from_tokens(
            result.tokens, result.timestamps, chunk_start
        )
        words.extend(pipeline.chunk_words(decoded, index, len(starts), chunk_start))
        if index % 60 == 59:
            log(f"transcribed {index + 1} of {len(starts)} chunks")
    return words


def transcribe(
    audio: Audio,
    turns: list[RawTurn],
    models: ModelPaths,
    threads: int,
    log: Callable[[str], None],
) -> tuple[list[RawWord], int]:
    """Write every word with its times, then decode blanks that hold speech again.

    Args:
        audio: The episode's samples.
        turns: The diarizer's stretches of speech.
        models: Where the models are.
        threads: CPU threads to use.
        log: Reports progress.

    Returns:
        Every word, in order of start, and how many words the second look added.
    """
    recognizer = sherpa_onnx.OfflineRecognizer.from_transducer(
        encoder=str(models.transcriber_encoder),
        decoder=str(models.transcriber_decoder),
        joiner=str(models.transcriber_joiner),
        tokens=str(models.transcriber_tokens),
        num_threads=threads,
        model_type="nemo_transducer",
    )
    words = _decode(recognizer, audio, 0.0, audio.duration, log)

    gaps = pipeline.speech_gaps(words, turns)
    found = [
        (
            (low, high),
            _decode(
                recognizer,
                audio,
                max(0.0, low - pipeline.GAP_PAD_SECONDS),
                min(audio.duration, high + pipeline.GAP_PAD_SECONDS),
                log,
            ),
        )
        for low, high in gaps
    ]
    del recognizer
    gc.collect()
    filled = pipeline.fill_gaps(words, found)
    log(f"second look at {len(gaps)} blanks added {len(filled) - len(words)} words")
    return filled, len(filled) - len(words)


def voiceprints(
    audio: Audio,
    words: list[RawWord],
    turns: list[RawTurn],
    models: ModelPaths,
    threads: int,
) -> list[RawVoice]:
    """Make a voice print of each voice that says enough of the episode.

    Args:
        audio: The episode's samples.
        words: Every word, in order of start.
        turns: The stretches of speech under their voices' labels.
        models: Where the models are.
        threads: CPU threads to use.

    Returns:
        The voice print of each voice with at least ``VOICE_SHARE`` of the
        words that has a stretch long enough to make one from.
    """
    extractor = sherpa_onnx.SpeakerEmbeddingExtractor(
        sherpa_onnx.SpeakerEmbeddingExtractorConfig(
            model=str(models.voiceprint_embedding), num_threads=threads
        )
    )
    voices: list[RawVoice] = []
    for label, count in pipeline.voices_to_print(words, turns).items():
        spans = pipeline.print_spans(turn for turn in turns if turn.label == label)
        if spans:
            voices.append(
                RawVoice(
                    label=label,
                    words=count,
                    voiceprint=[
                        round(float(x), 6) for x in _embed(extractor, audio, spans)
                    ],
                )
            )
    return voices


def run(
    media: Path,
    pcm: Path,
    models: ModelPaths,
    threads: int,
    log: Callable[[str], None],
) -> RawTranscript:
    """Transcribe one episode.

    Args:
        media: The episode's media file.
        pcm: Where to keep its decoded samples while it is transcribed.
        models: Where the models are.
        threads: CPU threads to use.
        log: Reports progress.

    Returns:
        The raw transcript.

    Raises:
        TranscriptionFailure: If the media cannot be decoded.
    """
    decode_audio(media, pcm, threads)
    audio = Audio(pcm)
    log(f"decoded {audio.duration:.0f} s of audio")
    diarization = diarize(audio, models, threads, log)
    words, _ = transcribe(audio, diarization.turns, models, threads, log)
    voices = voiceprints(audio, words, diarization.turns, models, threads)
    return RawTranscript(
        version=RAW_VERSION,
        duration=audio.duration,
        models=models.names,
        words=[
            RawWord(start=round(w.start, 3), end=round(w.end, 3), text=w.text)
            for w in words
        ],
        turns=[
            RawTurn(start=round(t.start, 3), end=round(t.end, 3), label=t.label)
            for t in diarization.turns
        ],
        voices=voices,
    )
