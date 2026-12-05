"""The speech models transcription runs, and fetching them the first time.

Each file is pinned to a revision of its repository and checked against its
SHA-256 as it downloads, into the data directory, the first time an episode
is transcribed. A server that never transcribes never fetches them.
"""

from dataclasses import dataclass
import hashlib
import logging
from pathlib import Path
import time

import aiofiles
import aiofiles.os
import httpx

from ..metrics import MetricEvent, ended_by

logger = logging.getLogger(__name__)

_PARAKEET = (
    "https://huggingface.co/chrmongeau/sherpa-onnx-nemo-parakeet-ultra-int8/"
    "resolve/581d707e66d1ffebae96d5fac575c40bdc544c39"
)
_SEGMENTATION = (
    "https://huggingface.co/csukuangfj/sherpa-onnx-pyannote-segmentation-3-0/"
    "resolve/9403a6902bb58e3d5ae8c7e77c3422de279db2e0"
)
_EMBEDDINGS = (
    "https://huggingface.co/csukuangfj/speaker-embedding-models/"
    "resolve/a8055d6daef723a6a4ecf4de233708575bf4994f"
)


@dataclass(frozen=True, slots=True)
class ModelFile:
    """One file of a speech model.

    Attributes:
        path: Where it is kept, under the models directory.
        url: Where it is fetched from, pinned to a revision.
        sha256: Its checksum.
        size: Its size in bytes.
    """

    path: str
    url: str
    sha256: str
    size: int


_ENCODER = ModelFile(
    "parakeet-ultra-int8/encoder.int8.onnx",
    f"{_PARAKEET}/encoder.int8.onnx",
    "1a6742994c486e39c4f97c0843ccb3ecc1653f76bc5daaa63473189c4d3230c5",
    652_282_328,
)
_DECODER = ModelFile(
    "parakeet-ultra-int8/decoder.int8.onnx",
    f"{_PARAKEET}/decoder.int8.onnx",
    "94373c6405c8149d1c9d1e9862514e0e3e88dab1c7de18fac9d5df9c6ba5efdd",
    11_845_275,
)
_JOINER = ModelFile(
    "parakeet-ultra-int8/joiner.int8.onnx",
    f"{_PARAKEET}/joiner.int8.onnx",
    "8a71aaccfdba3d451775507a889afd2257d2e754463fd81095a8c8f290f924c2",
    6_355_277,
)
_TOKENS = ModelFile(
    "parakeet-ultra-int8/tokens.txt",
    f"{_PARAKEET}/tokens.txt",
    "d58544679ea4bc6ac563d1f545eb7d474bd6cfa467f0a6e2c1dc1c7d37e3c35d",
    93_939,
)
_PYANNOTE = ModelFile(
    "pyannote-segmentation-3-0/model.onnx",
    f"{_SEGMENTATION}/model.onnx",
    "220ad67ca923bef2fa91f2390c786097bf305bceb5e261d4af67b38e938e1079",
    5_992_913,
)
_ERES2NET = ModelFile(
    "3dspeaker-eres2net-base/model.onnx",
    f"{_EMBEDDINGS}/3dspeaker_speech_eres2net_base_sv_zh-cn_3dspeaker_16k.onnx",
    "f1ee61be04000b50392a63442e5dd9feaea7e81dddd494d3647cf1c3d88a1498",
    39_593_762,
)

_TITANET = ModelFile(
    "nemo-titanet-small/model.onnx",
    f"{_EMBEDDINGS}/nemo_en_titanet_small.onnx",
    "ad4a1802485d8b34c722d2a9d04249662f2ece5d28a7a039063ca22f515a789e",
    40_257_283,
)

MODEL_FILES = (_ENCODER, _DECODER, _JOINER, _TOKENS, _PYANNOTE, _TITANET, _ERES2NET)
"""Every file transcription needs."""


@dataclass(frozen=True, slots=True)
class ModelPaths:
    """Where each model file transcription loads is.

    Attributes:
        transcriber_encoder: Parakeet's encoder.
        transcriber_decoder: Parakeet's decoder.
        transcriber_joiner: Parakeet's joiner.
        transcriber_tokens: Parakeet's vocabulary.
        segmentation: The diarizer's segmentation model.
        diarizer_embedding: The embedding the diarizer clusters voices with.
        voiceprint_embedding: The embedding voice prints are made with.
    """

    transcriber_encoder: Path
    transcriber_decoder: Path
    transcriber_joiner: Path
    transcriber_tokens: Path
    segmentation: Path
    diarizer_embedding: Path
    voiceprint_embedding: Path

    @classmethod
    def under(cls, models_dir: Path) -> ModelPaths:
        """Locate every model file under a models directory.

        Args:
            models_dir: The directory the models are downloaded to.

        Returns:
            The paths.
        """
        return cls(
            transcriber_encoder=models_dir / _ENCODER.path,
            transcriber_decoder=models_dir / _DECODER.path,
            transcriber_joiner=models_dir / _JOINER.path,
            transcriber_tokens=models_dir / _TOKENS.path,
            segmentation=models_dir / _PYANNOTE.path,
            diarizer_embedding=models_dir / _TITANET.path,
            voiceprint_embedding=models_dir / _ERES2NET.path,
        )

    @property
    def names(self) -> dict[str, str]:
        """Each model's role and name, pinned to the revision it came from."""
        return {
            "transcriber": "chrmongeau/sherpa-onnx-nemo-parakeet-ultra-int8@581d707e66d1",
            "segmentation": "csukuangfj/sherpa-onnx-pyannote-segmentation-3-0@9403a6902bb5",
            "diarizer_embedding": "nemo_en_titanet_small@ad4a1802485d",
            "voiceprint_embedding": "3dspeaker_speech_eres2net_base_sv_zh-cn_3dspeaker_16k@f1ee61be0400",
        }


class ModelDownloadError(Exception):
    """A model file could not be fetched, or did not match its checksum."""


async def _fetch(client: httpx.AsyncClient, file: ModelFile, target: Path) -> None:
    """Download one file beside its place, check it, then move it in."""
    partial = target.with_name(f"{target.name}.part")
    digest = hashlib.sha256()
    try:
        async with client.stream("GET", file.url, follow_redirects=True) as response:
            response.raise_for_status()
            async with aiofiles.open(partial, "wb") as out:
                async for chunk in response.aiter_bytes(1 << 20):
                    digest.update(chunk)
                    await out.write(chunk)
    except (httpx.HTTPError, OSError) as e:
        await aiofiles.os.wrap(partial.unlink)(missing_ok=True)
        raise ModelDownloadError(f"Could not download {file.url}: {e}") from e
    if digest.hexdigest() != file.sha256:
        await aiofiles.os.wrap(partial.unlink)(missing_ok=True)
        raise ModelDownloadError(
            f"{file.url} does not match its checksum: {digest.hexdigest()}"
        )
    await aiofiles.os.replace(partial, target)


async def ensure_models(models_dir: Path) -> ModelPaths:
    """Download every model file that is not there yet.

    A file already there at its size is taken as downloaded; a file is only
    put in place once its checksum matched.

    Args:
        models_dir: The directory the models are kept in.

    Returns:
        Where each model is.

    Raises:
        ModelDownloadError: If a file could not be fetched or did not match
            its checksum.
    """
    missing = [
        file
        for file in MODEL_FILES
        if not (path := models_dir / file.path).is_file()
        or path.stat().st_size != file.size
    ]
    if missing:
        logger.info(
            "Downloading speech models.",
            extra={
                "files": [file.path for file in missing],
                "bytes": sum(file.size for file in missing),
            },
        )
        metric = {
            "event": MetricEvent.SPEECH_MODELS_DOWNLOAD,
            "files": len(missing),
            "bytes": sum(file.size for file in missing),
        }
        started = time.monotonic()
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(60.0)) as client:
                for file in missing:
                    target = models_dir / file.path
                    await aiofiles.os.makedirs(target.parent, exist_ok=True)
                    await _fetch(client, file, target)
        except BaseException as e:
            level, ended = ended_by(e)
            logger.log(
                level,
                "Speech models not downloaded.",
                extra={
                    **metric,
                    **ended,
                    "seconds": round(time.monotonic() - started, 3),
                },
            )
            raise
        logger.info(
            "Speech models downloaded.",
            extra={
                **metric,
                "outcome": "ok",
                "seconds": round(time.monotonic() - started, 3),
            },
        )
    return ModelPaths.under(models_dir)
