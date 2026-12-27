# pyright: reportPrivateUsage=false

"""Tests for the PathManager class and its path/URL generation functionality."""

from collections.abc import Awaitable, Callable
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from anypod.exceptions import FileOperationError
from anypod.path_manager import PathManager

# --- Fixtures ---


@pytest.fixture
def data_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Creates temporary data directory for tests."""
    return tmp_path_factory.mktemp("test_data")


@pytest.fixture
def path_manager(data_dir: Path) -> PathManager:
    """Provides a PathManager instance with temporary directories."""
    return PathManager(data_dir, "http://localhost:8024")


# --- Tests for initialization and properties ---


def test_init_normalizes_paths(tmp_path_factory: pytest.TempPathFactory):
    """Tests that PathManager normalizes and resolves provided paths."""
    data_dir = tmp_path_factory.mktemp("data")
    base_url = "http://example.com/"

    # Test with relative paths and trailing slash in URL
    path_manager = PathManager(data_dir / "..", base_url)

    assert path_manager.base_data_dir == data_dir.parent.resolve() / "media"
    assert path_manager.base_tmp_dir == data_dir.parent.resolve() / "tmp"
    assert path_manager.base_url == "http://example.com"


def test_properties_return_correct_values(path_manager: PathManager, data_dir: Path):
    """Tests that properties return the initialized values."""
    assert path_manager.base_data_dir == data_dir.resolve() / "media"
    assert path_manager.base_tmp_dir == data_dir.resolve() / "tmp"
    assert path_manager.base_images_dir == data_dir.resolve() / "images"
    assert path_manager.base_url == "http://localhost:8024"


# --- Tests for directory methods ---


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("directory", "expected"),
    [
        (PathManager.feed_tmp_dir, "tmp/show"),
        (PathManager.feed_images_dir, "images/show"),
        (PathManager.download_images_dir, "images/show/downloads"),
    ],
)
async def test_feed_directory_is_created_once(
    path_manager: PathManager,
    data_dir: Path,
    directory: Callable[[PathManager, str], Awaitable[Path]],
    expected: str,
):
    """Each per-feed directory is created on first use and returned again after."""
    first_call = await directory(path_manager, "show")
    second_call = await directory(path_manager, "show")

    assert first_call == second_call == data_dir.resolve() / expected
    assert first_call.is_dir()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "directory", [PathManager.feed_tmp_dir, PathManager.feed_images_dir]
)
@patch("aiofiles.os.makedirs", new_callable=AsyncMock, side_effect=OSError("Disk full"))
async def test_feed_directory_mkdir_error(
    _mock_makedirs: AsyncMock,
    path_manager: PathManager,
    directory: Callable[[PathManager, str], Awaitable[Path]],
):
    """A directory that cannot be created raises FileOperationError naming it."""
    with pytest.raises(FileOperationError) as exc_info:
        await directory(path_manager, "show")

    assert exc_info.value.file_name is not None
    assert "show" in exc_info.value.file_name


# --- Tests for file path generation methods ---


@pytest.mark.asyncio
async def test_media_file_path_generation(path_manager: PathManager):
    """Tests that media_file_path generates correct file system paths."""
    feed_id = "path_test"
    download_id = "video.789"
    ext = "mp4"

    file_path = await path_manager.media_file_path(feed_id, download_id, ext)

    expected_path = path_manager.base_data_dir / feed_id / f"{download_id}.{ext}"
    assert file_path == expected_path


@pytest.mark.asyncio
async def test_image_path_feed_level(path_manager: PathManager):
    """Tests that image_path generates correct feed-level image file system paths."""
    feed_id = "path_test_feed"
    ext = "jpg"

    file_path = await path_manager.image_path(feed_id, None, ext)

    expected_path = path_manager.base_images_dir / feed_id / f"{feed_id}.{ext}"
    assert file_path == expected_path


@pytest.mark.asyncio
async def test_image_path_download_level(path_manager: PathManager):
    """Tests that image_path generates correct download-level image file system paths."""
    feed_id = "path_test_feed"
    download_id = "video.789"
    ext = "png"

    file_path = await path_manager.image_path(feed_id, download_id, ext)

    expected_path = (
        path_manager.base_images_dir / feed_id / "downloads" / f"{download_id}.{ext}"
    )
    assert file_path == expected_path


# --- Edge cases and error handling ---


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_feed_id",
    [
        "",
        "   ",
        "\t\n",
    ],
)
async def test_invalid_feed_id_raises_error(
    path_manager: PathManager, invalid_feed_id: str
):
    """Tests that an empty or whitespace-only feed_id raises ValueError."""
    download_id = "video_123"
    ext = "mp4"

    with pytest.raises(ValueError):
        await path_manager.feed_tmp_dir(invalid_feed_id)

    with pytest.raises(ValueError):
        await path_manager.feed_images_dir(invalid_feed_id)

    with pytest.raises(ValueError):
        path_manager.feed_url(invalid_feed_id)

    with pytest.raises(ValueError):
        await path_manager.media_file_path(invalid_feed_id, download_id, ext)

    with pytest.raises(ValueError):
        path_manager.media_file_url(invalid_feed_id, download_id, ext)

    with pytest.raises(ValueError):
        path_manager.image_url(invalid_feed_id, download_id, ext)

    with pytest.raises(ValueError):
        await path_manager.image_path(invalid_feed_id, download_id, ext)

    with pytest.raises(ValueError):
        await path_manager.download_images_dir(invalid_feed_id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_download_id",
    [
        "",
        "   ",
        "\t\n",
    ],
)
async def test_invalid_download_id_raises_error(
    path_manager: PathManager, invalid_download_id: str
):
    """Tests that an empty or whitespace-only download_id raises ValueError."""
    feed_id = "valid_feed"
    ext = "mp4"

    with pytest.raises(ValueError):
        await path_manager.media_file_path(feed_id, invalid_download_id, ext)

    with pytest.raises(ValueError):
        path_manager.media_file_url(feed_id, invalid_download_id, ext)

    # Test image methods with empty download_id
    with pytest.raises(ValueError):
        path_manager.image_url(feed_id, invalid_download_id, ext)

    with pytest.raises(ValueError):
        await path_manager.image_path(feed_id, invalid_download_id, ext)


# --- Tests for transcript_path ---


@pytest.mark.asyncio
async def test_transcript_path_generation(path_manager: PathManager):
    """Tests that transcript_path generates correct file system paths."""
    feed_id = "path_test_feed"
    download_id = "video.789"
    lang = "de"
    ext = "srt"

    file_path = await path_manager.transcript_path(feed_id, download_id, lang, ext)

    expected_path = (
        path_manager.base_transcripts_dir / feed_id / f"{download_id}.{lang}.{ext}"
    )
    assert file_path == expected_path


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_download_id",
    [
        "",
        "   ",
        "\t\n",
    ],
)
async def test_transcript_path_invalid_download_id(
    path_manager: PathManager, invalid_download_id: str
):
    """Tests that an empty or whitespace-only download_id raises ValueError."""
    feed_id = "valid_feed"
    lang = "en"
    ext = "vtt"

    with pytest.raises(ValueError):
        await path_manager.transcript_path(feed_id, invalid_download_id, lang, ext)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_lang",
    [
        "",
        "   ",
        "\t\n",
    ],
)
async def test_transcript_path_invalid_lang(
    path_manager: PathManager, invalid_lang: str
):
    """Tests that an empty or whitespace-only lang raises ValueError."""
    feed_id = "valid_feed"
    download_id = "video_123"
    ext = "vtt"

    with pytest.raises(ValueError):
        await path_manager.transcript_path(feed_id, download_id, invalid_lang, ext)


# --- Tests for transcript_url ---


@pytest.mark.parametrize(
    "invalid_feed_id",
    [
        "",
        "   ",
        "\t\n",
    ],
)
def test_transcript_url_invalid_feed_id(
    path_manager: PathManager, invalid_feed_id: str
):
    """Tests that an empty or whitespace-only feed_id raises ValueError."""
    download_id = "video_123"
    lang = "en"
    ext = "vtt"

    with pytest.raises(ValueError):
        path_manager.transcript_url(invalid_feed_id, download_id, lang, ext)


@pytest.mark.parametrize(
    "invalid_download_id",
    [
        "",
        "   ",
        "\t\n",
    ],
)
def test_transcript_url_invalid_download_id(
    path_manager: PathManager, invalid_download_id: str
):
    """Tests that an empty or whitespace-only download_id raises ValueError."""
    feed_id = "valid_feed"
    lang = "en"
    ext = "vtt"

    with pytest.raises(ValueError):
        path_manager.transcript_url(feed_id, invalid_download_id, lang, ext)


@pytest.mark.parametrize(
    "invalid_lang",
    [
        "",
        "   ",
        "\t\n",
    ],
)
def test_transcript_url_invalid_lang(path_manager: PathManager, invalid_lang: str):
    """Tests that an empty or whitespace-only lang raises ValueError."""
    feed_id = "valid_feed"
    download_id = "video_123"
    ext = "vtt"

    with pytest.raises(ValueError):
        path_manager.transcript_url(feed_id, download_id, invalid_lang, ext)


def test_subpath_base_url_preserved_across_all_urls(data_dir: Path):
    """Subpath prefixes in BASE_URL (e.g. /anypod) are preserved in generated URLs."""
    pm = PathManager(data_dir, "https://example.com/anypod/")

    assert pm.feed_url("show") == "https://example.com/anypod/feeds/show.xml"
    assert (
        pm.media_file_url("show", "ep1", "mp4")
        == "https://example.com/anypod/media/show/ep1.mp4"
    )
    assert (
        pm.image_url("show", None, "jpg")
        == "https://example.com/anypod/images/show.jpg"
    )
    assert (
        pm.image_url("show", "ep1", "jpg")
        == "https://example.com/anypod/images/show/ep1.jpg"
    )
    assert (
        pm.transcript_url("show", "ep1", "en", "vtt")
        == "https://example.com/anypod/transcripts/show/ep1.en.vtt"
    )
