"""Core yt-dlp thumbnail functionality and typed data access."""

from typing import Any
from urllib.parse import urlparse


class YtdlpThumbnail:
    """A wrapper around a single yt-dlp thumbnail dictionary for strongly-typed access.

    Provides type-safe access to thumbnail metadata fields with validation
    and error handling for missing or invalid field types.

    Attributes:
        _thumbnail_dict: The underlying thumbnail metadata dictionary.
    """

    def __init__(self, thumbnail_dict: dict[str, Any]):
        self._thumbnail_dict = thumbnail_dict

    @property
    def url(self) -> str | None:
        """Get the thumbnail URL."""
        return self._thumbnail_dict.get("url")

    @property
    def preference(self) -> int | None:
        """Get the thumbnail preference (higher = better quality)."""
        pref = self._thumbnail_dict.get("preference")
        return pref if isinstance(pref, int) else None

    @property
    def is_jpg(self) -> bool:
        """Check if the thumbnail is in JPG format."""
        url = self.url
        if not url:
            return False
        # Parse URL to get the path without query parameters
        parsed_url = urlparse(url)
        path = parsed_url.path.lower()

        # Check for explicit JPG/JPEG file extensions
        if path.endswith((".jpg", ".jpeg")):
            return True

        # YouTube channel thumbnails hosted on yt3.googleusercontent.com
        # are typically JPEG format but don't have file extensions
        return parsed_url.netloc.lower() == "yt3.googleusercontent.com"

    @property
    def is_png(self) -> bool:
        """Check if the thumbnail is in PNG format."""
        url = self.url
        if not url:
            return False
        # Parse URL to get the path without query parameters
        parsed_url = urlparse(url)
        path = parsed_url.path.lower()
        return path.endswith(".png")

    @property
    def is_supported_format(self) -> bool:
        """Check if the thumbnail is in a supported format (JPG or PNG)."""
        return self.is_jpg or self.is_png


class YtdlpThumbnails:
    """A collection wrapper for yt-dlp thumbnails with filtering capabilities.

    Provides type-safe access to thumbnail arrays from yt-dlp metadata
    with filtering methods for format selection and quality ranking.

    Attributes:
        _thumbnails: List of YtdlpThumbnail objects.
    """

    def __init__(self, thumbnails_list: list[dict[str, Any]]):
        self._thumbnails = [YtdlpThumbnail(thumb) for thumb in thumbnails_list]

    def __len__(self) -> int:
        """Get the number of thumbnails."""
        return len(self._thumbnails)

    @property
    def supported_formats(self) -> list[YtdlpThumbnail]:
        """Get thumbnails in supported formats (JPG or PNG)."""
        return [thumb for thumb in self._thumbnails if thumb.is_supported_format]

    def best_supported(self) -> YtdlpThumbnail | None:
        """Get the highest preference thumbnail in a supported format.

        A preference of 0 or none ranks as -999.
        """
        supported = self.supported_formats
        if not supported:
            return None
        return max(supported, key=lambda x: x.preference or -999)
