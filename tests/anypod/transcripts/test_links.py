"""Tests for links that open an episode's source at a moment."""

import pytest

from anypod.transcripts import source_url_at


@pytest.mark.parametrize(
    ("source_url", "expected"),
    [
        (
            "https://www.youtube.com/watch?v=4LX0tFQ-_9I",
            "https://www.youtube.com/watch?v=4LX0tFQ-_9I&t=1620s",
        ),
        ("https://youtu.be/4LX0tFQ-_9I?t=5", "https://youtu.be/4LX0tFQ-_9I?t=1620"),
        # An X share link's t is a tracking token, replaced by the time.
        (
            "https://x.com/dhh/status/1986415192780230665?s=46&t=Hx9ZqP2",
            "https://x.com/dhh/status/1986415192780230665?s=46&t=1620",
        ),
        (
            "https://twitter.com/i/broadcasts/1dRKZaXgnRrxB",
            "https://twitter.com/i/broadcasts/1dRKZaXgnRrxB?t=1620",
        ),
        ("https://www.patreon.com/posts/ep-25-premium-i-140013644", None),
        ("https://example.com/ep1", None),
        # A link that would not open the source in a browser is not one.
        ("javascript://www.youtube.com/%0Aalert(1)", None),
        ("data://youtu.be/x", None),
        (
            "http://www.youtube.com/watch?v=4LX0tFQ-_9I",
            "http://www.youtube.com/watch?v=4LX0tFQ-_9I&t=1620s",
        ),
    ],
)
def test_youtube_and_x_links_carry_the_time_and_others_cannot(
    source_url: str, expected: str | None
) -> None:
    """The time is whole seconds in the t parameter; the link's other parameters stay."""
    assert source_url_at(source_url, 1620.7) == expected
