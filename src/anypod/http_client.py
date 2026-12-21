"""The HTTP client anypod fetches feeds, files and images with, and the name it gives."""

from importlib.metadata import version

import httpx

USER_AGENT = f"anypod/{version('anypod')}"
"""How anypod names itself to every host it fetches from directly.

Its name and version, and nothing else: no claim to be a browser or a
podcast app, and no "bot", since the owner listens to what it fetches and
podcast hosts leave a bot's downloads uncounted.
"""


def new_http_client() -> httpx.AsyncClient:
    """Return a client that sends anypod's User-Agent and follows redirects.

    Returns:
        A new client; the caller owns closing it.
    """
    return httpx.AsyncClient(
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
        timeout=httpx.Timeout(30.0),
    )
