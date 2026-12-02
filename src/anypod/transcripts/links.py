"""Links to an episode's original page that open it at a moment."""

from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

_YOUTUBE_HOSTS = frozenset(
    {"youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com"}
)
_SHORT_YOUTUBE_HOSTS = frozenset({"youtu.be"})
_X_HOSTS = frozenset(
    {
        "x.com",
        "www.x.com",
        "mobile.x.com",
        "twitter.com",
        "www.twitter.com",
        "mobile.twitter.com",
    }
)


def source_url_at(source_url: str, seconds: float) -> str | None:
    """Return the source's link to an episode, opening it at a moment.

    YouTube and X read the time from the ``t`` query parameter, which
    replaces any ``t`` already there; the link's other parameters are kept.
    Patreon's links, and every other source's, cannot carry a time. Only
    ``http`` and ``https`` links are returned: the link is shown on public
    pages, where another scheme could run script or open something else.

    Args:
        source_url: The episode's URL at its source.
        seconds: The moment, in seconds; tenths are dropped.

    Returns:
        The link, or None when the source's links cannot carry a time or
        are not ``http`` or ``https``.
    """
    parts = urlsplit(source_url)
    if parts.scheme.lower() not in ("http", "https"):
        return None
    host = (parts.hostname or "").lower()
    whole = int(seconds)
    if host in _YOUTUBE_HOSTS:
        time = f"{whole}s"
    elif host in _SHORT_YOUTUBE_HOSTS or host in _X_HOSTS:
        time = str(whole)
    else:
        return None
    query = [
        (name, value)
        for name, value in parse_qsl(parts.query, keep_blank_values=True)
        if name != "t"
    ]
    return urlunsplit(parts._replace(query=urlencode([*query, ("t", time)])))
