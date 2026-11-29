"""The yt-dlp options that change what a source returns, rather than what a feed takes.

A capture lists a source with these options from a feed's ``yt_args`` and
none of the others, so that one capture can test any filter or format
choice offline, while what the source returns is what a sync would see.
"""

from pathlib import Path

from ...ytdlp_grammar import OPTION_GROUPS, parse_yt_args

# yt-dlp's own option groups whose every option changes how the source is
# reached or what it answers: the network, authentication, request headers
# and extractor arguments.
_SOURCE_GROUPS = frozenset(
    {
        "Network Options",
        "Geo-restriction",
        "Authentication Options",
        "Workarounds",
        "Extractor Options",
    }
)

# Options from other groups that do the same: cookies, which extractor runs,
# and the JavaScript runtime YouTube needs to list its formats.
_SOURCE_OPTIONS = frozenset(
    {
        "--cookies",
        "--no-cookies",
        "--cookies-from-browser",
        "--no-cookies-from-browser",
        "--use-extractors",
        "--force-generic-extractor",
        "--js-runtimes",
        "--no-js-runtimes",
        "--remote-components",
        "--no-remote-components",
    }
)


_SOURCE_NAMES = (
    frozenset(name for title in _SOURCE_GROUPS for name in OPTION_GROUPS[title])
    | _SOURCE_OPTIONS
)


def select_source_options(options: list[tuple[str, ...]]) -> list[tuple[str, ...]]:
    """Return the options that change what the source returns.

    Args:
        options: A feed's ``yt_args``, read by :func:`parse_yt_args`.

    Returns:
        Those of ``options`` that change what the source returns, in order.
    """
    return [option for option in options if option[0] in _SOURCE_NAMES]


def source_arguments(args: list[str]) -> list[tuple[str, ...]]:
    """Return the options in ``args`` that change what the source returns.

    Args:
        args: A feed's ``yt_args``, already validated.

    Returns:
        Each source-affecting option with its values, such as
        ``("--extractor-args", "youtube:player_client=web")``.
    """
    return select_source_options(parse_yt_args(args).options)


COOKIE_OPTIONS = frozenset({"--cookies", "--no-cookies"})
"""The options that pick the cookies file yt-dlp reads."""


def cookie_jar(
    server_cookies: Path | None, options: list[tuple[str, ...]]
) -> Path | None:
    """Return the cookies file yt-dlp reads when it runs a feed's options.

    anypod passes the server's file after a feed's own arguments, so it wins
    whenever one is configured; otherwise the feed's last ``--cookies``
    holds, and a later ``--no-cookies`` drops it.

    Args:
        server_cookies: The server's cookies file, if one is configured.
        options: The feed's ``yt_args``, read by :func:`parse_yt_args`.

    Returns:
        The cookies file, or None when yt-dlp reads none.
    """
    if server_cookies is not None:
        return server_cookies
    jar: Path | None = None
    for option in options:
        if option[0] == "--cookies":
            jar = Path(option[1])
        elif option[0] == "--no-cookies":
            jar = None
    return jar
