"""The yt-dlp options that change what a source returns, rather than what a feed takes.

A capture lists a source with these options from a feed's ``yt_args`` and
none of the others, so that one capture can test any filter or format
choice offline, while what the source returns is what a sync would see.
"""

from dataclasses import dataclass
from optparse import Option, OptionParser, Values
from pathlib import Path

from yt_dlp.options import create_parser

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


def _source_option_names(parser: OptionParser) -> frozenset[str]:
    """Return the canonical name of every option that changes what a source returns."""
    names = {
        option.get_opt_string()
        for group in parser.option_groups
        if group.title in _SOURCE_GROUPS
        for option in group.option_list
    }
    return frozenset(names | _SOURCE_OPTIONS)


@dataclass(frozen=True, slots=True)
class ParsedOptions:
    """A feed's ``yt_args`` as yt-dlp's parser reads them.

    Attributes:
        options: Each option the parser knows, under its canonical name and
            followed by its values as given, in the order given, such as
            ``("--match-filters", "duration > 600")``.
        unknown: The arguments the parser does not know, as given: the
            binary that runs yt-dlp can be newer than this module.
    """

    options: list[tuple[str, ...]]
    unknown: list[str]

    def source(self) -> list[tuple[str, ...]]:
        """Return the options that change what the source returns."""
        return [option for option in self.options if option[0] in _SOURCE_NAMES]


def parse_options(args: list[str]) -> ParsedOptions:
    """Read ``args`` with yt-dlp's own parser.

    Abbreviations, ``--option=value`` and short clusters are understood as
    yt-dlp understands them.

    Args:
        args: A feed's ``yt_args``, already validated.

    Returns:
        The options, by canonical name, and the arguments the parser does
        not know.
    """
    parser = create_parser()
    found: list[tuple[str, ...]] = []

    def record(option: Option) -> None:
        process = option.process
        name = option.get_opt_string()

        def recording(
            opt: str,
            value: str | tuple[str, ...] | None,
            values: Values,
            parser: OptionParser,
        ) -> int:
            if isinstance(value, tuple):
                found.append((name, *value))
            elif value is not None:
                found.append((name, value))
            else:
                found.append((name,))
            return process(opt, value, values, parser)

        option.process = recording

    for option in parser.option_list:
        record(option)
    for group in parser.option_groups:
        for option in group.option_list:
            record(option)
    _, unknown = parser.parse_known_args(args)
    return ParsedOptions(options=found, unknown=list(unknown))


_SOURCE_NAMES = _source_option_names(create_parser())


def source_arguments(args: list[str]) -> list[tuple[str, ...]]:
    """Return the options in ``args`` that change what the source returns.

    Args:
        args: A feed's ``yt_args``, already validated.

    Returns:
        Each source-affecting option with its values, such as
        ``("--extractor-args", "youtube:player_client=web")``.
    """
    return parse_options(args).source()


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
        options: The feed's ``yt_args``, read by :func:`parse_options`.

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
