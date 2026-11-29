"""yt-dlp's option grammar: the only module in anypod that imports yt-dlp's library.

The self-updating yt-dlp binary does every listing and download. The library
installed beside anypod only reads a feed's ``yt_args`` offline, with
yt-dlp's own option parser, so that what anypod understands of them is what
yt-dlp would.
"""

from collections.abc import Iterator, Mapping
from contextlib import redirect_stdout
from dataclasses import dataclass
import io
from optparse import Option, OptionParser, OptParseError, Values

from yt_dlp.options import create_parser
from yt_dlp.utils import POSTPROCESS_WHEN
from yt_dlp.version import __version__

PARSER_VERSION: str = __version__
"""The version of the yt-dlp library that parses ``yt_args``."""

POSTPROCESS_STAGES: tuple[str, ...] = POSTPROCESS_WHEN
"""The stages, such as ``pre_process``, at which yt-dlp runs a postprocessor."""


def _options(parser: OptionParser) -> Iterator[Option]:
    """Yield every option the parser knows, in and out of its groups."""
    yield from parser.option_list
    for group in parser.option_groups:
        yield from group.option_list


OPTION_GROUPS: Mapping[str, frozenset[str]] = {
    group.title: frozenset(option.get_opt_string() for option in group.option_list)
    for group in create_parser().option_groups
}
"""The canonical name of each option in each of yt-dlp's option groups, by title."""


class UnreadableYtArgsError(Exception):
    """yt-dlp cannot parse a list of arguments.

    Attributes:
        reason: yt-dlp's explanation, such as ``--max-downloads option requires
            an argument``.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class ParsedYtArgs:
    """A list of arguments as yt-dlp's parser reads them.

    Attributes:
        options: Each option the parser knows, under its canonical name and
            followed by its values as given, in the order given, such as
            ``("--match-filters", "duration > 600")``.
        unknown: The arguments the parser does not know, as given: the
            binary that runs yt-dlp can be newer than this library.
        values: The value yt-dlp holds for each option, by canonical name,
            once every argument is read; an option they do not set holds its
            default, and options that share a setting, such as ``--update``
            and ``--no-update``, hold the same value.
    """

    options: list[tuple[str, ...]]
    unknown: list[str]
    values: Mapping[str, object]


def parse_yt_args(args: list[str]) -> ParsedYtArgs:
    """Read ``args`` with yt-dlp's own parser.

    Aliases, abbreviations, ``--option=value`` and short clusters are
    understood as yt-dlp understands them.

    Args:
        args: yt-dlp arguments, such as a feed's ``yt_args``.

    Returns:
        The options, by canonical name, the arguments the parser does not
        know, and the value of every option.

    Raises:
        UnreadableYtArgsError: If yt-dlp cannot parse ``args``, or an option
            in them makes it print and exit, as ``--version`` does.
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

    for option in _options(parser):
        record(option)
    # optparse runs an option such as --version as it parses: it prints, then
    # calls sys.exit, which would stop anypod while it validates a config.
    try:
        with redirect_stdout(io.StringIO()):
            values, unknown = parser.parse_known_args(args)
    except SystemExit as e:
        raise UnreadableYtArgsError(
            "an option in it makes yt-dlp print and exit, such as --version"
        ) from e
    except OptParseError as e:
        raise UnreadableYtArgsError(
            str(e).strip().splitlines()[-1].split("error: ", 1)[-1]
        ) from e
    return ParsedYtArgs(
        options=found,
        unknown=list(unknown),
        values={
            option.get_opt_string(): getattr(values, option.dest)
            for option in _options(parser)
            if option.dest is not None
        },
    )
