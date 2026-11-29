r"""Sanitize raw ``yt-dlp --dump-json`` output into a committable test snapshot.

The repository is public, so snapshots must not carry anything that grants
access to paid content or identifies the account that fetched them. This
script replaces media URLs with host-and-extension placeholders, drops
signed queries from page URLs, request headers, fragment lists, local file
paths, and caption tracks outside English, and optionally drops descriptions (paywalled post text).

Capture raw output inside the anypod container, which has cookies and the POT
provider, then copy it out and sanitize it:

    yt-dlp --dump-json --skip-download --ignore-errors \\
        --cookies /tmp/cookies.txt --referer https://www.patreon.com \\
        https://patreon.com/<creator> > raw.jsonl 2> raw.stderr

    uv run scripts/sanitize_ytdlp_snapshot.py raw.jsonl out.jsonl --drop-description

Copy the cookies file first: yt-dlp rewrites the file it is given.
"""

import argparse
import json
from pathlib import Path, PurePosixPath
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

_DROPPED_KEYS = frozenset(
    {
        "http_headers",
        "fragments",
        "cookies",
        "_filename",
        "filename",
        "downloader_options",
        "heatmap",
    }
)
_PAGE_HOSTS = frozenset(
    {
        "www.youtube.com",
        "youtube.com",
        "x.com",
        "twitter.com",
        "www.patreon.com",
        "patreon.com",
    }
)
_CAPTION_KEYS = frozenset({"subtitles", "automatic_captions", "requested_subtitles"})


def _strip_url(value: str) -> str:
    """Replace media URLs with a placeholder; keep public page URL paths.

    Media CDNs (mux, patreonusercontent, googlevideo, twimg) carry signed
    tokens or playback ids in their paths and queries, so only the host and
    file extension survive. Page URLs keep only the ``v`` query parameter,
    which is a YouTube video id; other queries carry signatures.
    """
    if not value.startswith(("http://", "https://")) or any(c.isspace() for c in value):
        return value
    parts = urlsplit(value)
    if parts.netloc in _PAGE_HOSTS:
        video_id = parse_qs(parts.query).get("v")
        query = urlencode({"v": video_id[0]}) if video_id else ""
        return urlunsplit((parts.scheme, parts.netloc, parts.path, query, ""))
    suffix = PurePosixPath(parts.path).suffix
    return urlunsplit((parts.scheme, parts.netloc, f"/redacted{suffix}", "", ""))


type JsonValue = (
    dict[str, JsonValue] | list[JsonValue] | str | int | float | bool | None
)


def _sanitize(value: JsonValue) -> JsonValue:
    """Recursively sanitize a yt-dlp info value."""
    match value:
        case dict():
            out: dict[str, JsonValue] = {}
            for key, item in value.items():
                if key in _DROPPED_KEYS:
                    continue
                if key in _CAPTION_KEYS and isinstance(item, dict):
                    item = {
                        lang: tracks
                        for lang, tracks in item.items()
                        if lang.startswith("en")
                    }
                out[key] = _sanitize(item)
            return out
        case list():
            return [_sanitize(item) for item in value]
        case str():
            return _strip_url(value)
        case _:
            return value


def main() -> None:
    """Sanitize each JSON line of the input file into the output file."""
    parser = argparse.ArgumentParser(
        description="Sanitize yt-dlp --dump-json output into a test snapshot."
    )
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--drop-description",
        action="store_true",
        help="Replace descriptions with a placeholder (for paywalled sources).",
    )
    args = parser.parse_args()

    lines: list[str] = []
    for line in args.input.read_text().splitlines():
        if not line.strip():
            continue
        info = _sanitize(json.loads(line))
        assert isinstance(info, dict)
        if args.drop_description and "description" in info:
            info["description"] = "<redacted>"
        lines.append(json.dumps(info, ensure_ascii=False, sort_keys=True))
    args.output.write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
