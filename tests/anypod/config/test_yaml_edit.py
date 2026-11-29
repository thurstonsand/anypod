# pyright: reportPrivateUsage=false

"""Tests for splicing edits into the text of feeds.yaml."""

from collections.abc import Callable
import difflib
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

from anypod.config.yaml_edit import (
    Section,
    YamlEditError,
    feed_block,
    remove_feed,
    replace_feed_block,
    set_feed_keys,
    set_section_keys,
)

EXAMPLE_FEEDS = (Path(__file__).resolve().parents[3] / "example_feeds.yaml").read_text(
    encoding="utf-8"
)

# Reproduces what the splicer must survive in a hand-kept file: four-space
# indentation, a commented-out feed, a null that overrides a default, a
# rationale comment above a key, an inline comment, and mixed quoting.
LIVE_LIKE = """\
defaults:
    media_conversion: optimized
    transcript_lang: en

feeds:
    # retired:
    #     url: "https://www.youtube.com/@retired"
    #     schedule: "0 2 * * *"

    manual-drops:
        schedule: "manual"
        metadata:
            title: "Manual Drops"
            explicit: "yes"

    channel:
        url: "https://www.youtube.com/@channel"
        schedule: "0 4 * * *"
        since: "2025-06-13"
        transcript_lang: null
        metadata:
            category: Technology

    premium:
        url: "https://patreon.com/premium"
        # Each episode is posted as video and audio; keep the video.
        yt_args: "--match-filters \\"vcodec & vcodec != 'none'\\""
        schedule: '0 5 * * *'
        keep_last: 10  # about two weeks
        metadata:
            title: Premium
            podcast_type: "episodic"
"""

FIXTURES = {"live_like": LIVE_LIKE, "example": EXAMPLE_FEEDS}


def changed_lines(before: str, after: str) -> list[str]:
    """Return the removed and added lines between two texts, in diff order."""
    return [
        line
        for line in difflib.unified_diff(
            before.splitlines(), after.splitlines(), lineterm="", n=0
        )
        if line[:1] in "+-" and not line.startswith(("+++", "---"))
    ]


def hunk_count(before: str, after: str) -> int:
    """Return how many separate ranges of lines differ between two texts."""
    return sum(
        line.startswith("@@")
        for line in difflib.unified_diff(
            before.splitlines(), after.splitlines(), lineterm="", n=0
        )
    )


def feeds_of(text: str) -> dict[str, Any]:
    """Return the parsed feeds mapping of config text."""
    return cast(dict[str, Any], yaml.safe_load(text)["feeds"])


def comments_of(text: str) -> list[str]:
    """Return every comment line of config text."""
    return [line for line in text.splitlines() if line.lstrip().startswith("#")]


# --- feed_block ---


def test_feed_block_returns_body_dedented_with_comments():
    """The block is everything under the feed ID line, comments included, at column 0."""
    block = feed_block(LIVE_LIKE, "premium")

    assert block == (
        'url: "https://patreon.com/premium"\n'
        "# Each episode is posted as video and audio; keep the video.\n"
        'yt_args: "--match-filters \\"vcodec & vcodec != \'none\'\\""\n'
        "schedule: '0 5 * * *'\n"
        "keep_last: 10  # about two weeks\n"
        "metadata:\n"
        "    title: Premium\n"
        '    podcast_type: "episodic"\n'
    )


def test_feed_block_unknown_feed_raises():
    """Reading a feed the file does not have is refused."""
    with pytest.raises(YamlEditError):
        feed_block(LIVE_LIKE, "missing")


# --- set_feed_keys ---


def test_set_existing_key_keeps_quote_style_and_everything_else():
    """Setting a double-quoted value rewrites only that line, still double-quoted."""
    after = set_feed_keys(LIVE_LIKE, "channel", {"since": "2025-07-01"}, [])

    assert changed_lines(LIVE_LIKE, after) == [
        '-        since: "2025-06-13"',
        '+        since: "2025-07-01"',
    ]


def test_set_keeps_inline_comment():
    """A value with a comment after it keeps the comment."""
    after = set_feed_keys(LIVE_LIKE, "premium", {"keep_last": 5}, [])

    assert changed_lines(LIVE_LIKE, after) == [
        "-        keep_last: 10  # about two weeks",
        "+        keep_last: 5  # about two weeks",
    ]


@pytest.mark.parametrize(
    ("before", "values", "after"),
    [
        (
            'feeds:\r\n  a:\r\n    "url":  u  # note\r\n',
            {"url": "v"},
            'feeds:\r\n  a:\r\n    "url":  v  # note\r\n',
        ),
        ("feeds:\n  a:\n    url: u", {"url": "v"}, "feeds:\n  a:\n    url: v"),
        (
            "feeds:\n  a:\n    url: u\n    description: |  # original blurb\n"
            "      one\n      two\n",
            {"description": "bye"},
            "feeds:\n  a:\n    url: u\n    description: bye  # original blurb\n",
        ),
        (
            "feeds:\n  a:\n    url: u\n    since:   # later\n",
            {"since": "2025-01-01"},
            "feeds:\n  a:\n    url: u\n    since: '2025-01-01'   # later\n",
        ),
        (
            "feeds:\n  a:\n    url:\n      u  # note\n",
            {"url": "v"},
            "feeds:\n  a:\n    url:\n      v  # note\n",
        ),
        (
            "feeds:\n  a:\n    description: |+\n      one\n\n  b:\n    url: u\n",
            {"description": "bye"},
            "feeds:\n  a:\n    description: bye\n\n  b:\n    url: u\n",
        ),
    ],
)
def test_set_existing_scalar_replaces_only_the_value(
    before: str, values: dict[str, Any], after: str
):
    """Key quoting, spacing, comments and line breaks around a scalar stay as written."""
    assert set_feed_keys(before, "a", values, []) == after


def test_set_new_key_lands_at_end_of_feed_block():
    """A key the feed does not have is added after the feed's last line."""
    after = set_feed_keys(LIVE_LIKE, "channel", {"keep_last": 5}, [])

    assert changed_lines(LIVE_LIKE, after) == ["+        keep_last: 5"]
    assert after.index("keep_last: 5") < after.index("    premium:")
    assert feeds_of(after)["channel"]["keep_last"] == 5


def test_set_dotted_key_reaches_into_metadata():
    """metadata.title sets the title inside the feed's metadata block."""
    after = set_feed_keys(LIVE_LIKE, "channel", {"metadata.title": "Channel"}, [])

    assert changed_lines(LIVE_LIKE, after) == ["+            title: Channel"]
    assert feeds_of(after)["channel"]["metadata"] == {
        "category": "Technology",
        "title": "Channel",
    }


def test_set_dotted_key_creates_metadata_block():
    """A dotted key into a mapping the feed lacks creates the mapping."""
    after = set_feed_keys(
        EXAMPLE_FEEDS, "example_channel", {"metadata.title": "Ex"}, []
    )

    assert changed_lines(EXAMPLE_FEEDS, after) == [
        "+    metadata:",
        "+      title: Ex",
    ]


def test_set_inside_a_null_keeps_its_inline_comment():
    """Turning metadata: null into a mapping keeps the comment on its line."""
    text = "feeds:\n  a:\n    url: u\n    metadata: null  # filled in later\n"

    after = set_feed_keys(text, "a", {"metadata.title": "T"}, [])

    assert after == (
        "feeds:\n  a:\n    url: u\n    metadata:  # filled in later\n      title: T\n"
    )


def test_set_null_writes_explicit_null():
    """A None value writes null rather than removing the key."""
    after = set_feed_keys(LIVE_LIKE, "premium", {"transcript_lang": None}, [])

    assert changed_lines(LIVE_LIKE, after) == ["+        transcript_lang: null"]
    assert "transcript_lang" in feeds_of(after)["premium"]


def test_set_value_needing_quotes_round_trips():
    """A string YAML would read as another type is written quoted."""
    after = set_feed_keys(LIVE_LIKE, "manual-drops", {"metadata.explicit": "no"}, [])

    assert changed_lines(LIVE_LIKE, after) == [
        '-            explicit: "yes"',
        '+            explicit: "no"',
    ]
    after = set_feed_keys(LIVE_LIKE, "channel", {"metadata.explicit": "no"}, [])

    assert feeds_of(after)["channel"]["metadata"]["explicit"] == "no"


def test_set_list_value_writes_block_sequence():
    """A list value becomes a block sequence under the key."""
    after = set_feed_keys(
        LIVE_LIKE, "channel", {"transcript_source_priority": ["auto", "creator"]}, []
    )

    assert feeds_of(after)["channel"]["transcript_source_priority"] == [
        "auto",
        "creator",
    ]
    assert comments_of(after) == comments_of(LIVE_LIKE)


def test_unset_removes_only_the_key_and_leaves_the_comment_above():
    """Comment lines above a key belong to no entry, so an unset never deletes them."""
    after = set_feed_keys(LIVE_LIKE, "premium", {}, ["yt_args"])

    assert changed_lines(LIVE_LIKE, after) == [
        '-        yt_args: "--match-filters \\"vcodec & vcodec != \'none\'\\""',
    ]


def test_unset_null_override_lets_default_apply():
    """Unsetting an explicit null deletes the key instead of writing null."""
    after = set_feed_keys(LIVE_LIKE, "channel", {}, ["transcript_lang"])

    assert changed_lines(LIVE_LIKE, after) == ["-        transcript_lang: null"]
    assert "transcript_lang" not in feeds_of(after)["channel"]


def test_unset_last_metadata_key_removes_metadata_block():
    """An unset that empties a nested mapping removes the mapping's key too."""
    after = set_feed_keys(LIVE_LIKE, "channel", {}, ["metadata.category"])

    assert changed_lines(LIVE_LIKE, after) == [
        "-        metadata:",
        "-            category: Technology",
    ]
    assert "metadata" not in feeds_of(after)["channel"]


def test_set_and_unset_together_change_only_named_keys():
    """One edit can set some keys and unset others."""
    after = set_feed_keys(
        LIVE_LIKE, "premium", {"metadata.title": "Premium!"}, ["keep_last"]
    )

    assert changed_lines(LIVE_LIKE, after) == [
        "-        keep_last: 10  # about two weeks",
        "-            title: Premium",
        "+            title: Premium!",
    ]


def test_unset_missing_key_raises():
    """Unsetting a key the feed does not have is refused."""
    with pytest.raises(YamlEditError):
        set_feed_keys(LIVE_LIKE, "channel", {}, ["keep_last"])


@pytest.mark.parametrize(
    ("values", "unset"),
    [
        ({"metadata": {"title": "x"}, "metadata.title": "y"}, []),
        ({"keep_last": 1}, ["keep_last"]),
        ({}, ["metadata", "metadata.category"]),
    ],
)
def test_overlapping_keys_raise(values: dict[str, Any], unset: list[str]):
    """An edit that names a key twice, or a key and a key inside it, is refused."""
    with pytest.raises(YamlEditError):
        set_feed_keys(LIVE_LIKE, "channel", values, unset)


def test_set_creates_new_feed_after_last_feed():
    """Setting keys on an unknown feed adds the feed, blank-separated like the others."""
    after = set_feed_keys(
        LIVE_LIKE,
        "new-show",
        {"url": "https://www.youtube.com/@new", "schedule": "@daily", "keep_last": 3},
        [],
    )

    assert after.startswith(LIVE_LIKE)
    assert after.removeprefix(LIVE_LIKE) == (
        "\n"
        "    new-show:\n"
        "        url: https://www.youtube.com/@new\n"
        "        schedule: '@daily'\n"
        "        keep_last: 3\n"
    )


def test_unset_on_unknown_feed_raises():
    """There is nothing to unset on a feed the file does not have."""
    with pytest.raises(YamlEditError):
        set_feed_keys(LIVE_LIKE, "missing", {"keep_last": 1}, ["since"])


@pytest.mark.parametrize(
    "text",
    [
        "feeds:\n  base: &b\n    url: u\n    schedule: '@daily'\n  other:\n    <<: *b\n",
        "feeds:\n  other:\n    url: u\n    schedule: '@daily'\n    metadata: {title: T}\n",
    ],
)
def test_set_refuses_anchors_aliases_and_flow_mappings(text: str):
    """Keys inside a feed that uses anchors, aliases or flow mappings are not edited."""
    with pytest.raises(YamlEditError):
        set_feed_keys(text, "other", {"keep_last": 1}, [])


def test_refusal_is_scoped_to_the_target_feed():
    """An anchor in another feed does not block an edit of a plain feed."""
    text = (
        "feeds:\n"
        "  base: &b\n    url: u\n    schedule: '@daily'\n"
        "  plain:\n    url: v\n    schedule: '@daily'\n"
    )

    after = set_feed_keys(text, "plain", {"keep_last": 1}, [])

    assert changed_lines(text, after) == ["+    keep_last: 1"]


def test_set_after_keep_chomped_literal_keeps_its_trailing_blank_lines():
    """A |+ scalar owns the blank lines after it, so a new key goes after them."""
    text = (
        "feeds:\n  a:\n    url: u\n    schedule: '@daily'\n    notes: |+\n      hi\n\n"
    )

    after = set_feed_keys(text, "a", {"keep_last": 3}, [])

    assert after == text + "    keep_last: 3\n"
    assert feeds_of(after)["a"]["notes"] == "hi\n\n"


BLOCK_SCALAR_LAST = (
    "feeds:\n"
    "  a:\n"
    "    url: u\n"
    "    schedule: manual\n"
    "    metadata:\n"
    "      title: T\n"
    "      description: |\n"
    "        intro\n"
    "\n"
    "        # not a comment\n"
    "\n"
    "  b:\n"
    "    url: v\n"
    "    schedule: '@daily'\n"
)


def test_block_scalar_content_that_looks_like_a_comment_stays_in_the_feed():
    """A literal's blank and #-prefixed content lines belong to the feed's block."""
    block = feed_block(BLOCK_SCALAR_LAST, "a")

    assert block.endswith("  description: |\n    intro\n\n    # not a comment\n")
    assert replace_feed_block(BLOCK_SCALAR_LAST, "a", block) == BLOCK_SCALAR_LAST
    assert remove_feed(BLOCK_SCALAR_LAST, "a") == (
        "feeds:\n  b:\n    url: v\n    schedule: '@daily'\n"
    )


# --- replace_feed_block ---


@pytest.mark.parametrize(
    ("fixture", "feed_id"),
    [
        (name, feed_id)
        for name, text in FIXTURES.items()
        for feed_id in cast(dict[str, Any], yaml.safe_load(text)["feeds"])
    ],
)
def test_replacing_a_feed_with_its_own_block_is_byte_identical(
    fixture: str, feed_id: str
):
    """Writing back the block feed_block returned changes no byte of the file."""
    text = FIXTURES[fixture]

    assert replace_feed_block(text, feed_id, feed_block(text, feed_id)) == text


def test_replacing_last_feed_in_file_without_final_newline_is_byte_identical():
    """A file that does not end in a newline stays that way on a no-op write."""
    text = "feeds:\n  a:\n    url: u\n    schedule: '@daily'"

    assert replace_feed_block(text, "a", feed_block(text, "a")) == text


def test_replace_block_reindents_caller_text_to_the_file():
    """A block sent at any indentation lands at the feed's indentation, comments kept."""
    block = (
        "  url: https://example.com/new\n"
        "  # audio is enough for this one\n"
        "  prefer_audio: true\n"
        '  schedule: "0 4 * * *"\n'
    )

    after = replace_feed_block(LIVE_LIKE, "channel", block)

    assert changed_lines(LIVE_LIKE, after) == [
        '-        url: "https://www.youtube.com/@channel"',
        "+        url: https://example.com/new",
        "+        # audio is enough for this one",
        "+        prefer_audio: true",
        '-        since: "2025-06-13"',
        "-        transcript_lang: null",
        "-        metadata:",
        "-            category: Technology",
    ]
    assert feed_block(after, "channel") == (
        "url: https://example.com/new\n"
        "# audio is enough for this one\n"
        "prefer_audio: true\n"
        'schedule: "0 4 * * *"\n'
    )


def test_replace_block_creates_new_feed():
    """A block for an unknown feed adds the feed with the block as written."""
    after = replace_feed_block(
        EXAMPLE_FEEDS, "added", "# why\nurl: https://x.test\nschedule: '@weekly'\n"
    )

    assert after.removeprefix(EXAMPLE_FEEDS) == (
        "\n  added:\n    # why\n    url: https://x.test\n    schedule: '@weekly'\n"
    )


@pytest.mark.parametrize(
    "text",
    [
        "feeds:\n  other:\n    url: u\n    schedule: &s '@daily'\n    max_errors: 4\n",
        "feeds:\n  other:\n    url: u\n    schedule: '@daily'\n    metadata: {title: T}\n",
    ],
)
def test_replace_block_rewrites_feed_with_anchors_or_flow_mappings(text: str):
    """A whole block is the way to edit a feed that set and unset refuse."""
    with pytest.raises(YamlEditError):
        set_feed_keys(text, "other", {"keep_last": 1}, [])

    after = replace_feed_block(text, "other", "url: v\nschedule: '@daily'\n")

    assert feeds_of(after) == {"other": {"url": "v", "schedule": "@daily"}}


@pytest.mark.parametrize("block", ["- a\n- b\n", "just text\n", "a: [\n"])
def test_replace_block_that_is_not_a_mapping_raises(block: str):
    """A block must be a YAML mapping of the feed's keys."""
    with pytest.raises(YamlEditError):
        replace_feed_block(LIVE_LIKE, "channel", block)


# --- remove_feed ---


def test_remove_first_feed_keeps_commented_out_block_above():
    """Removing the first feed leaves the commented-out block before it alone."""
    after = remove_feed(LIVE_LIKE, "manual-drops")

    assert after == LIVE_LIKE.replace(
        "    manual-drops:\n"
        '        schedule: "manual"\n'
        "        metadata:\n"
        '            title: "Manual Drops"\n'
        '            explicit: "yes"\n'
        "\n",
        "",
    )


def test_remove_middle_feed_removes_one_separating_blank_line():
    """The feeds around a removed one stay separated by one blank line."""
    after = remove_feed(LIVE_LIKE, "channel")

    assert '            explicit: "yes"\n\n    premium:\n' in after
    assert feeds_of(after).keys() == {"manual-drops", "premium"}
    assert comments_of(after) == comments_of(LIVE_LIKE)


def test_remove_last_feed_leaves_no_trailing_blank_line():
    """Removing the last feed takes the blank line above it."""
    after = remove_feed(LIVE_LIKE, "premium")

    assert after.endswith("            category: Technology\n")
    assert "# Each episode" not in after


COMMENTED_OUT_NEIGHBOUR = (
    "feeds:\n  a:\n    url: x\n  # parked:\n  #   url: keep-me\n  b:\n    url: y\n"
)


def test_remove_feed_keeps_commented_out_feed_directly_above_it():
    """With no blank line between, a commented-out feed above is still not the feed's."""
    after = remove_feed(COMMENTED_OUT_NEIGHBOUR, "b")

    assert after == "feeds:\n  a:\n    url: x\n  # parked:\n  #   url: keep-me\n"


def test_replace_feed_block_keeps_commented_out_feed_directly_above_it():
    """Replacing a feed's block neither takes nor moves the comment lines above it."""
    after = replace_feed_block(COMMENTED_OUT_NEIGHBOUR, "b", "url: z\n")

    assert after == COMMENTED_OUT_NEIGHBOUR.replace("url: y", "url: z")
    assert feed_block(COMMENTED_OUT_NEIGHBOUR, "b") == "url: y\n"


def test_remove_only_feed_leaves_feeds_key_and_comments():
    """Removing the last remaining feed keeps feeds: and the comments under it."""
    text = "feeds:\n  # old:\n  #   url: x\n\n  only:\n    url: u\n    schedule: '@daily'\n"

    after = remove_feed(text, "only")

    assert after == "feeds:\n  # old:\n  #   url: x\n\n"


def test_remove_last_feed_keeps_commented_out_block_after_it():
    """A commented-out block after the last feed is not part of that feed."""
    text = (
        "feeds:\n"
        "  first:\n    url: u\n    schedule: '@daily'\n\n"
        "  last:\n    url: v\n    schedule: '@daily'\n\n"
        "  # retired:\n"
        "  #     url: w\n"
        "    # schedule: '@daily'\n"
    )

    after = remove_feed(text, "last")

    assert after == (
        "feeds:\n"
        "  first:\n    url: u\n    schedule: '@daily'\n\n"
        "  # retired:\n"
        "  #     url: w\n"
        "    # schedule: '@daily'\n"
    )


def test_edit_through_an_alias_is_refused():
    """Keys reached through an alias would change the aliased mapping too."""
    text = (
        "templates: &all\n"
        "  a:\n    url: u\n    schedule: '@daily'\n"
        "  b:\n    url: v\n    schedule: '@daily'\n"
        "feeds: *all\n"
    )

    with pytest.raises(YamlEditError):
        set_feed_keys(text, "a", {"keep_last": 3}, [])


EDITS_OF_FEED_OTHER: list[Callable[[str], str]] = [
    lambda text: feed_block(text, "other"),
    lambda text: set_feed_keys(text, "other", {"keep_last": 3}, []),
    lambda text: replace_feed_block(text, "other", "url: v\nschedule: '@daily'\n"),
]


@pytest.mark.parametrize("edit", EDITS_OF_FEED_OTHER)
def test_aliased_feed_is_refused(edit: Callable[[str], str]):
    """A feed whose value is an alias of another feed is neither read nor edited."""
    text = (
        "feeds:\n  base: &b\n    url: u\n    schedule: '@daily'\n"
        "  other: *b  # my feed\n"
    )

    with pytest.raises(YamlEditError):
        edit(text)


def test_remove_feed_whose_anchor_another_feed_uses_is_refused():
    """A removal that would leave a dangling alias is refused, not written."""
    text = (
        "feeds:\n  base: &b\n    url: u\n    schedule: '@daily'\n  other:\n    <<: *b\n"
    )

    with pytest.raises(YamlEditError):
        remove_feed(text, "base")


EDITS_OF_FEED_A: list[Callable[[str], str]] = [
    lambda text: set_feed_keys(text, "a", {"keep_last": 1}, []),
    lambda text: remove_feed(text, "a"),
    lambda text: replace_feed_block(text, "a", "url: v\nschedule: manual\n"),
    lambda text: set_section_keys(text, Section.DEFAULTS, {"keep_last": 1}, []),
]


@pytest.mark.parametrize("edit", EDITS_OF_FEED_A)
def test_edit_of_text_with_an_impossible_date_raises(edit: Callable[[str], str]):
    """An unquoted date YAML cannot build is reported as an edit error."""
    text = "feeds:\n  a:\n    url: u\n    schedule: '@daily'\n    since: 2025-13-01\n"

    with pytest.raises(YamlEditError):
        edit(text)


def test_replace_block_with_an_impossible_date_raises():
    """A block holding an unquoted date YAML cannot build is refused."""
    with pytest.raises(YamlEditError):
        replace_feed_block(LIVE_LIKE, "channel", "url: u\nsince: 2025-13-01\n")


def test_document_end_marker_stays_outside_the_last_feed():
    """A file ending in ... keeps the marker last through reads and edits."""
    text = "feeds:\n  a:\n    url: u\n    schedule: '@daily'\n...\n"

    assert feed_block(text, "a") == "url: u\nschedule: '@daily'\n"
    assert set_feed_keys(text, "a", {"keep_last": 1}, []) == (
        "feeds:\n  a:\n    url: u\n    schedule: '@daily'\n    keep_last: 1\n...\n"
    )
    assert set_section_keys(text, Section.DEFAULTS, {"keep_last": 2}, []) == (
        "defaults:\n  keep_last: 2\n\n" + text
    )


def test_remove_feed_after_keep_chomped_scalar_keeps_the_scalar_whole():
    """The blank line a |+ scalar keeps is not the separator before the next feed."""
    text = (
        "feeds:\n"
        "  a:\n    schedule: manual\n    metadata:\n      title: A\n"
        "      description: |+\n        about\n\n"
        "  b:\n    url: v\n    schedule: '@daily'\n"
    )

    after = remove_feed(text, "b")

    assert after == (
        "feeds:\n"
        "  a:\n    schedule: manual\n    metadata:\n      title: A\n"
        "      description: |+\n        about\n\n"
    )


def test_new_feed_after_keep_chomped_scalar_adds_no_blank_line():
    """A separator after a |+ scalar would join its value, so none is added."""
    text = (
        "feeds:\n"
        "  a:\n    url: u\n    schedule: '@daily'\n\n"
        "  b:\n    schedule: manual\n    metadata:\n      title: B\n"
        "      description: |+\n        hi\n"
    )

    after = set_feed_keys(
        text, "c", {"url": "https://x.test", "schedule": "@daily"}, []
    )

    assert after == text + "  c:\n    url: https://x.test\n    schedule: '@daily'\n"


def test_edit_of_text_with_a_recursive_alias_elsewhere_raises():
    """A self-containing value anywhere in the file is refused, not compared."""
    text = (
        "defaults:\n  extra: &r {self: *r}\n"
        "feeds:\n  a:\n    url: u\n    schedule: '@daily'\n"
    )

    with pytest.raises(YamlEditError):
        set_feed_keys(text, "a", {"keep_last": 1}, [])


def test_replace_flow_feed_keeps_the_comment_on_its_id_line():
    """A one-line feed replaced by a block keeps its inline comment."""
    text = "feeds:\n  a: {url: u, schedule: '@daily'}  # keep this feed\n"

    after = replace_feed_block(text, "a", "url: v\nschedule: '@daily'\n")

    assert after == (
        "feeds:\n  a:  # keep this feed\n    url: v\n    schedule: '@daily'\n"
    )


def test_replace_flow_feed_keeps_its_comment_above_an_indented_comment():
    """An indented comment under a one-line feed does not hide its inline comment."""
    text = (
        "feeds:\n"
        "  a: {url: u, schedule: '@daily'}  # keep this feed\n"
        "    # old feed comment\n"
        "  b:\n    url: v\n    schedule: '@daily'\n"
    )

    after = replace_feed_block(text, "a", "url: w\nschedule: '@daily'\n")

    assert after == (
        "feeds:\n"
        "  a:  # keep this feed\n    url: w\n    schedule: '@daily'\n"
        "  b:\n    url: v\n    schedule: '@daily'\n"
    )


def test_feed_block_terminates_on_a_recursive_alias():
    """A feed whose value refers to itself is read without looping."""
    text = "feeds:\n  a: &r\n    url: u\n    x:\n      - *r\n"

    assert feed_block(text, "a") == "&r\n    url: u\n    x:\n      - *r\n"


def test_remove_unknown_feed_raises():
    """Removing a feed the file does not have is refused."""
    with pytest.raises(YamlEditError):
        remove_feed(LIVE_LIKE, "missing")


# --- set_section_keys ---


def test_set_defaults_key():
    """A new defaults key lands at the end of the defaults block."""
    after = set_section_keys(LIVE_LIKE, Section.DEFAULTS, {"keep_last": 20}, [])

    assert changed_lines(LIVE_LIKE, after) == ["+    keep_last: 20"]
    assert after.index("keep_last: 20") < after.index("feeds:")


def test_unset_defaults_key():
    """Unsetting a defaults key removes only that line."""
    after = set_section_keys(LIVE_LIKE, Section.DEFAULTS, {}, ["transcript_lang"])

    assert changed_lines(LIVE_LIKE, after) == ["-    transcript_lang: en"]


def test_set_defaults_creates_block_before_feeds():
    """A file without defaults gets the block above feeds."""
    after = set_section_keys(EXAMPLE_FEEDS, Section.DEFAULTS, {"keep_last": 5}, [])

    assert (
        "# Full reference: docs/configuration.md\n\ndefaults:\n  keep_last: 5\n\nfeeds:\n"
        in after
    )


def test_set_new_setting_goes_above_the_first_section():
    """A file without server settings gets them at the top."""
    after = set_section_keys(LIVE_LIKE, Section.SETTINGS, {"log_level": "DEBUG"}, [])

    assert after == "log_level: DEBUG\n\n" + LIVE_LIKE


def test_set_setting_matches_existing_key_whatever_its_case():
    """log_level edits the LOG_LEVEL key the file already has, in place."""
    text = "LOG_LEVEL: INFO\nbase_url: http://a\n\n" + LIVE_LIKE

    after = set_section_keys(text, Section.SETTINGS, {"log_level": "DEBUG"}, [])

    assert changed_lines(text, after) == ["-LOG_LEVEL: INFO", "+LOG_LEVEL: DEBUG"]
    after = set_section_keys(text, Section.SETTINGS, {"server_port": 9000}, [])

    assert changed_lines(text, after) == ["+server_port: 9000"]
    assert after.index("server_port") < after.index("defaults:")


def test_setting_named_twice_in_different_cases_raises():
    """log_level and LOG_LEVEL in one edit name the same setting."""
    with pytest.raises(YamlEditError):
        set_section_keys(
            LIVE_LIKE, Section.SETTINGS, {"log_level": "DEBUG", "LOG_LEVEL": "INFO"}, []
        )


@pytest.mark.parametrize("key", ["feeds", "DEFAULTS", "a.b"])
def test_setting_keys_that_are_not_settings_raise(key: str):
    """Section edits of settings cannot reach feeds or defaults."""
    with pytest.raises(YamlEditError):
        set_section_keys(LIVE_LIKE, Section.SETTINGS, {key: 1}, [])


# --- generated edits ---

EDIT_VALUES: list[tuple[str, Any]] = [
    ("keep_last", 7),
    ("since", "2024-01-02"),
    ("enabled", False),
    ("transcript_lang", None),
    ("yt_args", "-f 'bv*+ba' --match-filters \"duration > 60\""),
    ("metadata.author", "Someone: with a colon"),
    ("metadata.category", ["Technology", "News"]),
]


@pytest.mark.parametrize(
    ("fixture", "feed_id", "key", "value"),
    [
        (name, feed_id, key, value)
        for name, text in FIXTURES.items()
        for feed_id in cast(dict[str, Any], yaml.safe_load(text)["feeds"])
        for key, value in EDIT_VALUES
    ],
)
def test_generated_set_changes_only_the_named_key(
    fixture: str, feed_id: str, key: str, value: Any
):
    """Every set leaves other feeds, other keys and every comment as they were."""
    text = FIXTURES[fixture]
    before = feeds_of(text)

    after_text = set_feed_keys(text, feed_id, {key: value}, [])
    after = feeds_of(after_text)

    target, *inner = key.split(".")
    if inner:
        assert after[feed_id][target][inner[0]] == value
        before_inner = cast(dict[str, Any], before[feed_id].get(target) or {})
        assert {k: v for k, v in after[feed_id][target].items() if k != inner[0]} == {
            k: v for k, v in before_inner.items() if k != inner[0]
        }
    else:
        assert after[feed_id][target] == value
    assert {k: v for k, v in after[feed_id].items() if k != target} == {
        k: v for k, v in before[feed_id].items() if k != target
    }
    assert {k: v for k, v in after.items() if k != feed_id} == {
        k: v for k, v in before.items() if k != feed_id
    }
    assert comments_of(after_text) == comments_of(text)
    assert hunk_count(text, after_text) <= 1


@pytest.mark.parametrize(
    ("fixture", "feed_id", "key"),
    [
        (name, feed_id, key)
        for name, text in FIXTURES.items()
        for feed_id, block in cast(
            dict[str, Any], yaml.safe_load(text)["feeds"]
        ).items()
        for key in cast(dict[str, Any], block)
    ],
)
def test_generated_unset_removes_only_the_named_key(
    fixture: str, feed_id: str, key: str
):
    """Every unset removes one key and only its lines, keeping every comment."""
    text = FIXTURES[fixture]
    before = feeds_of(text)

    after_text = set_feed_keys(text, feed_id, {}, [key])
    after = feeds_of(after_text)

    assert after[feed_id] == {k: v for k, v in before[feed_id].items() if k != key}
    assert {k: v for k, v in after.items() if k != feed_id} == {
        k: v for k, v in before.items() if k != feed_id
    }
    assert all(line[0] == "-" for line in changed_lines(text, after_text))
    assert hunk_count(text, after_text) == 1
    assert not [c for c in comments_of(after_text) if c not in comments_of(text)]
    assert comments_of(after_text) == comments_of(text)
