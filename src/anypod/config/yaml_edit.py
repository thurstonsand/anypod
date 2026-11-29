"""Splice edits into the text of ``feeds.yaml``.

Each function takes the file's text and returns new text that differs from it
only in the lines the edit has to change, so comments, quoting and layout
elsewhere in the file survive. ``yaml.compose`` gives the line and column of
every key. An entry runs from its key's line to the line before the next key
of the same mapping, but ends at its last line that is not blank or a
comment (or the end of a block scalar's content, which may look like either),
plus any comment lines directly below indented deeper than its key. Comment
lines above a key belong to no entry, so no edit deletes or moves them: a
comment about a feed or a key is written inside its block.

Before returning, every edit parses its result and checks that the data
differs from the data of the original text only where the edit asked, so a
splicing mistake raises ``YamlEditError`` instead of changing the config.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
import copy
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, cast

import yaml
from yaml.events import MappingStartEvent, NodeEvent
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from ..exceptions import OperationRefusedError
from ..validation_sentences import describe_yaml_error

_NULL_TAG = "tag:yaml.org,2002:null"
_NO_WRAP = 2**31 - 1
_DEFAULT_STEP = 2


class YamlEditError(OperationRefusedError):
    """Raised when an edit cannot be spliced into ``feeds.yaml``.

    The message says why and what to send instead.

    Attributes:
        feed_id: The feed the edit targets, or None for an edit of the
            defaults or the server settings.
    """

    def __init__(self, message: str, feed_id: str | None):
        super().__init__(message)
        self.feed_id = feed_id


class Section(StrEnum):
    """A top-level part of ``feeds.yaml`` that ``set_section_keys`` edits."""

    DEFAULTS = "defaults"
    SETTINGS = "settings"


@dataclass(frozen=True)
class _Entry:
    """One key of a block mapping and the lines it occupies.

    Attributes:
        key: The key as parsed.
        value: The key's value node.
        line: The key's line.
        end: The line after the entry's last line.
        column: The key's column.
    """

    key: str
    value: Node
    line: int
    end: int
    column: int

    @property
    def value_end(self) -> int:
        """Return the line after the value's own text, before trailing comments."""
        value = self.value
        if isinstance(value, ScalarNode) and value.style not in ("|", ">"):
            return _mark_line(value.end_mark) + 1
        return self.end

    @property
    def is_empty(self) -> bool:
        """Return whether the key has no value written at all, as in ``feeds:``."""
        value = self.value
        return (
            isinstance(value, ScalarNode)
            and value.tag == _NULL_TAG
            and value.value == ""
        )

    @property
    def aliased(self) -> bool:
        """Return whether the value is an alias of a node written elsewhere."""
        return not self.line <= _mark_line(self.value.start_mark) < self.end

    @property
    def value_below(self) -> bool:
        """Return whether the value starts on a line after the key's own line."""
        return _mark_line(self.value.start_mark) > self.line


@dataclass(frozen=True)
class _Doc:
    """The text of ``feeds.yaml`` with what the splicer needs to edit it.

    Attributes:
        lines: The text split into lines, each keeping its line break.
        root: The entries of the top-level mapping.
        step: How many columns the file indents a nested mapping by.
        end: The line after the document's content, before any ``...``
            document end marker.
        constructs: Lines that hold an anchor, an alias, or the start of a
            flow-style mapping.
        feed_id: The feed the edit targets, for errors.
    """

    lines: list[str]
    root: list[_Entry]
    step: int
    end: int
    constructs: list[int]
    feed_id: str | None

    def children(self, entry: _Entry) -> list[_Entry] | None:
        """Return the entries of ``entry``'s value.

        Args:
            entry: An entry of this document.

        Returns:
            The entries of the value's mapping, an empty list when the key has
            no value written, or None when the value is something other than a
            mapping.

        Raises:
            YamlEditError: If the value is a flow-style mapping, or an alias of
                one written elsewhere.
        """
        value = entry.value
        if isinstance(value, MappingNode):
            if entry.aliased:
                raise YamlEditError(
                    f"'{entry.key}' is an alias of a mapping written elsewhere in "
                    "the file, which the editor cannot change. Write it out in place.",
                    self.feed_id,
                )
            if value.flow_style:
                raise YamlEditError(
                    f"'{entry.key}' is written as a flow-style mapping ({{...}}), "
                    "which the editor cannot change. Rewrite it in block style.",
                    self.feed_id,
                )
            return _entries(value, entry.end, self.lines, self.feed_id)
        if entry.is_empty:
            return []
        return None

    def require_editable(self, entry: _Entry, message: str) -> None:
        """Refuse to edit inside an entry that uses constructs the splicer does not handle.

        Args:
            entry: The entry the edit changes.
            message: The error to raise, naming what to send instead.

        Raises:
            YamlEditError: If an anchor, an alias or a flow-style mapping lies
                within the entry's lines.
        """
        if any(entry.line <= line < entry.end for line in self.constructs):
            raise YamlEditError(message, self.feed_id)


@dataclass(frozen=True)
class _Resolved:
    """How far a key path resolves in a document.

    Attributes:
        chain: The entries found along the path, each with the entries of the
            mapping that holds it.
        entries: The entries of the mapping where the first unresolved key
            belongs.
        blocked: Whether the last entry in ``chain`` has a value other than a
            mapping where the path goes on.
    """

    chain: list[tuple[_Entry, list[_Entry]]]
    entries: list[_Entry]
    blocked: bool


type _Leaf = Callable[[_Doc, str, int, _Entry | None], list[str]]


def _mark_line(mark: Any) -> int:
    """Return the line of a PyYAML mark."""
    return cast(int, mark.line)


def _mark_column(mark: Any) -> int:
    """Return the column of a PyYAML mark."""
    return cast(int, mark.column)


def _compose(text: str) -> Node | None:
    """Compose YAML text into its node graph, or None for an empty document."""
    return cast(Node | None, yaml.compose(text))  # pyright: ignore[reportUnknownMemberType]


def _events(text: str) -> Iterable[object]:
    """Return the parse events of YAML text."""
    return cast(Iterable[object], yaml.parse(text))  # pyright: ignore[reportUnknownMemberType]


def _indent(line: str) -> int:
    """Return the number of spaces a line starts with."""
    return len(line) - len(line.lstrip(" "))


def _is_comment(line: str) -> bool:
    """Return whether a line holds only a comment."""
    return line.lstrip().startswith("#")


def _last_node(node: Node) -> Node:
    """Return the node whose text ends a block-style value."""
    visited: set[int] = set()
    while (
        isinstance(node, MappingNode | SequenceNode)
        and not node.flow_style
        and node.value
        and id(node) not in visited
    ):
        # A recursive alias makes the node graph cyclic.
        visited.add(id(node))
        last = cast(list[Any], node.value)[-1]
        node = last[1] if isinstance(node, MappingNode) else last
    return node


def _is_kept(node: Node, lines: list[str]) -> bool:
    """Return whether a value ends in a keep-chomped (``|+``) block scalar.

    Such a scalar owns every blank line after its content, so a blank line
    inserted after it becomes part of its value.
    """
    node = _last_node(node)
    if not isinstance(node, ScalarNode) or node.style not in ("|", ">"):
        return False
    start = node.start_mark
    return "+" in lines[_mark_line(start)][_mark_column(start) :].split()[0]


def _text_end(node: Node, lines: list[str]) -> int:
    """Return the line after the last line of a value's own text.

    A block scalar's content can hold lines that look like blank lines or
    comments, so its end comes from the parser rather than from the text. Only
    a keep-chomped (``|+``) scalar owns the blank lines after its content.
    """
    kept = _is_kept(node, lines)
    node = _last_node(node)
    end_mark = node.end_mark
    end = _mark_line(end_mark) + (1 if _mark_column(end_mark) else 0)
    if not isinstance(node, ScalarNode) or node.style not in ("|", ">"):
        return max(end, _mark_line(node.start_mark) + 1)
    start = _mark_line(node.start_mark)
    if not kept:
        while end > start + 1 and not lines[end - 1].strip():
            end -= 1
    return end


def _entries(
    node: MappingNode, region_end: int, lines: list[str], feed_id: str | None
) -> list[_Entry]:
    """Return the entries of a block mapping.

    Args:
        node: The mapping.
        region_end: The line after the last line the mapping can occupy.
        lines: The document's lines.
        feed_id: The feed the edit targets, for errors.

    Returns:
        The mapping's entries in file order.

    Raises:
        YamlEditError: If a key is not a scalar.
    """
    pairs = cast(list[tuple[Node, Node]], node.value)
    entries: list[_Entry] = []
    for index, (key_node, value) in enumerate(pairs):
        if not isinstance(key_node, ScalarNode):
            raise YamlEditError(
                "feeds.yaml has a key that is not a plain value, which the editor "
                "cannot handle.",
                feed_id,
            )
        line = _mark_line(key_node.start_mark)
        column = _mark_column(key_node.start_mark)
        region = (
            _mark_line(pairs[index + 1][0].start_mark)
            if index + 1 < len(pairs)
            else region_end
        )
        end = line + 1
        for candidate in range(line + 1, region):
            if lines[candidate].strip() and not _is_comment(lines[candidate]):
                end = candidate + 1
        end = max(end, min(region, _text_end(value, lines)))
        while end < region and _is_comment(lines[end]) and _indent(lines[end]) > column:
            end += 1
        entries.append(_Entry(cast(str, key_node.value), value, line, end, column))
    return entries


def _indent_step(root: list[_Entry]) -> int:
    """Return how many columns the file indents a nested mapping by."""
    for entry in root:
        value = entry.value
        if isinstance(value, MappingNode) and not value.flow_style and value.value:
            first_key = cast(list[tuple[Node, Node]], value.value)[0][0]
            return _mark_column(first_key.start_mark) - entry.column
    return _DEFAULT_STEP


def _parse(text: str, feed_id: str | None) -> _Doc:
    """Parse ``feeds.yaml`` text for editing.

    Args:
        text: The file's text.
        feed_id: The feed the edit targets, for errors.

    Returns:
        The parsed document.

    Raises:
        YamlEditError: If the text is not YAML or its top level is not a
            block-style mapping.
    """
    try:
        node = _compose(text)
        constructs = [
            _mark_line(event.start_mark)
            for event in _events(text)
            if (isinstance(event, NodeEvent) and event.anchor is not None)
            or (isinstance(event, MappingStartEvent) and event.flow_style)
        ]
    except yaml.YAMLError as e:
        raise YamlEditError(
            "feeds.yaml is not valid YAML, so it cannot be edited by key: "
            f"{describe_yaml_error(e)}",
            feed_id,
        ) from e
    lines = text.splitlines(keepends=True)
    end = len(lines)
    if node is None:
        root: list[_Entry] = []
    elif isinstance(node, MappingNode) and not node.flow_style:
        end_mark = node.end_mark
        end = min(end, _mark_line(end_mark) + (1 if _mark_column(end_mark) else 0))
        root = _entries(node, end, lines, feed_id)
    else:
        raise YamlEditError(
            "The top level of feeds.yaml must be a block-style mapping.", feed_id
        )
    return _Doc(lines, root, _indent_step(root), end, constructs, feed_id)


def _find(entries: list[_Entry], key: str, feed_id: str | None) -> _Entry | None:
    """Return the entry for ``key``, or None when the mapping has no such key.

    Raises:
        YamlEditError: If the mapping has the key more than once.
    """
    matches = [entry for entry in entries if entry.key == key]
    if len(matches) > 1:
        raise YamlEditError(
            f"feeds.yaml has the key '{key}' more than once in the same mapping. "
            "Remove the duplicate first.",
            feed_id,
        )
    return matches[0] if matches else None


def _resolve(doc: _Doc, path: Sequence[str]) -> _Resolved:
    """Follow a key path from the top of the document as far as it exists."""
    chain: list[tuple[_Entry, list[_Entry]]] = []
    entries = doc.root
    for depth, key in enumerate(path):
        entry = _find(entries, key, doc.feed_id)
        if entry is None:
            return _Resolved(chain, entries, blocked=False)
        chain.append((entry, entries))
        if depth + 1 == len(path):
            break
        children = doc.children(entry)
        if children is None:
            return _Resolved(chain, entries, blocked=True)
        entries = children
    return _Resolved(chain, entries, blocked=False)


def _join(*parts: Sequence[str]) -> str:
    """Join runs of lines, ending a line with a line break when another follows."""
    out: list[str] = []
    for part in parts:
        for line in part:
            if out and not out[-1].endswith("\n"):
                out[-1] += "\n"
            out.append(line)
    return "".join(out)


def _margin(lines: Sequence[str]) -> int:
    """Return the smallest indentation of the non-blank lines."""
    return min((_indent(line) for line in lines if line.strip()), default=0)


def _shift(lines: Sequence[str], delta: int) -> list[str]:
    """Indent non-blank lines by ``delta`` columns, or dedent them when negative."""
    if delta >= 0:
        return [" " * delta + line if line.strip() else line for line in lines]
    return [
        line[min(-delta, _indent(line)) :] if line.strip() else line for line in lines
    ]


def _scalar(value: Any, style: str | None) -> str:
    """Render one value as a YAML scalar, in ``style`` when given."""
    dumped = yaml.safe_dump(
        value, default_style=style, width=_NO_WRAP, allow_unicode=True
    )
    return dumped.removesuffix("\n").removesuffix("\n...")


def _inline_comment(doc: _Doc, entry: _Entry) -> str:
    """Return the comment after a one-line entry's value, with its spacing."""
    value_end = entry.value.end_mark
    if _mark_line(value_end) != entry.line:
        return ""
    rest = doc.lines[entry.line][_mark_column(value_end) :].rstrip("\r\n")
    return rest if rest.strip().startswith("#") else ""


def _splice_scalar(doc: _Doc, entry: _Entry, value: Any) -> list[str]:
    """Return the lines of ``entry`` with its scalar value's own text replaced.

    The key, the spacing around the value, the comment after it and the line
    break stay as written. A string that replaces a quoted string keeps its
    quote style, and the new value is always one line. A block scalar's
    header is replaced, keeping the comment after its indicator, and its
    content lines are removed.
    """
    old = cast(ScalarNode, entry.value)
    lines = doc.lines
    style = old.style if isinstance(value, str) and old.style in ('"', "'") else None
    scalar = _scalar(value, style)
    if "\n" in scalar:
        scalar = _scalar(value, '"')
    start, end = old.start_mark, old.end_mark
    head, at = lines[entry.line : _mark_line(start)], _mark_column(start)
    line = lines[_mark_line(start)]
    if old.style in ("|", ">"):
        indicator = line[at:].split()[0]
        tail = line[at + len(indicator) :]
        tail = tail if tail.strip() else tail.lstrip(" \t")
        content_end = _text_end(old, lines)
        # A |+ scalar's trailing blank lines become layout once it is gone.
        while (
            content_end > _mark_line(start) + 1 and not lines[content_end - 1].strip()
        ):
            content_end -= 1
        return [*head, line[:at] + scalar + tail, *lines[content_end : entry.end]]
    if entry.is_empty:
        scalar = " " + scalar
    return [*head, line[:at] + scalar + lines[_mark_line(end)][_mark_column(end) :]]


def _value_leaf(value: Any) -> _Leaf:
    """Return a leaf that writes ``key: value``.

    An existing scalar has only its own text replaced. A new key, or a value
    that is not a scalar before or after, is written as a whole entry.
    """

    def leaf(doc: _Doc, key: str, column: int, existing: _Entry | None) -> list[str]:
        if (
            existing is not None
            and isinstance(existing.value, ScalarNode)
            and not isinstance(value, dict | list)
        ):
            return _splice_scalar(doc, existing, value)
        dumped = yaml.safe_dump(
            {key: value},
            default_flow_style=False,
            sort_keys=False,
            allow_unicode=True,
            width=_NO_WRAP,
            indent=doc.step,
        )
        return [" " * column + line for line in dumped.splitlines(keepends=True)]

    return leaf


def _block_leaf(block: str, feed_id: str) -> _Leaf:
    """Return a leaf that writes ``key:`` followed by ``block`` as its body.

    Raises:
        YamlEditError: If ``block`` is not a YAML mapping.
    """
    body = block.splitlines(keepends=True)
    body = _shift(body, -_margin(body))
    try:
        node = _compose("".join(body))
    except yaml.YAMLError as e:
        raise YamlEditError(
            f"yaml is not valid YAML: {describe_yaml_error(e)}", feed_id
        ) from e
    if not isinstance(node, MappingNode):
        raise YamlEditError(
            "yaml must be a mapping of the feed's keys, without the feed ID line.",
            feed_id,
        )
    block_column = _mark_column(node.start_mark)

    def leaf(doc: _Doc, key: str, column: int, existing: _Entry | None) -> list[str]:
        target = column + doc.step
        head = [f"{' ' * column}{_scalar(key, None)}:\n"]
        if existing is not None:
            head = [
                f"{' ' * column}{_scalar(key, None)}:{_inline_comment(doc, existing)}\n"
            ]
            old = existing.value
            if isinstance(old, MappingNode) and not old.flow_style and old.value:
                first_key = cast(list[tuple[Node, Node]], old.value)[0][0]
                target = _mark_column(first_key.start_mark)
            if existing.is_empty or existing.value_below:
                head = [doc.lines[existing.line]]
        return head + _shift(body, target - block_column)

    return leaf


def _render_path(doc: _Doc, keys: Sequence[str], column: int, leaf: _Leaf) -> list[str]:
    """Render nested keys that do not exist yet, with ``leaf`` writing the last."""
    lines: list[str] = []
    for key in keys[:-1]:
        lines.append(f"{' ' * column}{_scalar(key, None)}:\n")
        column += doc.step
    return lines + leaf(doc, keys[-1], column, None)


def _insert(
    doc: _Doc, parent: _Entry | None, entries: list[_Entry], key: str, new: list[str]
) -> str:
    """Insert a new entry into a mapping.

    A nested entry goes after the last line of its parent, with a blank line
    first when the mapping's entries are separated by blank lines or the line
    above is a comment that would otherwise read as the new entry's, unless the
    entry above ends in a ``|+`` scalar that would take the blank line. A top-level
    ``defaults`` goes before ``feeds``, a server setting after the other
    settings or at the top, and ``feeds`` at the end.
    """
    lines = doc.lines
    if parent is not None:
        at = parent.end
        separated = len(entries) >= 2 and any(
            not lines[i].strip() for i in range(entries[-2].end, entries[-1].line)
        )
        wanted = separated or _is_comment(lines[at - 1])
        kept = bool(entries) and _is_kept(entries[-1].value, lines)
        blank = ["\n"] if wanted and not kept else []
        return _join(lines[:at], blank, new, lines[at:])

    feeds = _find(entries, "feeds", doc.feed_id)
    settings = [entry for entry in entries if entry.key not in ("feeds", "defaults")]
    if key == "defaults" and feeds is not None:
        return _join(lines[: feeds.line], new, ["\n"], lines[feeds.line :])
    if key not in ("feeds", "defaults") and settings:
        at = settings[-1].end
        return _join(lines[:at], new, lines[at:])
    if key not in ("feeds", "defaults") and entries:
        at = entries[0].line
        return _join(lines[:at], new, ["\n"], lines[at:])
    content = lines[: doc.end]
    wanted = any(line.strip() for line in content)
    kept = bool(entries) and _is_kept(entries[-1].value, lines)
    blank = ["\n"] if wanted and not kept else []
    return _join(content, blank, new, lines[doc.end :])


def _set_path(text: str, path: Sequence[str], leaf: _Leaf, feed_id: str | None) -> str:
    """Write the entry at ``path``, creating the mappings above it as needed.

    Args:
        text: The file's text.
        path: Keys from the top of the file to the entry.
        leaf: Renders the entry's lines.
        feed_id: The feed the edit targets, for errors.

    Returns:
        The new text.
    """
    doc = _parse(text, feed_id)
    resolved = _resolve(doc, path)
    lines = doc.lines
    depth = len(resolved.chain)
    if depth == len(path):
        entry = resolved.chain[-1][0]
        new = leaf(doc, entry.key, entry.column, entry)
        return _join(lines[: entry.line], new, lines[entry.value_end :])
    if resolved.blocked:
        entry = resolved.chain[-1][0]
        new = _render_path(doc, [entry.key, *path[depth:]], entry.column, leaf)
        new[0] = new[0].removesuffix("\n") + _inline_comment(doc, entry) + "\n"
        return _join(lines[: entry.line], new, lines[entry.value_end :])
    parent = resolved.chain[-1][0] if resolved.chain else None
    if resolved.entries:
        column = resolved.entries[0].column
    else:
        column = 0 if parent is None else parent.column + doc.step
    new = _render_path(doc, path[depth:], column, leaf)
    return _insert(doc, parent, resolved.entries, path[depth], new)


def _unset_path(
    text: str, path: Sequence[str], keep: int, missing: str, feed_id: str | None
) -> str:
    """Remove the entry at ``path``.

    A mapping that the removal empties is removed as well, up to the mapping
    at depth ``keep``, which is left with no value instead.

    Args:
        text: The file's text.
        path: Keys from the top of the file to the entry.
        keep: Depth of the shallowest key the removal may take out.
        missing: The error message when the entry does not exist.
        feed_id: The feed the edit targets, for errors.

    Returns:
        The new text.

    Raises:
        YamlEditError: If the entry does not exist.
    """
    doc = _parse(text, feed_id)
    resolved = _resolve(doc, path)
    if len(resolved.chain) < len(path):
        raise YamlEditError(missing, feed_id)
    index = len(path) - 1
    while index > keep and len(resolved.chain[index][1]) == 1:
        index -= 1
    entry, siblings = resolved.chain[index]
    lines = doc.lines
    start, end = entry.line, entry.end
    position = next(i for i, sibling in enumerate(siblings) if sibling is entry)
    if position + 1 < len(siblings) and end < len(lines) and not lines[end].strip():
        end += 1
    elif (
        position > 0
        and siblings[position - 1].end < start
        and not lines[start - 1].strip()
    ):
        start -= 1
    return _join(lines[:start], lines[end:])


def has_cycle(data: Any) -> bool:
    """Return whether parsed YAML contains itself, through a recursive alias.

    Args:
        data: Data parsed from YAML.

    Returns:
        Whether a mapping or list in ``data`` contains itself.
    """
    stack: list[tuple[Any, frozenset[int]]] = [(data, frozenset[int]())]
    while stack:
        node, ancestors = stack.pop()
        identity = id(cast(object, node))
        if isinstance(node, dict):
            children = list(cast(dict[Any, Any], node).values())
        elif isinstance(node, list):
            children = list(cast(list[Any], node))
        else:
            continue
        if identity in ancestors:
            return True
        inside = ancestors | {identity}
        stack.extend((child, inside) for child in children)
    return False


def _construct(text: str, what: str, feed_id: str | None) -> Any:
    """Return the data of YAML text.

    Raises:
        YamlEditError: If the text is not YAML or holds a value YAML cannot
            build, such as the unquoted date ``2026-13-01``.
    """
    try:
        data = yaml.safe_load(text)
    # PyYAML raises a plain ValueError for an impossible date or time.
    except (yaml.YAMLError, ValueError) as e:
        raise YamlEditError(f"{what}: {describe_yaml_error(e)}", feed_id) from e
    if has_cycle(data):
        raise YamlEditError(
            f"{what}: a YAML alias refers to the mapping that contains it.", feed_id
        )
    return data


def _load(text: str, feed_id: str | None) -> dict[str, Any]:
    """Return the data of ``feeds.yaml`` text, with an empty file as no keys.

    Raises:
        YamlEditError: If the text cannot be loaded.
    """
    data = _construct(text, "feeds.yaml cannot be loaded", feed_id)
    return {} if data is None else cast(dict[str, Any], data)


def _expect_set(data: dict[str, Any], path: Sequence[str], value: Any) -> None:
    """Apply a set to parsed data the way the splice applies it to text.

    Each mapping along the path is copied first, so a mapping that YAML shares
    through an alias changes only here, and a splice that changed it
    everywhere fails the check.
    """
    node = data
    for key in path[:-1]:
        child = node.get(key)
        child = dict(cast(dict[str, Any], child)) if isinstance(child, dict) else {}
        node[key] = child
        node = child
    node[path[-1]] = value


def _expect_unset(data: dict[str, Any], path: Sequence[str], keep: int) -> None:
    """Apply an unset to parsed data the way the splice applies it to text.

    Mappings along the path are copied first, as in ``_expect_set``.
    """
    nodes = [data]
    for key in path[:-1]:
        child = dict(cast(dict[str, Any], nodes[-1][key]))
        nodes[-1][key] = child
        nodes.append(child)
    del nodes[-1][path[-1]]
    depth = len(path) - 1
    while depth > keep and not nodes[depth]:
        del nodes[depth - 1][path[depth - 1]]
        depth -= 1
    if depth > 0 and not nodes[depth]:
        nodes[depth - 1][path[depth - 1]] = None


def _checked(candidate: str, expected: dict[str, Any], feed_id: str | None) -> str:
    """Return ``candidate`` once its data matches what the edit asked for.

    Raises:
        YamlEditError: If the candidate does not parse, or its data differs
            from ``expected``.
    """
    data = _construct(
        candidate,
        "The edit would leave feeds.yaml unparseable, so it was not made",
        feed_id,
    )
    actual = {} if data is None else cast(dict[str, Any], data)
    if actual != expected:
        raise YamlEditError(
            "The edit would change feeds.yaml beyond the keys it names, so it was "
            "not made.",
            feed_id,
        )
    return candidate


def _split(key: str, feed_id: str | None) -> list[str]:
    """Split a dotted key into its path.

    Raises:
        YamlEditError: If a part of the key is empty.
    """
    parts = key.split(".")
    if not all(parts):
        raise YamlEditError(f"'{key}' is not a valid key.", feed_id)
    return parts


def _require_disjoint(
    values: Mapping[str, Any], unset: Sequence[str], feed_id: str | None
) -> None:
    """Refuse an edit that names one key twice, or a key and a key inside it.

    Raises:
        YamlEditError: If two of the keys overlap.
    """
    paths = [_split(key, feed_id) for key in [*values, *unset]]
    for index, first in enumerate(paths):
        for second in paths[index + 1 :]:
            shorter = min(len(first), len(second))
            if first[:shorter] == second[:shorter]:
                raise YamlEditError(
                    f"'{'.'.join(first)}' and '{'.'.join(second)}' overlap. "
                    "Name each key once.",
                    feed_id,
                )


def _feed(doc: _Doc, feed_id: str) -> _Entry | None:
    """Return a feed's entry, or None when the file has no such feed.

    Raises:
        YamlEditError: If the feed is an alias of a mapping written elsewhere.
    """
    resolved = _resolve(doc, ["feeds", feed_id])
    if len(resolved.chain) < 2:
        return None
    entry = resolved.chain[1][0]
    if entry.aliased:
        raise YamlEditError(
            f"Feed '{feed_id}' is a YAML alias of a mapping written elsewhere in "
            "feeds.yaml, which the editor cannot read or change. Replace the whole "
            "file to write the feed out in place.",
            feed_id,
        )
    return entry


def feed_block(text: str, feed_id: str) -> str:
    """Return a feed's block, in the form ``replace_feed_block`` accepts.

    The block is everything under the feed's ID line, comments included,
    dedented to column 0.

    Args:
        text: The text of ``feeds.yaml``.
        feed_id: The feed to read.

    Returns:
        The feed's block.

    Raises:
        YamlEditError: If the text is not YAML, it has no such feed, or the
            feed is an alias.
    """
    doc = _parse(text, feed_id)
    entry = _feed(doc, feed_id)
    if entry is None:
        raise YamlEditError(f"No feed '{feed_id}' in feeds.yaml.", feed_id)
    lines = doc.lines
    if entry.is_empty or entry.value_below:
        body = lines[entry.line + 1 : entry.end]
    else:
        start = _mark_column(entry.value.start_mark)
        body = [lines[entry.line][start:], *lines[entry.line + 1 : entry.end]]
    return _join(_shift(body, -_margin(body)))


def set_feed_keys(
    text: str, feed_id: str, values: Mapping[str, Any], unset: Sequence[str]
) -> str:
    """Set and unset keys in a feed's block, creating the feed when it is new.

    A dotted key such as ``metadata.title`` reaches into a nested mapping. A
    ``None`` value writes an explicit ``null``, which overrides a default;
    ``unset`` deletes the key so the default applies, and also deletes a
    nested mapping it leaves empty. Everything else in the block stays as
    written.

    Args:
        text: The text of ``feeds.yaml``.
        feed_id: The feed to edit.
        values: Keys to set, with the values to write.
        unset: Keys to delete.

    Returns:
        The new text.

    Raises:
        YamlEditError: If the keys overlap, an unset key is missing, the feed
            uses anchors, aliases or flow-style mappings, or the result would
            differ from the edit.
    """
    _require_disjoint(values, unset, feed_id)
    doc = _parse(text, feed_id)
    entry = _feed(doc, feed_id)
    if entry is not None:
        doc.require_editable(
            entry,
            f"Feed '{feed_id}' uses YAML anchors, aliases or flow-style mappings, "
            "which set and unset cannot edit. Send the feed's whole block as yaml "
            "instead.",
        )
    elif unset:
        raise YamlEditError(
            f"No feed '{feed_id}' in feeds.yaml, so there is nothing to unset.",
            feed_id,
        )
    expected = _load(text, feed_id)
    for key, value in values.items():
        path = ["feeds", feed_id, *_split(key, feed_id)]
        text = _set_path(text, path, _value_leaf(copy.deepcopy(value)), feed_id)
        _expect_set(expected, path, copy.deepcopy(value))
    for key in unset:
        path = ["feeds", feed_id, *_split(key, feed_id)]
        text = _unset_path(
            text, path, 2, f"Feed '{feed_id}' has no '{key}' to unset.", feed_id
        )
        _expect_unset(expected, path, 2)
    return _checked(text, expected, feed_id)


def replace_feed_block(text: str, feed_id: str, block: str) -> str:
    """Replace a feed's whole block, or add the feed when it is new.

    The feed's ID line and the comments above it stay; everything under the
    ID line is replaced by ``block``, comments included, re-indented to the
    feed's indentation.

    Args:
        text: The text of ``feeds.yaml``.
        feed_id: The feed to write.
        block: The feed's keys as YAML, without the feed ID line.

    Returns:
        The new text.

    Raises:
        YamlEditError: If ``block`` is not a YAML mapping, the feed is an alias,
            or the result would differ from the edit.
    """
    _feed(_parse(text, feed_id), feed_id)
    leaf = _block_leaf(block, feed_id)
    expected = _load(text, feed_id)
    path = ["feeds", feed_id]
    candidate = _set_path(text, path, leaf, feed_id)
    _expect_set(expected, path, _construct(block, "yaml is not valid YAML", feed_id))
    return _checked(candidate, expected, feed_id)


def remove_feed(text: str, feed_id: str) -> str:
    """Remove a feed's block, from its ID line to the end of its mapping.

    Comment lines above the ID line, such as a commented-out feed, stay, and
    so do comments under ``feeds:`` when the last feed goes, which leaves
    ``feeds:`` with no value.

    Args:
        text: The text of ``feeds.yaml``.
        feed_id: The feed to remove.

    Returns:
        The new text.

    Raises:
        YamlEditError: If there is no such feed, or the result would differ
            from the edit.
    """
    path = ["feeds", feed_id]
    candidate = _unset_path(
        text, path, 1, f"No feed '{feed_id}' in feeds.yaml.", feed_id
    )
    expected = _load(text, feed_id)
    _expect_unset(expected, path, 1)
    return _checked(candidate, expected, feed_id)


def set_section_keys(
    text: str, section: Section, values: Mapping[str, Any], unset: Sequence[str]
) -> str:
    """Set and unset keys in the ``defaults`` block or the top-level settings.

    Keys and values behave as in ``set_feed_keys``. A server setting is
    matched whatever its case, so ``log_level`` edits a ``LOG_LEVEL`` key the
    file already has; settings take no dotted keys.

    Args:
        text: The text of ``feeds.yaml``.
        section: Which part of the file to edit.
        values: Keys to set, with the values to write.
        unset: Keys to delete.

    Returns:
        The new text.

    Raises:
        YamlEditError: If the keys overlap, an unset key is missing, a setting
            key names ``feeds`` or ``defaults`` or is dotted, the edited lines use
            anchors, aliases or flow-style mappings, or the result would differ
            from the edit.
    """
    _require_disjoint(values, unset, None)
    doc = _parse(text, None)
    refusal = (
        f"The {section} section uses YAML anchors, aliases or flow-style "
        "mappings, which set and unset cannot edit. Replace the whole file instead."
    )
    paths: dict[str, list[str]] = {}
    if section is Section.DEFAULTS:
        prefix = ["defaults"]
        defaults = _find(doc.root, "defaults", None)
        if defaults is not None:
            doc.require_editable(defaults, refusal)
        for key in [*values, *unset]:
            paths[key] = [*prefix, *_split(key, None)]
    else:
        prefix: list[str] = []
        named = [key.lower() for key in [*values, *unset]]
        if len(set(named)) < len(named):
            raise YamlEditError(
                "The edit names one setting more than once, in different cases. "
                "Name each setting once.",
                None,
            )
        for key in [*values, *unset]:
            if "." in key or key.lower() in ("feeds", "defaults"):
                raise YamlEditError(f"'{key}' is not a server setting.", None)
            existing = [entry for entry in doc.root if entry.key.lower() == key.lower()]
            if len(existing) > 1:
                raise YamlEditError(
                    f"feeds.yaml sets '{key}' more than once. Remove the duplicate "
                    "first.",
                    None,
                )
            for entry in existing:
                doc.require_editable(entry, refusal)
            paths[key] = [existing[0].key if existing else key]

    expected = _load(text, None)
    for key, value in values.items():
        text = _set_path(text, paths[key], _value_leaf(copy.deepcopy(value)), None)
        _expect_set(expected, paths[key], copy.deepcopy(value))
    for key in unset:
        text = _unset_path(
            text,
            paths[key],
            len(prefix),
            f"The {section} section has no '{key}' to unset.",
            None,
        )
        _expect_unset(expected, paths[key], len(prefix))
    return _checked(text, expected, None)
