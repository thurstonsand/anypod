"""What a search for words in transcripts asks for, read from the caller's text.

Every word must appear, and a word also matches longer words that start
with it. ``"an exact phrase"`` matches those words in that order, ``OR``
between two of them accepts either, and ``-word`` excludes episodes that
say it. Nothing else is syntax: any other punctuation separates words, the
way the index splits them, so plain language never reaches SQLite's full-text
query parser as anything but words.
"""

from dataclasses import dataclass
import re
import unicodedata

_WORD = re.compile(r"[^\W_]+")
_QUERY_PART = re.compile(r'(-?)"([^"]*)"?|\S+')


def words_of(text: str) -> list[str]:
    """Split text into lowercase words, as the index's tokenizer does.

    Args:
        text: Any text.

    Returns:
        Its words: runs of letters and digits, without diacritics, lowercased.
    """
    decomposed = unicodedata.normalize("NFKD", text)
    stripped = "".join(c for c in decomposed if not unicodedata.combining(c))
    return _WORD.findall(stripped.lower())


@dataclass(frozen=True, slots=True)
class Term:
    """Words that must appear in this order.

    Attributes:
        words: The words.
        prefix: Whether the last word also matches longer words that start
            with it.
    """

    words: tuple[str, ...]
    prefix: bool

    def fts(self) -> str:
        """Write the term as an FTS5 phrase."""
        return f'"{" ".join(self.words)}"' + ("*" if self.prefix else "")

    def occurrences(self, words: list[str]) -> list[int]:
        """Find where the term appears in a sequence of words.

        Args:
            words: The words to look in, as ``words_of`` splits them.

        Returns:
            The position of the term's first word at each place it appears.
        """
        *leading, last = self.words
        found: list[int] = []
        for i in range(len(words) - len(self.words) + 1):
            if words[i : i + len(leading)] != leading:
                continue
            candidate = words[i + len(leading)]
            if candidate == last or (self.prefix and candidate.startswith(last)):
                found.append(i)
        return found


type Requirement = tuple[Term, ...]
"""Terms of which at least one must appear."""


@dataclass(frozen=True, slots=True)
class SearchQuery:
    """A search: what must appear, and what must not.

    Attributes:
        required: Each requirement must be met.
        excluded: No episode that has one of these matches.
    """

    required: tuple[Requirement, ...]
    excluded: tuple[Term, ...]

    def all_of(self) -> str:
        """Write the FTS5 query that matches text meeting every requirement."""
        return " AND ".join(
            f"({' OR '.join(term.fts() for term in requirement)})"
            for requirement in self.required
        )

    def any_of(self) -> str:
        """Write the FTS5 query that matches text meeting any requirement."""
        return " OR ".join(
            term.fts() for requirement in self.required for term in requirement
        )

    def without_excluded(self) -> str:
        """Write the FTS5 query for every requirement and none of the exclusions."""
        if not self.excluded:
            return self.all_of()
        excluded = " OR ".join(term.fts() for term in self.excluded)
        return f"({self.all_of()}) NOT ({excluded})"

    def matches(self, words: list[str]) -> list[tuple[int, int, int]]:
        """Find every place a requirement is met in a sequence of words.

        Args:
            words: The words to look in, as ``words_of`` splits them.

        Returns:
            Each place as the requirement's position in ``required``, and the
            first and last position of the words that meet it.
        """
        return [
            (index, start, start + len(term.words) - 1)
            for index, requirement in enumerate(self.required)
            for term in requirement
            for start in term.occurrences(words)
        ]


def parse_query(text: str) -> SearchQuery:
    """Read a caller's search text.

    Args:
        text: Words, ``"phrases"``, ``OR`` between two of them, and ``-word``.

    Returns:
        The search. It has no requirements when the text has no words.
    """
    required: list[Requirement] = []
    excluded: list[Term] = []
    joining = False
    for part in _QUERY_PART.finditer(text):
        quoted = part.group(2)
        if quoted is not None:
            negated = part.group(1) == "-"
            words = words_of(quoted)
            prefix = False
        else:
            token = part.group(0)
            if token == "OR":
                joining = bool(required)
                continue
            negated = token.startswith("-")
            words = words_of(token)
            # A word the index splits in two, such as "don't", is matched exactly.
            prefix = len(words) == 1
        if not words:
            continue
        term = Term(tuple(words), prefix)
        if negated:
            excluded.append(term)
        elif joining:
            required[-1] = (*required[-1], term)
        else:
            required.append((term,))
        joining = False
    return SearchQuery(tuple(required), tuple(excluded))
