"""Tests for the sentences that describe errors in Anypod's own words."""

import pytest
from yaml.error import Mark, MarkedYAMLError

from anypod.validation_sentences import describe_yaml_error


def _mark(line: int, column: int) -> Mark:
    return Mark("<unicode string>", 0, line, column, "", 0)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            MarkedYAMLError(
                context="while parsing a block",
                context_mark=_mark(1, 9),
                problem="expected a key",
                problem_mark=_mark(2, 0),
            ),
            "expected a key at line 3, column 1 "
            "(while parsing a block from line 2, column 10).",
        ),
        (
            MarkedYAMLError(problem="a tab is here", problem_mark=_mark(0, 4)),
            "a tab is here at line 1, column 5.",
        ),
        (
            ValueError("month is 13"),
            "it holds a date or time that does not exist (month is 13).",
        ),
    ],
)
def test_describe_yaml_error_names_the_place_from_line_one(
    error: Exception, expected: str
) -> None:
    """A parse error is placed by line and column counted from 1, without PyYAML's excerpt."""
    assert describe_yaml_error(error) == expected
