"""Tests for the sentences that describe errors in Anypod's own words."""

import pytest
import yaml

from anypod.validation_sentences import describe_yaml_error


@pytest.mark.unit
@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            "feeds:\n  local: [unclosed\n",
            "expected ',' or ']', but got '<stream end>' at line 3, column 1 "
            "(while parsing a flow sequence from line 2, column 10).",
        ),
        ("a: b: c\n", "mapping values are not allowed here at line 1, column 5."),
        (
            "since: 2026-13-01\n",
            "it holds a date or time that does not exist "
            "(month must be in 1..12, not 13).",
        ),
    ],
)
def test_describe_yaml_error_names_the_place_from_line_one(
    text: str, expected: str
) -> None:
    """A parse error is placed by line and column counted from 1, without PyYAML's excerpt."""
    with pytest.raises((yaml.YAMLError, ValueError)) as caught:
        yaml.safe_load(text)

    assert describe_yaml_error(caught.value) == expected
