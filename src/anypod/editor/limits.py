"""The limits that stop an editor run, kept apart so the history's sentences can name them."""

from enum import StrEnum

PART_REQUEST_LIMIT = 10
"""The most requests the model is sent for one part, or for the corrections run's closing sentence.

The chapters run counts them from one ``next_part`` to the next.
"""

EARLY_REPLY_LIMIT = 3
"""How many replies in a row before the transcript has ended stop a chapters run."""


class Stop(StrEnum):
    """Why a run was stopped before its closing sentence."""

    REQUEST_LIMIT = "request_limit"
    """A part took ``PART_REQUEST_LIMIT`` requests."""
    EARLY_REPLIES = "early_replies"
    """The model replied ``EARLY_REPLY_LIMIT`` times in a row before the end."""
