"""Build voice prints for tests."""

from anypod.transcripts.raw import VOICEPRINT_VALUES


def voiceprint(*head: float) -> list[float]:
    """Return a voice print of the right size that starts with ``head`` and is 0 after.

    Args:
        head: Its first values.

    Returns:
        The print.
    """
    return [*head, *[0.0] * (VOICEPRINT_VALUES - len(head))]
