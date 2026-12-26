"""Enumeration of an episode's type, as ``itunes:episodeType`` gives it."""

from enum import StrEnum


class EpisodeType(StrEnum):
    """Represent what kind of episode a download is, stored and published by value.

    Values:
        FULL: A regular episode; every episode a source does not mark otherwise.
        BONUS: Extra material, such as an interview or a cross-promotion.
        TRAILER: A short preview of the show or a season.
    """

    FULL = "full"
    BONUS = "bonus"
    TRAILER = "trailer"
