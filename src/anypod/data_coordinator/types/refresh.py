"""What a refresh of existing downloads redoes."""

from enum import StrEnum


class Refresh(StrEnum):
    """One thing ``refresh_metadata`` redoes for a download.

    Attributes:
        METADATA: What the source says about the episode.
        TRANSCRIPT: The transcript: anypod's own on a feed that transcribes,
            the source's captions on any other.
        EDIT: anypod's transcript's edit, then the chapters.
        CHAPTERS: The chapters, from the transcript as it stands.
    """

    METADATA = "metadata"
    TRANSCRIPT = "transcript"
    EDIT = "edit"
    CHAPTERS = "chapters"
