"""An episode's chapters as stored on its download row, as one JSON list."""

from typing import Any

from pydantic import BaseModel, ConfigDict, TypeAdapter
from sqlalchemy import JSON, TypeDecorator


class Chapter(BaseModel):
    """One published chapter of an episode.

    Attributes:
        start: When it starts, in seconds; the first chapter starts at 0.
        title: Its title; an ad's is ``Ad: <sponsor>``.
        ad: Whether it is an ad.
        resumed: Whether it resumes, after an ad, the chapter the ad
            interrupted, under that chapter's title.
        creator_start: For a creator's chapter, the start the creator wrote;
            for an ad that replaced a creator's chapter, that chapter's.
            None for the editor's own chapters and for resumed ones.
        creator_title: The title the creator gave that chapter, beside
            ``creator_start``.
    """

    model_config = ConfigDict(frozen=True)

    start: float
    title: str
    ad: bool
    resumed: bool
    creator_start: float | None
    creator_title: str | None


_CHAPTERS = TypeAdapter(list[Chapter])


class ChaptersType(TypeDecorator[list[Chapter]]):
    """SQLAlchemy type that stores an episode's chapters as a JSON list."""

    impl = JSON
    cache_ok = True

    def process_bind_param(
        self, value: list[Chapter] | None, dialect: Any
    ) -> list[dict[str, Any]] | None:
        """Convert chapters to JSON-compatible dicts for storage."""
        if value is None:
            return None
        return _CHAPTERS.dump_python(value, mode="json")

    def process_result_value(self, value: Any, dialect: Any) -> list[Chapter] | None:
        """Convert stored JSON back to chapters."""
        if value is None:
            return None
        return _CHAPTERS.validate_python(value)
