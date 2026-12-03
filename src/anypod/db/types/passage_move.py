"""The passage move table mapped with SQLModel: words given to another speaker label."""

from sqlalchemy import Column, Index, Integer
from sqlmodel import Field, SQLModel


class PassageMove(SQLModel, table=True):
    """ORM model of one passage the editor gave to another label of its episode.

    Attributes:
        id: The row's identifier; an episode applies its moves in this
            order, so a later one wins where two cover the same words.
        feed_id: The episode's feed.
        download_id: The episode.
        first_word: The index of the passage's first word among the raw
            transcript's words.
        last_word: The index of its last word, inclusive.
        label: The diarizer label it is given to.
        transcript: The digest of the raw transcript it was made on; it
            applies to that transcript alone.
    """

    __tablename__ = "passage_move"  # pyright: ignore[reportAssignmentType]

    id: int | None = Field(default=None, sa_column=Column(Integer, primary_key=True))
    feed_id: str
    download_id: str
    first_word: int
    last_word: int
    label: str
    transcript: str

    __table_args__ = (Index("idx_passage_move_download", "feed_id", "download_id"),)
