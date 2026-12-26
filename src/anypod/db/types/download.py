# pyright: reportUnknownVariableType=false, reportUnknownMemberType=false
# TODO: drop once SQLModel ships Field(Column[Any]) fix (fastapi/sqlmodel#797)

"""Download table mapped with SQLModel."""

from datetime import datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import Column, Enum, Index, Integer, text
from sqlalchemy.sql.schema import FetchedValue
from sqlmodel import Field, Relationship, SQLModel

from .chapter import Chapter, ChaptersType
from .download_status import DownloadStatus
from .episode_type import EpisodeType
from .str_enum_column import str_enum_column
from .timezone_aware_datetime import SQLITE_DATETIME_NOW, TimezoneAwareDatetime
from .transcript_source import TranscriptSource

if TYPE_CHECKING:
    from .feed import Feed


class Download(SQLModel, table=True):
    """Represent a download.

    Attributes:
        feed: The feed identifier.
        id: The download identifier.
        source_url: The source URL for the download.
        title: The download title.
        published: Publication datetime (UTC).
        ext: File extension.
        mime_type: MIME type of the download.
        filesize: File size in bytes.
        duration: Duration in seconds.
        status: Current download status.
        discovered_at: When the download was first discovered (UTC).
        updated_at: When the download was last updated (UTC).

        Optional Media Metadata:
            remote_thumbnail_url: Optional original thumbnail URL.
            thumbnail_ext: Optional hosted thumbnail file extension.
            description: Optional description of the download.
            uploader: Who the source says uploaded it, such as a channel's
                name; None when the source gave none, or the row predates
                anypod keeping it.
            quality_info: Optional quality information for the download.
            playlist_index: Optional 1-based index of item within a multi-attachment post.

        Episode Numbering:
            episode_type: Full, bonus or trailer, as a podcast feed marks it;
                full for every other source.
            season: Its season number, if a podcast feed gives one.
            episode_number: Its episode number, if a podcast feed gives one.

        Transcript Metadata:
            transcript_ext: File extension of the transcript (e.g., "vtt", "srt").
            transcript_lang: Language code of the transcript (e.g., "en").
            transcript_source: Origin of transcript (creator or auto-generated).

        Transcription:
            transcription_queued_at: When it last joined the transcription
                queue; set while it waits there or is being transcribed.
            transcribed_at: When anypod last stored its own transcript of it.
            edited_at: When the editor last finished an edit of it; the
                transcript stored at ``transcribed_at`` waits for the editor
                while this is unset or earlier. Asking for the edit again
                clears it.
            edit_failed_at: When the editor last failed to edit it; a
                failure later than ``transcribed_at`` failed on the
                transcript it has now, and keeps the episode out of the
                editor's queue until asking for the edit again clears it.

        Chapters:
            chapters: The chapters published with it, as the last chapters
                run left them or the creator wrote them; None while none
                were written.
            chapters_queued_at: When its chapters were last asked for; set
                while they wait to be written.
            chapters_written_at: When its chapters were last written, unless
                the last run failed.
            chapters_failed_at: When the last chapters run failed, leaving
                the creator's chapters alone; unset once a run succeeds.

        Publishing:
            released_at: When it first entered its feed's RSS. Once set, it
                is never held out of the RSS again.

        Error Tracking:
            retries: Number of retry attempts.
            last_error: Last error message if any.
            download_logs: yt-dlp execution logs.

        Processing Timestamps:
            downloaded_at: When the download was completed (UTC).

    Relationships:
        feed_rel: The feed associated with this download.
    """

    # Composite primary key: (feed, id)
    feed_id: str = Field(foreign_key="feed.id", primary_key=True)
    id: str = Field(primary_key=True)

    # Source + metadata
    source_url: str
    title: str
    published: datetime = Field(sa_column=Column(TimezoneAwareDatetime, nullable=False))

    # Media details
    ext: str
    mime_type: str
    filesize: int = Field(gt=0)
    duration: int = Field(gt=0)

    # Processing state
    status: DownloadStatus = Field(
        sa_column=Column(Enum(DownloadStatus), nullable=False)
    )

    discovered_at: datetime | None = Field(
        default=None,
        sa_column=Column(
            TimezoneAwareDatetime,
            nullable=False,
            server_default=text(SQLITE_DATETIME_NOW),
        ),
    )
    updated_at: datetime | None = Field(
        default=None,
        sa_column=Column(
            TimezoneAwareDatetime,
            nullable=False,
            server_default=text(SQLITE_DATETIME_NOW),
            server_onupdate=FetchedValue(),
        ),
    )

    # Optional media metadata
    remote_thumbnail_url: str | None = None
    thumbnail_ext: str | None = None
    description: str | None = None
    uploader: str | None = None
    quality_info: str | None = None
    playlist_index: int | None = None

    # Episode numbering
    episode_type: EpisodeType = Field(
        default=EpisodeType.FULL,
        sa_column=str_enum_column(EpisodeType, nullable=False),
    )
    season: int | None = None
    episode_number: int | None = None

    # Transcript metadata
    transcript_ext: str | None = None
    transcript_lang: str | None = None
    transcript_source: TranscriptSource | None = Field(
        default=None,
        sa_column=Column(Enum(TranscriptSource), nullable=True),
    )

    # anypod's own transcription
    transcription_queued_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )
    transcribed_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )
    edited_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )
    edit_failed_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )

    chapters: list[Chapter] | None = Field(
        default=None, sa_column=Column(ChaptersType, nullable=True)
    )
    chapters_queued_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )
    chapters_written_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )
    chapters_failed_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )

    released_at: datetime | None = Field(
        default=None, sa_column=Column(TimezoneAwareDatetime, nullable=True)
    )

    # Error tracking
    retries: int = Field(
        default=0, sa_column=Column(Integer, nullable=False, server_default="0")
    )
    last_error: str | None = None
    download_logs: str | None = None

    # When the file was actually downloaded
    downloaded_at: datetime | None = Field(
        default=None,
        sa_column=Column(
            TimezoneAwareDatetime,
            server_onupdate=FetchedValue(),
        ),
    )

    # --- Relationships ----------------------------------------------------

    feed: Feed = Relationship(back_populates="downloads")

    # Composite indexes
    __table_args__ = (
        Index("idx_feed_status", "feed_id", "status"),
        Index("idx_feed_published", "feed_id", "published"),
        Index("idx_download_transcription_queued_at", "transcription_queued_at"),
        Index("idx_download_chapters_queued_at", "chapters_queued_at"),
    )

    # --- Class Helpers -----------------------------------------------------

    def __hash__(self) -> int:
        return hash((self.feed_id, self.id))

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, Download):
            return False
        return self.feed_id == other.feed_id and self.id == other.id

    def model_dump_for_insert(self) -> dict[str, Any]:
        """Use in place of Pydantic's model_dump() for insert operations.

        This is necessary because certain fields are handled by the db directly,
        so should be treated differently. It also excludes computed fields.

        Returns:
            A dictionary representation of the download, excluding fields that
            the db handles directly.
        """
        dump = self.model_dump()
        if "discovered_at" in dump and dump["discovered_at"] is None:
            dump.pop("discovered_at")
        if "downloaded_at" in dump and dump["downloaded_at"] is None:
            dump.pop("downloaded_at")
        if "updated_at" in dump and dump["updated_at"] is None:
            dump.pop("updated_at")
        return dump

    def content_equals(self, other: Download) -> bool:
        """Compare downloads excluding timestamp fields.

        Compares all fields except discovered_at, updated_at, and downloaded_at,
        which are automatically managed by the database.

        Args:
            other: The other Download to compare against.

        Returns:
            True if all content fields are equal.
        """
        exclude_fields = {"discovered_at", "updated_at", "downloaded_at"}
        return self.model_dump(exclude=exclude_fields) == other.model_dump(
            exclude=exclude_fields
        )
