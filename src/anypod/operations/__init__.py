"""Admin jobs as services, independent of the interface that exposes them.

Each service performs one admin job with typed inputs and a typed result,
and raises Anypod exceptions for every refusal or failure. A refusal's
message is written for the caller and is passed through unchanged. Adapters
such as the REST admin router translate requests into service calls and
results or exceptions into responses; no service depends on an adapter's
types.
"""

from dataclasses import dataclass
from pathlib import Path

from ..clips import ClipLibrary
from ..config import ConfigStore
from ..config_applier import ConfigApplier
from ..data_coordinator import DataCoordinator, Pruner
from ..db import (
    CallDatabase,
    ClipDatabase,
    ConfigRevisionDatabase,
    DownloadDatabase,
    EventDatabase,
    FeedDatabase,
    LayerDatabase,
    RunDatabase,
)
from ..ffprobe import FFProbe
from ..file_manager import FileManager
from ..manual_submission_service import ManualSubmissionService
from ..path_manager import PathManager
from ..preview import CaptureStore, SourceCapturer
from ..run_manager import RunManager
from ..schedule import FeedScheduler
from ..sources import SourceSelector
from ..transcription.queue import TranscriptionQueue
from ..transcripts import TranscriptIndex, TranscriptStore
from ..ytdlp_wrapper import YtdlpWrapper
from .calls import (
    CallList,
    CallResult,
    CallSummary,
    ErrorCount,
    ListCalls,
    RecordCall,
)
from .clips import (
    ClipList,
    ClipResult,
    CreateClip,
    ListClips,
    RemoveClip,
    RemovedClip,
)
from .config import (
    ConfigView,
    ConfigWriteResult,
    GetConfig,
    ListConfigRevisions,
    ReplaceConfig,
    RevisionList,
    RevisionSummary,
    SetConfig,
    SettingView,
)
from .corrections import (
    FixSpelling,
    ListSpellings,
    NameSpeaker,
    RemovedSpelling,
    RemoveSpelling,
    SpeakerNameResult,
    SpellingFixResult,
    SpellingList,
    SpellingView,
)
from .downloads import (
    DownloadDetail,
    DownloadList,
    DownloadSummary,
    GetDownload,
    ListDownloads,
    RemovedDownload,
    RemovedDownloads,
    RemoveDownloads,
)
from .feed_listing import FeedDownloadCounts, FeedSummary, list_feeds
from .feeds import (
    FeedDetail,
    FeedEdit,
    FeedRemoval,
    FeedWriteResult,
    GetFeed,
    PurgeCounts,
    RemoveFeed,
    SetFeed,
)
from .guide import Guide, GuideTopic, ReadGuide
from .history import EventResult, GetHistory, History
from .preview import (
    CaptureErrorCount,
    CaptureView,
    Preview,
    PreviewCapturing,
    PreviewChanges,
    PreviewEntry,
    PreviewFeed,
    PreviewShow,
    PreviewStatus,
    PreviewSummary,
)
from .run_result import CurrentDownload, RunCounts, RunResult, SyncCursor
from .runs import (
    AddDownload,
    AddDownloadResult,
    GetRun,
    ListRuns,
    RefreshMetadata,
    RetryDownloads,
    RunList,
    SyncFeed,
)
from .status import (
    ConfigState,
    FeedList,
    FeedState,
    FeedStatus,
    GetStatus,
    LastRun,
    ListFeeds,
    Status,
)
from .transcripts import (
    ReadTranscript,
    SearchTranscripts,
    SpeakerShare,
    TranscriptMatch,
    TranscriptPage,
    TranscriptPassage,
    TranscriptSearch,
    TranscriptSentence,
)


@dataclass(frozen=True, slots=True)
class Operations:
    """Every admin job's service, built once at startup and shared by the adapters.

    Attributes:
        get_status: Reports the server's state and every feed's.
        list_feeds: Reports every feed's state.
        get_feed: Reads one feed in full.
        set_feed: Creates or changes a feed and applies it.
        remove_feed: Retires a feed, and purges it when asked.
        get_config: Reads feeds.yaml, now or at an earlier revision, and the
            server settings.
        set_config: Changes the defaults or the server settings.
        replace_config: Replaces feeds.yaml whole.
        list_config_revisions: Lists the versions of feeds.yaml that took effect.
        sync_feed: Syncs a feed now.
        retry_downloads: Queues downloads to be fetched again.
        refresh_metadata: Refreshes downloads' metadata, transcripts or chapters.
        add_download: Adds one video or post to a feed by URL.
        list_downloads: Lists a feed's downloads.
        get_download: Reads one download in full.
        remove_downloads: Removes downloads from their feed and RSS.
        get_run: Reads one run, holding for a run still going.
        preview_feed: Tests what a feed's config, or an edit to it, selects
            from its source.
        list_runs: Lists runs.
        record_call: Records a call an adapter received.
        list_calls: Lists recorded calls.
        read_guide: Reads the operating guide for the tools.
        get_history: Reads the recorded timeline of events.
        search_transcripts: Searches what was said in every episode that has
            a transcript.
        read_transcript: Reads one episode's transcript.
        create_clip: Cuts a clip from an episode.
        list_clips: Lists clips cut earlier.
        remove_clip: Deletes a clip and its files.
        name_speaker: Names, renames or unnames a speaker an episode shows.
        fix_spelling: Replaces a misspelling in one episode or a whole podcast.
        list_spellings: Lists the spellings a podcast remembers.
        remove_spelling: Removes a spelling a podcast remembers.
    """

    get_status: GetStatus
    list_feeds: ListFeeds
    get_feed: GetFeed
    set_feed: SetFeed
    remove_feed: RemoveFeed
    get_config: GetConfig
    set_config: SetConfig
    replace_config: ReplaceConfig
    list_config_revisions: ListConfigRevisions
    sync_feed: SyncFeed
    retry_downloads: RetryDownloads
    refresh_metadata: RefreshMetadata
    add_download: AddDownload
    list_downloads: ListDownloads
    get_download: GetDownload
    remove_downloads: RemoveDownloads
    get_run: GetRun
    preview_feed: PreviewFeed
    list_runs: ListRuns
    record_call: RecordCall
    list_calls: ListCalls
    read_guide: ReadGuide
    get_history: GetHistory
    search_transcripts: SearchTranscripts
    read_transcript: ReadTranscript
    create_clip: CreateClip
    list_clips: ListClips
    remove_clip: RemoveClip
    name_speaker: NameSpeaker
    fix_spelling: FixSpelling
    list_spellings: ListSpellings
    remove_spelling: RemoveSpelling

    @classmethod
    def create(
        cls,
        config_store: ConfigStore,
        feed_db: FeedDatabase,
        download_db: DownloadDatabase,
        run_db: RunDatabase,
        call_db: CallDatabase,
        revision_db: ConfigRevisionDatabase,
        event_db: EventDatabase,
        file_manager: FileManager,
        path_manager: PathManager,
        data_coordinator: DataCoordinator,
        run_manager: RunManager,
        scheduler: FeedScheduler,
        config_applier: ConfigApplier,
        manual_submission_service: ManualSubmissionService,
        ytdlp_wrapper: YtdlpWrapper,
        sources: SourceSelector,
        transcript_store: TranscriptStore,
        transcript_index: TranscriptIndex,
        layer_db: LayerDatabase,
        clip_db: ClipDatabase,
        clip_library: ClipLibrary,
        ffprobe: FFProbe,
        transcription_queue: TranscriptionQueue,
        cookies_path: Path | None,
    ) -> Operations:
        """Build every service from the application's shared components.

        Args:
            config_store: Source of every feed's configuration.
            feed_db: Feed database.
            download_db: Download database.
            run_db: Run database.
            call_db: Call database.
            revision_db: Records each version of feeds.yaml that took effect.
            event_db: Event database.
            file_manager: File manager for media, images, and transcripts.
            path_manager: Builds feed URLs.
            data_coordinator: Rewrites RSS outside a run.
            run_manager: Starts and executes runs.
            scheduler: Schedules each feed's syncs.
            config_applier: Records config changes and starts their apply runs.
            manual_submission_service: Fetches the metadata of URLs added to feeds.
            ytdlp_wrapper: Reports the installed yt-dlp version, and captures
                and replays sources for previews.
            sources: Tells previews whether a feed is a podcast feed.
            transcript_store: Loads downloads' transcripts.
            transcript_index: The search index over every transcript.
            layer_db: Speakers, voices and spellings over anypod's transcripts.
            clip_db: Clip database.
            clip_library: Renders clips and deletes their files.
            ffprobe: Tells whether an episode has a picture.
            transcription_queue: Transcribes episodes in the background.
            cookies_path: Optional cookies file for yt-dlp authentication,
                which preview captures copy.

        Returns:
            The services, ready to be exposed by adapters.
        """
        list_feeds = ListFeeds(
            config_store,
            feed_db,
            download_db,
            run_db,
            run_manager,
            scheduler,
            path_manager,
        )
        captures = CaptureStore(path_manager.preview_captures_dir)
        return cls(
            get_status=GetStatus(
                config_store,
                list_feeds,
                download_db,
                run_db,
                ytdlp_wrapper,
                transcription_queue,
            ),
            list_feeds=list_feeds,
            get_feed=GetFeed(
                config_store, feed_db, run_db, event_db, list_feeds, run_manager
            ),
            set_feed=SetFeed(config_store, event_db, config_applier, run_manager),
            remove_feed=RemoveFeed(
                config_store, feed_db, event_db, config_applier, run_manager
            ),
            get_config=GetConfig(config_store, revision_db),
            set_config=SetConfig(config_store, event_db, config_applier, run_manager),
            replace_config=ReplaceConfig(
                config_store, event_db, config_applier, run_manager
            ),
            list_config_revisions=ListConfigRevisions(revision_db),
            sync_feed=SyncFeed(config_store, feed_db, event_db, run_manager),
            retry_downloads=RetryDownloads(
                config_store, feed_db, download_db, event_db, run_manager
            ),
            refresh_metadata=RefreshMetadata(
                config_store, feed_db, download_db, event_db, run_manager
            ),
            add_download=AddDownload(
                config_store,
                feed_db,
                download_db,
                event_db,
                manual_submission_service,
                run_manager,
            ),
            list_downloads=ListDownloads(config_store, feed_db, download_db),
            get_download=GetDownload(config_store, feed_db, download_db),
            remove_downloads=RemoveDownloads(
                config_store,
                feed_db,
                download_db,
                event_db,
                file_manager,
                data_coordinator,
            ),
            get_run=GetRun(run_manager, event_db),
            preview_feed=PreviewFeed(
                config_store,
                feed_db,
                download_db,
                run_manager,
                Pruner(feed_db, download_db, file_manager),
                ytdlp_wrapper,
                sources,
                captures,
                SourceCapturer(ytdlp_wrapper, captures, cookies_path),
            ),
            list_runs=ListRuns(config_store, feed_db, run_db, event_db, run_manager),
            get_history=GetHistory(config_store, feed_db, event_db),
            record_call=RecordCall(call_db),
            list_calls=ListCalls(call_db),
            read_guide=ReadGuide(),
            search_transcripts=SearchTranscripts(
                config_store, feed_db, transcript_index
            ),
            read_transcript=ReadTranscript(
                config_store, feed_db, download_db, transcript_store
            ),
            create_clip=CreateClip(
                config_store,
                feed_db,
                download_db,
                clip_db,
                transcript_store,
                clip_library,
                path_manager,
                ffprobe,
            ),
            list_clips=ListClips(
                config_store,
                feed_db,
                download_db,
                clip_db,
                transcript_store,
                transcript_index,
                clip_library,
                path_manager,
            ),
            remove_clip=RemoveClip(clip_db, clip_library),
            name_speaker=NameSpeaker(
                config_store,
                feed_db,
                download_db,
                layer_db,
                path_manager,
                transcript_index,
            ),
            fix_spelling=FixSpelling(
                config_store,
                feed_db,
                download_db,
                layer_db,
                path_manager,
                transcript_index,
            ),
            list_spellings=ListSpellings(config_store, feed_db, layer_db),
            remove_spelling=RemoveSpelling(
                config_store,
                feed_db,
                download_db,
                layer_db,
                path_manager,
                transcript_index,
            ),
        )


__all__ = [
    "AddDownload",
    "AddDownloadResult",
    "CallList",
    "CallResult",
    "CallSummary",
    "CaptureErrorCount",
    "CaptureView",
    "ClipList",
    "ClipResult",
    "ConfigState",
    "ConfigView",
    "ConfigWriteResult",
    "CreateClip",
    "CurrentDownload",
    "DownloadDetail",
    "DownloadList",
    "DownloadSummary",
    "ErrorCount",
    "EventResult",
    "FeedDetail",
    "FeedDownloadCounts",
    "FeedEdit",
    "FeedList",
    "FeedRemoval",
    "FeedState",
    "FeedStatus",
    "FeedSummary",
    "FeedWriteResult",
    "FixSpelling",
    "GetConfig",
    "GetDownload",
    "GetFeed",
    "GetHistory",
    "GetRun",
    "GetStatus",
    "Guide",
    "GuideTopic",
    "History",
    "LastRun",
    "ListCalls",
    "ListClips",
    "ListConfigRevisions",
    "ListDownloads",
    "ListFeeds",
    "ListRuns",
    "ListSpellings",
    "NameSpeaker",
    "Operations",
    "Preview",
    "PreviewCapturing",
    "PreviewChanges",
    "PreviewEntry",
    "PreviewFeed",
    "PreviewShow",
    "PreviewStatus",
    "PreviewSummary",
    "PurgeCounts",
    "ReadGuide",
    "ReadTranscript",
    "RecordCall",
    "RefreshMetadata",
    "RemoveClip",
    "RemoveDownloads",
    "RemoveFeed",
    "RemoveSpelling",
    "RemovedClip",
    "RemovedDownload",
    "RemovedDownloads",
    "RemovedSpelling",
    "ReplaceConfig",
    "RetryDownloads",
    "RevisionList",
    "RevisionSummary",
    "RunCounts",
    "RunList",
    "RunResult",
    "SearchTranscripts",
    "SetConfig",
    "SetFeed",
    "SettingView",
    "SpeakerNameResult",
    "SpeakerShare",
    "SpellingFixResult",
    "SpellingList",
    "SpellingView",
    "Status",
    "SyncCursor",
    "SyncFeed",
    "TranscriptMatch",
    "TranscriptPage",
    "TranscriptPassage",
    "TranscriptSearch",
    "TranscriptSentence",
    "list_feeds",
]
