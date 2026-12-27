# Anypod – Design Document

**Last updated:** 2026-12-21

---

## Purpose

Anypod is a thin Python wrapper around **yt-dlp** that converts any yt-dlp–supported source—**video _or_ audio**—into an RSS feed consumable by podcast players, and mirrors plain podcast feeds, which it reads itself without yt-dlp. It runs as a long-lived Docker container, configured by a `feeds.yaml` file (which the admin API and MCP tools can also edit while it runs) and by environment variables or CLI flags for server settings.

---

## Non-Goals

- Live-stream capture (only post-VOD downloads)
- Graphical UI (a JSON-driven admin dashboard can come later)
- Automatic retry loop beyond the next sync's attempt and manual retry runs (`POST /admin/feeds/{feed_id}/retry`, MCP `retry_downloads`)

---

## Design Principles

- **Error‑Handling Principle** – _Log‑and‑continue beats crash‑and‑burn._ - Any failure (network timeout, bad YAML, filesystem hiccup) should be isolated to that work item while the daemon keeps running. Only unrecoverable conditions—e.g., corrupted SQLite schema or a process‑wide permission error—warrant terminating the container.

- **Idempotent Operations** – Every scheduled job, download, prune, or feed‑generation step **must** be safe to repeat without side‑effects. This enables retry loops, crash recovery, and manual re‑runs.

- **Graceful Degradation** – When a subsystem reaches a hard limit (disk full, upstream API quota, etc.) the service enters a _degraded_ mode: the offending feature pauses, the rest keeps working, and logs, run history and `GET /admin/status` make the problem obvious.

- **Atomic State Transitions** – Multi‑step changes (e.g., write file → update DB) complete in a single transaction or within an atomic unit so consumers never observe half‑baked state.

- **Observability First** – Emit structured logs (JSON) for all critical paths, and record every run, its events and every admin call so its behaviour can be read back. A feature isn't "done" until its behaviour can be seen.

- **Extensibility Path** – Public modules expose clean, focused interfaces; internals stay behind those seams. New storage back‑ends, GC algorithms, or auth methods should plug in without rewrites.

- **Dependency Injection & Testability** – External side effects (network, disk, time, randomness) are injected so unit tests can stub them and run fast.

- **Security by Default** – Runs as non‑root when possible, avoids storing secrets in plaintext, and uses the minimum network surface required to fetch media and serve HTTP.

- **Principle of Least Magic** – Configuration lives in YAML/env‑vars, not hidden defaults. Explicit beats implicit for paths, formats, and feature flags.

- **Minimal Footprint** – Prefer standard‑library or single‑purpose libraries; avoid pulling in heavyweight frameworks unless they deliver clear value.

---

## High-Level Architecture

```mermaid
graph TD
  %% ─────── Config ───────
  subgraph Config
    A[feeds.yaml]
    CS[ConfigStore]
    CA[ConfigApplier]
    SR[StateReconciler]
    A <--> CS
    CS --> CA
    CA --> SR
  end

  %% ─────── Runs ───────
  subgraph Runs
    S["Scheduler (per-feed cron)"]
    RM["RunManager (one exclusive run at a time)"]
    DC[DataCoordinator]
    CA --> S
    CA --> RM
    S --> RM
    RM --> DC
  end

  %% ─────── Storage ───────
  subgraph Storage
    DB[SQLite Database]
    FM[FileManager]
    FG[FeedGen]
    DC --> DB
    DC --> FM
    DC --> FG
    SR --> DB
    RM --> DB
    FM -- media files --> Disk[Filesystem]
    FG -- RSS XML --> Disk
  end

  %% ─────── Admin (port 8025) ───────
  subgraph Admin
    OPS[Operations]
    PV[Preview]
    AR["/admin/* router"]
    MCP["/admin/mcp"]
    AR --> OPS
    MCP --> OPS
    OPS --> CS
    OPS --> RM
    OPS --> PV
    OPS --> DB
  end

  %% ─────── Public (port 8024) ───────
  subgraph Public
    G[FastAPI static server]
    G --> I["/feeds/*.xml"]
    G --> J["/media, /images, /transcripts"]
    G --> H["/api/health"]
  end

  J -- read files --> Disk
  I -- read RSS --> Disk
```

### Layer Responsibilities

| Layer                              | Responsibility                                                                                                                                                                                                                                                                                                                   | Key Points                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ---------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`AppSettings` (config/)**        | Parse & validate YAML into strongly‑typed models.                                                                                                                                                                                                                                                                                | Environment‑variable overrides; default value injection; early failure on schema mismatch.                                                                                                                                                                                                                                                                                                                                                                                 |
| **`ConfigStore` (config/)**        | Owns `feeds.yaml`: loads it, holds the config in force, writes edits and watches for hand edits.                                                                                                                                                                                                                                 | The only code that reads or writes the file; runs, the reconciler and admin operations read feed config through it when they start. Writes splice text (`yaml_edit`) so comments and layout survive, and replace the file by rename.                                                                                                                                                                                                                                       |
| **`ConfigApplier`**                | Make each config change take effect, feed by feed, as `apply` runs, and record every revision in `config_revision`.                                                                                                                                                                                                              | One apply run per feed the change added, removed or changed: `reconcile_feed`, then add, reschedule or remove the feed's job; a purge deletes the feed's data after that. Runs the hand-edit watcher from boot.                                                                                                                                                                                                                                                            |
| **`StateReconciler`**              | Synchronize YAML configuration with database state on startup and config changes.                                                                                                                                                                                                                                                | Reconciles one feed at a time (`reconcile_feed`), inside an apply run. Handles feed creation, retirement and updates; manages retention policy changes; preserves download history.                                                                                                                                                                                                                                                                                        |
| **`Scheduler`**                    | Start a sync run for each feed on its cron schedule.                                                                                                                                                                                                                                                                             | Async scheduler; cron expressions validated at startup; stateless job store. Jobs carry a feed ID; the run reads its config when it starts.                                                                                                                                                                                                                                                                                                                                |
| **`RunManager`**                   | Execute every operation on a feed as a run, one at a time, and record it in the `run` table.                                                                                                                                                                                                                                     | Exclusive runs (every kind but `capture`) wait as `queued` for the lock shared by every feed and the maintenance jobs; while running they store their phase, current download, counts and errors.                                                                                                                                                                                                                                                                          |
| **Database Classes**               | Persistent metadata store (status, retries, paths, etc.). Specialized classes for downloads, feeds, runs, calls, config revisions, events and app state.                                                                                                                                                                         | `DownloadDatabase` + `FeedDatabase` + `RunDatabase` + `CallDatabase` + `ConfigRevisionDatabase` + `EventDatabase` + `AppStateDatabase` + `SqlalchemyCore`; proper state transitions.                                                                                                                                                                                                                                                                                       |
| **`FileManager`**                  | Filesystem interaction for media, images, transcripts and RSS files: publish, read, stream and delete them, staging directories per download attempt, and a feed's purge.                                                                                                                                                        | Centralized path management; future back‑ends (S3/GCS) become plug‑ins.                                                                                                                                                                                                                                                                                                                                                                                                    |
| **Sources (sources/)**             | Where a feed's episodes come from: `FeedSource` fetches a feed's metadata and artwork, lists its episodes, refreshes one it has, and downloads its media, thumbnail, captions and own chapters file. `SourceSelector` discovers a feed's source by URL and records it as the row's `source_type`, which then chooses the source. | Callers pass the feed's config and rows and get back `Feed`, `Download` and `SourceFetch`; a failure is a `SourceError`, and a `SourceFetchError` when the fetch itself failed. Two sources: `YtdlpSource` (ytdlp_wrapper/), which reads `yt_args` from the config and the cookies file from the server settings, and alone reads a URL submitted to a feed; and `PodcastSource` (podcast_feed/), which mirrors plain podcast feeds (see [Podcast Feeds](#podcast-feeds)). |
| **`YtdlpWrapper`**                 | Thin wrapper around `yt-dlp` for fetching media metadata and downloading media content, behind `YtdlpSource`.                                                                                                                                                                                                                    | Handler-based system; abstracts `yt-dlp` specifics. Feed fetches run in steps: extract entries (yt-dlp), select (handler post-selection, no network), parse into downloads. Preview calls it directly to capture and replay listings.                                                                                                                                                                                                                                      |
| **`FeedGen`** (rss/)               | Generates RSS XML feed files based on current download metadata.                                                                                                                                                                                                                                                                 | Writes the XML itself, atomically (temporary file, then rename), at the path `PathManager` gives; reads downloads from `DownloadDatabase`.                                                                                                                                                                                                                                                                                                                                 |
| **DataCoordinator Module**         | Houses services that orchestrate data lifecycle operations using foundational components and `FeedGen`.                                                                                                                                                                                                                          | Uses database classes, `FileManager`, `SourceSelector`, `FeedGen`. Main class is `DataCoordinator`.                                                                                                                                                                                                                                                                                                                                                                        |
| ↳ **`DataCoordinator`**            | High-level orchestration of enqueue, download, prune, and feed generation phases.                                                                                                                                                                                                                                                | Delegates to `Enqueuer`, `Downloader`, `Pruner`, and calls `FeedGen`. Ensures sequence.                                                                                                                                                                                                                                                                                                                                                                                    |
| ↳ **`Enqueuer`**                   | Fetches media metadata in two phases—(1) fetch the feed's listing and insert new 'queued' or 'upcoming' entries, transitioning listed 'upcoming' ones that are now VOD; (2) re-poll the remaining 'upcoming' entries whose published time has passed.                                                                            | Uses the feed's source for metadata, database classes for DB writes.                                                                                                                                                                                                                                                                                                                                                                                                       |
| ↳ **`Downloader`**                 | Processes queued downloads: triggers downloads via the feed's source, saves files, verifies integrity with `ffprobe`, and updates database records.                                                                                                                                                                              | Uses the feed's source, `FileManager`, database classes. Handles download success/failure and quarantines corrupt files.                                                                                                                                                                                                                                                                                                                                                   |
| ↳ **`Pruner`**                     | Implements retention policies by identifying and removing old/stale downloads and their files.                                                                                                                                                                                                                                   | Uses database classes for selection, `FileManager` for deletion.                                                                                                                                                                                                                                                                                                                                                                                                           |
| **Operations (operations/)**       | One service per admin job, with typed inputs and results.                                                                                                                                                                                                                                                                        | Framework-free, so the REST router and other adapters call the same services; refusals and failures are Anypod exceptions.                                                                                                                                                                                                                                                                                                                                                 |
| **HTTP (FastAPI)**                 | Serve RSS feeds, media files, and API endpoints.                                                                                                                                                                                                                                                                                 | Delegates look-ups to underlying components; zero business logic. The admin router parses requests, calls an operations service, and maps its exceptions to HTTP responses.                                                                                                                                                                                                                                                                                                |
| **MCP server (server/mcp/)**       | Serve the operations services as MCP tools at `/admin/mcp`, beside the admin router.                                                                                                                                                                                                                                             | A second thin adapter returning the same result models. Stateless Streamable HTTP; one declaration per tool in `surface.py`, which holds every word a client sees.                                                                                                                                                                                                                                                                                                         |
| **Preview (preview/)**             | Show what a feed config would select, without changing anything.                                                                                                                                                                                                                                                                 | `SourceCapturer` captures a source's listing once into `CaptureStore`; `replay` runs a config against the capture offline. Writes nothing a sync reads. See [Preview](#preview).                                                                                                                                                                                                                                                                                           |
| **Transcripts (transcripts/)**     | Read each episode's transcript as sentences with times and speakers, and search them.                                                                                                                                                                                                                                            | `TranscriptStore` is the one place that knows where a transcript comes from (the source's captions, as WebVTT files, or anypod's own raw transcript) and what it is now (a fingerprint). The tools, `TranscriptIndex`, clips and the RSS read only its sentences. See [Transcript search](#transcript-search).                                                                                                                                                             |
| **Transcription (transcription/)** | Transcribe episodes on the server's CPU: a time for every word and a numbered voice for every stretch.                                                                                                                                                                                                                           | `TranscriptionQueue` runs beside syncs, one episode at a time, each in a worker process. See [Transcription](#transcription).                                                                                                                                                                                                                                                                                                                                              |
| **Call recording**                 | Record every MCP tool call and `/admin` request in the `call` table.                                                                                                                                                                                                                                                             | Sits outside argument validation, so calls refused before any service runs are recorded too; `list_calls` and `GET /admin/calls` read them.                                                                                                                                                                                                                                                                                                                                |

---

## Configuration Example

```yaml
feeds:
  channel:
    url: https://www.youtube.com/@example
    yt_args: "-f worst[ext=mp4]"
    schedule: "0 3 * * *"
    since: "20220101"
    keep_last: 3
    transcript_lang: en
    transcript_source_priority:
      - creator
      - auto

  # Feed with full metadata overrides
  premium_podcast:
    url: https://www.youtube.com/@premium/videos
    schedule: "0 6 * * *"
    metadata:
      title: "My Premium Podcast" # Override feed title
      subtitle: "Daily insights and discussions" # Feed subtitle
      description: "A daily podcast about technology and culture" # Feed description
      language: "en" # Language code (e.g., 'en', 'es', 'fr')
      author: "John Doe" # Podcast author
      author_email: "john@example.com" # Podcast author email
      image_url: "https://example.com/podcast-art.jpg" # Original podcast artwork URL (min 1400x1400px, will be downloaded and hosted locally)
      podcast_type: "episodic" # Podcast type: "episodic" or "serial"
      explicit: false # Explicit content: true or false (also accepts "yes", "no", "clean"; "clean" means false)
      category: # Apple Podcasts categories (max 2)
        - "Technology" # Main category only
        - "Business > Entrepreneurship" # Main > Sub category
        # Alternative formats:
        # - {"main": "Technology"}
        # - {"main": "Business", "sub": "Entrepreneurship"}
        # Or as comma-separated string: "Technology, Business > Entrepreneurship"
```

### Manual submission feeds

Set `schedule: "manual"` when you want to bypass discovery/scheduling and push individual URLs yourself. Manual feeds require `metadata.title` and get episodes through the admin endpoint `POST /admin/feeds/{feed_id}/downloads`, which also works on scheduled feeds. Each submission fetches the URL's metadata and stores the download as `queued`, then starts an `import` run that takes it through the normal download, prune and RSS phases. A URL the feed already has, in any status, is left as it is, and its run downloads nothing.

### Environment Variables

Configure global application settings via environment variables:

```bash
DEBUG_MODE=enqueuer                    # Debug mode: ytdlp, enqueuer, downloader
LOG_FORMAT=json                        # Log format: human, json (default: human)
LOG_LEVEL=DEBUG                        # Log level: DEBUG, INFO, WARNING, ERROR (default: INFO)
LOG_INCLUDE_STACKTRACE=true           # Include stack traces in logs (default: false)
METRICS_FILE=/metrics/anypod-metrics.jsonl  # Also append every metric event to this file (default: unset)
BASE_URL=https://podcasts.example.com  # Base URL for feeds/media (default: http://localhost:8024)
CONFIG_FILE=/path/to/feeds.yaml       # Config file path (default: /config/feeds.yaml)
DATA_DIR=/path/to/data                # Root directory for all application data (default: /data)
COOKIES_PATH=/path/to/cookies.txt     # Optional cookies.txt file for yt-dlp authentication (default: unset)
MEDIA_CONVERSION_SCRIPT=/config/convert.sh  # Hook for media_conversion: custom (default: post_process.sh beside CONFIG_FILE)
TZ=America/New_York                    # Timezone for date parsing (default: system timezone)
SERVER_HOST=0.0.0.0                   # HTTP server host (default: 0.0.0.0)
SERVER_PORT=8024                      # HTTP server port (default: 8024)
ADMIN_SERVER_PORT=8025                 # Admin HTTP server port (default: 8025)
SINGLE_SERVER_MODE=false               # Serve /admin and /admin/mcp on SERVER_PORT instead (default: false)
TRUSTED_PROXIES=["192.168.1.0/24"]    # Trusted proxy IPs/networks for reverse proxy support (default: None)
POT_PROVIDER_URL=http://bgutil-provider:4416  # Optional POT provider URL for YouTube PO tokens (default: None)
YT_CHANNEL=stable                      # yt-dlp update channel: stable, nightly, master, or version (default: stable)
YT_DLP_UPDATE_FREQ=12h                 # Minimum interval between yt-dlp --update-to invocations (default: 12h)
HISTORY_RETENTION=365d                 # How long to keep finished runs and events; null keeps them forever (default: 365d)
CALL_RETENTION=90d                     # How long to keep recorded admin and MCP calls; null keeps them forever (default: 90d)
CLIP_RETENTION=90d                     # Delete a clip this long after it was last opened; unset keeps clips forever (default: unset)
TRANSCRIPTION_THREADS=4                # CPU threads transcription may use (default: 4)
TRANSCRIPTION_WORKERS=1                # Episodes transcribed at once, each on TRANSCRIPTION_THREADS threads (default: 1)
OPENAI_COMPATIBLE_BASE_URL=https://... # Address of an openai-compatible editor model's host; takes effect at once (default: unset)
OPENAI_API_KEY=...                     # The key of the editor model's provider: OPENAI_API_KEY, ANTHROPIC_API_KEY or GEMINI_API_KEY
PUID=1000                             # User ID for non-root execution (Docker only)
PGID=1000                             # Group ID for non-root execution (Docker only)
```

_The `yt_args` field is split with shell-like syntax into a list of arguments for the `yt-dlp` binary. A `yt_args` that contains an option Anypod reserves (such as `--playlist-items`, set from `keep_last`) is refused._

---

## Startup & Configuration Management

Anypod reconciles static YAML configuration with dynamic runtime state through a dedicated **StateReconciler** component that runs on startup and handles configuration changes.

### State Reconciliation Process

Before reconciling, startup deletes the staging directories (`tmp/<feed>/attempts/`) that downloads interrupted by a crash left behind; no run has started yet, so none is in use.

The reconciler compares one feed's YAML configuration against its database state:

- **New feeds** are inserted into the database with initial sync timestamps
- **Removed feeds** are retired: marked disabled and left alone. Their downloads, media and RSS stay and keep being served, and adding the block back restores the feed. Only a purge (`DELETE /admin/feeds/{feed_id}?purge=true`) deletes a feed's media, RSS, downloads, finished runs, history and row; what remains is the purging run, its `feed_purged` and `run_finished` events, and the revisions of `feeds.yaml` and the recorded calls, which belong to no feed
- **Modified feeds** have their metadata and configuration updated in the database
- **Retention policy changes** trigger requeuing or archival of existing downloads as appropriate

This ensures the database always reflects the current configuration while preserving historical data.

### Config Changes

Every config change takes effect through `ConfigApplier`, whatever made it:

- **Boot**: the file loaded at startup is recorded in `config_revision` with source `boot` unless it is already the latest row, and every feed in the file gets an apply run with trigger `boot`. A feed whose block was deleted while anypod was stopped is retired before the server binds, by the same `_retire_feed` an apply run uses.
- **Admin API**: `PATCH`/`PUT`/`DELETE /admin/feeds/{feed_id}` and `PUT`/`PATCH /admin/config` edit the file through `ConfigStore`, record the revision with source `api` and the caller's `reason`, and start one apply run per feed the change added, removed or changed. The response carries the diff, the revision and those runs. An MCP adapter calls the same services with source `mcp`.
- **Hand edits**: the watcher checks the file's modification time and size every 2 seconds. A valid edit is recorded with source `file` and applied with trigger `file`. An invalid one leaves the last valid config running and sets the config status to `invalid_on_disk`; until the file is fixed, every config write except `PUT /admin/config` is refused.

An apply run reconciles its feed, then gives it a scheduled job exactly when its config syncs on one; a feed that gains a job syncs at once. Apply runs take the same lock as every other exclusive run: one lock for the whole server, which the maintenance jobs also take, so only one of them executes at a time and a change never lands in the middle of a sync. A preview's `capture` run does not take it. A failed reconcile fails the run, and the feed shows `state: apply_failed` with the error until a later apply succeeds. It keeps the scheduled job its config asks for, with no immediate sync, and every run that starts on it, scheduled or requested, applies the config again first under the same lock hold, with everything an apply run does. If that apply fails, the run ends `failed` with the apply's error and does nothing else. So a boot while the source is unreachable is retried by each feed's own schedule. `RunManager` keeps the outcome of each feed's latest apply in this process, by an apply run or inside another run, and reads the latest apply run from the database only for a feed this process has not applied.

There is no precondition on writes and no locking between writers: the later writer wins, and every revision's text is kept, so an overwrite can be read back and reversed.

`ConfigStore` writes by renaming a new file over `feeds.yaml`. This needs the file's directory mounted read-write; when the file is bind-mounted on its own (detected from `/proc/self/mountinfo`) or its directory is read-only, the store reports `writable: false` and refuses writes, while the config it loaded keeps running.

### Initial Population

After reconciliation, while the HTTP server is already listening, the scheduler starts and each ready feed's job runs once at once as a `boot` sync, then on its cron schedule. The boot sync is the job's first invocation, so a cron tick that falls during it is skipped like any overlapping tick rather than starting a second sync.

## Database Schema

### Downloads Table

```sql
CREATE TABLE download (
  feed_id              TEXT NOT NULL REFERENCES feed (id),
  id                   TEXT NOT NULL,
  source_url           TEXT NOT NULL,
  title                TEXT NOT NULL,
  published            DATETIME NOT NULL,
  ext                  TEXT NOT NULL,
  mime_type            TEXT NOT NULL,
  filesize             INTEGER NOT NULL,        -- bytes
  duration             INTEGER NOT NULL,        -- seconds
  status               TEXT NOT NULL,           -- UPCOMING | QUEUED | DOWNLOADED | ERROR | SKIPPED | ARCHIVED
  discovered_at        DATETIME NOT NULL DEFAULT (datetime('now', 'utc')),
  updated_at           DATETIME NOT NULL DEFAULT (datetime('now', 'utc')),
  remote_thumbnail_url TEXT,                    -- Original thumbnail URL from source
  thumbnail_ext        TEXT,                    -- Hosted thumbnail file extension (always "jpg")
  description          TEXT,                    -- description from source
  quality_info         TEXT,                    -- quality metadata
  playlist_index       INTEGER,                 -- position in the source's listing, when it has one
  episode_type         TEXT NOT NULL DEFAULT 'full', -- full | bonus | trailer, as a podcast feed marks it
  season               INTEGER,                 -- a podcast feed's itunes:season
  episode_number       INTEGER,                 -- a podcast feed's itunes:episode
  retries              INTEGER NOT NULL DEFAULT 0,
  last_error           TEXT,
  download_logs        TEXT,                    -- yt-dlp execution logs (stdout/stderr), or a podcast file's requests
  transcript_ext       TEXT,                    -- Transcript file extension (e.g., vtt)
  transcript_lang      TEXT,                    -- Transcript language code (ISO 639-1)
  transcript_source    TEXT,                    -- creator | auto | not_available
  transcription_queued_at DATETIME,             -- set while the episode waits to be transcribed
  transcribed_at       DATETIME,                -- when anypod last stored its own transcript
  edited_at            DATETIME,                -- when the editor last finished an edit of it; cleared when an edit is asked for again
  edit_failed_at       DATETIME,                -- when the editor last failed to edit it; cleared when an edit is asked for again
  chapters             JSON,                    -- its published chapters (start, title, ad, resumed, the creator's start and title); NULL until written
  chapters_queued_at   DATETIME,                -- set while its chapters wait to be written
  chapters_written_at  DATETIME,                -- when its chapters were last written, unless the last run failed
  chapters_failed_at   DATETIME,                -- when the last chapters run failed, leaving the creator's
  released_at          DATETIME,                -- when it first entered its feed's RSS; never cleared
  downloaded_at        DATETIME,
  PRIMARY KEY (feed_id, id)
);
CREATE INDEX idx_feed_status ON download (feed_id, status);
CREATE INDEX idx_download_chapters_queued_at ON download (chapters_queued_at);
CREATE INDEX idx_feed_published ON download (feed_id, published);
CREATE INDEX idx_download_transcription_queued_at ON download (transcription_queued_at);
```

### Feeds Table

```sql
CREATE TABLE feed (
  id                        TEXT NOT NULL PRIMARY KEY,
  is_enabled                BOOLEAN NOT NULL DEFAULT 1,
  source_type               TEXT NOT NULL,           -- CHANNEL | PLAYLIST | SINGLE_VIDEO | MANUAL | PODCAST | UNKNOWN
  source_url                TEXT,                    -- NULL for a manual feed without a url
  resolved_url              TEXT,                    -- resolved URL for fetching, e.g., a channel's /videos tab URL
  link                      TEXT,                    -- the show's page the RSS publishes: source_url, or a podcast feed's channel link

  -- Time keeping
  last_successful_sync      DATETIME NOT NULL DEFAULT (datetime('now', 'utc')), -- the sync cursor
  created_at                DATETIME NOT NULL DEFAULT (datetime('now', 'utc')),
  updated_at                DATETIME NOT NULL DEFAULT (datetime('now', 'utc')),
  last_rss_generation       DATETIME,

  -- Error tracking
  last_failed_sync          DATETIME,
  consecutive_failures      INTEGER NOT NULL DEFAULT 0,

  -- Download tracking
  total_downloads           INTEGER NOT NULL DEFAULT 0, -- Computed: count of downloads with status DOWNLOADED

  -- Retention + transcript policies
  since                     DATETIME,
  keep_last                 INTEGER,
  transcript_lang           TEXT,                    -- Preferred transcript language (ISO 639-1)
  transcript_source_priority TEXT,                   -- Comma-separated priority list (creator,auto)
  transcribe                BOOLEAN NOT NULL DEFAULT 0, -- anypod transcribes the feed's episodes
  remember_spellings        BOOLEAN NOT NULL DEFAULT 1, -- spellings fixed in one episode may apply to all

  -- Feed metadata overrides
  title                     TEXT,
  subtitle                  TEXT,
  description               TEXT,
  language                  TEXT,
  author                    TEXT,
  author_email              TEXT NOT NULL,                     -- empty string when unset
  remote_image_url          TEXT,                              -- Original image URL from source (will be downloaded)
  image_ext                 TEXT,                              -- Hosted feed image file extension
  category                  TEXT NOT NULL DEFAULT 'TV & Film', -- Stored as string, parsed into PodcastCategories
  podcast_type              TEXT NOT NULL DEFAULT 'EPISODIC',  -- EPISODIC | SERIAL
  explicit                  BOOLEAN NOT NULL DEFAULT 0
);
CREATE INDEX ix_feed_is_enabled ON feed (is_enabled);
```

### Run Table

```sql
CREATE TABLE run (
  id                   TEXT NOT NULL PRIMARY KEY,   -- such as run_8f3k2a0b1c
  feed_id              TEXT NOT NULL,
  kind                 TEXT NOT NULL,               -- sync, apply, import, retry, refresh_metadata, capture
  trigger              TEXT NOT NULL,               -- schedule, mcp, api, file, boot
  status               TEXT NOT NULL,               -- queued, running, succeeded, failed, interrupted
  phase                TEXT,                        -- enqueue, download, convert, prune, rss
  current_download_id  TEXT,                        -- the download being worked on
  current_title        TEXT,
  current_started_at   TEXT,
  seen_count           INTEGER NOT NULL DEFAULT 0,
  queued_count         INTEGER NOT NULL DEFAULT 0,
  downloaded_count     INTEGER NOT NULL DEFAULT 0,
  failed_count         INTEGER NOT NULL DEFAULT 0,
  archived_count       INTEGER NOT NULL DEFAULT 0,
  errors               TEXT NOT NULL DEFAULT '[]',  -- JSON list of {phase, download_id, message}
  config_revision      TEXT,                        -- the revision of feeds.yaml in force when it started
  sync_cursor_before   TEXT,
  sync_cursor_after    TEXT,
  queued_at            TEXT NOT NULL,
  started_at           TEXT,
  finished_at          TEXT
);
```

A run is one operation on a feed. `RunManager` records it `queued` when it is asked for, `running` once it holds the feed lock, and `succeeded` or `failed` (any recorded error fails it) when it ends. Runs still `queued` or `running` at startup, or cancelled at shutdown, become `interrupted`.

### Call Table

```sql
CREATE TABLE call (
  id                   INTEGER NOT NULL PRIMARY KEY,
  at                   TEXT NOT NULL,               -- when the call arrived
  interface            TEXT NOT NULL,               -- mcp, api
  name                 TEXT NOT NULL,               -- tool name, or method and route such as POST /feeds/{feed_id}/sync
  client               TEXT,                        -- MCP client name and version, or User-Agent
  arguments            TEXT NOT NULL,               -- JSON, as sent; strings over 2,000 characters cut
  outcome              TEXT NOT NULL,               -- ok, invalid_arguments, refused, error
  error                TEXT,                        -- the sentence the caller got back
  duration_ms          INTEGER NOT NULL,
  run_id               TEXT                         -- the run the call returned, if any
);
```

One row per MCP tool call and per `/admin` request; RSS and media requests and the MCP transport's own HTTP requests are not recorded. The MCP server records each tool call, including one naming a tool that does not exist and one the SDK refuses before the tool runs; an ASGI middleware records each admin request, reading its outcome from the response status and its run from the route. On protocol 2026-07-28, a call whose `Mcp-Name` header does not match the tool it names is refused by the MCP SDK before anypod sees it, so it is neither answered in anypod's words nor recorded. Rows older than `call_retention` (default `90d`, `null` to keep them) are deleted by a daily maintenance job.

### ConfigRevision Table

```sql
CREATE TABLE config_revision (
  id        INTEGER NOT NULL PRIMARY KEY,
  revision  TEXT NOT NULL,   -- SHA-256 of the file's text
  at        TEXT NOT NULL,
  source    TEXT NOT NULL,   -- mcp, api, file, boot
  reason    TEXT,            -- the caller's one sentence on why
  text      TEXT NOT NULL    -- the whole file
);
```

One row per version of `feeds.yaml` that took effect, newest last. The same text can return as a later row, such as when a change is reverted; reading a revision returns its latest row.

### Event Table

```sql
CREATE TABLE event (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,  -- insertion order, breaks ties within one instant
  at           TEXT NOT NULL,                      -- when it happened (UTC)
  type         TEXT NOT NULL,                      -- seen, rejected, queued, downloaded, failed, ...
  feed_id      TEXT NOT NULL,
  download_id  TEXT,                               -- the download or source entry it concerns
  run_id       TEXT,                               -- the run it happened in
  title        TEXT,
  source_url   TEXT,                               -- matched by queries, not returned
  summary      TEXT NOT NULL,                      -- one sentence in anypod's words
  detail       TEXT NOT NULL                       -- JSON, facts specific to the type
);
```

The event table is the recorded history: one row for each thing that happened, written by the code that made the decision at the moment it made it, and never changed afterwards. Nothing is inferred later.

- **Download status changes.** Every `DownloadDatabase` method that changes a download's status adds its event (`queued` with `cause`, `upcoming`, `downloaded`, `failed` with `error`, `attempt`, `gave_up` and the last 20 lines of yt-dlp's `output`, at most 4,000 characters, `archived` with `rule`, `skipped` with `reason`) in the same transaction, so no status changes without one. A metadata fetch writes `metadata_refreshed` with the fields that `changed`.
- **Runs and the cursor.** `RunDatabase` writes `run_started` and `run_finished` in the transitions that start and end a run, except a `capture`, which serves a preview and records no history. `FeedDatabase` writes `cursor_moved` whenever it moves the sync cursor: cause `sync` or `rewind` from a sync, and `url_changed`, `since_changed`, `keep_last_changed` or `enabled` from an apply that resets it. `upsert_feed` refuses an update that moves an existing feed's cursor without a cause.
- **Config.** An apply run of a configured feed that ends without errors writes `config_applied` with the `revision` it reconciled and that revision's `source`, which can be a later write than the one that queued the run, and the feed's `changed_keys` against the config the feed's previous successful apply in this process put in effect (`null` when there is none, as at boot or for a feed just added). `FeedDatabase.retire_feed` writes `feed_retired`, once per feed that leaves the config with a config in effect: through reconciliation, or for a paused feed, whose row is already disabled, through the apply. The `source` of a revision stays with the write that first produced its text, so a later write of the same text does not take it over. `FeedDatabase.purge_feed` deletes the feed's row, downloads and events and writes `feed_purged` with the counts, in one transaction.
- **What the source showed.** The listing extract also runs `--print "pre_process:anypod-<random> %(.{id,title,webpage_url,upload_date,playlist_id})j"`, so yt-dlp prints every entry it extracts, before its match filters, as tagged lines on the same stdout that carries the selected entries as JSON objects. The selected entries are byte-identical with and without the flag, and yt-dlp still discards each resolved entry once it is printed. The records travel on stdout and not in a file because yt-dlp expands a file path as an output template, which a feed's `yt_args` (such as `--trim-filenames`) can rewrite; the tag is new for each listing, so a feed's own `--print` cannot imitate it, and a record that does not parse or names no ID is dropped, so recording never changes what a sync selects. From the two sets, the stderr `ERROR: [extractor] <id>:` lines and the handler's choice among a Patreon post's attachments, `YtdlpWrapper.fetch_source` turns each entry into a sighting: taken, or rejected by `unavailable`, `before_since`, `before_cursor`, `duplicate` (with `kept_download_id`), or otherwise `filter`. An error is an entry's unless it names the listing itself: the playlist its entries came from, or an ID in the source or resolved URL, as when the listing failed before reaching any entry. The date rules follow the `upload_date >= <cursor>` expression anypod passes to yt-dlp, which fails for an entry with no upload date, so such an entry is rejected by `before_cursor` (`before_since` when the cursor is `since` itself) and its summary says it has no upload date. The enqueuer records them before it stores any download: `seen` the first time an entry appears (not for a download the feed already has), and `rejected` once per entry, again only when the rule changes or the entry was queued in between.
- **Refusals.** A request anypod refuses for a known feed, such as an import of an unreadable URL or a `since` after the cursor, writes `request_rejected` with the `operation` and `error`. So does a run refused once it holds the feed lock, because the feed left the config, was disabled, or has a change that has not applied; that event carries the run's ID.

What `pre_process` can see is bounded by how yt-dlp lists. Under the lazy `--break-match-filters` on the upload date, the entry that breaks the listing reaches `pre_process` (when the playlist's own listing does not carry the upload date, as on YouTube, Patreon and RSS) and nothing after it does, so the history names at most one entry older than the cursor per sync, and none for an entry the feed already has, which is the usual breaker. `--playlist-items` (`keep_last`) stops the listing, so entries past it are never seen. An entry that fails extraction never reaches `pre_process` and is known only by its ID and error. A `--match-filters` rule on a field the playlist listing already carries, such as the title on YouTube, rejects the entry before extraction, and anypod sees nothing of it.

Other code writes an event with one call: `await event_db.append(events.config_applied(...))` for a type with a builder in `anypod.db.events`, which holds each type's sentence, or `await event_db.record(EventType.<type>, feed_id, "<one sentence>", run_id=..., detail={...})` for any other. Events and finished runs older than `history_retention` (default `365d`, `null` keeps everything) are deleted by a daily maintenance job.

### Clip Table

```sql
CREATE TABLE clip (
  id              TEXT PRIMARY KEY,  -- random, unguessable; the public page is /clips/{id}
  feed_id         TEXT NOT NULL,
  download_id     TEXT NOT NULL,
  asked_start     FLOAT NOT NULL,    -- seconds in the episode, as asked, to a tenth
  asked_end       FLOAT NOT NULL,
  asked_captions  TEXT,              -- the captions asked for; NULL when left out
  start           FLOAT NOT NULL,    -- seconds in the episode where it was cut: to a tenth, or on a word to the millisecond
  "end"           FLOAT NOT NULL,
  title           TEXT NOT NULL,
  audio_only      BOOLEAN NOT NULL,  -- the sound alone was asked for
  captions        TEXT NOT NULL,     -- highlight, speakers, pop, none, the default settled; burned into the picture
  video           BOOLEAN NOT NULL,  -- the file has a picture: the episode's, or the artwork under captions
  ext             TEXT NOT NULL,     -- mp4 or m4a
  status          TEXT NOT NULL,     -- rendering, ready
  created_at      TEXT NOT NULL,
  last_opened_at  TEXT NOT NULL      -- when its page or file was last opened, or created_at
);
```

What a clip was asked as (`feed_id`, `download_id`, `asked_start`, `asked_end`, `title`, `audio_only`, `asked_captions`) has a unique index, and a call looks for it before it reads the episode's media or transcript, so the same arguments return the same clip even after the episode is pruned. Where it was cut and the captions it got are worked out only for a new clip. SQLite counts every NULL as distinct in a unique index, so for omitted captions the index does not stop a second row; `CreateClip`'s lock does, as it serializes every lookup and insert. No foreign key ties a clip to its download: the clip keeps its own media file and outlives the episode's, and only a purge of the feed deletes it.

### Speaker and Voice Tables

```sql
CREATE TABLE speaker (
  id          INTEGER PRIMARY KEY,
  feed_id     TEXT NOT NULL,        -- the podcast it speaks on
  name        TEXT COLLATE NOCASE,  -- unique within its feed; NULL until named, and its voices are numbered
  created_at  TEXT NOT NULL
);

CREATE TABLE voice (
  feed_id      TEXT NOT NULL,
  download_id  TEXT NOT NULL,
  label        TEXT NOT NULL,      -- the diarizer's label in the raw transcript, such as v2
  speaker_id   INTEGER NOT NULL REFERENCES speaker (id),
  voiceprint   BLOB,               -- 512 float32 values; NULL for a label named in its episode alone
  similarity   FLOAT,              -- how alike it was to the speaker it matched; NULL when it started one or was named
  PRIMARY KEY (feed_id, download_id, label)
);
```

A speaker is one person on one podcast: the same person on two feeds is two speakers, each named by that feed's editor or corrections, and two feeds may each have a `Ben`. Nothing done on one podcast, by the editor or by a correction, can change another's transcripts. A voice is one label of one transcribed episode that belongs to a speaker of its episode's feed. Every label with a voice print gets a voice when its episode is transcribed; a label without one gets a voice only when it is named. A speaker no voice belongs to is deleted, by the transcription that replaced its last voice, the edit or correction that moved it, and every speaker of a feed by the purge of that feed.

Voices outlive their episodes. Archiving, pruning or removing an episode, or replacing its media, keeps its voices, and its fixes stay as rows too: a speaker's prints are the podcast's memory of that voice, so a guest whose only episode is gone is still recognised, and keeps their name, when they come back. A redo replaces the episode's voices and fixes with the new transcript's, forgetting the old ones before it recognises the new. Only a feed purge removes a feed's speakers, voices, remembered spellings and fixes.

Before speakers belonged to a feed, a speaker was the server's. The migration that gave each one a feed (`4f7c1b9e2d58`) split a speaker heard on several feeds into one per feed, each with its name, keeping its ID on the feed with most of its voices, and deleted speakers with no voice; its downgrade joins speakers of different feeds with one name back into the one with the lowest ID.

### Spelling Tables

```sql
CREATE TABLE remembered_spelling (
  id           INTEGER PRIMARY KEY,
  feed_id      TEXT NOT NULL,
  wrong        TEXT COLLATE NOCASE NOT NULL,  -- as given
  wrong_key    TEXT NOT NULL,                 -- spelling_key(wrong): unique within the feed
  "right"      TEXT NOT NULL,
  download_id  TEXT,                          -- the episode whose edit added it; NULL when set by fix_spelling
  batch        INTEGER,                       -- that edit's batch, where that episode applies it; NULL once replaced
  created_at   TEXT NOT NULL,
  removed_at   TEXT                           -- set by remove_spelling; the row stays so the editor cannot remember it again
);

CREATE TABLE episode_fix (
  id           INTEGER PRIMARY KEY,           -- the order of a batch's fixes
  feed_id      TEXT NOT NULL,
  download_id  TEXT NOT NULL,
  batch        INTEGER NOT NULL,              -- from 0; each batch applies to what the earlier ones left: an editor's run adds one or more, a correction one
  wrong        TEXT NOT NULL,
  "right"      TEXT NOT NULL,
  by_owner     BOOLEAN NOT NULL DEFAULT 0     -- made by the owner's fix_spelling, not the editor
);
```

A podcast's remembered spellings apply to every episode of its feed; an episode's fixes to that episode alone. A feed with `remember_spellings` off applies none of its remembered spellings, except each in the episode whose edit made it, at its batch there; turning it on again applies them all. A removed spelling applies nowhere and stays as a row, so the editor's `remember` cannot bring it back: the editor's fix of those words stays in its episode, as does its fix of a spelling the owner set with `fix_spelling`; only `fix_spelling` without `download_id` sets it again. Removing a layer puts every episode it touched back as heard: nothing is copied into the raw transcripts. Two wrong sides are the same spelling when their `spelling_key` is equal (`db/types/layers.py`): each character's case folded as rendering matches it, final sigma to sigma included, and any run of spaces as one. That one key decides uniqueness, the owner's `fix_spelling` and `remove_spelling`, and both of the editor's checks of what it may remember.

### Passage Move Table

```sql
CREATE TABLE passage_move (
  id           INTEGER PRIMARY KEY,           -- the order an episode applies its moves in; a later one wins
  feed_id      TEXT NOT NULL,
  download_id  TEXT NOT NULL,
  first_word   INTEGER NOT NULL,              -- the passage's first word, by its index among the raw transcript's words
  last_word    INTEGER NOT NULL,              -- its last word, inclusive
  label        TEXT NOT NULL,                 -- the diarizer label it is given to, such as v2
  transcript   TEXT NOT NULL                  -- the digest of the raw transcript it was made on
);
```

A move is the editor's: it gives a passage the diarizer put under the wrong label to another label of the same episode. It names its words by their place in the raw transcript rather than by their text, so a spelling fixed later, by the editor or the owner, in the passage or before it, leaves it on the same words. A move applies only to the raw transcript whose digest it carries. A redo puts its new raw transcript in place a moment before the transaction that deletes the episode's moves commits, and keeps it there if that commit fails; a reader in between sees the new words with no moves, never the new words under the old moves' labels. A redo deletes its episode's moves with its fixes and voices; purging a feed deletes them with its other layers.

### AppState Table

```sql
CREATE TABLE appstate (
  id                        TEXT NOT NULL PRIMARY KEY,  -- Always "global"
  last_yt_dlp_update        TEXT NOT NULL               -- ISO 8601 datetime string
);
```

**Key Schema Notes:**

- `ext` and `mime_type` are both **NOT NULL**; absence indicates a metadata-extraction bug.
- All datetime fields are stored as ISO 8601 strings in TEXT columns.
- `downloaded_at` is automatically set by database trigger when status changes to DOWNLOADED.
- `updated_at` is automatically updated by database trigger when one of a fixed list of columns changes (identity, source and media fields, `status`, `retries`, `last_error`); transcript fields, `download_logs`, `playlist_index` and `thumbnail_ext` do not bump it.
- The `feed` table stores both configuration and runtime state for each feed.
- The `appstate` table contains a single row with ID "global" used to track application-wide state such as yt-dlp update timestamps for rate limiting.

### Status Lifecycle

The `status` field in the `download` table tracks the state of each download.

```mermaid
---
theme: 'dark'
---
graph TD
    subgraph Initialization
        %%direction LR
        New[New Media Discovered] --> A1{Is Live/Scheduled?}
        A1 -- Yes --> UPCOMING
        A1 -- No  --> QUEUED
    end

    subgraph Processing
        %%direction TB
        UPCOMING --> |VOD Ready| QUEUED
        QUEUED   --> |Download Start| DL_IP[Downloading In Progress]

        DL_IP    --> |Success| DOWNLOADED
        DL_IP    --> |Failure| ERR_BH["Error (via bump_retries)"]
    end

    subgraph ErrorHandling
        %%direction LR
        ERR_BH --> |Retry Limit Not Reached| PREV_S{Previous Status}
        PREV_S ----> QUEUED
        ERR_BH --> |Retry Limit Reached| ERROR["ERROR (Max Retries)"]
        ERROR  --> |Retry Run| QUEUED
    end

    subgraph Management & Pruning
        %%direction TB
        DOWNLOADED --> |Pruning Rule| ARCHIVED
        UPCOMING   --> |Pruning Rule| ARCHIVED
        QUEUED     --> |Pruning Rule| ARCHIVED
        ERROR      --> |Pruning Rule| ARCHIVED
        QUEUED     --> |Removed| SKIPPED
        DOWNLOADED --> |Removed| SKIPPED
        SKIPPED    --> |Retry Run| QUEUED
        ARCHIVED   --> |Retry Run, or Retention Widened| QUEUED
    end

    %% Explicit states
    UPCOMING((Upcoming))
    QUEUED((Queued))
    DOWNLOADED((Downloaded))
    ERROR((Error))
    SKIPPED((Skipped))
    ARCHIVED((Archived))

    %% Class assignments
    class New,A1 initialState;
    class UPCOMING,Q1,Q2,Q3,DL_IP activeState;
    class DOWNLOADED,SKIPPED,ARCHIVED finalState;
    class ERROR,ERR_BH errorState;

  %% Styling for dark mode
    classDef initialState fill:#2e2e2e,stroke:#888888,stroke-width:2px,color:#ffffff;
    classDef activeState  fill:#3e3e3e,stroke:#aaaaaa,stroke-width:2px,color:#ffffff;
    classDef finalState   fill:#264653,stroke:#1b3a4b,stroke-width:2px,color:#ffffff;
    classDef errorState   fill:#c0392b,stroke:#992d22,stroke-width:2px,color:#ffffff;
```

**State Definitions and Transitions:**

**1. UPCOMING**

- **When set:** A newly discovered item is a live stream on air. One that is only announced, such as a scheduled premiere, fails extraction (yt-dlp raises its "will begin" reason unless `--ignore-no-formats-error` or `--wait-for-video` is passed), so a sync records it as `rejected` with rule `unavailable` until it starts.
- **Transitions to:**
  - **QUEUED** — as soon as its VOD becomes available.
  - **ARCHIVED** — if it falls outside the “since” or "keep_last" window without ever queuing.

**2. QUEUED**

- **When set:**
  - A new VOD is first discovered.
  - An UPCOMING item transitions to VOD-ready.
  - A retry run requeues it: every ERROR download of the feed, or the downloads it names, whatever their status (a DOWNLOADED one is fetched again in place instead).
  - An apply run restores an ARCHIVED download that a wider `since` or `keep_last` brings back into retention.
- **Transitions to:**
  - **DOWNLOADED** — on successful download.
  - **ARCHIVED** — if it falls outside `since` or `keep_last` before it is downloaded.
  - **SKIPPED** — when removed.
  - **ERROR** — if a download attempt exceeds max retries.
  - **(remains QUEUED)** — if a retryable failure occurs (retries bump, but not max).

**3. DOWNLOADED**

- **When set:** A media file has been fetched and stored successfully. On a feed with `transcribe` on, it is shown as PROCESSING and kept out of the RSS until its processing is done (see [Holding new episodes](#holding-new-episodes)); that is not a stored status.
- **Transitions to:**
  - **ARCHIVED** — later pruned per retention rules.
  - **SKIPPED** — when removed.
  - **(remains DOWNLOADED)** — when retried: it is fetched again in place, and a failed fetch leaves its row and file as they were.

**4. ERROR**

- **When set:** A fetch or download failure has hit the retry limit.
- **Transitions to:**
  - **QUEUED** — when a retry run requeues it for another attempt.
  - **ARCHIVED** — when the pruner applies retention.

**5. SKIPPED**

- **When set:** A user explicitly marks a download as “skip.” Any other state can be transitioned to this one.
- **Transitions to:**
  - **QUEUED** - when a retry run names it. A sync leaves it alone, even when the source still lists it.

**6. ARCHIVED**

- **When set:** Pruner moves UPCOMING, QUEUED, DOWNLOADED, or ERROR items out of active retention (`keep_last` or `since`).
- **Transitions to:**
  - **QUEUED** - when a retry run names it, or when an apply run widens `since` or `keep_last` so that it falls back inside retention (queue cause `restored`).

---

## Processing Flow

```mermaid
sequenceDiagram
  autonumber
  participant S as Scheduler
  participant RM as RunManager
  participant DC as DataCoordinator
  participant DB as Database
  participant YW as FeedSource
  participant FM as FileManager

  S->>RM: start_sync(feed_id, trigger)
  RM->>DC: sync(feed_id, feed_config, run, since), holding the lock

  Note over DC,YW: Phase 1: Enqueuing
  YW->>DC: Fetch latest media metadata for feed
  DC->>DB: Insert new downloads (UPCOMING/QUEUED), transition listed UPCOMING to QUEUED (if VOD ready)
  DB->>DC: Pull remaining UPCOMING downloads whose published time has passed
  YW->>DC: Re-fetch metadata for them
  DC->>DB: Transition UPCOMING to QUEUED (if VOD ready)

  Note over DC,FM: Phase 2: Downloading
  DB->>DC: Pull QUEUED downloads
  DC->>YW: Send for download
  YW-->>YW: Download media into the download's own staging directory
  DC-->>DC: Convert the media in the staging directory
  DC->>FM: Move the finished file into place, replacing the served one
  DC->>DB: Mark as DOWNLOADED only if still in the status it was read in, update metadata

  Note over DC,FM: Phase 3: Pruning
  DB->>DC: Pull downloads to prune (by retention rules)
  DC->>FM: Mark files for deletion
  DC->>DB: Mark downloads as ARCHIVED

  Note over DC,DB: Phase 4: RSS Generation
  DB->>DC: Pull DOWNLOADED downloads for feed
  DC-->>DC: Generate RSS XML, persist to disk
  DC->>FM: Delete media files a re-download superseded at another extension
```

The `Scheduler` starts a sync run, and the `RunManager` has the `DataCoordinator` carry it out in four distinct phases using specialized services. Each phase and each download is recorded on the run as it happens. A retry and an import run the same way with a different first phase; a metadata refresh re-fetches the metadata, thumbnails and transcripts of the downloads it names, which keep their status and media, then only rewrites the RSS, without downloading or pruning:

1.  **Enqueuing Phase**: The `Enqueuer` performs a two-stage process:
    - Fetches latest metadata from the feed source, inserts new downloads, and queues the listed UPCOMING ones now available as VOD
    - Re-polls the remaining UPCOMING downloads whose published time has passed

    Feed metadata is not written here; apply runs write it, through the reconciler.

2.  **Download Phase**: The `Downloader` processes queued downloads:
    - Downloads media files to temporary locations via the feed's `FeedSource`
    - Converts each file with the feed's `media_conversion` preset via `MediaProcessor`; the run is in the `convert` phase while it does, and back in `download` for the next file
    - Moves completed files to permanent storage via `FileManager`
    - Updates database with DOWNLOADED status and final metadata

3.  **Pruning Phase**: The `Pruner` applies retention policies:
    - Identifies downloads that exceed `keep_last` or fall outside `since` date
    - Removes media files from storage and marks downloads as ARCHIVED

4.  **RSS Generation Phase**: The `RSSFeedGenerator` creates podcast feeds:
    - Releases the DOWNLOADED items no longer held (sets `released_at`) and fetches the released ones from the database
    - Generates RSS XML and persists it to disk atomically (tmp + rename)
    - Every channel carries `<itunes:block>Yes</itunes:block>`, so no directory lists it and Pocket Casts does not match a mirror to the show it copies
    - RSS is served directly from filesystem via HTTP `FileResponse`

Each phase includes comprehensive error handling and retry logic. Failed operations increment retry counters and transition downloads to ERROR status when limits are exceeded.

### Preview

A preview (`operations/preview.py`, `preview/`) tests what a config, or an edit to it, would select from the feed's source, and writes nothing a sync reads. The candidate config comes from the same splice and validation a write uses, run on the text in force without writing it.

- **Capture.** A run of kind `capture` lists the source's newest `limit` items flat, then has yt-dlp extract each one in full through `--load-info-json`, with only the options in `yt_args` that change what the source returns (network, geo, authentication, workarounds, extractor options, cookies, `--js-runtimes`), found with yt-dlp's own parser. It drops `automatic_captions`, `subtitles`, `heatmap` and `thumbnails` from each entry, and the fields yt-dlp copied onto it from the formats it chose (`vcodec`, `ext` …), which a replay chooses again with the feed's own format selection, and stores the result under `tmp/.preview/<hash of url>/`, with the order the source lists its items in and the items that failed. A capture is reused for 6 hours when it holds at least `limit` items; `recapture` takes a new one, and taking any capture deletes every other that has expired. A call that finds no capture starts one and returns `{"status": "capturing", "run": …}` when it is not done within the hold; the next call for that source picks it up. yt-dlp's exit tells an item that failed (exit 1 with that item's error) and a break filter's stop (101) apart from a failure of the whole process (a signal, a usage error, a crash, any other exit): a capture whose extraction fails as a whole fails its run with yt-dlp's last lines and stores nothing, and a replay yt-dlp refuses is an invalid edit (422 over REST, a tool error over MCP) carrying yt-dlp's message, or a 500 when yt-dlp was killed.
- **No lock, no history.** A capture runs beside other runs instead of waiting for the feed lock, so a preview behind an hour-long download still answers. yt-dlp rewrites its cookies file in place when it exits, so a capture gives yt-dlp its own copy of the cookies file a sync reads, in the place a sync passes it, rather than share the file. `cookie_jar` decides that file for both: the server's when one is configured, since anypod passes it after the feed's arguments, else the feed's own `--cookies`. A capture also drops the `cookies` yt-dlp serializes onto entries and formats. A preview is a dry run: a capture run writes no events (its `run` row alone records it), and a preview moves no cursor and stores no download.
- **Replay.** `YtdlpWrapper.replay_capture` lists the stored capture through `YtdlpCore.replay_downloads_info`, the listing a sync runs with `--load-info-json` in place of the URL and `--simulate` forced, with the argument builder a sync lists the source with and `since` standing where the cursor would. yt-dlp decides the filters, the format choice and where the lazy `--break-match-filters` ends the listing, offline; `select_download_entries` and `_sightings` then give each entry the rule a sync's history would record. A stored entry carries every field, so yt-dlp checks filters and `since` on it before the `pre_process` stage at which a sync observes entries; such an entry gets the rule `_unprinted_rejection` gives one a sync observes and does not print. When `since` ended the listing, a second replay without match filters shows which entries pass the checks yt-dlp makes before its break filter (`--dateafter`, `--match-title` and their kin); the first of them `since` rejects is where the listing stopped. yt-dlp ignores `--playlist-items` on a loaded capture, so the capture is first cut to `keep_last` as yt-dlp cuts a listing, by position at every level of nesting, and an attachment past it can neither be taken nor end the listing. The replay leaves out the options a capture already applied, and those that would write what a sync reads (`--download-archive`, `--force-write-archive`, `--print-to-file`), delete or run something even while simulating (`--rm-cache-dir`, `--exec`, `--use-postprocessor`), reach the network (`--check-formats`, SponsorBlock, `--batch-file`), bring any of these in from a file (`--config-locations`) or undo the simulation (`--no-simulate`). A contract test (`tests/anypod/preview/test_replay_contract.py`) serves the sanitized snapshots as live sources and checks that the replay selects what `fetch_source` selects and gives every entry the sync saw the rule its sightings give.
- **Result.** Each of the source's newest `limit` entries is `selected` or `rejected` with a rule: one a sync records (`filter`, `before_since`, `duplicate`, `unavailable`), or one only a preview can give, for an entry a sync's listing never reaches: `beyond_keep_last`, or `not_reached` after the entry `since` ended the listing on, which `stopped` names. `changes` compares the selection with the feed's stored downloads, and `config_effects` describes what the write would do beyond the file, from `plan_retention_change`, `plan_transcript_change` and the pruner's candidates, as the reconciler decides it: downloads restored or archived, a cursor reset, and the DOWNLOADED downloads whose transcripts are fetched, deleted or fetched again. `not_replayable` lists what the replay cannot reproduce: the options that change what the source returns and differ from the capture's, which a new capture tests, the options it leaves out, those whose effect a capture cannot show (`--playlist-items` and its kin, which yt-dlp ignores on one, and `--skip-playlist-after-errors`, since a capture holds no failed items to count), filters on a field the lean capture dropped or on one yt-dlp sets from how it listed the playlist (`n_entries`, `playlist_count`, `__last_playlist_index`), which a capture's full listing sets and a sync's keep_last or lazy listing does not, and a metadata rewrite at yt-dlp's default `pre_process` stage (`--parse-metadata`, `--replace-in-metadata`) beside a filter, which a replay checks on the stored fields before the rewrite while a sync checks only a flat item's fields before it.

### Transcript search

`search_transcripts` and `read_transcript` (`operations/transcripts.py`) read every episode's transcript through `TranscriptStore` as sentences: a start, an end, a speaker and the text, plus whether the transcript is the source's or anypod's. Source captions are cut into sentences at sentence ends and at the captioner's speaker marks (`>>`, a line opening with `-`), drop the repeated lines of YouTube's rolling captions, are cut after 15 seconds without punctuation, and are timed in whole seconds; they name no speaker. Times are written `h:mm:ss`, or `m:ss` under an hour, in results and arguments alike.

- **Index.** `TranscriptIndex` is SQLite FTS5 (`unicode61`, diacritics removed, no stemming) in `transcript_index.db` in the data directory, apart from the application database. It is derived data, brought up to date by a sync: it compares each DOWNLOADED download's transcript fingerprint with the one it indexed, indexes the changed episodes again, each under the fingerprint of the file and layers that load actually rendered so a change landing mid-sync is read again on the next, and drops the ones that are gone. An episode indexed again replaces its old rows in one transaction, so it is never missing from search in between. Syncs run one at a time in the background, started by `request_sync()`: at the server's start, when `TranscriptionQueue` publishes a transcript or recognises earlier episodes' voices, when `DataCoordinator.regenerate_rss` writes a feed's RSS (every run, and every operation that changes a feed's episodes, ends there), and when an `EpisodeEdit` commits, so a caller of `commit()` does nothing more. A request while a sync runs makes exactly one more follow it. A search waits only for the first sync since the server started, running one itself if the start's failed; after that it never waits, and answers from the index as it stands, in one SQLite read snapshot beside the writing sync (WAL). The episodes a search may return are the DOWNLOADED downloads the database has at that moment, so one removed is never returned, though its rows stay until the next sync. A missing file, or one from another `INDEX_VERSION`, is rebuilt; the 1,256 stored transcripts take about 40 seconds.
- **Matching.** Every word must appear somewhere in the episode, a word also matches longer words starting with it, `"phrases"` keep their order, `OR` accepts either side and `-word` excludes an episode; any other punctuation only separates words. Each episode is indexed whole, which decides whether it matches; once per speaker, so that with `speaker` an episode matches only when that speaker says every word; and in chunks of about 40 seconds that never span two speakers. Episodes that say every word within one chunk rank first, by BM25 of that chunk; the others follow by BM25 of the whole episode.
- **Passages.** Up to three chunks per episode, those holding every word first, and with `speaker` only that speaker's; each is cut to the sentence that meets the most of the search and its neighbours, about 30 words, and holds every match touching that sentence, including a phrase that runs on into the next. A phrase that runs across two chunks is found in the episode's sentences instead, so every episode returned has a passage. `source_url_at_start` opens YouTube and X links at the passage's start with `t`; other sources' links cannot carry a time.
- **Reading.** `read_transcript` returns sentences from the one under `start` until `end`, the end of the episode, or 2,000 words, and `next_start` where to read on. Sentences starting in the same second never straddle two reads; when they alone pass 2,000 words they are returned whole, so `next_start` always moves on.

### Clips

`create_clip`, `list_clips` and `remove_clip` (`operations/clips.py`) cut and keep clips; `ClipLibrary` (`clips/library.py`) renders them and `ClipPages` (`clips/pages.py`) serves them.

- **Cutting.** ffmpeg encodes both streams again from the asked-for start, so a clip starts and ends where it is asked to rather than on a keyframe: H.264 (`veryfast`, CRF 23, 720p at most, `yuv420p`, each frame kept at its source time rather than rounded to the frame rate) with AAC in MP4 when the episode has a picture and `audio_only` is not set, AAC alone in M4A otherwise, with `+faststart` so playback starts before the file arrives. Captions on an episode without a picture make an MP4 of the podcast's artwork fitted into a 720 px square at 25 frames a second, black when the feed has no artwork. Decoding and encoding take two threads each and the filters, scaling and captions, one. A video clip also gets a JPG of the frame at 1 second for link previews. Times asked for are kept to a tenth of a second.
- **Whole words.** On an episode with anypod's transcript, a cut never slices a word. Each word could start a cut up to 0.1 s before it, in the silence short of the word before, and end one as far after it. A word whose start is within a second of `start` offers its start, and one whose end is within a second of `end` offers its end, unless that place falls inside another word; the cut takes a pair of those that holds whole words, its first word no later than its last, and a side with no word near it stays as asked. Times are asked to a tenth, as the tools report them, and the transcriber times words in 80 ms steps, so one tenth can name two places: a sentence reported to start at 5:59.0 whose first word runs from 5:58.96 to 5:59.04 lies nearer the place after that word than before it. So a side asked at a time some sentence is reported to start or end at ranks its places by, in turn, how many tenths that time lies outside the tenths each place is reported at (from its word's edge to where the cut falls), whether the place is that sentence's own start or end, and the distance; a side asked at any other time, such as a whole second, takes the nearest place, and the pair is the one whose ranks come first, then whose places lie nearest. Asked at a sentence's reported start and end, a cut holds all of that sentence: every one of 5,542 sentences across the demo's six transcripts, but one where two sentences are reported to start at the same tenth, against 4,666 starts and 5,338 ends when the nearest place won; 22 more sentences meet the next at words that overlap, where no cut is clean. The result's `start` and `end` say where it was cut, to a tenth. Cuts stay to the millisecond rather than on tenths, which would cut into the word beside it in more than half of all cuts. Asking again at the times the result reports is a new clip, since a clip is what was asked, but it is cut at the same times, except in fast speech, where the reported tenth lies as near a neighbouring word's place, and where a reported time is also a sentence's reported start or end: there the cut takes that sentence's first or last word, which can be a short word just outside the cut reported. That is the price of cutting whole sentences at the times the tools report: 21 of 1,238 cuts across the Decoder episode `ANV3tE5ywv0` (1.7 %) move by a word, and 315 of 12,904 across the demo's six transcripts (2.4 %).
- **Captions.** `captions` burns the transcript into the picture with libass, through ffmpeg's `ass` filter, in one of three styles: `highlight` (three or four words in Montserrat ExtraBold capitals, the spoken word yellow), `speakers` (up to two lines of Inter SemiBold, each measured to fit the frame, under the speaker's name, as the transcript gives it and smaller when it is too wide for one line, in a colour each speaker keeps through the episode; nothing over a stretch with no speaker) and `pop` (one word at a time in Anton, scaling in, a word under four letters riding with the next). Omitted, they are `highlight` on an episode with a picture and anypod's own transcript, otherwise none. `highlight` and `pop` time each word by its own start and end, so they need anypod's transcript; `speakers` works from sentences, spreading a sentence's time over its words by their length when the transcript does not time them, so it also works on the source's captions. Sizes are shares of the frame's width, so a capital letter is 15 px tall on a phone held upright, where a frame is about 360 px wide, a pixel over the 14 px that is readable there (`pop`'s are 22 px). `speakers`, which shows the most words, gives that up where its name, two lines and the space below them would reach above the lower third of the frame's height, measured to the top of the name's capitals and their outline: its letters are drawn smaller to stay within it, the name at the words' size. Sized by the width alone, a 16:9 frame's caption took 46 % of its height; within the third, its capitals are about 10 px tall at 360 px wide. A square frame's caption fits the third at full size. Each line is measured with its font's own advance widths, read from the font file, and words are put together so that every line fits the frame less its side margins: libass would break a wider line itself and give the caption a line more than its style allows, as it did for about one `speakers` caption in nine. `highlight` and `pop` also hold a line to a count of letters (20 and 14), so a caption shows a few words at a time; a `speakers` line holds as many words as fit its width, so smaller letters hold more. A `speakers` caption breaks where its two lines come out most even. Over the podcast's artwork, whose colours nothing controls, a shade darkens the bottom of the frame for the whole clip, black at 80 % from a little above the highest caption the style can show, its top edge blurred into the picture, so captions read over any cover, even one the colour of their letters; over an episode's own picture they are drawn without it. A caption shows from its first word's start until the next caption starts, and never more than 0.6 s after its last word ends or past the clip's end, so it clears in a silence; words that start at the same time are shown as one; a caption that would be on screen for less than its style's shortest time (0.8 s, 1 s, 0.35 s) takes in the next word while it fits, even across a change of speaker in `highlight` and `pop`, which show no names. A `speakers` caption stays on screen 5 s at most: once its letters were drawn small enough to stay in the lower third, two lines held up to 28 words, and over the demo's six episodes one caption in six stayed longer, up to 10.7 s, read in about 3 and then left waiting for the speaker. One whose words take longer to say ends after the last word said within 5 s of its start that still keeps it a second on screen, and one that ends a phrase wins over any later word: a sentence's end, a comma, or a silence of 0.3 s or more, which one gap between words in twenty is. The next caption starts there. A caption whose words are said within 5 s but whose 0.6 s after them would take it past 5 s just leaves at 5 s, as does a lone word the transcript stretches over a silence. On those six episodes, captions are now on screen 3.04 s at the median, 4.80 s at the 90th percentile and 5.00 s at most. In `speakers` a change of speaker always starts a caption, and a turn shorter than a second between two turns of one speaker, with no pause around it, is shown as theirs: the diarizer often gives a lone word mid-sentence to the other voice. Captions are drawn from the transcript, read through `TranscriptStore`, when the clip renders, and are part of its picture from then on. Transcript text is untrusted: it reaches libass only in a script file anypod writes, never on ffmpeg's command line, with white space flattened, control characters dropped, braces escaped and a zero-width space after each backslash, so it can add no line, tag, line break or escape. The fonts, under the SIL Open Font License, ship in `clips/fonts/` with their licences, and ffmpeg is pointed at that directory.
- **Rendering.** A render is not a run and does not wait for a feed's lock. Renders queue behind each other, one at a time, in the background; the call holds up to 20 seconds and returns the clip `rendering` with a `note` estimating the time left when it is not done, from ffmpeg's progress once it reports any. The file is written beside its final name and renamed when complete. A render that fails, including an ffmpeg that dies while the server runs, deletes its clip, so the same arguments cut it again. A render the server's shutdown cancels leaves its clip `rendering`, and the next start renders it again, or deletes it when the episode's media is gone; ffmpeg runs in its own session, so a terminal's Ctrl-C reaches the server and not ffmpeg. The same arguments sent again also render a clip left `rendering` that nothing is rendering, as when the request that stored it was cancelled. Removing a clip deletes its row before stopping its render, so a call holding for it is refused rather than given dead links.
- **What is said.** `first_sentence`, `last_sentence` and the page's transcript are the episode's sentences with a word in the clip (on the source's captions, which time no words, the sentences that overlap it), so a sentence reported to end where the clip starts, after its last word, is not among them. They are read as the transcript is now, so a transcript corrected later shows corrected: the page and `create_clip` read it from `TranscriptStore`, and `list_clips` from the search index, which keeps each sentence's text and the unrounded times of its earliest word's start and latest word's end, for each episode the index holds at its transcript's current fingerprint. An episode it holds at an older one, as just after a correction before the next sync, or any episode before the first sync since the server started, is loaded from `TranscriptStore` instead, once for all its clips; a listing never waits for a sync. So is a clip several sentences overlap when one of them runs from before the clip to after it: where two speakers' sentences interleave, that one can have no word in the clip, and only its words tell. Read from the index, a clip that lies wholly inside a pause within one sentence, holding none of its words, counts that sentence as said in it. Checking the fingerprints of a listing's six episodes takes about 7 ms; loading one transcript takes 60 to 100 ms. `query` on `list_clips` uses `search_transcripts`' word rules over the title and those sentences.
- **Keeping.** A clip's files live under `clips/<feed_id>/`. Removing the episode or retiring the feed keeps them; a purge deletes them with the feed. Opening the page or one of its files records `last_opened_at`, written only when the stored time is over an hour old and never for a request that finds no file, and a daily job deletes clips not opened within `clip_retention`.
- **The page.** One server-rendered HTML document with its styles and script inline: the podcast's artwork and title, the episode's title and date, the clip's title, the player pinned to the top in the shape of the clip's picture, which the browser takes from the file, no taller than 40 % of the screen, links to the full episode at the clip's start and to the file, and the transcript, whose spoken sentence is marked and kept in view until the reader scrolls. Open Graph tags give a link a card with the clip's title, the podcast and the clip's length, and the thumbnail or the artwork.

### Transcription

A feed with `transcribe` on gets anypod's own transcript of each episode, made on the server's CPU by the pipeline the speech-recognition bake-off chose. It replaces the source's captions everywhere a transcript is read: `TranscriptStore` reports `anypod` once `transcribed_at` is set and renders the raw transcript to sentences, the search index re-reads the episode when its fingerprint changes, and the RSS links `/transcripts/{feed}/{download_id}/anypod.vtt`, written from those sentences with the speaker's name or `Speaker N` as a voice span on each cue and each cue timed by its words to the millisecond. A raw transcript that cannot be read fails a direct read naming the episode, and is left out of search, logged once, until it changes. The source's captions stay on disk and are served until then.

- **Queue.** The queue is the `download` table: an episode waits while `transcription_queued_at` is set, it is DOWNLOADED and its feed's row has `transcribe` on (the config as applied, not the file), and the newest request goes first, then the newest published. The Downloader queues an episode as it marks it DOWNLOADED; turning `transcribe` on queues nothing, since it applies to episodes downloaded from then on, and turning it off empties the feed's part of the queue; `refresh_metadata` with `transcript` in `what` queues the episode again, even when its source can no longer be read; the run then fails for its metadata, and its error adds that the transcript is still being redone, while an episode that is not DOWNLOADED is not queued and the run records an error saying so. `TranscriptionQueue` takes `transcription_workers` episodes at a time (one by default), beside syncs and without the feed lock, and clears `transcription_queued_at` only when it records the outcome, so an episode in progress when the server stops is taken again at the next start. Every transition that replaces or removes an episode's media (downloaded again, retried, archived, skipped) clears `transcribed_at` and `transcription_queued_at`, queuing new media again when the feed transcribes, and the raw file is deleted with the media. A worker's result is recorded only while the episode is still DOWNLOADED with the `transcription_queued_at` it was taken with: an episode that left the queue, was queued again or changed its media meanwhile publishes nothing, and one queued again is transcribed again. Retiring a feed turns its `transcribe` off. Syncs never write these columns back.
- **Worker.** Each episode runs in `python -m anypod.transcription.worker`, at `nice` 10 with `transcription_threads` threads, in its own session, and dies with the server. `transcription_workers` of them run at once, each taking the next episode that no other has taken; which episodes are taken is kept in the server's memory, not the database, so an episode in progress stays queued there and a restart takes it again. Each runs in its own directory, `tmp/.transcription/<n>/`, and the server empties `tmp/.transcription/` when the queue starts. Workers times threads has to fit the CPUs the server may use, a container's CPU limit included, or every worker is throttled: with 13 CPUs, two workers on 6 threads each go about 5.2 times faster than real time apiece, 10.4 together, while under an 8-CPU limit one worker on 8 threads goes 5.8 and two such workers 3.1 together. ffmpeg, limited to the same threads, decodes the audio to 16 kHz mono samples in the worker's directory, read through a memory map; each stage loads its model, runs, and frees it before the next, and a stretch of any length is decoded in the same 60-second chunks. A crash or an out-of-memory kill ends only that process, and the server records it. However the worker ends, the server kills its process group, ffmpeg included, and removes its directory. The worker writes the raw transcript there; the server moves it into `raw_transcripts/` in the same transaction that records it. A failure that belongs to one episode, such as a folder that cannot be created, fails that episode; only failures every episode shares, such as models that cannot be fetched, make the worker wait; one worker at a time checks and fetches the models, so two never download them at once. A held episode does not wait for the models: it fails with `the speech models could not be downloaded.`, which releases it, so an unreachable model host never keeps new episodes out of the RSS, while one already in the RSS stays queued. The server imports none of the speech stack: the worker's exit protocol is in `transcription/protocol.py`.
- **Pipeline.** The diarizer (pyannote segmentation 3.0 with the TitaNet small speaker embedding, through sherpa-onnx) hears the audio in one-hour windows, which keeps the worker near 5 GB however long the episode (2.3 GB for 46 minutes, 5.1 GB for 3.8 hours, 4.6 GB for 5.3 hours); the diarizer splits each person into many voices (150 to 300 an hour), which are joined by average-link clustering on their mean embeddings, across windows and within them. Two groups join while they are at least 0.55 alike in cosine similarity, or at least 0.4 alike when one of them holds under 5 % of the speech. The stricter bar between main voices is for people recorded in one room, whose embeddings share the room's sound: on 28 measured episodes two different people were at most 0.53 alike on average, and above 0.4 on five, four of them recorded in one room, while one person's voices were 0.54 to 0.86 alike. A single bar at 0.4 joined both hosts of those shows into one voice; a single bar at 0.55 left each person's short fragments as separate small voices. With both bars, none of the 28 episodes has fewer main voices than people, 14 of them not looked at while choosing 0.55; set as the only bar for main voices, the strict one joins two people at 0.48 and below on both sets. The cost is that some material that used to join a main voice now stands as one of its own: on one Destiny episode the hour he spends on another streamer's call is an 11 % voice beside his 49 %, and on one WAN Show 6 % of cross-talk between the hosts is a voice of its own, which voice matching leaves as a speaker of its own, since Linus's own voice is more alike him. Parakeet TDT 0.6B v3 (int8 ONNX, greedy) decodes 60-second chunks that overlap by 10 seconds, each word kept by the chunk whose middle it is nearest. A blank of 2.5 seconds or more between words, of which the diarizer hears at least a second as speech, is decoded again from 10 seconds before it to 10 seconds after, and the words that start inside it are added, except a word that repeats one already there within one 80 ms frame. A word the first pass times at a chunk's midpoint can be kept by both chunks or by neither; on the test episodes that duplicates 0 words in 46 minutes and 13 in 5.3 hours, with no more words missing at chunk midpoints than elsewhere, so it is left as the bake-off measured it. Every voice with at least 5 % of the words gets a voice print, the mean ERes2Net base embedding of the middle 10 seconds of its 40 longest stretches. ERes2Net can also cluster, but on the bake-off's episodes it found speaker changes at 4.4 points lower precision than TitaNet, so the diarizer keeps TitaNet.
- **Raw transcript.** `raw_transcripts/<feed>/<download_id>.json` holds every word with its start and end, the diarizer's stretches of speech under labels `v1`, `v2` in order of first speech, the voice prints, the audio's duration and each model pinned to its revision. Reading it leaves out a print that is not 512 finite values of non-zero length, so its label reads as one without a print, and nothing further in checks prints again. It is written once and never rewritten; what readers see is a rendering of it with its layers (below). Rendering it (`transcripts/render.py`) gives each word the stretch that overlaps it most, or the nearest within a second, gives the words of each move to its label, applies the spelling layers, numbers the voices that say at least 0.3 % of the words `Speaker 1`, `Speaker 2` in order of first appearance in the raw words, before any move, and puts a voice's name in place of its number when it has one, so naming one voice never renumbers another, leaves words nobody said and words of smaller labels (short stretches the diarizer could not join to a voice) without a speaker, and ends sentences at their punctuation, at a change of label or after 30 seconds, timed to tenths, so a sentence a move gave part of to another label is two sentences, split where the move starts or ends. Each sentence keeps its words' own times.
- **Speakers.** In the transaction that publishes a transcript, once it has checked that the episode still waits for it and so holds the database's write lock, the prints stored for the episode's feed are read and each of the transcript's voice prints is compared, by cosine similarity, with the mean of every known speaker's prints on that feed, and the voice takes the speaker it is most alike when that is at least 0.73 (`transcripts/voices.py`); otherwise it starts an unnamed speaker. A voice is never compared with another podcast's speakers, so the same person on two feeds is two speakers; voices of one episode are compared with the speakers known before it, never with each other: the diarizer already told them apart. A known speaker is taken by at most one voice of an episode, the one most alike it, the first heard on a tie; another voice whose best match is that speaker starts a speaker of its own, rather than falling to its second best. The diarizer keeps two main voices of an episode apart only when their fragments are under 0.55 alike on average on its own model (Pipeline, above), so two voices that both resemble one known person are more often two people, or their cross-talk, than one: on 35 transcripts from the current diarizer, recognised in order, two voices of one episode were most alike the same known speaker once, and that was one WAN Show's cross-talk between Linus and Luke, 0.810 like Linus beside Linus's own voice at 0.898, and no person's two voices both reached their speaker. A person the diarizer did split is joined by the editor, which gives the second label the name the first was recognised under. A speaker's later prints join its mean whether it is named or not. The mean is used rather than each print, the best of them or the first: replaying the bake-off's 22 episodes in order, every rule merged no two people and split no one between 0.72 and 0.78, but on anypod's own transcripts a host whose prints from two earlier episodes scored 0.688 and 0.694 one by one scored 0.730 against their mean, so only the mean kept him; and the best of many prints is a comparison with each of them, whose chance of finding a stranger close grows with every episode a speaker is in, while the mean stays one comparison. 0.73 sits in the middle of that band: a wrong merge puts one person's name on another across the archive and no tool undoes it, while a missed match only leaves a `Speaker N`. On 18 episodes anypod transcribed itself (10 of Decoder, 4 of the WAN Show, 2 of Destiny and one each of two feeds whose hosts appear nowhere else), every recurring host's voice landed on one speaker in every episode, and no two people shared a speaker except where the diarizer had given two people one label; the closest a stranger came to a known speaker was 0.675, and the least alike a person was to their own earlier voices was 0.730. A redo first forgets the episode's own earlier voices, fixes and moves, and with them every speaker left without a voice, name included, as a purge does; its new voices are then compared with other episodes' prints alone, so a voice its earlier transcript got wrong, such as two people under one label, cannot pull the new voices onto one speaker and one name. A host known from other episodes is still recognised from them, and a speaker this episode named that other episodes' voices have joined keeps those voices and its name; a voice heard only in this episode starts unnamed, and the editor's run on the new transcript names it again. When the queue starts, it first recognises the voices of every transcribed episode that has none, oldest transcription first, so an episode transcribed before speakers existed joins them. The matching runs in the server process in plain Python (`math.sumprod` over a few thousand 512-value prints), so the server still never loads NumPy.
- **Layers.** Four layers lie over the raw transcript and are applied in this order: the editor's moves, each giving its words to its label, a later move winning where two cover the same words; the podcast's remembered spellings, in two passes, the ones the owner set and then the editor's; the episode's fixes, batch by batch, where the episode whose edit remembered a spelling applies it, after the fixes of the batch it was made in, so that it reads the words the edit's earlier batches wrote and is never applied twice; the names of its voices' speakers, which a moved passage reads under, since a move gives words to a label and the label has the name. Voices keep the diarizer's split: a move changes no voice print, no label's number and no share in the editor's first message, so a wrong move cannot teach the server a wrong voice. `share` in `read_transcript` counts the words each speaker reads as saying, after moves, since it is read beside the sentences it describes. A spelling replaces its words wherever they appear as whole words, ignoring case as `fold` folds it, character by character (the same comparison as `spelling_key`, so a dotless `ı` is not an `i` and a final sigma is a sigma), with the words around it and their punctuation kept; all the spellings of one pass are matched against the text as it stood before the pass, in one scan from its start: at each place the longest spelling that matches there wins, and the scan goes on after the words it matched, so a spelling can match again right after a match that overlapped it. Wrong sides that differ only in case are one spelling, the one listed first. The owner's spellings, the podcast-wide ones set with `fix_spelling` and an episode's fixes made with it, write words that are the owner's, a word at a time: a pass of the editor's matches only within the stretches between them, at every render, so no edit after a correction changes what the owner wrote. A pass is all the owner's spellings or none of them. An episode does not apply a spelling the editor remembered whose `spelling_key` one of the owner's fixes of that episode has, which would otherwise rewrite those words in the first passes, before the owner's fix; an editor's spelling that overlaps an owner's fix of another episode without sharing its key can still do that. The wrong sides of a pass are woven into one regular expression shaped as a trie, so a pass costs about the same with 300 spellings as with one: rendering a 5.3-hour episode with 300 remembered spellings takes 0.26 seconds, as with one, where a pattern per spelling took 2.7. Replacing as many words as there were keeps each word's times; replacing a different number shares the replaced words' span, from the first one's start to the last one's end, among the new words in proportion to their length, so `Peace go` read as `Pisco` lasts from `Peace` to `go`. A replacement takes the speaker of the first word it replaces. Sentences are cut after the spellings, so the sentences, their word times (the captions' view) and every reader see the corrected text. `TranscriptStore` reads the layers with each load, and an anypod transcript's fingerprint adds a digest of its layers to its file's: a remembered spelling changes the fingerprint of every episode of its feed, and so does turning its `remember_spellings` on or off, a name every episode with a voice of that speaker, a fix or a move its own episode, and nothing needs transcribing again.
- **Edits.** `TranscriptEdits.open(download)` (`transcripts/edit.py`) starts an edit of one episode for the editor, holding everything in memory; it opens on the episode as readers see it, with every layer it has: the podcast's remembered spellings, the episode's own fixes (an earlier edit's and the owner's corrections), its moves and the names of its labels, printless ones included. `commit(event)` writes the whole edit, the event that records it, the episode's `edited_at` and its place in the chapters queue in one transaction (`LayerDatabase.commit_edit`), so an edit that is never committed leaves no trace. The commit is refused whole with `TranscriptChangedError` when the episode was transcribed again or removed, which that transaction checks against the `transcribed_at` the edit was opened on; when the episode's layers differ from the ones it opened on, by their digest, which is how a correction made during the run shows; when it joins a label to a speaker that no longer has the name the edit knew it by (another episode's redo can delete that speaker, SQLite can give its ID to a new one, and a correction can rename it); when it gives a name another speaker of the podcast took meanwhile; when it changes speakers and a label with a print no longer belongs to the speaker it belonged to when the edit opened, in this feed, as after a correction combined that speaker into another and then unnamed that one, which reads as before; and when it remembers a spelling whose wrong side the owner set or removed meanwhile, or its podcast stopped remembering spellings. `view()` gives the editor's first message its parts: each numbered label with its share of the words and the name it has, the names the podcast has used before (its named speakers and, while it remembers spellings, the right sides of the ones it remembers, ordered by the episodes the speaker is in plus the misspellings remembered for the name, at most 300), and the transcript with every spelling and move so far applied, its speakers still labels. `fix_spelling(fixes)` applies one batch, each fix marked `remember` or not, against the text as it stood before the batch, and returns for each fix the places it changed and the first one in context, four words each side, or 0 places, which keeps nothing of it; a remembered fix joins the podcast's spellings, which every other episode applies before its own fixes, and replaces a remembered spelling with the same wrong side. A fix marked `remember` stays in its episode, as an ordinary fix, on a podcast that remembers no spellings, when its wrong side is one the owner removed or set with the correction tools, and when any of its places is the owner's words. A fix whose every place is the owner's words changes nothing, and its reply line says `"SST.dev": the owner corrected these words, nothing changed.` `name_speaker(label, name)` takes a `Speaker N` label: one with a print names its speaker for every episode of the podcast with that voice, or, when another of the podcast's speakers already has the name, moves every voice of the label's speaker to that one; one without a print, under 5 % of the words, is named in its episode alone, joining the speaker with that name or starting one. A label the edit named earlier can be named again: the edit keeps the name it gives each label and works out the speaker changes again from the speakers as it opened, so the earlier name leaves nothing behind, and a label that joined the earlier name's speaker keeps it. It refuses, changing nothing, a name that is empty or a label such as `Speaker 6`, a label the episode does not number, a label with a print whose speaker had another name when the edit opened (recognised by voice), and a label without a print that had one (only the owner's corrections name those), and reports the episode's other labels that now share the name. `move_passage(passage, reading)` gives a passage to a `Speaker N` label of the episode: its first words, ignoring case and punctuation, must start a word and occur once in the transcript as it reads now, fixes included, or once in `reading`, the part the editor was last sent (the closing message sends none, so the last part stays): a cold open repeats lines said later, word for word, and the editor means the place in front of it. Nearness counts for nothing, so first words in two places outside the part are still refused; its last words, which may start inside a word such as `follow-up`, are the first place they occur from where the first words start, inside them too, since the editor copies first words past the passage's end to make them occur once. Words a spelling wrote in place of the same raw words cannot be parted, so a passage that takes one of them takes all, and the passage, so widened, is at most 400 words of that text. It is stored by the raw words that text stands for, the first word's first to the last word's last. It refuses, changing nothing, a label the episode does not number, first words that are not there or occur more than once with no single place in the part, and last words that do not end the passage within 400 words, and reports how many words moved and when they start and end. A committed edit adds to the episode: its batches and moves come after the episode's own, numbered on from them, and it names only labels that had no name, so editing again, as after `edited_at` is cleared, builds on what the episode reads rather than starting over; a redo is how an episode starts over.
- **Models.** About 700 MB, fetched into `models/` in the data directory the first time an episode is transcribed, from pinned Hugging Face revisions, each checked against its SHA-256. A fetch that fails leaves the queue waiting 15 minutes before it tries again; the image does not carry them.
- **Outcome.** A finished episode sets `transcribed_at`, writes a `transcribed` event and rewrites the feed's RSS. Both a finished episode and a failed one join the chapters queue (`chapters_queued_at`), in the same transaction. A failure writes `transcript_failed` with the reason and is not retried until `refresh_metadata` with `transcript` in `what` queues it again; the episode gets the creator's chapters meanwhile.

### Holding new episodes

On a feed with `transcribe` on, a newly downloaded episode stays out of the RSS until its processing is done, so a podcast app never caches it with a transcript or chapters about to change. Podcast apps that cache an episode's first appearance, as Pocket Casts does on its own servers, keep showing that first version.

- **Held.** A download is held while it is DOWNLOADED, has no `released_at`, its feed's row has `transcribe` on, and it has processing left: it is in the transcription queue, or, while `editor` is set, it waits for the editor and the editor has not failed on its current transcript (`edit_failed_at` later than `transcribed_at`), or it waits for its chapters (`chapters_queued_at`). These are the queues' own clauses (`DownloadDatabase._processing`), so the hold cannot disagree with them; another step joins the hold as one more clause there. A failed transcription leaves the transcription queue without a transcript and joins the chapters queue, so the creator's chapters end the hold; a failed edit moves the episode on to its chapters, and a failed chapters run, a run stopped by one of its limits (it commits) and turning `transcribe` off end it. Retiring a feed turns `transcribe` off.
- **Shown.** Nothing stores the hold. `DownloadDatabase` derives each download's `ShownStatus` in SQL, PROCESSING while held and the stored status otherwise, and the admin API and MCP tools list, filter, count (`processing` in each feed's `downloads`) and return it, as `get_download`, `remove_downloads`' `previous_status` and the preview's `existing_status` do. Everything that works on the stored status treats a held episode as DOWNLOADED: pruning counts it, a retry fetches it again in place and it stays held, removing it skips it, `refresh_metadata` refreshes it, search indexes it, and `read_transcript` and `create_clip` read it.
- **Released.** `RSSFeedGenerator` writes a feed's RSS under its per-feed lock, which every RSS write takes. In one transaction, `DownloadDatabase.release` sets `released_at` on every DOWNLOADED download no longer held, reads the DOWNLOADED downloads with `released_at`, and has the RSS written from them before it commits, so an RSS write that fails leaves those downloads unreleased for the next write to release. `released_at` is never cleared, so an episode once in the RSS is never held again: not by a redo, chapters written again, a correction, a re-edit or a download fetched again, and a download removed or archived and later restored keeps it. A row read before a release never writes it back (`_update` leaves it out).
- **When the RSS is written.** Whatever ends a hold is followed by an RSS write of the feed it releases: a sync's own, the transcription queue's after each transcript, `DataCoordinator.release_held` after a failed transcription and after each run of the editor, the chapters queue's after each set of chapters it stores, for every feed when `editor` changes and at the end of the boot apply (the setting may have changed while the server was stopped, or the server may have stopped between an episode's last step and its RSS write), the apply run's after `transcribe` turns off, and after a feed is retired. `release_held` writes only the RSS of feeds that have a download to release.
- **Upgrading.** The migration that added `released_at` set it on every download that had been downloaded, which before it entered the RSS at once, so no episode in an RSS is held after the upgrade, including one downloaded and not yet transcribed on a transcribing feed. The migration that added chapters queues the chapters of every episode still held with a transcript (`chapters_queued_at`), so it goes on through its chapters; one still queued for transcription joins when it is transcribed, and episodes already released get chapters only when `refresh_metadata` asks.

### The editor

The editor (`editor/`) is anypod's own language-model agent. Once per transcript, with nobody waiting, it reads the episode part by part and corrects it through three tools that write layers: `fix_spelling` (episode fixes, and remembered spellings), `name_speaker` (speaker names) and `move_passage` (moves). It shares nothing with MCP or REST; every word it reads, its system prompt, its first message, its tools' definitions and their replies, is in `editor/prompt.py`.

- **Setting.** `editor` is a block read from `feeds.yaml` alone, never the environment (`EDITOR` commonly names a text editor). Its `model` is `provider:model` with the provider `openai`, `anthropic`, `google` or `openai-compatible`, any host that speaks OpenAI's Chat Completions API at the address in the server setting `openai_compatible_base_url` (`config/types/editor.py`), checked for that form wherever the config is loaded; unset means no editor. Its optional `reasoning_effort` is one of `minimal`, `low`, `medium`, `high`, `xhigh` and `max`; `chat_model` builds the model with the settings both runs send (`editor/models.py`: `SETTINGS`), the effort as Pydantic AI's `thinking` for OpenAI, Anthropic and Google, which maps it to each one's nearest level, and as `openai_reasoning_effort`, sent as written, for an `openai-compatible` host, where `thinking` sends nothing. A feed's `editor` (`FeedConfig`) replaces the server's whole for that feed's edits and chapters runs (`AppSettings.editor_for`, read by both queues for each episode); the server's stays the one switch that turns the editor on, so a config that sets a feed's while the server has none is invalid, by hand or through the API. It and `openai_compatible_base_url` are the server settings the server reads as it works (`LIVE_SETTINGS`), so a change takes effect at once and asks for no restart. `set_config`, `replace_config` and `set_feed` ask the provider for each model the new config names that the one in force does not, the server's or a feed's, before writing it, at the `openai_compatible_base_url` the new config puts in force (`editor/models.py`: `models.retrieve` on OpenAI and Anthropic, `models.get` on Gemini, the list of models on an `openai-compatible` host, since such hosts do not all answer for one model, never a completion), and refuse it when the server has no key for the provider (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `OPENAI_COMPATIBLE_API_KEY` with `openai_compatible_base_url`), the provider answers that it has no such model (a 404, or a list without it), or it does not confirm the model for any other reason: the refusal passes on the error the provider returned as it is, without naming a cause, since hosts that speak one provider's API (OpenRouter and Ollama speak OpenAI's) do not agree on what their codes mean, and says so when it did not answer within 10 seconds. There is no list of models.
- **Queue.** `EditorQueue` (`editor/queue.py`) runs one edit at a time, beside syncs and transcription, taking no feed lock. It starts once `TranscriptionQueue` has recognised the voices of the episodes transcribed before speakers existed (or tried to), since an episode whose voices are not stored yet cannot be opened. An episode waits while `transcribed_at` is set and `edited_at` is unset or earlier, no redo has queued it to be transcribed again, and the editor has not failed on its transcript (`edit_failed_at` later than `transcribed_at` and than any `edited_at`, since a commit leaves `edit_failed_at` in place and releases up to 2.0.0rc8 tried failures again at each start), so a new transcript waits again, a transcript about to be replaced is not edited, and changing the model edits nothing again, neither what was edited nor what failed; the newest published goes first. It reads `editor` at every step, which is how setting it starts the queue. Nothing is written until a run ends: the run's `EpisodeEdit` (`transcripts/edit.py`) is committed with its `transcript_edited` event and `edited_at` in one transaction, so a run the shutdown cancels leaves the episode as transcribed and waiting, and one whose episode was transcribed again or removed meanwhile, whose episode a correction changed meanwhile, or whose named speaker was deleted or renamed, is refused with `TranscriptChangedError` and dropped without an event, since the new transcript waits for its own edit and an unchanged one still waits and is edited again at once, from the corrected text. A correction is never lost to a run: the run that opened before it writes nothing, and the next one reads it. A request that cannot reach the provider (Pydantic AI's `ModelConnectionError`, not a timeout) is sent once more 10 seconds later, alone, by the `RetryConnection` capability both runs carry (`editor/agent.py`), since the proxy in front of the provider is replaced nightly and its name does not resolve for about six seconds; a second failure fails the run, and nothing else is retried beyond the SDK's own retries. A run that fails records `transcript_edit_failed` and `edit_failed_at` in one transaction; a response the provider's content filter ended is recorded with Pydantic AI's one-line message as its `error` and the response in the event's `detail`, without the thinking parts' `signature`, the model's encrypted reasoning (`editor/agent.py`: `refused`) and is never tried again by itself, not at the next start nor when `editor` changes: an editor whose provider refuses every request, as when its credit runs out, would otherwise run every failed episode again at once, with no cap on the bill. The failure stands until `refresh_metadata` with `edit` asks for the edit again (`DownloadDatabase.queue_edits`), which clears `edited_at` and `edit_failed_at`, or until a redo replaces the transcript. Every commit queues the episode's chapters (`chapters_queued_at`) in the same transaction as `edited_at`, so the chapters are written from the edited transcript and only after an edit that worked: an edit asked for again that fails leaves the chapters it would have replaced, rather than letting a failing chapters run on the same provider replace the editor's chapters with the creator's. A new episode's chapters, queued with its transcript, wait for its edit, which queues them again before they are taken, so it still gets one chapters run. An episode transcribed before `editor` was set gets the editor's chapters after its first edit. `editor` in `get_status` (`DownloadDatabase.editor_failures`) lists the DOWNLOADED episodes of feeds with `transcribe` on, the only ones `edit` can redo, whose edit failed on their transcript or whose last chapters run failed with nothing asking for them since, by feed, with the `error` of the most recent of those failures as its event recorded it, read from the rows and their events with nothing more stored; `model` is the server's `editor.model`. After each run, and at each change of `editor`, the queue writes the RSS of any feed that no longer holds an episode.
- **Run.** One run is one conversation (`editor/agent.py`). The transcript is cut once, when the run opens, into parts of about 3,000 words, each ending a sentence, a last part under 1,000 words joining the one before; a word belongs to the part its start time falls in, so fixes and moves that rejoin or split sentences later never send a word twice or drop one. The first message carries part 1; each time the model replies without calling a tool, the next part is sent as the transcript reads by then, with every fix and move so far; after the last part comes a message asking for the closing sentence, and that reply is the event's `note`. What the model says on ending a part is not read: it sometimes writes garbage after `Next.`. Fixes, moves and quotes are still matched against the whole transcript. Pydantic AI (`pydantic-ai-slim`, pinned) runs each message as a run of its own over the conversation so far: it sends the system prompt and the three tools, runs each tool call the model makes, in order, and ends when the model replies without one. A closing reply the provider cut off at its length limit or held back with its content filter fails the run, since the model did not end it. OpenAI models run on its Responses API, the only one that takes tools and reasoning together. Every request sends the whole conversation so far again, so the run asks the provider to cache it (Anthropic caches only when asked) and enables the provider's default thinking; each message only adds to the conversation, so every earlier part stays cached. A message still calling tools at 10 requests stops the whole run by Pydantic AI's request limit; its fixes, names and moves stand and its event says it was stopped. Each event records the requests of the whole run; a tool call's malformed arguments are sent back to the model up to three times.
- **First message.** The podcast's title and description, the episode's title, date, uploader (the source's channel or account name, `unknown` when it gave none) and description, the names the podcast has used before, each numbered label with its share of the words and the name it has, recognised by voice or given by a correction, and how many words and parts the transcript has, then its first part. A part is the transcript with its spelling layers and moves applied, the podcast's remembered spellings and the episode's own fixes, one line per run of sentences by one label, as `[h:mm:ss] Speaker N: …`, with `Speaker ?` for words no label holds, under a line `Part 3 of 26.`; a line that begins inside a sentence begins at its first word's time.
- **Tools.** On a podcast with `remember_spellings` off, `fix_spelling`'s definition has no `remember` field. `fix_spelling` applies one batch through `EpisodeEdit.fix_spelling` and answers one line per fix: the places it changed and the first in context, or that it is not in the transcript; a fix whose `right` is empty would delete its matches, and is refused while the rest of its batch applies. `name_speaker` first checks its `quote`: its words, ignoring case and punctuation, must appear within one source: the transcript as it opened, the transcript as it reads now, or one title, description or the uploader, each checked on its own so that no quote spans two. It then names the label through `EpisodeEdit.name_speaker` and answers with what that did. `move_passage` takes a list of moves, makes each through `EpisodeEdit.move_passage` in order, so a later one reads the labels an earlier one left, and answers one line per move. Every call and its reply is logged.

### Chapters

Every episode a feed with `transcribe` on transcribes gets chapters (`chapters/`), after its transcript and its edit. They are stored on the download row as one JSON list, `chapters`: each chapter's start in seconds, its title, whether it is an ad, whether it resumes the chapter an ad interrupted, and, for a creator's chapter or an ad that replaced one, the start and title the creator wrote. NULL means none were written; an empty list means the episode has none.

- **The creator's chapters.** Each time an episode's chapters are written, `ChaptersQueue` first asks the feed's source for chapters it publishes apart from the description (`FeedSource.fetch_chapters`): a podcast feed's JSON chapters file, read live (see [Podcast Feeds](#podcast-feeds)); yt-dlp's sources publish none and send no request. Otherwise, and when the source cannot give the ones it lists, which is logged as a warning, `creator_chapters(description, duration)` (`chapters/description.py`) reads the stored description by YouTube's rule: the first run of lines that each give a time and a title, the first time `0:00`, keeping each later than the one before and before the episode ends (`ascending`), at least three of them; HTML descriptions (Patreon's) are read as their text. A list that breaks the rule is no list. Creator chapters are never stored apart from the chapters they become, and `refresh_metadata` judges a change of them by the description alone, with no request.
- **Queue.** `ChaptersQueue` (`chapters/queue.py`) writes one episode's chapters at a time, beside the other queues, taking no feed lock. An episode waits while `chapters_queued_at` is set, it is DOWNLOADED, its feed's row has `transcribe` on and it waits for no transcription and, while `editor` is set, for no edit unless the edit failed on its current transcript (`DownloadDatabase.next_for_chapters`); newest published first. Storing a transcript, recording a failed transcription and committing an edit (The editor, above) queue an episode, and so does `refresh_metadata` (below). Every transition that replaces or removes an episode's media clears `chapters_queued_at`, its chapters and their outcome, so no chapter outlives the media it was timed against; `released_at` stays.
- **Without an editor.** With no `editor`, or for an episode with no transcript of anypod's own, the chapters are the creator's alone, stored without a model call; `chapters_written` records them.
- **The chapters run.** With `editor` set, `run_chapters` (`editor/chapters.py`) runs one conversation over the corrections run's parts. The first message carries part 1; the model reads each next part by calling `next_part`, which returns it with the chapters as they stand, and after the last part says the transcript has ended with the chapters listed (the same reply again if it is called after that). A reply before then is answered with "The transcript has not ended; next_part returns the next part."; the reply after the end is the closing sentence, the event's `note`. Each message's tool calls run in the order the model wrote them, but they find first words in the parts it had read when it wrote the message, so a call after `next_part` in the same message does not read the part `next_part` returned. Two limits stop a run, keeping what it did, and its event says which: 10 requests on one part, counted from one `next_part` to the next (the loop counts the requests it is about to send and stops before the eleventh), and a third reply in a row before the transcript has ended, a reply after a tool call counting as the first. The whole run has no other request limit. It reads the transcript as published, the corrections in place, and starts from the creator's chapters, held in a `ChapterDraft` (`chapters/draft.py`) in memory. The system prompt is built for the episode: its lines about the creator's chapters are sent only when the creator gave some. The first message is the corrections run's without speaker labels or names used before, with the creator's list after the descriptions; each part shows each published chapter as a line where it starts, `=== [0:02:16] Chapter: Title (the creator's) ===`. Every word the model reads is in `editor/chapters_prompt.py`.
- **Tools.** `add_chapter` starts chapters at the word their first words begin with, and `mark_ad` makes an ad a chapter of its own from its first words to its last. First words must start a word and occur once among the parts read so far, or once in the part being read; last words are the first place they occur from there, within 1,200 words. Either may replace a chapter by its shown start, which is how a creator's chapter moves (it keeps being the creator's, shown `(the creator's, changed)`), at most 60 seconds from the start the creator wrote, however often it moves; a retitle where it shows is a move of none, and keeps the start it was written at, so an ad that pushed it still does and how an ad replaces a creator's chapter named for its sponsor. A chapter starts at least 10 seconds from every other topic chapter, judged against where they start without the chapter it replaces and before the first moves to 0, and one inside an ad is refused; one within 10 seconds after an ad's end takes the place of the chapter the ad would resume. An ad under 10 seconds, or one that overlaps another, is refused.
- **What is published.** `ChapterDraft.shown()` works the list out from what the tools wrote: an ad covers a chapter's start when the start falls inside it or nothing is said between that start and the ad's first word, and the chapter moves to the ad's end; after an ad, the chapter it interrupted resumes under the same title unless another starts there; a chapter with no words in it is not published, and the first published chapter starts at 0 unless it is an ad with words before it. The parts and the run's last `next_part` reply show this list. What is stored and published (`ChapterDraft.chapters()`, `creator_only`) leaves out every chapter but the first that is shorter than 10 seconds, judged from the last back so each runs to the next one kept, its time joining the chapter before it; and talk no chapter covers, before a first chapter that is an ad and after an ad with no topic chapter before it, which only a run that stops early leaves, is published under the episode's title. A published chapter is stored as resuming only when the topic published right before its ad is the one it resumes.
- **Outcome.** `DownloadDatabase.write_chapters` stores the chapters, clears `chapters_queued_at` and writes `chapters_written` (or `chapters_failed`) in one transaction, and only while the episode is DOWNLOADED with the `chapters_queued_at` the run took it with; chapters for an episode asked for again meanwhile are dropped without an event. A run that fails stores the creator's chapters with `chapters_failed_at` and writes `chapters_failed`, and is not tried again by itself; one the shutdown cancels leaves the episode waiting, and the next start writes its chapters from scratch. After each set it stores, the queue writes the feed's RSS, which releases a held episode.
- **Published.** An item with chapters carries `<podcast:chapters url="…/chapters/{feed}/{download_id}/{digest}.json" type="application/json+chapters"/>`. The file (`chapters/publish.py`) is a Podcasting 2.0 JSON chapters file, version 1.2.0, giving each chapter `startTime` and `title` and nothing else. The digest is the file's SHA-256, cut to 12 hex digits, so the link changes whenever the chapters do: Pocket Casts on iOS never fetches a link it has seen again. Any digest serves the chapters the episode has now. Chapters are not embedded in the media.
- **Written again.** `refresh_metadata` takes `what`, a list of `metadata`, `transcript`, `edit` and `chapters`, and `download_ids`, required and `null` for every DOWNLOADED download of the feed. `transcript` on a feed with `transcribe` on queues the episode to be transcribed again, which edits it and writes its chapters again; on any other feed it fetches the source's captions again. `edit` queues anypod's transcript to be edited again, whether its last edit failed or worked; its commit has the chapters written again, and an edit that fails leaves them as they were. The new edit adds to the episode as it reads (Edits, above). It is refused whole, queuing nothing, while `editor` is unset, and beside `transcript` it adds nothing for an episode queued to be transcribed again, since the redo edits it too. `chapters` queues the chapters of an episode anypod transcribed. `edit` and `chapters` record why not for an episode on a feed without `transcribe`, without stored media, or never transcribed. `metadata` queues the chapters of an episode that has them or waits for them when the description's chapter list changed, in the transaction that stores the new metadata and judged from the row as stored then (`DownloadDatabase.refresh_download_metadata`), and after it `chapters` queues them, so a run reads the new description; an episode whose chapters were taken before the change is written again, since the newer request wins.

### Corrections

The owner's agent corrects what the editor got wrong through four tools (`operations/corrections.py`), each also a REST route, which write to the layers the editor writes to; no model runs. A correction is one transaction, after which the search index syncs in the background; `read_transcript`, the RSS transcript and new clips render the layers on each read, so they show it at once. Only an `anypod` transcript can be corrected.

- **`name_speaker`** finds the speaker the episode shows as `speaker`, by name or `Speaker N`, ignoring case; names are unique within a podcast, so a name is one speaker. When one of its labels has a voice print in the episode, the speaker is renamed, or unnamed with `null`, in every episode of the podcast, unnaming also dropping the labels without a print it named, which carried nothing else; a name another of the podcast's speakers has moves every voice of this one to that one and deletes it, which nothing undoes. A speaker shown only by labels without a print, under 5 % of the words, changes in this episode alone: the labels are joined to the speaker with that name, or a new one, or unnamed. `episodes` counts the episodes with an anypod transcript whose text changes, and `note` names the speaker it was combined with and how many other episodes that one is in. The transaction reads the episode's voices after taking the write lock, so it decides on what it changes.
- **`fix_spelling`** with `download_id` adds a batch after every fix the episode has, so it applies to the text as `read_transcript` showed it; it is refused when the words are not there, and matched again when an edit of the episode committed between reading its layers and writing the fix. Without `download_id` the podcast remembers the spelling, replacing one with the same wrong side, removed or not, and it applies first in every episode, new ones too; `places` and `contexts` come from rendering each of the feed's transcribed episodes with the new layers, read in the same transaction as the write and before it commits, so a call that fails to count, as on an unreadable transcript, changes nothing. The feed and its `remember_spellings` are read after the write lock is taken, so a feed removed or set to remember nothing just before is never written to.
- **`list_spellings`** and **`remove_spelling`**: a removed spelling is marked, not deleted (see Spelling Tables), and `episodes` counts those whose text reads differently without it, counted before the removal commits.
- **`dry_run`** runs the same transaction and rolls it back, so it reports exactly what the call would do.
- **Concurrency.** The editor's run holds its edit in memory and commits at its end. A correction landing meanwhile on an episode the run is editing changes that episode's layers, or the speakers of its labels, so the run's commit is refused and the episode edited again from the corrected text (see Edits); a correction elsewhere on the podcast that renames a speaker the run joins a label to, or takes a name it gives, refuses it the same way. The edit that follows cannot change the words the correction wrote.

---

## Podcast Feeds

`PodcastSource` (`podcast_feed/`) mirrors a plain podcast RSS feed with `httpx` and Python's own `xml.etree.ElementTree`, which refuses entity-expansion and external-entity documents; no yt-dlp runs for such a feed. yt-dlp would keep only the first enclosure, drop the show's artwork and transcripts, and resolve every listed episode's file address, through each show's measurement redirects, on every sync.

- **Discovery.** `SourceSelector.discover` sends no request for a URL yt-dlp has a handler of its own for (YouTube, Patreon, X). Any other URL is fetched once: RSS with at least one dated `item` that has an `enclosure` is `PODCAST`. A transport error, a server error or a 429 fails the apply, so the next apply discovers again. Any other answer goes to yt-dlp's discovery as before: another error status, an `audio/*` or `video/*` response, a body whose first byte after any byte order mark and white space is not `<`, which is not read on, or one that is not such RSS. A podcast feed is read whole. The answer is the row's `source_type`, which every later call chooses the source by; a manual feed stays on yt-dlp. An apply of a podcast feed whose `yt_args` is not empty fails, and `preview_feed` and `add_download` refuse one.
- **Reading the feed.** Every read is one GET of the feed's `url`, sending back the `ETag` and `Last-Modified` of the copy anypod holds, so an unchanged feed costs a 304. The copy lives in memory, one per feed, so a restart costs one full fetch. RFC 5005 paging is not followed. The show gives the feed's title, description, author, language, categories, explicit flag, type and artwork; config `metadata` overrides apply as for any source. The channel's `link` is the row's `link`, the show's page.
- **Episodes.** An episode is an `item` with an `enclosure` and a `pubDate` that reads, and only that first enclosure is its file. An item with no date that reads is dropped, with one warning per read that counts them: a date anypod made up would change on every read. URLs in the feed (enclosures, artwork, transcripts, links) are resolved against the URL it was finally read from, after redirects; absolute ones are kept exactly as written. Its ID is the first 16 hex characters of the SHA-256 of its `guid`, or of the enclosure URL without its query when it has none; a repeated ID keeps its first item. Its `source_url` is the item's `link`, else the channel's, else anypod's own address for the feed; never the file, and never the feed's `url`. Its notes are `content:encoded`, else `description`; its duration and size are `itunes:duration` and the enclosure's `length`, or the one-second and one-byte stand-ins the downloader replaces with the file's own. Its type is `itunes:episodeType` in any case, `full` when absent or unknown; its season and number are `itunes:season` and `itunes:episode` when they are positive whole numbers. A metadata refresh takes all three as the feed gives them now, an absent number included; a sync leaves a DOWNLOADED episode's as they are. A listing sends nothing to any file address. It reads the episodes newest first, whatever order the feed lists them in, takes the first `keep_last`, and stops at the first one published on a day before the cursor's, which it records as seen and rejected by `before_cursor` or `before_since`, as a yt-dlp listing of a channel would.
- **Files.** The file address is never stored. A download, a transcript and a refresh read the feed again and find the episode by its ID, so an address that expires, as on a paid feed, is fresh when it is fetched; when the feed no longer lists the episode, the operation fails for that episode and a refresh finds nothing. The file is fetched with one GET of the address the feed lists, following its redirects, measurement prefixes included, with `Accept-Encoding: identity`, and stored byte for byte; its request chain is the download's logs. Its `itunes:image` becomes its thumbnail. On a podcast feed `light` and `optimized` leave MP3 and AAC audio as delivered: no re-encode, no remux, no embedded artwork.
- **Transcripts and chapters.** With `transcript_lang` set and `creator` in `transcript_source_priority`, the episode's `podcast:transcript` in that language is stored and served as a creator transcript: WebVTT when offered, SubRip converted, other types ignored; one with no `language` has the show's. When chapters are written for an episode and the feed, read again then, lists a `podcast:chapters` file of type `application/json+chapters` for it, the creator's chapters are that file's, fetched live and never stored, like the file address: each chapter's `startTime` and `title`, leaving out one marked `"toc": false` and one without a title, kept by the description's ordering and bounds rule but with no minimum count, the first moved to 0. A feed that cannot be read or no longer lists the episode, a file that answers with an error, and one that is not JSON chapters leave the description's chapters, with a warning; a feed that lists no such file leaves them too. Podlove `psc:chapters` and chapters embedded in the media are not read.
- **Publishing.** The RSS of every feed publishes the row's `link` as the channel's `link`, the `image`'s `link` and each item's `source`, or anypod's own address for the feed when it has none. A yt-dlp source's `link` is its `source_url` and a mirror's is the channel's `link`, so a mirror's RSS never contains the feed's `url`. A mirrored episode's published GUID is its ID with `isPermaLink="false"`, so it survives the show changing hosts; every other source publishes its `source_url`. Its notes are published as the `description` in CDATA, byte for byte as the show wrote them (escaped instead when they contain `]]>`), with no `itunes:summary`, which is plain text and which anypod has no copy of. Each item publishes its type, season and number; every other source's items are `full` with no numbers.
- **Identity.** Every request anypod sends directly, for a mirror or for artwork, carries the User-Agent `anypod/<version>`: no claim to be a browser or a podcast app, and no "bot", since podcast hosts leave a bot's downloads uncounted. A paid feed is an ordinary feed whose `url` is a secret; its RSS never publishes it, and nothing else redacts it.

---

## YouTube URL Handling by `YtdlpWrapper`

The `YtdlpWrapper` is designed to provide a consistent interface for fetching metadata regardless of the exact type of YouTube URL provided in the feed configuration. It intelligently handles:

1.  **Channel URLs** (e.g., `https://www.youtube.com/@ChannelName`):
    - Anypod first performs a lightweight "discovery" request to identify the URL as a channel page.
    - It then attempts to locate the channel's primary "Videos" tab (e.g., `https://www.youtube.com/@ChannelName/videos`).
    - This resolved "Videos" tab URL is then used for the main metadata fetch. All user-provided `yt_args` are applied to this resolved URL.
    - The row keeps it as `resolved_url`, which every later fetch, listing and artwork download reads. An apply discovers again only when the feed's `url` changes, it is re-enabled, it turns from manual to scheduled, or its yt-dlp row has no `resolved_url`.
    - _Future enhancement_: Allow configuration to target other tabs like "Live" or "Shorts".

2.  **Playlist URLs** (e.g., `https://www.youtube.com/playlist?list=PL...`, or a specific channel tab URL like `https://www.youtube.com/@ChannelName/videos`):
    - These are treated as direct playlists. Metadata is fetched for the downloads within this playlist, respecting user-provided `yt_args`.

3.  **Single Video URLs** (e.g., `https://www.youtube.com/watch?v=VideoID`):
    - Metadata for the single video is fetched.

This resolution logic aims to simplify configuration for the end-user, as they can often provide a general channel URL and Anypod will attempt to find the most relevant video list. Downloads are keyed by `(feed_id, id)`, where `id` is the source's own ID for the item, so a feed keeps its downloads whichever URL form resolved them.

---

## Feed Persistence

The `RSSFeedGenerator` module **persists RSS XML files to disk** under the data directory:

- RSS XML is stored as files at `${DATA_DIR}/feeds/{feed_id}.xml` paths
- When the DataCoordinator generates a feed, it atomically writes XML to disk using tmp + rename
- HTTP handlers serve RSS feeds directly from the filesystem using `FileResponse`

## HTTP Endpoints

### Public Endpoints

| Path                                             | Description                                                            |
| ------------------------------------------------ | ---------------------------------------------------------------------- |
| `/feeds`                                         | HTML directory listing of available feeds                              |
| `/feeds/{feed}.xml`                              | Podcast RSS                                                            |
| `/media`                                         | HTML directory listing of feed directories                             |
| `/media/{feed}`                                  | HTML directory listing of media files for feed                         |
| `/media/{feed}/{file}`                           | MP4 / M4A enclosure                                                    |
| `/images/{feed}.jpg`                             | Feed artwork/thumbnail                                                 |
| `/images/{feed}/{download_id}.jpg`               | Episode thumbnail                                                      |
| `/transcripts/{feed}/{download_id}.{lang}.{ext}` | Episode transcript file                                                |
| `/transcripts/{feed}/{download_id}/anypod.vtt`   | anypod's own transcript, as WebVTT with each cue's speaker             |
| `/chapters/{feed}/{download_id}/{digest}.json`   | An episode's chapters, as a JSON chapters file                         |
| `/clips/{clip_id}`                               | A clip's page: player and transcript; found only by its random ID      |
| `/clips/{clip_id}.{mp4,m4a}`                     | A clip's media file, served in ranges                                  |
| `/clips/{clip_id}.jpg`                           | A video clip's thumbnail, for link previews                            |
| `/api/health`                                    | Health check endpoint returning service status, timestamp, and version |

### Admin Endpoints (Private/Trusted Access)

Each endpoint is a thin route over one service in `operations/`. Endpoints that start a run, and `GET /admin/runs/{run_id}`, take `?wait=<seconds>` (0 to 50, default 0) and return the run once it finishes or the time is up; a run returned unfinished carries a `note`. Errors are `{"error": "<sentence>"}` with status 422 (invalid arguments), 404 (unknown feed, download, run or clip), 409 (refused) or 500.

| Path                                                            | Description                                                                                                                                            |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `GET /admin/status`                                             | Versions, the config's revision and status, the running run, the queue length, the editor's model and failures, every feed's state                     |
| `GET /admin/feeds`                                              | Every feed's state: active, disabled, retired or apply_failed, with its last run and download counts                                                   |
| `GET /admin/feeds/{feed_id}`                                    | One feed in full: its YAML block, effective config, inherited keys, sync cursor, recent runs                                                           |
| `PATCH /admin/feeds/{feed_id}`                                  | Set and unset keys in a feed's block (creating the feed); returns the diff and the apply run                                                           |
| `PUT /admin/feeds/{feed_id}`                                    | Replace a feed's block with `yaml` or `config`; returns the diff and the apply run                                                                     |
| `DELETE /admin/feeds/{feed_id}`                                 | Retire a feed; `purge=true` also deletes its media, RSS, downloads and runs                                                                            |
| `POST /admin/feeds/{feed_id}/preview`                           | Test the feed's config, or an edit (`set`, `unset`, `yaml`), against a capture of its source; `limit`, `recapture`, `show`. Writes nothing             |
| `GET /admin/config`                                             | `feeds.yaml`, defaults, every server setting and the last 10 revisions; `revision`, `Accept: application/yaml`                                         |
| `PUT /admin/config`                                             | Replace the whole file (`application/yaml`); allowed while the file on disk is invalid                                                                 |
| `PATCH /admin/config`                                           | Set and unset `defaults` or `settings`; returns the apply runs, `restart_required`, `shadowed_by_env`                                                  |
| `GET /admin/config/revisions`                                   | Versions of `feeds.yaml` that took effect, newest first (`limit`)                                                                                      |
| `POST /admin/feeds/{feed_id}/sync`                              | Start a sync run; `{"since": "2026-11-05"}` moves the sync cursor back first                                                                           |
| `POST /admin/feeds/{feed_id}/retry`                             | Start a retry run of `download_ids` (any status), or of every `ERROR` download                                                                         |
| `POST /admin/feeds/{feed_id}/refresh-metadata`                  | Start a run that refreshes `download_ids` (`null` for every DOWNLOADED one): `what` of `metadata`, `transcript`, `chapters`                            |
| `GET /admin/feeds/{feed_id}/downloads`                          | List downloads, newest first (`status`, `q`, `published_after`, `published_before`, `limit`, `offset`)                                                 |
| `GET /admin/feeds/{feed_id}/downloads/{download_id}`            | One download in full: its description as the source gives it, chapters, length, status, transcript kind and source URL, as `get_download`              |
| `GET /admin/feeds/{feed_id}/downloads/{download_id}/transcript` | One episode's transcript as sentences from `start`, up to 2,000 words (`start`, `end`), with `next_start`                                              |
| `POST /admin/feeds/{feed_id}/downloads/{download_id}/speakers`  | Name, rename or unname a speaker the episode shows (`speaker`, `name`, `dry_run`); a name in use on the podcast combines the two                       |
| `POST /admin/feeds/{feed_id}/spellings`                         | Fix a misspelling in one episode (`download_id`) or the whole podcast (`wrong`, `right`, `dry_run`)                                                    |
| `GET /admin/feeds/{feed_id}/spellings`                          | The spellings the podcast remembers, newest first, 50 at most (`q`)                                                                                    |
| `DELETE /admin/feeds/{feed_id}/spellings`                       | Stop applying a remembered spelling (`wrong`); it stays removed until set again                                                                        |
| `GET /admin/transcripts/search`                                 | Episodes that say every word of `q`, best first, each with up to three passages (`feed_id`, `speaker`, `published_after`, `published_before`, `limit`) |
| `POST /admin/clips`                                             | Cut a clip of an episode, or return the one cut from the same arguments; `?wait` holds for it to render                                                |
| `GET /admin/clips`                                              | Clips, newest first, 20 at most (`clip_id`, `feed_id`, `download_id`, `q`)                                                                             |
| `DELETE /admin/clips/{clip_id}`                                 | Delete a clip and its files                                                                                                                            |
| `POST /admin/feeds/{feed_id}/downloads`                         | Start an import run of one URL on any feed; returns the run, `download_id` and `new`                                                                   |
| `DELETE /admin/feeds/{feed_id}/downloads/{download_id}`         | Remove a download (`reason` required): deletes its files, rewrites RSS, leaves the row `SKIPPED`                                                       |
| `GET /admin/runs`                                               | List runs, newest first (`feed_id`, `kind`, `status`, `since`, `limit`)                                                                                |
| `GET /admin/runs/{run_id}`                                      | One run's status, phase, current download, counts and errors                                                                                           |
| `GET /admin/calls`                                              | Recorded calls, newest first, with a per-name summary (`interface`, `name`, `outcome`, `since`, `limit`)                                               |
| `GET /admin/events`                                             | The recorded history, newest first (`feed_id`, `download_id`, `run_id`, `type`, `q`, `since`, `until`, `limit`), with `truncated`                      |
| `GET /admin/guide`                                              | The operating guide the MCP `read_guide` tool returns, as Markdown (`topic`)                                                                           |
| `/admin/mcp`                                                    | The MCP server (Streamable HTTP): the same operations as tools, holding up to 20 seconds for a run                                                     |

A finished run returned by any endpoint carries `events`: its newest 50 events, newest first.

---

## Logging Guidelines

- **Structured Logging:** Add relevant context to the `extra` dictionary instead of embedding it in log messages. Both JSON and human-readable formats are supported.
- **Context Propagation:**
  - Include `feed_id` and relevant download identifiers in the `extra` dictionary for feed/media processing logs.
  - Context IDs enable correlation of related log messages across the complete processing flow for each feed operation.
- **Log Level Semantics:**
  - `DEBUG`: Developer tracing and verbose operational details.
  - `INFO`: Normal system operations, milestones, and successful completions.
  - `WARNING`: Recoverable issues that don't stop operations but may need attention (e.g., retryable download failures).
  - `ERROR`: Specific operation failures requiring attention while system continues with other tasks.
  - `CRITICAL`: Severe runtime errors threatening application stability.
- **Metric Events:** What an operator counts or times is logged as a metric event: an INFO record (WARNING or ERROR when it failed) whose `event` field holds a name from `MetricEvent` in `metrics.py`, with numbers as fields (`seconds`, `bytes`, `media_seconds`, `outcome`, `error`). Every HTTP request on both servers logs `http_request` from one ASGI middleware around the app, so a new route needs nothing of its own. Metric events stay in the normal log, and `METRICS_FILE` also appends them, and only them, to a rotated JSON-lines file for a log collector. `docs/metrics.md` lists every one; a new one is added there and to `MetricEvent`.
- **Run Context:** Every record logged while a run works carries its `run_id` and `feed_id`.
- **Enhanced Exception Handling:** Custom exceptions carry diagnostic data. The logging system automatically extracts custom attributes from exception chains and builds semantic traces for comprehensive error context.
- **Security:** Never log secrets (API keys, passwords) or PII. The logging system handles unserializable values gracefully.
- **Configuration:** Log format (JSON/human), level, stack trace inclusion and the metrics file are configurable via CLI flags or environment variables.

---

## Command-Line Flags

### Usage

```bash
uv run anypod [options]
```

### Core Flags

- `--config-file PATH` – custom YAML path (default `/config/feeds.yaml`)
- `--debug-mode {ytdlp,enqueuer,downloader}` – run specific debug mode instead of full service
- `--base-url URL` – base URL for feeds/media (default: http://localhost:8024)
- `--tz TIMEZONE` – timezone for date parsing (default: system timezone)

Every server setting has a flag: its environment variable in kebab case (`--single-server-mode true`, `--history-retention 30d`). `uv run anypod --help` lists them all.

### Logging Flags

- `--log-level {DEBUG,INFO,WARNING,ERROR}` – logging level (default: INFO)
- `--log-format {human,json}` – log output format (default: human)
- `--log-include-stacktrace {true,false}` – include stack traces in error logs (default: false)

### Environment Variables

All CLI flags can alternatively be set via environment variables using uppercase names with underscores (e.g., `DEBUG_MODE=enqueuer`, `LOG_LEVEL=DEBUG`).

---

## Deployment

| Aspect           | Setting                                                                                                   |
| ---------------- | --------------------------------------------------------------------------------------------------------- |
| **Image**        | `ghcr.io/thurstonsand/anypod:nightly` (from `main`), or `:<version>` for a release tag                    |
| **Base**         | `debian:trixie-slim` with uv-managed Python 3.14                                                          |
| **User**         | Starts as root, fixes ownership of `/data`, then drops to `PUID`/`PGID` (default 1000:1000)               |
| **Volumes**      | `/config` (the directory, read-write, so config writes can rename over `feeds.yaml`), `/data`, `/cookies` |
| **Ports**        | 8024 (public), 8025 (admin and MCP; keep it private)                                                      |
| **Health Check** | `curl -f http://localhost:8024/api/health`                                                                |
| **CI/CD**        | GitHub Actions auto-publishes to GHCR on main branch pushes and version tags                              |

---

## Dependencies & Tooling

- **Package Management:** **uv** with `pyproject.toml` + `uv.lock` for reproducible builds
- **Core Dependencies:** pydantic, pydantic-settings, Pydantic AI (the editor's loop, with its OpenAI, Anthropic and Google clients), SQLModel, SQLAlchemy with aiosqlite, Alembic, FastAPI and uvicorn, httpx (podcast feeds, their files and artwork), the MCP Python SDK, feedgen, APScheduler, and the yt-dlp library, which only parses `yt_args` (see below)
- **System Dependencies:** a self-updating `yt-dlp` binary (`/app/bin/yt-dlp` in the image) that runs every listing and download of a feed that is not a podcast feed; ffmpeg and ffprobe for media conversion, thumbnail and subtitle embedding, image conversion, and checking downloads for corruption; deno for yt-dlp's YouTube JavaScript challenges
- **Two copies of yt-dlp:** the binary is the engine; the library is a grammar. The binary updates itself between images, so extraction keeps up with YouTube without a new image, and it runs everything that reaches a source other than a podcast feed: every such listing, download and capture. The library gives anypod yt-dlp's own grammar for `yt_args`, offline: config validation reads them with it to refuse reserved options, and preview reads them to tell which options change what the source returns and which a replay can run. A library older than the binary passes an option newer than itself through validation unread, as an argument it does not know, and the binary still runs it; the daily `uv.lock` update of yt-dlp and each new image bring the library current. `src/anypod/ytdlp_grammar.py` is the only module that imports `yt_dlp`: ruff's banned-api rule (`TID251`) refuses the import anywhere else, apart from the snapshot extractor plugin the tests load into yt-dlp. `GET /admin/status` and `get_status` report both versions, `yt_dlp_version` and `yt_dlp_parser_version`.
- **Development Tools:** ruff (linting/formatting), basedpyright (type checking), pytest ecosystem (testing), pre-commit (git hooks)

---

## yt-dlp Date Precision Limitation

yt-dlp compares upload dates at day precision (`YYYYMMDD`). A sync lists its source with a lazy `--break-match-filters "upload_date >= YYYYMMDD"` built from the day of its cursor, so:

- `last_successful_sync = 2025-06-17T08:00:00Z` stops the listing at items uploaded before `20250617`
- Items from earlier on the cursor's day are listed again on the next sync
- Anypod may often query the same days (depending on how user sets up their cron), so it dedups anything it's seen before.

---

## Implementation Status & Future Work

### Database Optimizations

- **Additional Indexes** - Analyze query patterns and add indexes as needed for performance
- **Query Performance** - Review complex queries in `DownloadDatabase` and `FeedDatabase`

### Future Enhancements

- Admin dashboard (React + shadcn/ui)
- Automatic retries with jitter
- OAuth device-flow
- Prometheus `/metrics`
- Consider restricting feed_id and download_id in `PathManager` to alphanumeric characters only (plus maybe hyphens/underscores) to avoid potential filesystem and URL encoding issues
- include global size limit such that entire app doesnt exeed certain size
  - need to explore options around how to evict downloads if exceeded; some ideas below
  - | Policy                                     | What it does                                                                                                                                                                     | Strengths                                                               | Watch‑outs                                                                                                              |
    | ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
    | **Min‑floor + global LRU** _(recommended)_ | Add `min_last:` per feed (default = 1). Delete oldest downloads across _all_ feeds until the cap is met **but never go below `min_last` for any feed**.                          | Simple mental model; prevents "rare" shows from disappearing.           | If every feed is at its floor and cap is still breached, system enters "degraded‑full" state and refuses new downloads. |
    | **Time‑window floor**                      | Keep at least _N_ days of history per feed (`min_days:`). Evict globally‑oldest downloads that fall outside each feed's window.                                                  | Users often reason in "last 90 days" rather than episode counts.        | Variable episode sizes make space usage less predictable.                                                               |
    | **Weighted eviction**                      | Allow optional `weight:` per feed; compute _effective LRU‑age_ = `real_age / weight`. Evict by that metric.                                                                      | Lets you bias important feeds without hard floors.                      | Harder to predict which download will vanish next; extra YAML tuning.                                                   |
    | **Quota borrow/return**                    | Each feed gets `quota = max_total/N`. Feeds may borrow unused space from others up to `borrow_limit%`. GC first reclaims borrowed space, then local quota, then uses global LRU. | Self‑balancing; high‑volume feeds thrive while small ones keep minimum. | Most complex to implement; needs periodic re‑balancing pass.                                                            |
    | **Archive tier**                           | Move oldest media to a cheap "cold" volume (e.g., S3/Glacier) instead of deleting, while pruning DB rows locally.                                                                | No data loss; total cap becomes _hot‑tier_ only.                        | Requires new storage backend; retrieval latency for old episodes.                                                       |
- integrate with sponsorblock -- either skip blocked sections, or add chapters to download; yt-dlp has options for it already!
- add per-source rate limiting
- issue template include rules on requesting support for new source
- manual audio file uploads to a manual feed
- performance testing once both server and cron exist -- does the cron being active cause slow down for the server?
- allow for download-time quality settings AND feed-time quality settings; you can download in high quality, deliver in low quality (for archival purposes
- potentially add support for [websub](https://websubhub.com/)

- Optimization: Consider merging the enqueuer and downloader into a single component. This would allow immediate downloads for videos that are ready, bypassing the QUEUED state. However, this raises the question of how to handle upcoming videos... maybe a dedicated live handler? but might lead to duplicate download logic.
- Optimize RSS generation by only regenerating feeds when new content is detected since last sync, using feed-level tracking of last sync timestamp and content changes.
- User-configurable quality settings with API to change quality preferences after initial setup, including separate download-time vs feed-time quality options.
- Chapter support for podcasts: extract chapter information from source videos and include in RSS feeds using podcast namespace standards.
- Add automatic podcast category mapping using yt-dlp metadata: map YouTube categories to Apple Podcasts categories, enhance with tag and description analysis, and support channel-specific overrides. Implement priority-based logic in `ytdlp_wrapper/category_mapper.py` to select the best category based on YouTube category, tags, description keywords, and known channel mappings, with a fallback if no match is found.
- Support "generic source" after looking at overlap from a few sources
- crop thumbnails so they are the right ratio
- configurable channel tab selection: allow users to specify which tab (videos, shorts, live, etc.) to use when discovering channel URLs, with /videos as default
- Enable conditional conversion of file format to allow for more flexible selectors
- handle the scenario where adding a new feed with a restrictive filter that doesn't pick up any videos (`since` too recent); in this case, it will error out because it won't have metadata to generate the rss feed. in this case, it should error, but continue generating as normal
- combine enqueuer and downloader into 1 call -- should be possible by using something like `--no-simulate`
- store media conversion report
