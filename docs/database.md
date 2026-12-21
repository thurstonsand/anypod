# Database Schema

SQLite database schema and lifecycle details for Anypod.

## Overview

Anypod uses SQLite with SQLModel/SQLAlchemy. The database is managed through Alembic migrations located in `alembic/versions/`.

Database location: `${DATA_DIR}/db/anypod.db`

## Tables

### `feed`

Stores feed metadata and configuration.

| Column                       | Type     | Nullable | Default             | Description                                                                                      |
| ---------------------------- | -------- | -------- | ------------------- | ------------------------------------------------------------------------------------------------ |
| `id`                         | TEXT     | NO       | -                   | **Primary key**, feed identifier from config                                                     |
| `is_enabled`                 | BOOLEAN  | NO       | `1`                 | Whether the feed is enabled for processing                                                       |
| `source_type`                | ENUM     | NO       | -                   | Source type: `CHANNEL`, `PLAYLIST`, `SINGLE_VIDEO`, `MANUAL`, `PODCAST`, `UNKNOWN`               |
| `source_url`                 | TEXT     | YES      | NULL                | Original source URL                                                                              |
| `resolved_url`               | TEXT     | YES      | NULL                | Where discovery found a yt-dlp feed's episodes listed, e.g. a channel's Videos tab               |
| `link`                       | TEXT     | YES      | NULL                | The show's page the RSS links to: `source_url`, or a podcast feed's channel link                 |
| `last_successful_sync`       | DATETIME | NO       | `CURRENT_TIMESTAMP` | Last successful sync (UTC)                                                                       |
| `created_at`                 | DATETIME | NO       | `CURRENT_TIMESTAMP` | Creation timestamp (UTC)                                                                         |
| `updated_at`                 | DATETIME | NO       | `CURRENT_TIMESTAMP` | Last update timestamp (UTC)                                                                      |
| `last_rss_generation`        | DATETIME | YES      | NULL                | Last RSS generation (UTC)                                                                        |
| `last_failed_sync`           | DATETIME | YES      | NULL                | Last failed sync (UTC)                                                                           |
| `consecutive_failures`       | INTEGER  | NO       | `0`                 | Consecutive sync failure count                                                                   |
| `total_downloads`            | INTEGER  | NO       | `0`                 | Total downloads for this feed                                                                    |
| `since`                      | DATETIME | YES      | NULL                | Retention: only process after this date                                                          |
| `keep_last`                  | INTEGER  | YES      | NULL                | Retention: max downloads to keep                                                                 |
| `transcript_lang`            | TEXT     | YES      | NULL                | Preferred transcript language code (ISO 639-1)                                                   |
| `transcript_source_priority` | TEXT     | YES      | NULL                | Comma-separated transcript source order (`creator`, `auto`)                                      |
| `title`                      | TEXT     | YES      | NULL                | Feed title                                                                                       |
| `subtitle`                   | TEXT     | YES      | NULL                | Feed subtitle                                                                                    |
| `description`                | TEXT     | YES      | NULL                | Feed description                                                                                 |
| `language`                   | TEXT     | YES      | NULL                | Language code (e.g., `en`)                                                                       |
| `author`                     | TEXT     | YES      | NULL                | Feed author                                                                                      |
| `author_email`               | TEXT     | NO       | `""`                | Author email; empty string when unset                                                            |
| `remote_image_url`           | TEXT     | YES      | NULL                | Original image URL                                                                               |
| `image_ext`                  | TEXT     | YES      | NULL                | Hosted image extension                                                                           |
| `category`                   | TEXT     | NO       | `TV & Film`         | [Apple Podcasts categories](https://podcasters.apple.com/support/1691-apple-podcasts-categories) |
| `podcast_type`               | ENUM     | NO       | `EPISODIC`          | `EPISODIC` or `SERIAL`                                                                           |
| `explicit`                   | BOOLEAN  | NO       | `0`                 | Whether the feed is explicit                                                                     |

**Indexes:**

| Index                | Column(s)    | Purpose              |
| -------------------- | ------------ | -------------------- |
| PRIMARY KEY          | `id`         | Unique feed lookup   |
| `ix_feed_is_enabled` | `is_enabled` | Filter enabled feeds |

---

### `download`

Stores download information, status, and media metadata.

| Column                 | Type     | Nullable | Default             | Description                                                                                                                                                              |
| ---------------------- | -------- | -------- | ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `feed_id`              | TEXT     | NO       | -                   | **Primary key (part 1)**, FK to `feed.id`                                                                                                                                |
| `id`                   | TEXT     | NO       | -                   | **Primary key (part 2)**, download identifier                                                                                                                            |
| `source_url`           | TEXT     | NO       | -                   | Source URL for download                                                                                                                                                  |
| `title`                | TEXT     | NO       | -                   | Episode title                                                                                                                                                            |
| `published`            | DATETIME | NO       | -                   | Publication timestamp (UTC)                                                                                                                                              |
| `ext`                  | TEXT     | NO       | -                   | File extension                                                                                                                                                           |
| `mime_type`            | TEXT     | NO       | -                   | MIME type                                                                                                                                                                |
| `filesize`             | INTEGER  | NO       | -                   | File size in bytes (>0)                                                                                                                                                  |
| `duration`             | INTEGER  | NO       | -                   | Duration in seconds (>0)                                                                                                                                                 |
| `status`               | ENUM     | NO       | -                   | Download status (see lifecycle below)                                                                                                                                    |
| `discovered_at`        | DATETIME | NO       | `CURRENT_TIMESTAMP` | First discovered (UTC)                                                                                                                                                   |
| `updated_at`           | DATETIME | NO       | `CURRENT_TIMESTAMP` | Last update (UTC)                                                                                                                                                        |
| `remote_thumbnail_url` | TEXT     | YES      | NULL                | Original thumbnail URL                                                                                                                                                   |
| `thumbnail_ext`        | TEXT     | YES      | NULL                | Hosted thumbnail extension                                                                                                                                               |
| `description`          | TEXT     | YES      | NULL                | Episode description                                                                                                                                                      |
| `uploader`             | TEXT     | YES      | NULL                | Who the source says uploaded it, such as the channel; NULL when it gave none or before a sync or metadata refresh fetched it                                             |
| `quality_info`         | TEXT     | YES      | NULL                | Quality information                                                                                                                                                      |
| `playlist_index`       | INTEGER  | YES      | NULL                | 1-based index in multi-attachment posts                                                                                                                                  |
| `retries`              | INTEGER  | NO       | `0`                 | Retry attempt count                                                                                                                                                      |
| `last_error`           | TEXT     | YES      | NULL                | Last error message                                                                                                                                                       |
| `download_logs`        | TEXT     | YES      | NULL                | yt-dlp execution logs, or the requests that fetched a podcast feed's file                                                                                                |
| `downloaded_at`        | DATETIME | YES      | NULL                | Download completion time (UTC)                                                                                                                                           |
| `transcript_ext`       | TEXT     | YES      | NULL                | Transcript file extension (e.g., "vtt", "srt")                                                                                                                           |
| `transcript_lang`      | TEXT     | YES      | NULL                | Transcript language code (e.g., "en")                                                                                                                                    |
| `transcript_source`    | ENUM     | YES      | NULL                | Transcript origin: `CREATOR`, `AUTO`, or `NOT_AVAILABLE`                                                                                                                 |
| `edit_failed_at`       | DATETIME | YES      | NULL                | When the editor last failed to edit it (UTC)                                                                                                                             |
| `chapters`             | JSON     | YES      | NULL                | Its published chapters: each one's start, title, whether it is an ad, whether it resumes after an ad, and the creator's start and title it came from; NULL until written |
| `chapters_queued_at`   | DATETIME | YES      | NULL                | Set while its chapters wait to be written (UTC)                                                                                                                          |
| `chapters_written_at`  | DATETIME | YES      | NULL                | When its chapters were last written, unless the last run failed (UTC)                                                                                                    |
| `chapters_failed_at`   | DATETIME | YES      | NULL                | When the last chapters run failed, leaving the creator's (UTC)                                                                                                           |
| `released_at`          | DATETIME | YES      | NULL                | When it first entered its feed's RSS (UTC); never cleared                                                                                                                |

**Indexes:**

| Index                             | Column(s)              | Purpose                            |
| --------------------------------- | ---------------------- | ---------------------------------- |
| PRIMARY KEY                       | `(feed_id, id)`        | Composite unique lookup            |
| `idx_feed_status`                 | `(feed_id, status)`    | Filter by feed + status            |
| `idx_feed_published`              | `(feed_id, published)` | Order by publication date          |
| `idx_download_chapters_queued_at` | `chapters_queued_at`   | Find episodes waiting for chapters |

---

### `appstate`

Global application state persistence (the `AppState` model).

| Column               | Type     | Nullable | Default  | Description                             |
| -------------------- | -------- | -------- | -------- | --------------------------------------- |
| `id`                 | TEXT     | NO       | `global` | **Primary key**, always `"global"`      |
| `last_yt_dlp_update` | DATETIME | NO       | -        | Last yt-dlp `--update-to` attempt (UTC) |

This is a single-row table used to rate-limit yt-dlp update invocations.

### `event`

The recorded history: one row for each thing that happened to a feed, appended by the code that decided it and never changed. Once a day, events whose `at` is older than `history_retention` are deleted, whatever their run, along with the runs that finished before it. A purge deletes all of a feed's rows and leaves its `feed_purged` event.

| Column        | Type     | Nullable | Description                                                           |
| ------------- | -------- | -------- | --------------------------------------------------------------------- |
| `id`          | INTEGER  | NO       | **Primary key**, insertion order                                      |
| `at`          | DATETIME | NO       | When it happened (UTC)                                                |
| `type`        | TEXT     | NO       | What happened, such as `seen`, `rejected`, `queued` or `run_finished` |
| `feed_id`     | TEXT     | NO       | The feed it happened to                                               |
| `download_id` | TEXT     | YES      | The download or source entry it concerns                              |
| `run_id`      | TEXT     | YES      | The run it happened in                                                |
| `title`       | TEXT     | YES      | The download's or entry's title                                       |
| `source_url`  | TEXT     | YES      | The download's or entry's URL, matched by queries                     |
| `summary`     | TEXT     | NO       | One sentence saying what happened                                     |
| `detail`      | JSON     | NO       | Facts specific to the type                                            |

Indexes: `(feed_id, at)`, `(download_id, at)`, `(run_id, at)` and `(at)`. A SQLite index ends with the rowid, which is `id`, so the newest page for each filter, ordered by `at` and then `id`, is read in index order; the total that `truncated` reports is counted separately, and only when the page is full.

### `run`

One row per run: every operation on a feed (sync, apply, import, retry, refresh_metadata, capture), with its trigger, status, phase, the download it is working on, its `seen`/`queued`/`downloaded`/`failed`/`archived` counts, its `errors` (JSON), the config revision it read, the sync cursor before and after, and when it was queued, started and finished. Finished runs older than `history_retention` are deleted once a day.

Indexes: `idx_run_feed_queued_at` `(feed_id, queued_at)` and `idx_run_status` `(status)`.

### `call`

One row per MCP tool call or `/admin` request: when (`at`), `interface` (`mcp` or `api`), `name`, `client`, `arguments` (JSON), `outcome`, `error`, `duration_ms`, and the `run_id` it started. Rows older than `call_retention` are deleted once a day.

Indexes: `idx_call_at` `(at)` and `idx_call_name_at` `(name, at)`.

### `clip`

One row per clip: a stretch of one episode cut into a media file of its own, under `clips/<feed_id>/` in the data directory, with a public page at `/clips/<id>`. `id` is random and unguessable. What it was asked as (`feed_id`, `download_id`, `asked_start`, `asked_end`, `title`, `audio_only`, `asked_captions`) is unique, so the same arguments return the row without the episode's media or transcript, even after the episode is pruned; `asked_captions` is NULL when captions were left out. `start` and `end` are where it was cut, moved onto whole words on an episode with anypod's transcript, and `captions` is the style burned into its picture, `highlight`, `speakers`, `pop` or `none`, with an omitted one settled to its default. `video` says whether the file has a picture, the episode's or, for captions on an episode without one, the podcast's artwork; `ext` is `mp4` or `m4a`, and `status` is `rendering` until the file is written, then `ready`. `last_opened_at` is when its page or file was last opened, written at most once an hour; clips not opened within `clip_retention` are deleted once a day. A clip outlives its episode's media; a purge of its feed deletes it.

Indexes: `idx_clip_arguments` (unique, the arguments above) and `idx_clip_created_at` `(created_at)`.

### `config_revision`

Every version of `feeds.yaml` that took effect: its `revision` hash, when (`at`), `source` (`boot`, `api`, `mcp`, `file`), the caller's `reason`, and the full `text`.

Indexes: `(revision)` and `(at)`.

See `DESIGN_DOC.md` for the column-by-column definitions of `run`, `call` and `config_revision`.

---

## Enums

### `DownloadStatus`

```
UPCOMING   → QUEUED   → DOWNLOADED → ARCHIVED
                     ↘ ERROR ↗
                     ↘ SKIPPED
```

The pruner archives any status but `SKIPPED`. Removing a download (also a `DOWNLOADED` one) sets `SKIPPED`. A retry run requeues every `ERROR` download, or the downloads it names whatever their status (a `DOWNLOADED` one stays `DOWNLOADED` while it is fetched again in place), and an apply run that widens `since` or `keep_last` restores `ARCHIVED` downloads to `QUEUED`. See `DESIGN_DOC.md` for every transition.

| Status       | Description                                            |
| ------------ | ------------------------------------------------------ |
| `UPCOMING`   | Metadata fetched, not yet queued for download          |
| `QUEUED`     | Scheduled for download                                 |
| `DOWNLOADED` | Successfully downloaded, included in RSS once released |
| `ERROR`      | Download failed (can be retried)                       |
| `SKIPPED`    | Removed; a retry run can queue it again                |
| `ARCHIVED`   | Pruned by retention policy, excluded from RSS          |

The admin API and MCP tools show and count a download as `PROCESSING` (`ShownStatus`) while it is `DOWNLOADED` on a feed with `transcribe` on, has no `released_at`, and waits for transcription, for the editor while `editor_model` is set, or for its chapters. Nothing stores `PROCESSING`: `DownloadDatabase` derives it from the queues' own conditions, and the RSS writer sets `released_at` on every `DOWNLOADED` download no longer held. See "Holding new episodes" in `DESIGN_DOC.md`.

### `SourceType`

| Value          | Description                                 |
| -------------- | ------------------------------------------- |
| `CHANNEL`      | YouTube channel or equivalent               |
| `PLAYLIST`     | YouTube playlist or equivalent              |
| `SINGLE_VIDEO` | Individual video URL                        |
| `MANUAL`       | Manual submission feed                      |
| `PODCAST`      | Plain podcast feed, mirrored without yt-dlp |
| `UNKNOWN`      | Unrecognized source type                    |

### `PodcastType`

| Value      | Description                          |
| ---------- | ------------------------------------ |
| `EPISODIC` | Episodes are independent             |
| `SERIAL`   | Episodes should be consumed in order |

### `TranscriptSource`

| Value           | Description                                  |
| --------------- | -------------------------------------------- |
| `CREATOR`       | Creator-provided subtitles/transcripts       |
| `AUTO`          | Auto-generated captions (e.g., YouTube)      |
| `NOT_AVAILABLE` | No transcript is available for this download |

---

## State Transitions

**Important**: Download status transitions are implemented as explicit methods, not generic updates. Always use proper state transition methods:

- `db/download_db.py` – Download-specific operations
- `db/feed_db.py` – Feed-specific operations

Every download transition method writes the event for the change in the same transaction, so a status never changes without one; `test_every_download_db_write_is_classified` fails when a new `DownloadDatabase` method is not declared a transition or statusless.

Do not bypass these helper methods with raw SQL or generic ORM updates.

---

## Migrations

Migrations are managed with Alembic. Migration files are in `alembic/versions/`.

### Workflow

When changing database models in `src/anypod/db/types/`:

1. Make your changes to the SQLModel classes
2. Run `./scripts/new_migration.sh "describe your changes"`. It autogenerates the migration against a temporary database at head, applies it, and runs `./scripts/check_migrations.sh`.
3. Review the generated migration in `alembic/versions/`
4. Commit your changes

The drift check also runs via pre-commit on any model or migration change.

### Commands

```bash
./scripts/new_migration.sh "description"                 # Create and verify a migration
export DATABASE_URL="sqlite+aiosqlite:///${DATA_DIR:?}/db/anypod.db"   # Target the real database
uv run alembic upgrade head                              # Apply migrations
uv run alembic downgrade -1                              # Rollback one migration
./scripts/check_migrations.sh                            # Check for schema drift
```

Anypod applies pending migrations itself at startup. Run Alembic by hand with `DATABASE_URL` exported, as above: without it, Alembic uses `alembic.ini`'s `./anypod.db` in the current directory.

---

## Database Access Pattern

All database access goes through the `SqlalchemyCore` class in `db/sqlalchemy_core.py`. This provides:

- Connection management
- Transaction handling
- Consistent error handling via decorators in `db/decorators.py`

See `DESIGN_DOC.md` for deeper architectural rationale.
