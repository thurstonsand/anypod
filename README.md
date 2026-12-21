# Anypod

[![License](https://img.shields.io/github/license/thurstonsand/anypod)](LICENSE)
[![CI](https://img.shields.io/github/actions/workflow/status/thurstonsand/anypod/ci.yml?branch=main)](https://github.com/thurstonsand/anypod/actions/workflows/ci.yml)

Your self-hosted, YAML-driven bridge from `yt-dlp`–supported sources (YouTube channels/playlists, Patreon creators/posts, X/Twitter video statuses, and arbitrary `yt-dlp` sites) and plain podcast RSS feeds to podcast‑consumable RSS feeds. Runs as a long‑lived service that periodically fetches metadata, downloads and normalizes media, and serves RSS and media over HTTP.

> Designed for small, self‑hosted deployments. Admin endpoints assume trusted local access; only RSS and media endpoints are meant for public access.

## Table of contents

- [Anypod](#anypod)
  - [Table of contents](#table-of-contents)
  - [High Level](#high-level)
  - [Features](#features)
  - [Quick start](#quick-start)
    - [Using Docker Compose (recommended)](#using-docker-compose-recommended)
    - [Using Docker directly](#using-docker-directly)
  - [Configuration](#configuration)
    - [Media conversion presets](#media-conversion-presets)
    - [Transcript configuration](#transcript-configuration)
  - [Environment variables](#environment-variables)
  - [HTTP endpoints](#http-endpoints)
    - [Public endpoints](#public-endpoints)
    - [Admin endpoints (trusted/local access only)](#admin-endpoints-trustedlocal-access-only)
    - [MCP server](#mcp-server)
  - [Reverse proxies](#reverse-proxies)
  - [Limitations and Notes](#limitations-and-notes)
    - [Scheduling and Rate Limiting](#scheduling-and-rate-limiting)
    - [Cookies](#cookies)
    - [PO Tokens (YouTube)](#po-tokens-youtube)
    - [Pocket Casts](#pocket-casts)
    - [Filtering](#filtering)
    - [X / Twitter](#x--twitter)
    - [Patreon](#patreon)
    - [Other yt-dlp Sources](#other-yt-dlp-sources)
    - [Podcast Feeds](#podcast-feeds)
    - [Error Handling and Logging](#error-handling-and-logging)
  - [Development](#development)
  - [Architecture](#architecture)
  - [Roadmap](#roadmap)
  - [FAQ / Troubleshooting](#faq--troubleshooting)

## High Level

Anypod is a thin Python wrapper around `yt-dlp` and `ffmpeg` that turns `yt-dlp`–supported sources into RSS feeds consumable by podcast players, and mirrors plain podcast feeds, which it reads itself, so their episodes get the same transcripts, chapters and clips. You declare feeds in YAML with a cron schedule (or `manual`) and optional global `defaults:`; Anypod periodically:

1. Discovers new items from channels, playlists, or creator pages
2. Enqueues, downloads, and converts media into podcast-friendly MP4/M4A files (with embedded episode artwork and fast-start moov atoms)
3. Prunes out-of-scope media according to retention rules (`keep_last`, `since`)
4. Regenerates RSS feeds and serves feeds, media, artwork, and transcripts over HTTP

## Features

- Simple YAML config with top-level `defaults:` and per-feed overrides
- First-class support for YouTube channels/playlists, Patreon creator pages/posts (video + audio-only fallback), and X/Twitter video posts, plus best-effort support for arbitrary `yt-dlp` sites, and mirroring of plain podcast RSS feeds without `yt-dlp`
- First-class media conversion presets (`light`, `optimized`, `off`, `custom`) with fast-start MP4 remuxing, embedded episode artwork, and custom post-processing hook support
- Feed metadata overrides (title, description, artwork, categories, explicit, etc.)
- Thumbnail hosting: Downloads and serves feed artwork and episode thumbnails locally
- Transcript/subtitle support: Downloads and serves transcripts via `<podcast:transcript>` tags (VTT format), and soft-embeds them as `mov_text` subtitle tracks in MP4 video containers
- Retention policies: keep the last N items (`keep_last`) and/or only items since a cutoff date (`since`)
- Manual submission feeds: declare `schedule: "manual"` and push ad-hoc URLs via the admin API
- Non-blocking startup: HTTP server and health checks come up immediately while upstream feed reconciliation runs in the background
- Docker image with non-root (`PUID`/`PGID`) support

## Quick start

### Using Docker Compose (recommended)

Copy `example_feeds.yaml` to `config/feeds.yaml`, edit it with your channels, and start Anypod:

```bash
mkdir -p config && cp example_feeds.yaml config/feeds.yaml
```

Mount the `config` directory read-write, not `feeds.yaml` on its own. Anypod writes config changes made through the admin API by writing a new file and renaming it over `feeds.yaml`, and editors save hand edits the same way. A bind mount of the single file stays pinned to the old file, so the container would see neither. With only the file mounted, Anypod still runs, read-only: `GET /admin/status` reports `"writable": false` and config writes are refused.

```yaml
services:
  anypod:
    image: ghcr.io/thurstonsand/anypod:latest # or 'nightly' to track main
    container_name: anypod
    restart: unless-stopped
    ports:
      - "8024:8024" # Public RSS/media server
      - "127.0.0.1:8025:8025" # Admin API (bound to localhost only)
    volumes:
      - ./config:/config # read-write: config writes replace feeds.yaml by rename
      - ./data:/data
      # - ./cookies.txt:/cookies/cookies.txt:ro # optional; mount only if you need cookies
      - /etc/localtime:/etc/localtime:ro
    environment:
      PUID: 1000
      PGID: 1000
      SERVER_PORT: 8024
      ADMIN_SERVER_PORT: 8025

      # Set to the URL your podcast app reaches (required for external apps)
      BASE_URL: http://localhost:8024

      # Optional: mount cookies.txt above and uncomment:
      # COOKIES_PATH: /cookies/cookies.txt

      # Optional: reverse proxy trusted IPs/CIDRs (comma-separated or JSON array)
      # TRUSTED_PROXIES: "192.168.1.0/24"

      # Optional: timezone for cron schedules and `since` dates
      # TZ: "America/New_York"

      # Optional: YouTube PO Token provider
      POT_PROVIDER_URL: http://bgutil-provider:4416
    depends_on:
      bgutil-provider:
        condition: service_healthy

  bgutil-provider:
    image: brainicism/bgutil-ytdlp-pot-provider:latest
    container_name: bgutil-provider
    restart: unless-stopped
    healthcheck:
      test: ["CMD-SHELL", "wget -qO- http://127.0.0.1:4416/ping || exit 1"]
      interval: 30s
      timeout: 5s
      retries: 3
      start_period: 10s
```

Start it:

```bash
docker compose up -d
```

- Browse available feeds at `http://localhost:8024/feeds` (or your `BASE_URL`)
- Subscribe in your podcast app to `<BASE_URL>/feeds/<feed_id>.xml`
- Explore the interactive Admin API docs at `http://127.0.0.1:8025/docs`

### Using Docker directly

```bash
docker run -d \
  --name anypod \
  -p 8024:8024 \
  -p 127.0.0.1:8025:8025 \
  -v ./config:/config \
  -v ./data:/data \
  -e BASE_URL=http://localhost:8024 \
  ghcr.io/thurstonsand/anypod:latest
```

To use cookies with `docker run`, add `-e COOKIES_PATH=/cookies/cookies.txt -v ./cookies.txt:/cookies/cookies.txt:ro`.

## Configuration

Put your feeds in `/config/feeds.yaml`. Shared settings can be defined once under top-level `defaults:` and overridden per feed:

```yaml
defaults:
  media_conversion: light # off | light (default) | optimized | custom
  keep_last: 20
  transcript_lang: en

feeds:
  my_channel:
    url: https://www.youtube.com/@example
    schedule: "@daily"
    since: "2024-01-01"

  favorite_podcast:
    url: https://www.youtube.com/@favorite_podcast
    schedule: "0 6 * * *"
    media_conversion: optimized # HEVC hvc1 + AAC for smaller files
    metadata:
      title: "My Favorite Podcast"
      subtitle: "Daily insights and discussions"
      description: "A daily podcast about technology and culture"
      language: "en"
      author: "John Doe"
      image_url: "https://example.com/podcast-art.jpg"
      explicit: "no"
      category:
        - "Technology"
        - "Business > Entrepreneurship"
```

Notes:

- `schedule` accepts standard 5-field [cron expressions](https://crontab.cronhub.io/) (with POSIX Sunday `0`/`7` handled accurately in your configured `TZ`), `@hourly`/`@daily`/`@weekly`/`@monthly`, or `"manual"` for ad-hoc feeds
- `since` accepts `YYYY-MM-DD`, `YYYYMMDD`, or unquoted YAML dates (day precision)
- `image_url` overrides feed artwork (downloaded and hosted locally)
- `yt_args` passes extra options directly to [`yt-dlp`](https://github.com/yt-dlp/yt-dlp)

### Media conversion presets

Anypod converts downloaded media into podcast-player-compatible files automatically (default: `light`):

- **`light` (default)**: Prefers H.264/AAC streams from `yt-dlp`, stream-copies H.264/HEVC/AV1 video without re-encoding (only transcoding VP9/incompatible codecs), encodes non-AAC audio to 128k AAC, remuxes into MP4 with `-movflags +faststart`, and embeds episode artwork. Audio-only files are preserved as `.m4a`.
- **`optimized`**: Re-encodes video to compact HEVC (`libx265`, `-tag:v:0 hvc1`, CRF 28) + 128k AAC + `+faststart` + embedded artwork for Apple Podcasts / Pocket Casts / mobile devices.
- **`off`**: Keeps raw `yt-dlp` output untouched.
- On a podcast feed, `light` and `optimized` leave an episode that is already MP3 or AAC audio exactly as the show delivered it; other audio and video are converted as above.
- **`custom`**: Runs your own executable script (default `/config/post_process.sh`, or `MEDIA_CONVERSION_SCRIPT`) in an isolated per-download staging directory.

See [docs/configuration.md](docs/configuration.md#media-conversion) for full preset details, `embed_thumbnail`, and the custom hook contract.

### Transcript configuration

Add `transcript_lang` to a feed (or `defaults:`) to fetch subtitles/transcripts (VTT format) and emit `<podcast:transcript>` tags. Transcripts are served from `/transcripts/{feed_id}/{download_id}.{lang}.vtt`. For MP4-family video files (`.mp4`, `.m4v`, `.mov`), Anypod also soft-embeds the transcript as a `mov_text` subtitle track with the matching ISO 639-2/T language tag.

Control preference with `transcript_source_priority` (defaults to `['creator', 'auto']`).

Set `transcribe: true` on a feed to have Anypod transcribe each new episode itself, on the server's CPU, with a time for every word and a numbered speaker for every stretch. Its transcript, served from `/transcripts/{feed_id}/{download_id}/anypod.vtt` with each cue's speaker, replaces the source's captions in the RSS. The models (about 700 MB) are downloaded the first time an episode is transcribed. With `editor_model` set, such as `openai:gpt-6.2-sol`, a language model then reads each new transcript once, fixes the names it misspells and names the speakers it does not recognise.

Each transcribed episode also gets chapters, linked from its RSS item with a `<podcast:chapters>` tag. The creator's chapters, read from the timestamps in the episode's description, or from the show's own JSON chapters file when a mirrored podcast feed lists one, are the starting list. With `editor_model` set, the same model then reads the transcript again, moves a creator's chapter that starts before or after its topic, adds chapters where the creator gave none or where a chapter covers two topics, and marks each sponsor's ad as a chapter of its own, titled `Ad: <sponsor>`, so a listener skips it with one tap. Without it, the creator's chapters are published as written. A new episode stays out of the RSS, as `PROCESSING`, until its transcript, its edit and its chapters are done, so a podcast app never caches it with a transcript or chapters about to change. One whose transcription, edit or chapters fail is published as it is. A failed edit or chapters run is not tried again by itself, not even after a restart; `editor` in `get_status` lists the episodes it failed on, with the provider's error.

Turning `transcribe` on applies to episodes downloaded from then on. `refresh_metadata` with `what: ["transcript"]` transcribes, edits and chapters episodes downloaded earlier, `what: ["edit"]` has the editor edit an episode's transcript again, as after a failed edit, and writes its chapters again once that edit works, and `what: ["chapters"]` writes an episode's chapters again from the transcript it has. See [docs/configuration.md](docs/configuration.md#transcription).

Stored transcripts are searchable: the `search_transcripts` and `read_transcript` MCP tools, and `GET /admin/transcripts/search` and `GET /admin/feeds/{feed_id}/downloads/{download_id}/transcript`, find what was said in every episode and read it as sentences with their times.

For full configuration details including `defaults:`, manual feeds, metadata overrides, and reserved `yt-dlp` options, see [docs/configuration.md](docs/configuration.md).

## Environment variables

All settings can be provided via environment variables or CLI flags (kebab-case). Common ones:

| Name                      | Default                    | Description                                                       |
| ------------------------- | -------------------------- | ----------------------------------------------------------------- |
| `BASE_URL`                | `http://localhost:8024`    | Public base URL for feed/media links (supports subpath prefixes)  |
| `SERVER_PORT`             | `8024`                     | Bind port for public server                                       |
| `ADMIN_SERVER_PORT`       | `8025`                     | Bind port for admin server (keep private)                         |
| `SINGLE_SERVER_MODE`      | `false`                    | Mount admin routes on main server (requires external path gating) |
| `TRUSTED_PROXIES`         | unset                      | Trusted proxy IPs/CIDRs (comma-separated, `*`, or JSON array)     |
| `COOKIES_PATH`            | unset                      | Path to `cookies.txt` file for authenticated sources              |
| `POT_PROVIDER_URL`        | unset                      | `bgutil` POT provider URL for YouTube PO Tokens                   |
| `MEDIA_CONVERSION_SCRIPT` | `<config>/post_process.sh` | Custom executable hook path for `media_conversion: custom`        |
| `LOG_FORMAT`              | `human`                    | Log output format (`human` or `json`)                             |
| `TZ`                      | system local / `UTC`       | Timezone for cron schedules and `since` dates                     |
| `PUID` / `PGID`           | `1000`                     | Container user/group                                              |

For the complete list of environment variables, see [docs/configuration.md](docs/configuration.md#environment-variables).

Every HTTP request, yt-dlp call, run, transcription and edit is also logged as a metric event, a JSON line a log store such as Loki can count and time; `METRICS_FILE` writes them to a file of their own. See [docs/metrics.md](docs/metrics.md).

## HTTP endpoints

### Public endpoints

- `GET /` – redirects (`307`) to `/feeds`
- `GET /feeds` – directory listing of enabled feeds
- `GET /feeds/{feed_id}.xml` – podcast RSS
- `GET /media` – directory listing of feeds with media
- `GET /media/{feed_id}` – directory listing of media files for a feed
- `GET /media/{feed_id}/{download_id}.{ext}` – media file download
- `GET /images/{feed_id}.{ext}` – feed artwork/thumbnail
- `GET /images/{feed_id}/{download_id}.{ext}` – episode thumbnail
- `GET /transcripts/{feed_id}/{download_id}.{lang}.{ext}` – episode transcript file
- `GET /api/health` – health check (verifies SQLite database reachability)

### Admin endpoints (trusted/local access only)

Interactive Swagger UI is available at `http://127.0.0.1:8025/docs`.

<!-- BEGIN GENERATED: admin-api (scripts/generate_readme_reference.py) -->
- `GET /admin/status` – Report the state of the server and of every feed.
- `GET /admin/feeds` – Report the state of every feed, configured or retired.
- `GET /admin/feeds/{feed_id}` – Return one feed in full, configured or retired.
- `PATCH /admin/feeds/{feed_id}` – Set and unset keys in a feed's block, creating the feed when it is new. Query: `wait`. Body: `set`, `unset`, `reason`.
- `PUT /admin/feeds/{feed_id}` – Replace a feed's whole block, creating the feed when it is new. Query: `wait`. Body: `yaml`, `config`, `reason`.
- `DELETE /admin/feeds/{feed_id}` – Retire a feed: remove its block from feeds.yaml and stop syncing it. Query: `reason`, `purge`, `wait`.
- `POST /admin/feeds/{feed_id}/preview` – Test what a feed's config, or an edit to it, selects from its source. Query: `wait`. Body: `set`, `unset`, `yaml`, `limit`, `recapture`, `show`.
- `POST /admin/feeds/{feed_id}/sync` – Sync a feed now: fetch and download its new entries from the source. Query: `wait`. Body: `since`.
- `POST /admin/feeds/{feed_id}/retry` – Queue downloads to be fetched again, whatever their status. Query: `wait`. Body: `download_ids`.
- `POST /admin/feeds/{feed_id}/refresh-metadata` – Refresh downloads without downloading their media again: metadata, transcript, its edit or chapters. Query: `wait`. Body: `download_ids`, `what`.
- `GET /admin/feeds/{feed_id}/downloads` – List a feed's downloads (its episodes), newest first. Query: `status`, `q`, `published_after`, `published_before`, `limit`, `offset`.
- `POST /admin/feeds/{feed_id}/downloads` – Add one video or post by URL to a feed, scheduled or manual. Query: `wait`. Body: `url`.
- `GET /admin/feeds/{feed_id}/downloads/{download_id}` – Return one download in full: its description as the source gives it, its chapters, its length, its status and a link to its source.
- `DELETE /admin/feeds/{feed_id}/downloads/{download_id}` – Remove a download from its feed and RSS, delete its media, and keep it skipped. Query: `reason`.
- `GET /admin/feeds/{feed_id}/downloads/{download_id}/transcript` – Return one episode's transcript from `start`, up to 2,000 words. Query: `start`, `end`.
- `POST /admin/feeds/{feed_id}/downloads/{download_id}/speakers` – Name, rename or unname a speaker one episode's transcript shows. Body: `speaker`, `name`, `dry_run`.
- `GET /admin/transcripts/search` – Search what was said in every episode that has a transcript, best first. Query: `q`, `feed_id`, `speaker`, `published_after`, `published_before`, `limit`.
- `POST /admin/feeds/{feed_id}/spellings` – Replace a misspelling in one episode, or in every episode of the podcast. Body: `wrong`, `right`, `download_id`, `dry_run`.
- `GET /admin/feeds/{feed_id}/spellings` – List the spellings a podcast remembers, newest first, 50 at most. Query: `q`.
- `DELETE /admin/feeds/{feed_id}/spellings` – Stop applying a spelling a podcast remembers; its words read as transcribed. Query: `wrong`.
- `POST /admin/clips` – Cut a clip from an episode, or return the one cut from the same arguments. Query: `wait`. Body: `feed_id`, `download_id`, `start`, `end`, `title`, `audio_only`, `captions`.
- `GET /admin/clips` – List clips cut earlier, newest first, 20 at most. Query: `clip_id`, `feed_id`, `download_id`, `q`.
- `DELETE /admin/clips/{clip_id}` – Delete a clip and its media file.
- `GET /admin/config` – Return feeds.yaml, the defaults every feed inherits, and the server settings. With `Accept: application/yaml`, return only the file's text, with its revision as the `ETag`. Query: `revision`.
- `PUT /admin/config` – Replace feeds.yaml whole; the one write allowed while the file is invalid. Query: `reason`, `wait`. Body: the whole file as `application/yaml`.
- `PATCH /admin/config` – Change the defaults every feed inherits, or a server setting. Query: `wait`. Body: `section`, `set`, `unset`, `reason`.
- `GET /admin/config/revisions` – List the versions of feeds.yaml that took effect, newest first. Query: `limit`.
- `GET /admin/runs` – List runs, newest first. Query: `feed_id`, `kind`, `status`, `since`, `limit`.
- `GET /admin/runs/{run_id}` – Return one run's status, progress and errors. Query: `wait`.
- `GET /admin/calls` – List recorded calls to anypod's tools and admin API, newest first. Query: `interface`, `name`, `outcome`, `since`, `limit`.
- `GET /admin/guide` – Return the operating guide for anypod's MCP tools, or one topic, as Markdown. Query: `topic`.
- `GET /admin/events` – Return the recorded timeline of events, newest first. Query: `feed_id`, `download_id`, `run_id`, `type`, `q`, `since`, `until`, `limit`.
<!-- END GENERATED: admin-api -->

Every operation on a feed (sync, retry, metadata refresh, adding a URL, applying a config change) is a run, executed one at a time; a run waiting for another is `queued`. Capturing a source for a preview is a run too, of kind `capture`, which runs beside the others because it only reads the source and records no history. A preview keeps the capture under `tmp/.preview/` for 6 hours and tests every later config against it offline in about a second; while the capture is still going it returns `{"status": "capturing", "run": …}`, and sending the same request again picks it up. The endpoints that start a run, and `GET /admin/runs/{run_id}`, take `?wait=<seconds>` (0 to 50) and return when the run finishes or the time is up. A finished run carries `events`, the newest 50 things it did. Errors come back as `{"error": "<what failed and what to send instead>"}`.

Config writes go to `feeds.yaml` and take effect without a restart. Each one returns the new `revision`, the `previous_revision`, a unified `diff` of the file, and the apply run of every feed it added, removed or changed, which reconciles the feed and adds, reschedules or removes its scheduled sync. Hand edits of the file are picked up within a few seconds and applied the same way, as revision source `file`. A hand edit that is not valid leaves the last valid config running; `GET /admin/status` shows `config.status: "invalid_on_disk"` with the error, and every config write except `PUT /admin/config` is refused until the file is fixed. A feed whose change could not be applied shows `state: "apply_failed"` with the error; it keeps its schedule, and every run of it applies the config again first, so its next scheduled or requested sync retries the change.

Quick `curl` examples:

```bash
# Inspect the server and every feed
curl -s http://127.0.0.1:8025/admin/status | jq

# Sync a feed now and wait up to 30 seconds for it
curl -s -X POST 'http://127.0.0.1:8025/admin/feeds/my_channel/sync?wait=30' | jq

# Retry failed episodes, then follow the run
curl -s -X POST http://127.0.0.1:8025/admin/feeds/my_channel/retry | jq -r .run_id
curl -s 'http://127.0.0.1:8025/admin/runs/run_8f3k2a0b1c?wait=30' | jq

# Keep the 10 newest episodes of a feed, applied at once
curl -s -X PATCH 'http://127.0.0.1:8025/admin/feeds/my_channel?wait=30' \
  -H 'Content-Type: application/json' \
  -d '{"set": {"keep_last": 10}, "reason": "Keep more episodes."}' | jq -r .diff

# Why is an episode missing? Read what anypod saw and decided about it
curl -s 'http://127.0.0.1:8025/admin/events?feed_id=my_channel&q=episode%20title' | jq
# Test a filter before writing it: what it selects, and which downloads it would drop
curl -s -X POST 'http://127.0.0.1:8025/admin/feeds/my_channel/preview?wait=30' \
  -H 'Content-Type: application/json' \
  -d '{"set": {"yt_args": "--match-filters \"duration > 600\""}, "show": "changes"}' | jq

# Add a URL to a feed
curl -X POST http://127.0.0.1:8025/admin/feeds/manual_drop/downloads \
  -H 'Content-Type: application/json' \
  -d '{"url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ"}'
```

### MCP server

The admin server also serves an MCP server named `anypod` at `/admin/mcp`, over Streamable HTTP, with tools over the same operations as the admin API. Its URL is `http://127.0.0.1:8025/admin/mcp` on the admin port, or `https://<your host>/admin/mcp` on the main port in single-server mode.

Any MCP client that speaks Streamable HTTP can connect with that URL; nothing else is needed. For example, in Claude Code:

```bash
claude mcp add --transport http anypod http://127.0.0.1:8025/admin/mcp
```

and in a client configured with JSON:

```json
{
  "mcpServers": {
    "anypod": { "type": "http", "url": "http://127.0.0.1:8025/admin/mcp" }
  }
}
```

The server keeps no sessions, so a client keeps working across an Anypod restart, and it does not check the `Host` or `Origin` header, so it works behind a reverse proxy under any hostname. Tools that start a run hold for up to 20 seconds and then return the run, which keeps going; `get_run` follows it.

`read_guide` returns the operating guide: how the tools combine to add or change a feed, write yt-dlp filters, and find out why an episode is missing, duplicated, late or failing, with topics on filters, Patreon, sources and every config field. The server's instructions tell an agent to read it first, and `get_status` names it too, for clients that do not show instructions. `GET /admin/guide` serves the same text.

The tools:

<!-- BEGIN GENERATED: mcp-tools (scripts/generate_readme_reference.py) -->
- `read_guide` – The operating guide for these tools: how to combine them to add or change a feed, write yt-dlp filters, find out why an episode is missing, duplicated, late or failing, find and clip what was said in an episode, and correct a transcript.
- `get_status` – Reports the state of the server and of every feed: feed IDs, sync state, failures, and what is running now. Start here when you do not know a feed's ID or what is wrong.
- `get_feed` – Returns one feed in full: its raw YAML, the effective config after defaults, the sync cursor, the schedule, recent runs and download counts. Use before changing a feed and to check how it is doing.
- `list_downloads` – Lists a feed's downloads (its episodes), newest first. Use to find a download_id, to see what is queued or failing, or to spot duplicates. It shows only what anypod stored; for entries anypod saw in the source and did not take, use get_history.
- `get_download` – Returns one download in full: its description as the source gives it, its chapters, its length, its status and a link to its source. Use to learn what an episode is about and where each topic and ad starts.
- `search_transcripts` – Searches what was said in every episode that has a transcript. Returns matching episodes, best first, each with up to three passages, their times and a link that opens the source at that moment. Use to find where something was said.
- `read_transcript` – Returns one episode's transcript from `start`, as sentences with their times and speakers, up to 2,000 words a call. Use to read around a search passage and to choose where a clip starts and ends.
- `create_clip` – Cuts a clip from an episode and returns a link to its page, which has a player and the clip's transcript, and a link to the media file. The same arguments return the same clip.
- `list_clips` – Lists clips cut earlier, newest first, 20 at most, with their links. Use to find a clip again, and to check on one still rendering.
- `remove_clip` – Deletes a clip and its media file.
- `name_speaker` – Names or renames a speaker in one episode's transcript. The name follows the voice into every episode of the podcast it is recognised in. Use when a transcript has the wrong name for someone or leaves them numbered.
- `fix_spelling` – Replaces a misspelling with the right words wherever it appears, as whole words, ignoring case: in one episode, or in every episode of the podcast, including new ones.
- `list_spellings` – Lists the spellings a podcast remembers, which replace words in the raw transcript.
- `remove_spelling` – Removes a spelling a podcast remembers, so those words revert to the raw transcript.
- `get_history` – Returns the recorded timeline of events, newest first. Use to find out why an episode is missing, duplicated, late or failing. It holds only what anypod saw; to check what the source lists now, use preview_feed.
- `get_config` – Returns feeds.yaml, the defaults every feed inherits, and the server settings. Use before changing defaults or settings, and to read an earlier revision of the file.
- `get_run` – Returns one run's status, progress and errors, waiting up to 20 seconds for a run still going. A run that downloads or converts media can take hours.
- `preview_feed` – Tests what a feed would select from its source. With no edit it tests the feed's current config; with an edit it tests that change. Works for new feeds as well. Use before set_feed changes url, yt_args, since or keep_last, and to check whether the source lists an episode at all. Caches the source for 6 hours.
- `set_feed` – Creates or changes a feed in feeds.yaml, applied without a restart. Changing url, since or keep_last can add, archive or restore downloads; preview_feed shows the effect first. A new scheduled feed starts its first sync by itself.
- `set_config` – Changes the defaults every feed inherits, or a server setting, in feeds.yaml. Defaults apply at once; a server setting applies at the next restart.
- `remove_feed` – Retires a feed: removes its block from feeds.yaml and stops syncing it. Its downloads and RSS keep being served, and adding the block back with set_feed restores it, unless `purge` deletes them.
- `sync_feed` – Syncs a feed now: fetches and downloads its new entries from the source.
- `add_download` – Adds one video or post by URL to a feed. Use for manual feeds, and when a scheduled feed's source does not list an episode that exists. The feed's `since` and `keep_last` still apply: an episode outside them is archived by the same run.
- `retry_downloads` – Queues downloads to be fetched again. Use to retry failed downloads, replace a bad file, or restore a removed download.
- `refresh_metadata` – Refreshes existing downloads without downloading the media again: their metadata from the source, their transcript, its edit, or their chapters. Use when the source changed something after the download, or to transcribe episodes downloaded before `transcribe` was on.
- `remove_downloads` – Removes downloads from a feed and its RSS, deletes their media, and keeps later syncs from fetching them again. Use for duplicates and unwanted episodes; retry_downloads restores one.
- `list_calls` – Lists recorded calls to anypod's tools and admin API, newest first. Use to find patterns in how tools are used.
<!-- END GENERATED: mcp-tools -->

Every MCP tool call and every `/admin` request is recorded, including ones refused for invalid arguments, so `GET /admin/calls` (or the `list_calls` tool) shows the calls agents get wrong. Calls are kept for `CALL_RETENTION` (default `90d`; `null` keeps them forever).

The `get_history` tool reads the same recorded history as `GET /admin/events`. Runs and events are kept for `HISTORY_RETENTION` (default `365d`; `null` keeps them forever).

Admin endpoints and the MCP server run on a separate server by default with no authentication. Only expose the public server publicly.

When `SINGLE_SERVER_MODE=true`, admin routes and the MCP server are mounted on the main server under `/admin/`. Use this only when external access control (e.g., Cloudflare Access, Nginx/Caddy auth) protects `/admin/`. See [docs/configuration.md](docs/configuration.md#single-server-mode) for details.

## Reverse proxies

Set `BASE_URL` to your external URL (including any subpath prefix, e.g., `https://podcasts.example.com` or `https://home.example.com/anypod`) and set `TRUSTED_PROXIES` to your proxy's IP/CIDR so forwarded headers are trusted.

**Caddy:**

```caddyfile
podcasts.example.com {
    reverse_proxy anypod:8024
}
```

**Nginx:**

```nginx
server {
    server_name podcasts.example.com;
    location / {
        proxy_pass http://127.0.0.1:8024;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

**Cloudflare Tunnel:** Point your public hostname (`podcasts.example.com`) to `http://anypod:8024`, set `BASE_URL=https://podcasts.example.com`, and keep port `8025` unbound from the tunnel (or protect `/admin/*` with Cloudflare Access if using `SINGLE_SERVER_MODE=true`).

## Limitations and Notes

### Scheduling and Rate Limiting

Even if multiple feeds share the same cron schedule, Anypod processes one feed at a time to reduce rate-limiting pressure.

YouTube can aggressively rate-limit unauthenticated requests. Using [cookies](#cookies) (preferably on a dedicated account) and/or a [PO Token provider](#po-tokens-youtube) significantly improves reliability.

### Cookies

Helpful references for exporting cookies:

- [Exporting YouTube cookies](https://github.com/yt-dlp/yt-dlp/wiki/Extractors#exporting-youtube-cookies)
- [How to pass cookies to yt-dlp](https://github.com/yt-dlp/yt-dlp/wiki/FAQ#how-do-i-pass-cookies-to-yt-dlp)
- [Error 429: Too many requests](https://github.com/yt-dlp/yt-dlp/wiki/FAQ#http-error-429-too-many-requests-or-402-payment-required)

Notes:

- Extensions such as [Get cookies.txt LOCALLY](https://chromewebstore.google.com/detail/get-cookiestxt-locally/cclelndahbckbenkjhflpdbgdldlbecc) work well
- On Windows, ensure the file uses `LF` line endings rather than `CRLF`
- Make sure `cookies.txt` exists as a regular file on the host before starting Docker so Docker does not auto-create an empty directory
- When YouTube runs with cookies, Anypod automatically passes `--extractor-args youtubetab:skip=authcheck` unless you specify your own `youtubetab:` extractor arg in `yt_args`

### PO Tokens (YouTube)

Some YouTube endpoints and qualities require short-lived Proof-of-Origin (PO) tokens. Anypod defaults to POT disabled; to enable it, run a PO Token provider such as [bgutil-ytdlp-pot-provider](https://github.com/Brainicism/bgutil-ytdlp-pot-provider) and set `POT_PROVIDER_URL` (included in the Docker Compose quick start above).

### Pocket Casts

Pocket Casts caches feed URLs and metadata aggressively. Test new feeds in Apple Podcasts or Overcast first (and make sure `BASE_URL` points to your final public URL) before subscribing in Pocket Casts.

### Filtering

Set `since` or `keep_last` on every new feed (or in `defaults:`), otherwise Anypod will enqueue every item in the channel/playlist. Anypod logs a startup warning if a scheduled feed has neither set. Note that `yt-dlp`'s date filtering is day-precision (`YYYYMMDD`).

### X / Twitter

Public X/Twitter video status URLs (`https://x.com/<handle>/status/<id>` or `https://twitter.com/<handle>/status/<id>`) are supported. Profile/timeline URLs are not supported. Supply `cookies.txt` for private or member-only posts.

### Patreon

Patreon creator pages and individual posts are supported:

- **Cookies required**: Paywalled content requires `cookies.txt`
- **Video + audio support**: Posts with both video and audio attachments pick video. Audio-only posts automatically fall back to their audio attachment instead of being dropped.
- **Separate audio posts**: Some creators publish each episode twice, as a video post and an audio-only post. Drop the audio-only posts with `yt_args: --match-filters "vcodec & vcodec != 'none'"`.

### Other yt-dlp Sources

URLs outside YouTube, Patreon, and X/Twitter (such as Vimeo, Twitch, SoundCloud, Nebula, etc.) are routed through a best-effort generic `yt-dlp` handler. Because third-party extractors vary widely, set `metadata.title` and `since`/`keep_last` explicitly if needed.

### Podcast Feeds

A feed whose `url` is a plain podcast RSS feed is mirrored by Anypod itself, with no `yt-dlp`. Anypod tells it apart when the feed is first applied: a YouTube, Patreon or X URL goes to `yt-dlp` without any other request, and any other URL is fetched once; RSS with at least one dated episode enclosure is a podcast feed. If that fetch times out or the host answers with a server error or 429, the apply fails and the next one tries again; anything else goes to the generic `yt-dlp` handler. An item with no readable `pubDate` is not an episode.

- **What is mirrored**: The show's title, description, author, language, categories, explicit flag, type and artwork, and each episode's title, date, show notes (published as the show wrote them), duration and artwork. Only an episode's main enclosure is downloaded. With `transcript_lang` set, the show's own `podcast:transcript` in that language is served like a creator's captions, WebVTT when offered, SubRip converted. The creator's chapters come from the show's JSON `podcast:chapters` file when it lists one, read live each time an episode's chapters are written and never stored, and otherwise from timestamps in the show notes, as for every source.
- **Episode IDs**: An episode's ID is derived from its upstream `guid`, and its published GUID is that ID, so it stays the same if the show changes hosts or file addresses.
- **Fetching**: Each sync reads the feed with one request, sending back the host's `ETag` and `Last-Modified`, so an unchanged feed costs a 304. File addresses are never stored: each download reads the feed again and fetches the file with one GET of the address the feed lists then, following its redirects, so an expiring address on a paid feed still works. Every request names Anypod and its version as its User-Agent.
- **Paid feeds**: A private feed is an ordinary feed whose `url` is a secret. Its RSS never contains it: the RSS links to the show's own page, or to Anypod's address for the feed when the show gives none. Anypod does not redact it anywhere else: it appears wherever a feed's `url` does, in `feeds.yaml`, the admin API, MCP tools and logs.
- **Not supported**: `yt_args` (an apply with them fails), `preview_feed`, adding episodes by URL, paged feeds (RFC 5005), and Podlove chapters or chapters embedded in the media.

### Error Handling and Logging

Anypod tolerates partial failures during feed runs:

- Individual inaccessible videos/posts are retried up to `max_errors` times before moving to `ERROR` status (retry them with `POST /admin/feeds/{feed_id}/retry`)
- After each download, Anypod validates the media with `ffprobe` and deletes unreadable/corrupt files so broken media never reaches RSS subscribers
- Startup state reconciliation runs asynchronously after the HTTP server starts, so transient upstream errors never block health checks or crash-loop the container

## Development

Requirements: Python 3.14+, [`uv`](https://docs.astral.sh/uv/), `ffmpeg`, and `ffprobe`.

```bash
uv run pre-commit run --all-files # Lint/format/type-check
uv run pytest                     # Run tests
uv run pytest --integration       # Integration tests (hits YouTube)
```

For dev server scripts, debug modes, Docker workflows, and coverage, see [docs/development.md](docs/development.md).

## Architecture

High-level components:

- Configuration: Pydantic settings (`defaults:` + per-feed YAML + env + CLI)
- Database: SQLite via SQLModel/SQLAlchemy (async) with automatic startup Alembic migrations
- Data Coordinator: Enqueuer → Downloader (+ MediaProcessor) → Pruner → RSS generation
- Sources: one `FeedSource` interface; the `yt-dlp` wrapper (async subprocess invocations with source-specific + generic handlers) and the podcast feed mirror (`httpx` and Python's XML parser)
- File/Path management: consistent on-disk and URL mapping (including subpath `BASE_URL`)
- HTTP server: FastAPI + Uvicorn serving public RSS/media and private Admin endpoints

For details, see `DESIGN_DOC.md`.

## Roadmap

Tracked in [GitHub Issues](https://github.com/thurstonsand/anypod/issues). Planned areas include:

- Web Admin Dashboard
- AI transcription fallback (Whisper) when a source has no subtitles
- Global disk-usage cap across all feeds
- SponsorBlock integration (cut segments)

## FAQ / Troubleshooting

- **429 / 403 from YouTube**: Back off your cron schedule, enable `POT_PROVIDER_URL`, or provide `cookies.txt`.
- **Certain `yt-dlp` flags are managed by Anypod**: See [yt-dlp Arguments Caveats](docs/configuration.md#yt-dlp-arguments-caveats).
- **Where are files and the database stored?**
  - Database: `${DATA_DIR}/db/anypod.db`
  - Media: `${DATA_DIR}/media/<feed_id>/<download_id>.<ext>`
  - Feed XML: `${DATA_DIR}/feeds/<feed_id>.xml`
  - Transcripts: `${DATA_DIR}/transcripts/<feed_id>/<download_id>.<lang>.vtt`
  - Anypod's own transcripts: `${DATA_DIR}/raw_transcripts/<feed_id>/<download_id>.json`
  - Speech models: `${DATA_DIR}/models`, downloaded the first time an episode is transcribed
  - Transcript search index: `${DATA_DIR}/transcript_index.db`, rebuilt from the transcripts when it is missing
