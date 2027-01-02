# Configuration Guide

Feed configuration, media conversion presets, and environment variables for Anypod.

## Feed Configuration

Feeds are defined in a YAML file (default: `/config/feeds.yaml`). Unknown keys in `feeds.yaml` are ignored so upgrades remain backwards-compatible, and Anypod logs a startup `WARNING` for every unknown key so typos are caught quickly.

### Basic Structure

```yaml
defaults: # optional global defaults inherited by every feed
  media_conversion: light
  keep_last: 20

feeds:
  <feed_id>:
    url: <source_url>
    schedule: <cron_expression> # or "@hourly" / "@daily" / "@weekly" / "@monthly" / "@yearly" / "manual"
    enabled: true # optional (default: true)
    media_conversion: light # optional: off | light | optimized | custom
    embed_thumbnail: true # optional (defaults to true for light/optimized, false for off/custom)
    yt_args: <yt-dlp_arguments> # optional
    since: <YYYY-MM-DD or YYYYMMDD> # optional
    keep_last: <number> # optional
    max_errors: 3 # optional (default: 3)
    metadata: # optional overrides
      title: <string>
      # ... other fields
```

`feed_id` values must contain only letters, digits, underscores, and hyphens (`^[a-zA-Z0-9_-]+$`, max 255 chars).

### Global Defaults (`defaults:`)

Any per-feed option except `url` can be placed in the top-level `defaults:` block. Per-feed values override `defaults:`, and nested `metadata:` blocks are deep-merged so you can set shared metadata (like `author_email` or `language`) globally while overriding `title` per feed:

```yaml
defaults:
  schedule: "0 3 * * *"
  media_conversion: light
  keep_last: 25
  transcript_lang: en
  metadata:
    language: en

feeds:
  tech_channel:
    url: https://www.youtube.com/@example
    since: "2024-06-01"
  creator_patreon:
    url: https://www.patreon.com/creator
    media_conversion: optimized
    metadata:
      title: "Creator Podcast"
```

### Full Example

```yaml
defaults:
  media_conversion: light
  keep_last: 30

feeds:
  # Basic feed with schedule, date filter, and transcripts
  channel:
    url: https://www.youtube.com/@example
    schedule: "@daily"
    since: "2024-01-01"
    transcript_lang: en
    transcript_source_priority:
      - creator
      - auto

  # Feed with optimized HEVC conversion and full metadata overrides
  premium_podcast:
    url: https://www.youtube.com/@premium/videos
    schedule: "0 6 * * *"
    media_conversion: optimized
    metadata:
      title: "My Premium Podcast"
      subtitle: "Daily insights and discussions"
      description: "A daily podcast about technology and culture"
      language: "en"
      author: "John Doe"
      author_email: "john@example.com"
      image_url: "https://example.com/podcast-art.jpg"
      podcast_type: "episodic" # or "serial"
      explicit: false # true or false
      category:
        - "Technology"
        - "Business > Entrepreneurship"

  # Manual feed (no automatic scheduling)
  manual_drop:
    schedule: "manual"
    metadata:
      title: "Manual Drops"
      description: "Episodes arrive when submitted via the Admin API"
```

### Field Reference

| Field                        | Required | Default                                                | Description                                                                                                                                                                           |
| ---------------------------- | -------- | ------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `url`                        | Yes\*    | —                                                      | Source URL (YouTube, Patreon, X/Twitter, or any yt-dlp-supported site)                                                                                                                |
| `schedule`                   | Yes      | —                                                      | 5-field cron expression (an optional 6th field is seconds), `@midnight`/`@hourly`/`@daily`/`@weekly`/`@monthly`/`@yearly`/`@annually`, or `"manual"`                                  |
| `enabled`                    | No       | `true`                                                 | Set `false` to pause syncing without deleting feed data                                                                                                                               |
| `media_conversion`           | No       | `light`                                                | Post-download conversion preset: `off`, `light`, `optimized`, or `custom`                                                                                                             |
| `embed_thumbnail`            | No       | `true` (`light`/`optimized`), `false` (`off`/`custom`) | Embed episode artwork directly into the media file (for Pocket Casts / Apple Podcasts)                                                                                                |
| `yt_args`                    | No       | `""`                                                   | Extra `yt-dlp` arguments (see caveats below)                                                                                                                                          |
| `since`                      | No       | unset                                                  | Only include items published on/after this date (`YYYY-MM-DD`, `YYYYMMDD`, or YAML date)                                                                                              |
| `keep_last`                  | No       | unset                                                  | Retain only the N most recent items                                                                                                                                                   |
| `download_delay`             | No       | unset                                                  | Delay downloads after publication (e.g., `24h`, `3d`, `1w`) for metadata to settle                                                                                                    |
| `max_errors`                 | No       | `3`                                                    | Consecutive failure attempts before transitioning a download to `ERROR`                                                                                                               |
| `transcript_lang`            | No       | unset                                                  | ISO 639-1 language code for subtitles/transcripts (e.g., `en`)                                                                                                                        |
| `transcript_source_priority` | No       | `['creator', 'auto']` (when `transcript_lang` set)     | Ordered list of transcript sources to try (`creator`, `auto`)                                                                                                                         |
| `transcribe`                 | No       | `false`                                                | Transcribe each new episode on this server, with a time for every word and a number for every speaker, and give it chapters (see [Transcription](#transcription))                     |
| `remember_spellings`         | No       | `true`                                                 | Whether spellings fixed in one episode may be remembered and applied to every episode of this feed. Turn off for a feed that collects unrelated shows (see [The editor](#the-editor)) |
| `editor`                     | No       | unset                                                  | The editor of this feed's transcripts and chapters, in place of the server's whole (see [The editor](#the-editor))                                                                    |
| `metadata`                   | No       | unset                                                  | Override feed metadata (see below)                                                                                                                                                    |

\* `url` is optional for manual feeds (`schedule: "manual"`).

### Media Conversion

Anypod includes a built-in `ffmpeg`-powered media processor so episodes play reliably across Apple Podcasts, Pocket Casts, Overcast, and web browsers without needing external `--exec` scripts.

| Preset      | Default `yt-dlp` format (when `-f` not in `yt_args`)                                                 | Video handling                                                                                                                                | Audio handling                                  | Container / tags                                           |
| ----------- | ---------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- | ---------------------------------------------------------- |
| `off`       | `yt-dlp` default                                                                                     | Untouched                                                                                                                                     | Untouched                                       | Untouched                                                  |
| `light`     | `bestvideo*[height<=1080][vcodec^=avc1]+bestaudio[acodec^=mp4a]/...` (prefers H.264/AAC up to 1080p) | Stream-copies `h264`, `hevc`, `av1`; transcodes other codecs (e.g. VP9) to fast H.264                                                         | Stream-copies `aac`; encodes others to 128k AAC | `.mp4` with `-movflags +faststart` (`.m4a` for audio-only) |
| `optimized` | `bestvideo*[height<=1080][vcodec*=av01]+bestaudio/...` (prefers AV1/HEVC/VP9 up to 1080p)            | Stream-copies `hevc`/`av1` (adding `-tag:v:0 hvc1` for HEVC); re-encodes other codecs to HEVC (`libx265`, CRF 28, `-tag:v:0 hvc1`, `yuv420p`) | Stream-copies `aac`; encodes others to 128k AAC | `.mp4` with `-movflags +faststart` (`.m4a` for audio-only) |
| `custom`    | `yt-dlp` default                                                                                     | Delegated to custom script                                                                                                                    | Delegated to custom script                      | Determined by script output                                |

Notes:

- If you pass your own `-f` / `--format` flag in `yt_args`, Anypod respects it and does not inject a preset format.
- Audio-only downloads (e.g. `-f bestaudio` or Patreon audio-only posts) stay audio-only in `light` and `optimized` modes (remuxed/transcoded to `.m4a` with `+faststart`, preserving embedded artwork).
- On a podcast feed, `light` and `optimized` leave audio that is already MP3 or AAC exactly as the show delivered it: no re-encode, no remux, and no embedded artwork.
- `embed_thumbnail` defaults to `true` for `light` and `optimized` and `false` for `off` and `custom`. When enabled, Anypod embeds the episode thumbnail as an attached picture stream (`attached_pic`) and preserves it through conversion (including after a `custom` hook finishes).
- Conversions run atomically in `tmp/` before swapping into `media/` so podcast clients never see half-written files.
- Re-encoding video and `custom` scripts can take hours, so they wait in a queue of their own, one at a time, while every feed keeps syncing. A new episode stays `QUEUED` until it is converted; one fetched again stays in the feed with the file it had.

#### Custom Hook Script (`media_conversion: custom`)

For full control over encoding (e.g., hardware acceleration via VAAPI/NVENC/VideoToolbox), set `media_conversion: custom` and place an executable script at `<config_dir>/post_process.sh` (or set `MEDIA_CONVERSION_SCRIPT`).

Anypod validates at startup that the script exists and is executable (`chmod +x`), then moves the downloaded file into an isolated per-download staging directory under `tmp/` and invokes your script with `cwd` set to that staging directory:

- **Positional argument `$1`**: Full path to the staged media file
- **Environment variables**:
  - `ANYPOD_FEED_ID`: Feed identifier
  - `ANYPOD_DOWNLOAD_ID`: Download identifier
  - `ANYPOD_SOURCE_URL`: Original source URL of the episode
  - `ANYPOD_TMP_DIR`: Path to the isolated staging working directory

Contract:

- Exit `0` on success; non-zero fails the download and cleans up staging files automatically.
- Modify `$1` in place or write a replacement file (e.g. with a new extension) and remove the original so **exactly one file** remains in `$ANYPOD_TMP_DIR` when the script exits. Anypod adopts its extension, atomically moves it into `media/<feed_id>/<download_id>.<ext>`, optionally embeds the episode thumbnail if `embed_thumbnail: true`, and updates SQLite metadata (`ext`, `mime_type`, `filesize`, `duration`).

Minimal example (`/config/post_process.sh`):

```bash
#!/usr/bin/env bash
set -euo pipefail
INPUT="$1"
OUT="${INPUT%.*}.converted.mp4"
ffmpeg -y -v error -i "$INPUT" -c:v copy -c:a aac -b:a 128k -movflags +faststart "$OUT"
rm -f "$INPUT"
```

### Transcript Settings

- `transcript_lang` accepts ISO 639-1 two-letter codes (e.g., `en`, `es`). When set, Anypod downloads subtitles in VTT format, stores them under `/transcripts/{feed_id}`, emits `<podcast:transcript>` tags so podcast players surface captions, and soft-embeds a `mov_text` subtitle track into MP4-family video files (`.mp4`, `.m4v`, `.mov`).
- `transcript_source_priority` is an ordered list containing `creator` and/or `auto`. The first available source wins. When omitted but `transcript_lang` is set, Anypod defaults to `['creator', 'auto']`.

### Transcription

With `transcribe: true`, Anypod transcribes each episode itself, on the server's CPU, a while after it downloads: every word gets its own start and end, and every voice that says at least 0.3 % of the words a numbered speaker (`Speaker 1`, `Speaker 2`, in the order they first speak), or its name once it has one; shorter stretches the diarizer could not join to a voice have no speaker. A voice heard in an earlier episode of the same feed is recognised as the same speaker, so a name given to it reaches every episode of the feed it is in; speakers and their names belong to one feed, so two feeds may each have a `Ben`, and the same person on two feeds is two speakers. Turning it on applies to episodes downloaded from then on; `refresh_metadata` with `what: ["transcript"]` transcribes earlier ones, and `download_ids: null` asks for every episode of the feed in `DOWNLOADED`. Turning it off stops the ones still waiting. The `transcription` field of `get_status` shows the queue, and each episode's `transcribed` or `transcript_failed` event says how it went.

- Episodes are transcribed in the background, at low priority and without holding up syncs, `TRANSCRIPTION_WORKERS` at once (one by default), each with `TRANSCRIPTION_THREADS` CPU threads. Keep `TRANSCRIPTION_WORKERS` times `TRANSCRIPTION_THREADS` within the CPUs the server may use, counting a container's CPU limit: beyond that the workers are throttled and all of them slow down. With 13 CPUs, two workers on 6 threads each transcribe about 5.2 times faster than real time apiece, 10.4 together; under an 8-CPU limit one worker on 8 threads reaches 5.8, and two such workers only 3.1 together. On 8 threads of a busy machine an hour of audio takes about 9 minutes, and a 5-hour episode peaked at 4.6 GB; the diarizer hears an episode an hour at a time, so memory stays under 8 GB whatever its length.
- The models, about 700 MB, are downloaded to `${DATA_DIR}/models` the first time an episode is transcribed. A server that never transcribes never fetches them.
- Once an episode is transcribed, its RSS entry links Anypod's transcript, `/transcripts/{feed_id}/{download_id}/anypod.vtt`, with each cue's speaker, in place of the source's captions; `search_transcripts` and `read_transcript` read it too. The source's captions stay on disk.
- A new episode stays out of the RSS, as `PROCESSING`, until it is transcribed, edited when `editor` is set, and given its chapters. One whose transcription, edit or chapters fail is published as it is, with the creator's chapters when its chapters fail. An episode already in the RSS stays there while it is transcribed later, redone or corrected, and turning `transcribe` off publishes the episodes it was holding.
- A failed transcription is not retried by itself. `refresh_metadata` with `what: ["transcript"]` transcribes the episode again. The episode still gets the creator's chapters.

#### The editor

With the server setting `editor` set, a language model edits each transcript once, after it is transcribed: it fixes misspelled names of people, organisations, products and places, names the speakers voice matching did not recognise, and gives passages the diarizer put under the wrong speaker to the right one. It reads the episode part by part, about 3,000 words a message, building on what it did in the parts before, with the feed's and the episode's titles and descriptions, who uploaded the episode, the names the podcast has used before and the podcast's remembered spellings already applied. A spelling it marks as wrong wherever the podcast says it is remembered for the podcast, and corrected in every episode of the feed, old and new; on a feed with `remember_spellings: false` it fixes spellings in its episode only, and the feed's remembered spellings stop applying until it is turned back on. Each edit writes a `transcript_edited` event with what it changed, the requests it made and the model's own sentence about any speakers it left unnamed.

- `editor` is a block, read from `feeds.yaml` only. Its `model` is `provider:model`: `openai:gpt-6.2-sol`, `anthropic:claude-sonnet-5-5`, `google:gemini-4-hydrogen` or `openai-compatible:kimi-k3.1-pro`, for example. `openai-compatible` is any host that speaks OpenAI's Chat Completions API. The provider's key comes from `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY` or `OPENAI_COMPATIBLE_API_KEY`, and the `openai-compatible` host's address from the server setting `openai_compatible_base_url` (`OPENAI_COMPATIBLE_BASE_URL`). Unset means no editor: speakers stay numbered, names stay as heard, and chapters are the creator's. A feed's own `editor` replaces the server's whole for that feed's transcripts and chapters, and is refused while the server has none.
- `reasoning_effort`, beside `model`, is `minimal`, `low`, `medium`, `high`, `xhigh` or `max`; unset leaves it to the provider. OpenAI, Anthropic and Google get their nearest level; an `openai-compatible` host gets `reasoning_effort` as written, and one it does not take fails the edit with the host's message.

  ```yaml
  editor:
    model: openai:gpt-6.2-sol
  openai_compatible_base_url: https://opencode.ai/inference/openai/v1

  feeds:
    darknet-diaries:
      editor:
        model: openai-compatible:kimi-k3.1-pro
        reasoning_effort: high
  ```
- Unlike other server settings, it and `openai_compatible_base_url` take effect at once. Setting a new model, the server's or a feed's, through the admin API or MCP asks the provider for the model first, or an `openai-compatible` host for its list of models, and refuses a model the provider does not have, a provider the server has no key or address for, and a provider that does not confirm the model, passing on the error it returned. A hand edit of `feeds.yaml` is checked only for its form.
- Setting it edits every transcribed episode not yet edited, newest first, one at a time, in the background, and writes each one's chapters again after its edit. Changing it does not edit episodes again, including those the editor failed on; a new transcript of an episode, from `refresh_metadata` with `what: ["transcript"]`, is edited again, and `what: ["edit"]` edits the transcript an episode has again.
- What the editor got wrong can be corrected afterwards, through MCP (`name_speaker`, `fix_spelling`, `list_spellings`, `remove_spelling`) or the admin API: renaming or naming a speaker, fixing a spelling in one episode or the whole podcast, and removing a remembered spelling, which stays removed until it is set again. A correction applies at once and is never undone by the editor; an editor run open on the same episode is dropped and runs again on the corrected text.
- With `PARALLEL_API_KEY` set, the editor can search the web, whichever model it runs on, to settle how a name is spelled when neither the descriptions, the names the podcast has used nor the conversation does. It is told that most episodes need no search, and a search that fails does not fail the edit. Each search and what it found is a [`web_search` event](metrics.md#web_search), and the `searches` field of `transcript_edit` and `spelling_review` counts them.
- The editor also reviews the spellings a podcast remembers. When the editor fixed the same words differently in two or more episodes, or wanted to remember one that contradicts another, the feed's editor model is shown where the spelling applies and keeps, replaces or removes it, without rerunning any episode. Each review is a `spelling_rules_reviewed` history event with its reasons; one that fails is `spelling_review_failed`, changes nothing and is made again when the server next starts. Spellings you set are never reviewed.
- A run that fails, such as for a retired model, an expired key or a provider out of credit, writes `transcript_edit_failed` (when the provider's content filter refused the episode, with the filter's message as its error and the refused response in its `detail`), leaves the transcript as transcribed, and is not tried again by itself: not at the next start of the server, nor when `editor` changes. `editor` in `get_status` lists the episodes whose edit or chapters failed, with the error of the latest failure; once the cause is fixed, `refresh_metadata` with `what: ["edit"]` edits them again and writes their chapters again. A request that cannot reach the provider, or that an overloaded or failing provider refuses, is sent up to three more times, after 10 seconds, 1 minute and 5 minutes, or after the time the provider asks for when that is longer, before the run fails; the run fails at once when the provider asks for more than 15 minutes, and the editor retries no other failure, a timeout, a rate limit or an exhausted quota included. A run still calling its tools after 10 requests on one part is stopped and keeps what it did.

#### Chapters

Every episode Anypod transcribes gets chapters, after its transcript and its edit. Its RSS item links them with a `<podcast:chapters>` tag, as a JSON chapters file served from `/chapters/{feed_id}/{download_id}/{digest}.json` that gives each chapter a title and a start. The digest changes whenever the chapters do, so a podcast app that never fetches a link twice, such as Pocket Casts on iOS, sees new chapters as a new link. Chapters are not embedded in the media file. `get_download` returns them, each with its start, its title and whether it is an ad.

- **The creator's chapters are the starting list.** They are read from the episode's stored description by YouTube's own rule: at least three times, the first `0:00`, each later than the one before. Patreon and X descriptions are read the same way, and nothing is fetched to read them. A mirrored podcast feed is the exception: when the feed lists a JSON `podcast:chapters` file for the episode, its chapters are read from that file, fetched live each time the chapters are written, leaving out those marked `"toc": false`; when the file cannot be read, the description's are used.
- **With `editor` set,** the editor reads the transcript as published, names and spellings corrected, part by part, with each chapter shown where it starts. It may start a creator's chapter at the word its topic begins with, up to a minute from where the creator put it, keeping its title; add a chapter inside one where the talk turns to a separate topic; write every chapter where the creator gave none; and mark each sponsor's ad, from its first words to its last, as a chapter of its own titled `Ad: <sponsor>`, so a listener skips it with one tap. A chapter whose start an ad covers moves to the ad's end, and the chapter an ad interrupts resumes after it under the same title. Chapters start at least 10 seconds apart, and one that would be published shorter than 10 seconds, other than the first, is left out, its time joining the chapter before it; an ad under 10 seconds is not marked. A plug for the show's own merchandise, membership or other shows is not an ad. Each run writes a `chapters_written` event that counts the creator's chapters, those it moved, those it added and its ads, with the model's own sentence about anything it left unmarked.
- **Without `editor`,** or for an episode whose transcription failed, the chapters are the creator's alone, and an episode whose creator gave none has none.
- **Chapters are written once.** `refresh_metadata` writes them again when asked for the episode's transcript, which also transcribes and edits it again, for its edit, once the edit works (one that fails leaves the chapters as they were), or for its chapters, which uses the transcript as it stands; a metadata refresh that finds a different chapter list in the description writes them again too. Turning `transcribe` on chapters nothing already downloaded; setting `editor` writes the chapters again of each episode it edits for the first time.
- A run that fails writes `chapters_failed` and publishes the creator's chapters, or none; it is not tried again by itself. A run cut short by the server stopping is done again from the start at the next start. A run still working on one part after 10 requests, or that replies three times in a row before it has read the whole transcript, is stopped and keeps what it did. In the spike that tested it, a chapters run cost $0.05 to $0.07 per audio hour on `openai:gpt-6.2-sol`.

### Metadata Overrides

| Field          | Description                                                                                     |
| -------------- | ----------------------------------------------------------------------------------------------- |
| `title`        | Feed title                                                                                      |
| `subtitle`     | Feed subtitle                                                                                   |
| `description`  | Feed description                                                                                |
| `language`     | Language code (e.g., `en`, `es`, `fr`)                                                          |
| `author`       | Podcast author name                                                                             |
| `author_email` | Podcast owner email (when unset, `<itunes:owner>` is omitted from RSS)                          |
| `image_url`    | Original artwork URL (min 1400x1400px, downloaded and hosted locally)                           |
| `podcast_type` | `"episodic"` or `"serial"`                                                                      |
| `explicit`     | `true` or `false`; `"yes"`, `"no"` and `"clean"` are also accepted, and `"clean"` means `false` |
| `category`     | Apple Podcasts categories (max 2)                                                               |

### Category Formats

Categories can be specified in multiple formats:

```yaml
# Simple string list
category:
  - "Technology"
  - "Business > Entrepreneurship"

# Object format
category:
  - main: "Technology"
  - main: "Business"
    sub: "Entrepreneurship"

# Comma-separated string
category: "Technology, Business > Entrepreneurship"
```

### Manual Feeds

For ad-hoc content, set `schedule: "manual"`:

1. Configure the feed with `schedule: "manual"` and at least `metadata.title`
2. POST each URL to `POST /admin/feeds/{feed_id}/downloads` with `{"url": "<video url>"}`
3. Anypod fetches metadata, then starts an `import` run that queues, downloads, converts, and updates RSS

The response is the run, with `download_id` and `new`. If the feed already had the video, in any status, `new` is `false` and nothing changes: a removed or failed download stays as it is until `POST /admin/feeds/{feed_id}/retry` fetches it again. The same endpoint adds a single URL to a scheduled feed whose source does not list it.

### yt-dlp Arguments Caveats

The following `yt-dlp` options are managed by Anypod and should not be overridden in `yt_args`. Anypod refuses a `yt_args` that contains one it reserves, under any alias or abbreviation yt-dlp accepts: `--break-match-filters`, `--playlist-items`, `--lazy-playlist`, `--flat-playlist`, `--dump-json`, `--dump-single-json`, `--print`, `--skip-download`, `--paths`, `--output` and `--update`. The others below are not checked.

- **Metadata**: `--dump-json`, `--dump-single-json`, `--print`, `--flat-playlist`, `--skip-download`, `--quiet`, `--no-warnings`
- **Filtering/iteration**: `--break-match-filters` (set from the sync cursor, which starts at `since`), `--playlist-items` (set from `keep_last`), `--lazy-playlist`
- **Paths/output**: `--paths`, `--output` (media is written as `<download_id>.%(ext)s`; thumbnails and subtitles have their own templates)
- **Thumbnails**: conversion to `jpg` is enforced
- **Updates**: `-U`/`--update`/`--update-to` is handled via a standalone scheduled maintenance job controlled by `YT_CHANNEL` and `YT_DLP_UPDATE_FREQ`

When YouTube runs with `COOKIES_PATH` set, Anypod automatically passes `--extractor-args youtubetab:skip=authcheck` unless you supply your own `youtubetab:` extractor arg in `yt_args`.

Any other `--extractor-args` Anypod passes come after yours, and yt-dlp keeps only the last value for each extractor. Without a PO token provider, Anypod passes `youtube:fetch_pot=never`, so `youtube:` args in `yt_args`, such as `youtube:player_client=tv`, have no effect. With `POT_PROVIDER_URL` set, `youtube:` args work and `youtubepot-bgutilhttp:` args have no effect.

## Environment Variables

Configure global application settings via environment variables. All can also be provided as CLI flags (kebab-case).

### Core Settings

| Variable                     | Default                        | Description                                                                                                   |
| ---------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------------------- |
| `BASE_URL`                   | `http://localhost:8024`        | Public base URL for feed/media links (supports subpath prefix)                                                |
| `DATA_DIR`                   | `/data`                        | Root directory for all application data                                                                       |
| `CONFIG_FILE`                | `/config/feeds.yaml`           | Config file path                                                                                              |
| `COOKIES_PATH`               | unset                          | Optional `cookies.txt` file for `yt-dlp` authentication                                                       |
| `MEDIA_CONVERSION_SCRIPT`    | `<config_dir>/post_process.sh` | Executable hook script used by `media_conversion: custom`                                                     |
| `HISTORY_RETENTION`          | `365d`                         | How long to keep finished runs and the history of events; `null` keeps them forever                           |
| `CLIP_RETENTION`             | unset                          | Delete a clip this long after its page or file was last opened, such as `90d`; unset keeps clips forever      |
| `TRANSCRIPTION_THREADS`      | `4`                            | CPU threads transcription may use                                                                             |
| `TRANSCRIPTION_WORKERS`      | `1`                            | Episodes transcribed at once, each on `TRANSCRIPTION_THREADS` threads                                         |
| `OPENAI_API_KEY`             | unset                          | Key for an `openai:` editor model                                                                             |
| `ANTHROPIC_API_KEY`          | unset                          | Key for an `anthropic:` editor model                                                                          |
| `GEMINI_API_KEY`             | unset                          | Key for a `google:` editor model                                                                              |
| `OPENAI_COMPATIBLE_BASE_URL` | unset                          | Address of the host for an `openai-compatible:` editor model, such as `https://openrouter.ai/api/v1`          |
| `OPENAI_COMPATIBLE_API_KEY`  | unset                          | Key for an `openai-compatible:` editor model                                                                  |
| `PARALLEL_API_KEY`           | unset                          | Key for Parallel's search API, which lets the editor look names up on the web (see [The editor](#the-editor)) |

### Server Settings

| Variable             | Default   | Description                                                                                            |
| -------------------- | --------- | ------------------------------------------------------------------------------------------------------ |
| `SERVER_HOST`        | `0.0.0.0` | HTTP server bind address                                                                               |
| `SERVER_PORT`        | `8024`    | Public HTTP server port                                                                                |
| `ADMIN_SERVER_PORT`  | `8025`    | Admin HTTP server port (keep private)                                                                  |
| `SINGLE_SERVER_MODE` | `false`   | Mount admin routes on main server (see [Single-Server Mode](#single-server-mode) for security details) |
| `TRUSTED_PROXIES`    | unset     | Trusted proxy IPs/CIDRs: comma-separated (`192.168.1.0/24,10.0.0.1`), `*`, or JSON array               |

### Logging Settings

| Variable                 | Default | Description                                                                                    |
| ------------------------ | ------- | ---------------------------------------------------------------------------------------------- |
| `LOG_FORMAT`             | `human` | Log format: `human` or `json`                                                                  |
| `LOG_LEVEL`              | `INFO`  | Log level: `DEBUG`, `INFO`, `WARNING`, `ERROR`                                                 |
| `LOG_INCLUDE_STACKTRACE` | `false` | Include stack traces in error logs                                                             |
| `METRICS_FILE`           | unset   | A file every metric event is also appended to, one JSON line each, for a log collector to tail |

Metric events count and time what anypod does: every HTTP request, yt-dlp call, run, transcription and more, each a log line with an `event` field. [docs/metrics.md](metrics.md) lists them with their fields and gives LogQL queries for Loki. They are always in the log on stdout; `METRICS_FILE` also appends them, and nothing else, to a file, so a collector such as Grafana Alloy ships them without the rest of the log. The file is rotated at 64 MiB, keeping eight old files (`anypod-metrics.jsonl.1` to `.8`); a collector should tail the file's own name, not the rotated ones. Its directory must exist and be writable by anypod's user (`PUID`); anypod does not start otherwise. In Docker, mount a directory for it, such as `./metrics:/metrics` with `METRICS_FILE=/metrics/anypod-metrics.jsonl`.

### yt-dlp Settings

| Variable             | Default  | Description                                                                         |
| -------------------- | -------- | ----------------------------------------------------------------------------------- |
| `YT_CHANNEL`         | `stable` | `yt-dlp` self-update channel: `stable`, `nightly`, `master`, version, or `disabled` |
| `YT_DLP_UPDATE_FREQ` | `12h`    | Minimum interval between `yt-dlp` updates (`12h`, `1d`, `PT12H`, or `0` to disable) |
| `POT_PROVIDER_URL`   | unset    | POT provider URL for YouTube PO tokens                                              |

### Call Recording Settings

| Variable         | Default | Description                                                                                         |
| ---------------- | ------- | --------------------------------------------------------------------------------------------------- |
| `CALL_RETENTION` | `90d`   | How long recorded MCP tool calls and admin API requests are kept (`90d`, `36h`), or `null` for ever |

### Docker Settings

| Variable | Default | Description                                         |
| -------- | ------- | --------------------------------------------------- |
| `PUID`   | `1000`  | Container user ID                                   |
| `PGID`   | `1000`  | Container group ID                                  |
| `TZ`     | unset   | Timezone (alternative to mounting `/etc/localtime`) |

## Single-Server Mode

By default, Anypod runs two HTTP servers:

- **Public server** (port 8024): Serves RSS feeds, media files, images, transcripts and chapters
- **Admin server** (port 8025): Exposes admin endpoints for feed management and the MCP endpoint at `/admin/mcp`

When `SINGLE_SERVER_MODE=true`, Anypod mounts the admin router and the MCP endpoint (`/admin/mcp`) on the main server under `/admin/` instead of running a separate admin server. This simplifies deployment when admin access is protected at the infrastructure level.

### When to Use Single-Server Mode

Use single-server mode when you have external access control that can protect URL paths:

- **Cloudflare Access**: Gate `/admin/*` routes by identity
- **Nginx/Caddy auth**: Require authentication for `/admin/` prefix
- **VPN-only access**: Entire server behind VPN with no public exposure

### Configuration

```bash
SINGLE_SERVER_MODE=true
```

Or in Docker Compose:

```yaml
environment:
  SINGLE_SERVER_MODE: "true"
```

### Security Warning

When single-server mode is enabled, Anypod logs a WARNING at startup:

> Single-server mode enabled: admin APIs are exposed on the public server port. Ensure admin routes are protected at the infrastructure level (e.g., Cloudflare Access).

**Do not enable single-server mode unless you have confirmed that `/admin/` routes are protected.** Admin endpoints and MCP tools trigger downloads, rewrite `feeds.yaml`, add and remove feeds, and purge their data.

### Behavior Differences

| Aspect              | Dual-Server Mode (default)   | Single-Server Mode                 |
| ------------------- | ---------------------------- | ---------------------------------- |
| Ports               | 8024 (public) + 8025 (admin) | 8024 only                          |
| Admin routes, MCP   | Separate app on admin port   | Mounted at `/admin/` on main app   |
| `ADMIN_SERVER_PORT` | Used                         | Ignored                            |
| Proxy headers       | Public server only           | All routes honor `TRUSTED_PROXIES` |

## Where to Change Things

- **New feeds**: Edit your feeds YAML file (default `/config/feeds.yaml`), or use `PATCH /admin/feeds/{feed_id}`; both take effect without a restart
- **Shared feed settings**: Put them in the top-level `defaults:` block of `feeds.yaml`, or use `PATCH /admin/config` with `"section": "defaults"`
- **Server settings in the file**: `PATCH /admin/config` with `"section": "settings"` writes them, the `editor` block as one value such as `{"editor": {"model": "openai:gpt-6.2-sol", "reasoning_effort": "high"}}`; they apply at the next restart, and an environment variable for the same setting wins over the file
- **Removing a feed**: Delete its block (or `DELETE /admin/feeds/{feed_id}`) to retire it: it stops syncing and its episodes stay served. Add `?purge=true` to delete its data for good

Mount the config directory read-write (`./config:/config`), not `feeds.yaml` on its own: Anypod replaces the file by renaming a new one over it, and a single-file bind mount can see neither that nor an editor's save.

- **Server / deployment settings**: Use environment variables
- **Per-feed overrides**: Use feed-level fields or the `metadata:` block in YAML
