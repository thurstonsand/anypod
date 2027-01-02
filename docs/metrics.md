# Metric events

Anypod counts and times what it does with metric events: log records with an `event` field that names what happened, one JSON line each when `LOG_FORMAT=json`. There is no `/metrics` endpoint and nothing to scrape; a log store such as Loki derives counts, rates and sums from the lines at query time.

Metric events are INFO records, or WARNING and ERROR when what they report failed, and they go to the normal log on stdout like every other record, so `LOG_LEVEL=WARNING` keeps the INFO ones out of it. With [`METRICS_FILE`](configuration.md#logging-settings) set, anypod also appends every metric event, and nothing else, to that file, for a log collector to tail, whatever `LOG_LEVEL` is. The file leaves out exceptions and stack traces: a metric event that reports a failure names it in its own `error` field, cut to 300 characters.

`MetricEvent` in `src/anypod/metrics.py` holds every name; a record whose `event` is not one of them never reaches the file.

## Fields every metric event has

| Field       | Meaning                                                                         |
| ----------- | ------------------------------------------------------------------------------- |
| `timestamp` | When it was logged, RFC 3339 in UTC, such as `2026-12-04T23:20:27.129457+00:00` |
| `level`     | `INFO`, `WARNING` or `ERROR`                                                    |
| `logger`    | The module that logged it                                                       |
| `message`   | One sentence for people; queries select on `event` instead                      |
| `event`     | The metric event's name                                                         |
| `run_id`    | The run it happened in, on every metric event logged while a run works          |
| `feed_id`   | The feed it concerns, when it concerns one                                      |

The same quantity has the same name everywhere: `seconds` is how long the thing took, `media_seconds` how long the audio or video it handled lasts, `bytes` a size in bytes, `outcome` how it ended, `error` what failed.

An operation that has a metric event logs it on every exit, so a count of its events counts its attempts. Its `outcome` is `ok`; `failed`, with `error`, at WARNING or ERROR; `interrupted` when the shutdown cancelled it; or `dropped` when what it worked on changed meanwhile and its result was thrown away. Some events have outcomes of their own, listed with them.

## Requests

### `http_request`

One per HTTP request to either server, public or admin, logged once its response has ended. It is logged by one ASGI middleware around the whole app (`RequestMetrics` in `src/anypod/server/app.py`), so a route added later logs it with no code of its own, and so does a request no route matched or whose handler failed.

| Field                                                        | Meaning                                                                                                                                                     |
| ------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `method`                                                     | `GET`, `HEAD`, `POST` and so on                                                                                                                             |
| `route`                                                      | The route's template, such as `/media/{feed_id}/{download_id}.{ext}`; null when no route matches the path                                                   |
| `path`                                                       | The path as asked, without its query string                                                                                                                 |
| `status`                                                     | The response's status; `500` when the handler failed before a response started, with `bytes: 0` and `complete: false`                                       |
| `seconds`                                                    | From the request's arrival to the last of its body sent; work the app does after that, such as recording an admin call, is not in it                        |
| `bytes`                                                      | Body bytes the server sent; 0 for `HEAD`                                                                                                                    |
| `complete`                                                   | Whether anypod handed the whole body to its server: false when the client went away before the end, as a player that stops half way through an episode does |
| `range_request`                                              | Whether the client asked for a byte range                                                                                                                   |
| `range_start`, `range_end`                                   | The bytes a `206` response sent, inclusive                                                                                                                  |
| `resource_bytes`                                             | The whole file's size: the total of a `206`'s range, or the length of a `200`                                                                               |
| `user_agent`                                                 | The client's `User-Agent`, such as `Pocket Casts/7.80`                                                                                                      |
| `client_ip`                                                  | The client's address, as `TRUSTED_PROXIES` resolves it                                                                                                      |
| `feed_id`, `download_id`, `clip_id`, `run_id`, `ext`, `lang` | Each value the path gives the route, under its name in the template                                                                                         |

Nothing a client sends besides its method, path and these two headers is logged: no query string, cookie, other header or body.

`bytes` and `complete` are what anypod handed to its HTTP server, not what the client received. A client that hangs up during a large body shows `complete: false` with somewhat more `bytes` than it kept, since some were still in buffers between them. A small response whose client is already gone can still show `complete: true`, because the server accepts the body without saying the client left.

A podcast app fetches an episode in one of three ways, and each shows differently:

- **Whole**: one `200` with `bytes` equal to `resource_bytes` and `complete: true`.
- **In ranges**: a `206` per range, usually a tiny probe (`bytes=0-1`) and then chunks, each `complete: true`; together their `bytes` add up to `resource_bytes`, and the last one's `range_end` is `resource_bytes - 1`.
- **Abandoned**: a `200` or `206` with `complete: false`.

So "was this episode's media downloaded" is the bytes sent for it, summed per client, against its `resource_bytes` (see [Queries](#queries)). A request for several ranges at once gets one `206` of `multipart/byteranges`, which has no `range_start`, `range_end` or `resource_bytes`; podcast apps do not ask for one, and the queries leave it out.

### `tool_call`

One per MCP tool call, including calls refused before the tool ran. The MCP endpoint's HTTP requests are `http_request` events too, with route `/admin/mcp`.

| Field     | Meaning                                                                                                      |
| --------- | ------------------------------------------------------------------------------------------------------------ |
| `tool`    | The tool's name                                                                                              |
| `outcome` | `ok`, `invalid_arguments`, `refused`, `error`, or `interrupted` when the client or the shutdown cancelled it |
| `seconds` | How long the call took                                                                                       |
| `client`  | The MCP client's name and version, or its `User-Agent`                                                       |
| `run_id`  | The run the call started or returned, if any                                                                 |
| `error`   | The sentence the caller got back, when it did not succeed                                                    |

The arguments of each call, and of each admin API request, are kept in the `call` table (`GET /admin/calls`), not in the log.

## yt-dlp

### `ytdlp_call`

One per yt-dlp process: every listing, download, capture, version check and self-update. It is a WARNING when the call failed or the source blocked it, INFO otherwise.

| Field       | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kind`      | `playlist` (a source's listing in one object, as feed discovery reads it), `listing` (a source's entries), `replay` (a stored capture, offline), `entries` (a stored listing's entries, offline), `download`, `version` or `update`                                                                                                                                                                                                                                       |
| `host`      | The host of the URL it processed, such as `www.youtube.com`, if any; the feed and run it worked for are `feed_id` and `run_id`                                                                                                                                                                                                                                                                                                                                            |
| `outcome`   | `ok`; `partial` when a listing worked but yt-dlp printed an error for some entries, as for a private video; `failed`, as the caller judges it: a listing a break filter ended (exit 101) worked, while a download, version check or update fails on any nonzero exit, and so does a yt-dlp that is not installed; `interrupted` when anypod killed it, on shutdown or when a run failed while it ran, which logs only `kind`, `host`, `exit_code` and `seconds` beside it |
| `exit_code` | yt-dlp's exit code, negative for a signal                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `seconds`   | How long it ran                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `errors`    | How many `ERROR:` lines it printed                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `error`     | The first of them                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `blocked`   | `bot_check` when YouTube asked it to sign in to prove it is not a bot, `rate_limit` on HTTP 429, "Too Many Requests" or "rate limit"; null otherwise. yt-dlp's "try again later" is not a rate limit: it says it for a video that is not out yet and for a server error                                                                                                                                                                                                   |

A bot check can stop a whole listing or come back for each entry of one, so watch `blocked`, not only `outcome`.

## Runs

### `run_queued`, `run_started`, `run_finished`

A run is one operation on a feed (see the run table in `DESIGN_DOC.md`). Each carries `run_id`, `feed_id`, `kind` (`sync`, `apply`, `import`, `retry`, `refresh_metadata`, `capture`) and `trigger` (`schedule`, `boot`, `api`, `mcp`, `file`).

| Event          | Fields                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_queued`   | Only those                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `run_started`  | `wait_seconds`: how long it waited for the lock every exclusive run shares                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `run_finished` | `outcome` (`succeeded`, `failed`, `interrupted`), `seconds` from start to end, `wait_seconds`, the seconds spent in each phase it entered (`enqueue_seconds`, `download_seconds`, `convert_seconds`, `prune_seconds`, `rss_seconds`; `download_seconds` counts transferring media and `convert_seconds` converting it, which leaves out media handed to the conversion queue), and its counts: `seen`, `queued`, `downloaded`, `failed`, `archived` and `errors`. A run the shutdown interrupts has only `outcome`; one whose end could not be recorded is `failed`, with `error` |

### `media_download`

One per media file a run tried to fetch: ERROR when it failed. Media handed to the conversion queue logs it when the queue is done with it, which can be after the run ended. `feed_id`, `download_id`, `outcome` (`ok`, `failed`, `interrupted`, or `dropped` when the download changed status meanwhile and the file was discarded); when it worked, `seconds` spent fetching and converting, `bytes` of the file served, `media_seconds` and `ext`; when it failed, `error`. Thumbnails and captions fetched beside it are `ytdlp_call` events of kind `download`.

### `media_conversion`

One per media file ffmpeg or the custom hook converted, or tried to. A file that already matched its preset logs none, since nothing ran. `feed_id`, `download_id`, `preset`, `source_bytes`, `outcome`, `seconds`, and `bytes` of the result or the `error`.

### `rss_generation`

One per attempt to write a feed's RSS: `feed_id`, `outcome`, `seconds`, and `episodes` it lists or the `error`.

### `episode_release`

One per RSS write that let held episodes into a feed's RSS: `feed_id` and how many it `released`. On a feed with `transcribe` on, a new episode stays out of the RSS until its transcript, and its edit when `editor` is set, is done or has failed; this is when it enters. A sync, a transcription or edit, the boot apply and a config change can each release, so it carries `run_id` only when a run released.

## Transcripts

### `transcription`

One per episode the queue tried to transcribe: `feed_id`, `download_id`, `outcome` (`ok`, `failed`, `interrupted`, or `dropped` when the episode changed meanwhile and its transcript was discarded), `seconds`; when it worked, `media_seconds` of audio, `words` and `speakers`; when it failed, `error`, as when the speech models could not be fetched.

### `speech_models_download`

One each time the speech models are fetched, which is the first time an episode is transcribed: `outcome`, `files`, `bytes`, `seconds`, and `error` when it failed.

### `transcript_edit`

One per run of the editor on an episode: `feed_id`, `download_id`, `editor_model`, `outcome` (`ok`; `failed`, with `error`, including a provider the server has no key for; `interrupted`; `dropped` when the episode or a speaker changed meanwhile and the edit was thrown away), `seconds`. When it worked: `requests` and the tokens of the whole run (`input_tokens`, `cache_read_tokens`, `cache_write_tokens`, `output_tokens`), `stopped` when the request limit stopped it, `searches` (how many web searches it made), and what it changed (`spellings_fixed`, `spellings_remembered`, `speakers_named`, `speakers_unnamed`, `passages_moved`). The model's closing note is in the `transcript_edited` history event, not here.

### `spelling_review`

One per review of a podcast's remembered spellings by the editor: `feed_id`, `editor_model`, `rules` (how many it judged), `outcome` (`ok`; `failed`, with `error`; `dropped` when one of them changed meanwhile), `seconds`, and, when it ended, `searches` (how many web searches it made), `requests` and its tokens (`input_tokens`, `cache_read_tokens`, `cache_write_tokens`, `output_tokens`). What became of each spelling is in the `spelling_rules_reviewed` history event.

### `web_search`

One per web search the editor made, in an edit or a spelling review: `feed_id`, `download_id` in an edit, `editor_model`, `query`, `outcome` (`ok`, also when it found nothing; `failed`, with `error`) and, when it worked, `reply`, what the model read.

### `editor_part`

One per message of a corrections run: each part of the transcript it read (`part`, `parts`), and the closing message (neither). One per part a chapters run read, from the request that read it to the `next_part` that asked for the next one (`part`, `parts`), and one for the rest of the run after the transcript ended (neither); these carry `run: chapters`. `feed_id`, `download_id`, `editor_model`, `outcome`, `stopped`, and the `requests` and tokens of that message or stretch alone. One whose request failed is `failed`, with the tokens its answered requests spent, so the sums of `editor_part` are what the editor spent, including on runs that failed; a run that worked has the same sums on its `transcript_edit` or `chapters_write`.

### `chapters_write`

One per episode whose chapters the chapters queue wrote: `feed_id`, `download_id`, `editor_model` (null when there is none), `outcome` (`ok`; `failed`, with `error`, including a provider the server has no key for, when the creator's chapters were published instead; `interrupted`; `dropped` when the episode was asked for again meanwhile and these chapters were thrown away), `seconds`, and `chapters`, how many were published. With no editor, or no transcript of anypod's own, the creator's chapters are written without a model call and that is all. When a run worked: `requests` and the tokens of the whole run (`input_tokens`, `cache_read_tokens`, `cache_write_tokens`, `output_tokens`), `stopped` when one of its limits stopped it, and how the chapters stand (`creators`, the creator's, counting one resumed after an ad; `moved`, those of them that start elsewhere than the creator wrote; `added`, the editor's own; `ads`). The model's closing note is in the `chapters_written` history event, not here.

### `search_index_sync`

One per sync of the transcript search index: `outcome`, `seconds`; `indexed` and `removed` episodes and the `episodes` it holds, or `error`.

## Clips

### `clip_render`

One per clip render: `clip_id`, `feed_id`, `download_id`, `media_seconds` of the clip, `video`, `captions`, `outcome`, and `seconds` or `error`. Opening a clip's page or file is an `http_request`.

## Config, schedule and the process

| Event             | When, and its fields                                                                                                                                                                                                                                                                                                                                                         |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `config_change`   | A change of `feeds.yaml` takes effect (`outcome: ok`, `revision`, `source`: `api`, `mcp` or `file`, `feeds` changed and their `feed_ids`), could not be recorded (`outcome: failed`, `error`), or a hand edit is refused as invalid (`outcome: invalid`, `source: file`, `config_file`, `error`). A change the admin API or MCP refuses is its `http_request` or `tool_call` |
| `scheduled_job`   | A scheduled job failed (`outcome: failed`, `error`) or missed its time (`outcome: missed`); `job_id`, `feed_id`, `scheduled_run_time`. A scheduled sync that ran is a run with `trigger: schedule`                                                                                                                                                                           |
| `retention_sweep` | The daily retention job deleted old records: `outcome`, `seconds`, and for each retention that is set, its counts (`deleted_calls`; `deleted_runs` and `deleted_events`; `deleted_clips`) beside the retention itself                                                                                                                                                        |
| `boot_apply`      | Every feed has been applied at boot (`outcome: ok`, `seconds`, `feeds`, `failed` and `failed_feed_ids`), or the boot apply itself failed or was interrupted                                                                                                                                                                                                                  |
| `startup`         | The servers are about to listen: `version`, `feeds`, `single_server_mode`, `server_host`, `server_port`, `admin_port`                                                                                                                                                                                                                                                        |
| `shutdown`        | Shutdown finished: `seconds` it took                                                                                                                                                                                                                                                                                                                                         |

## What has no metric event

| What                                                    | Why                                                                                               |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| Each entry a sync saw, queued, rejected or archived     | The run's counts sum them; the event table (`GET /admin/events`) records each one with its reason |
| Thumbnails, captions and feed artwork fetched by yt-dlp | Each is a `ytdlp_call` of kind `download`                                                         |
| Voice recognition                                       | Part of `transcription`; its similarities are in its own INFO line                                |
| Preview replays                                         | Each is the `http_request` or `tool_call` that asked for it, and a `ytdlp_call` of kind `replay`  |
| Corrections to transcripts                              | Each is an `http_request` or `tool_call`                                                          |
| Purging a feed                                          | Rare and asked for; the run's `run_finished` and the `feed_purged` history event report it        |
| Database queries                                        | Their time is inside the request or run that made them                                            |

## Shipping to Loki

Point a log collector at `METRICS_FILE` and give the stream a `service_name`. With Grafana Alloy:

```alloy
loki.source.file "anypod" {
  targets    = [{__path__ = "/logs/anypod/anypod-metrics.jsonl", service_name = "anypod"}]
  forward_to = [loki.process.anypod.receiver]
}

loki.process "anypod" {
  stage.json {
    expressions = {timestamp = "timestamp", event = "event", level = "level", route = "route",
                   feed_id = "feed_id", download_id = "download_id", clip_id = "clip_id", run_id = "run_id"}
  }
  stage.timestamp {
    source = "timestamp"
    format = "RFC3339Nano"
  }
  stage.structured_metadata {
    values = {event = "", level = "", route = "", feed_id = "", download_id = "", clip_id = "", run_id = ""}
  }
  forward_to = [loki.write.default.receiver]
}
```

Keep those fields structured metadata rather than labels: feed, episode and run IDs are unbounded. Every other field is parsed at query time with `| json`.

## Queries

LogQL for Grafana's Explore view. Filters on `event`, `route`, `feed_id` and `download_id` before `| json` use the structured metadata and are cheap; fields after `| json` are parsed from each line.

When did Pocket Casts last fetch a feed (newest first):

```logql
{service_name="anypod"} | event="http_request" | route="/feeds/{feed_id}.xml" | feed_id="decoder"
  | json | user_agent=~"(?i)pocket ?casts.*"
```

Did a client come back for an episode's transcript and chapters after they changed: its transcription, edits and chapters, and every fetch of its transcript and chapters file, in one timeline:

```logql
{service_name="anypod"} | download_id="dOwqsYtXp6k" | json
  | event=~"transcription|transcript_edit|chapters_write" or route=~"/transcripts/{feed_id}/{download_id}/anypod.vtt|/chapters/.*"
```

A correction by the owner is an `http_request` to `/admin/feeds/{feed_id}/downloads/{download_id}/speakers` or `/admin/feeds/{feed_id}/spellings`, or a `tool_call`; add `or route=~"/admin/.*"` to see those too.

When held episodes entered a feed's RSS, and how many each time:

```logql
{service_name="anypod"} | event="episode_release" | feed_id="decoder"
```

Was an episode's media downloaded: copies of each episode sent, per client, over 30 days. 1 is one whole copy, whether in one request or in ranges; an abandoned download adds the part it sent:

```logql
sum by (feed_id, download_id, user_agent) (sum_over_time({service_name="anypod"} | route="/media/{feed_id}/{download_id}.{ext}" | json | status=~"200|206" | resource_bytes!="" | unwrap bytes [30d]))
  / on (feed_id, download_id) group_left
max by (feed_id, download_id) (max_over_time({service_name="anypod"} | route="/media/{feed_id}/{download_id}.{ext}" | json | status=~"200|206" | resource_bytes!="" | unwrap resource_bytes [30d]))
```

Which endpoints are used at all, over 30 days:

```logql
sum by (route) (count_over_time({service_name="anypod"} | event="http_request" [30d]))
```

Requests per endpoint per hour, as a graph:

```logql
sum by (route) (count_over_time({service_name="anypod"} | event="http_request" [1h]))
```

Fetches of one feed's RSS, media and transcripts by user agent:

```logql
sum by (route, user_agent) (count_over_time({service_name="anypod"} | event="http_request" | feed_id="decoder" | json [1d]))
```

yt-dlp calls that did not work, per hour, with whether the source blocked them:

```logql
sum by (outcome, blocked) (count_over_time({service_name="anypod"} | event="ytdlp_call" | json | outcome!="ok" [1h]))
```

Hours of audio transcribed per day:

```logql
sum(sum_over_time({service_name="anypod"} | event="transcription" | json | outcome="ok" | unwrap media_seconds [1d])) / 3600
```

Editor tokens per day, by model; repeat with `cache_read_tokens`, `cache_write_tokens` and `output_tokens`, and multiply each by the provider's price per token for the spend:

```logql
sum by (editor_model) (sum_over_time({service_name="anypod"} | event="editor_part" | json | unwrap input_tokens [1d]))
```

How long runs take, by feed and kind; `unwrap download_seconds`, or another phase, splits it by phase:

```logql
avg by (feed_id, kind) (avg_over_time({service_name="anypod"} | event="run_finished" | json | unwrap seconds [1d]))
```
