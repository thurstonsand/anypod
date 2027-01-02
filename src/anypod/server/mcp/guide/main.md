# Operating anypod

A feed is one block in `feeds.yaml`. An episode is a download. This guide covers how the tools combine; each tool's description says what it does.

## Ground rules

- Change config, downloads and media only through these tools, even when you have a shell. The RSS is generated from the database, so a row or file changed behind its back leaves the feed serving something the database does not describe.
- To learn what happened, read `get_history`. Do not infer it from the current state.
- People edit `feeds.yaml` by hand too. Change keys with `set` and `unset`, which leave the rest of a block as written. Before a `yaml` edit, read the block with `get_feed`, because `yaml` replaces all of it.

## Changing a feed

1. `preview_feed` with the edit. Read `entries`, `changes` and `config_effects`, and adjust the edit until the selection is what the user asked for. A result with status `capturing` means the source is still being fetched: call again with the same arguments. Tell the user what `not_replayable` lists, because the preview did not test it.
2. `set_feed` with the same edit.
3. `sync_feed`, unless the change gave the feed its schedule: a feed that is new, enabled again or moved from `manual` to a schedule syncs by itself once the change applies. `get_feed` shows that run.

A new feed's first sync reads its source back to `since`, or takes the newest `keep_last` entries. With neither set it takes the whole source.

Skip the preview for keys that cannot change which entries are taken: `metadata`, `schedule`, `transcript_lang`, `transcribe`, `media_conversion`, `embed_thumbnail`.

When a filter needs explaining to the next reader, send the block as `yaml` with a comment above the key.

## When the work is done

An episode is delivered when its download is `DOWNLOADED`. A run that is `queued` or `running` has delivered nothing yet; tell the user what it waits for or is doing, and check it later.

## An episode is missing, extra, late or failing

A `converting` event means the episode was fetched and joined the conversion queue, which `conversion` in `get_status` shows; a new episode stays `QUEUED` until it is converted.

A `PROCESSING` download is stored and waiting for its transcript; `transcription` in `get_status` shows the queue.

An episode the editor fails on is published as transcribed and not tried again; `editor` in `get_status` lists them. Once the cause is fixed, `refresh_metadata` with `edit` tries again. When the model refuses an episode for its subject, the fix is another model: set the feed's `editor.model`.

Call `get_history` for the feed with `query` set to part of the title. What to do depends on the events:

- `rejected`, rule `before_cursor`: the source listed the entry only after the sync cursor had passed its upload date. `sync_feed` with `since` set to that upload date.
- `rejected`, rule `filter`: the feed's `yt_args` turned it down. Find a filter that takes it with `preview_feed`.
- `rejected`, rule `before_since`: it is older than the feed's `since`. Move `since` back with `set_feed`; the next sync takes it. When the event's summary says the entry has no upload date, moving `since` does not help; tell the user.
- `rejected`, rule `unavailable`: the source refused the entry, and the event says why. For Patreon, read the `patreon` topic; for a private YouTube video, the `sources` topic.
- `rejected`, rule `duplicate`: another attachment of the same post was kept. Nothing to fix.
- `failed`: the event's `error` and `output` say why. Fix the cause, then `retry_downloads`.
- `archived`: `keep_last` or `since` pruned it. Raising the limit with `set_feed` restores it.
- `skipped`: someone removed it. `retry_downloads` brings it back.
- Many episodes arriving at once, or old ones coming back: look for `cursor_moved` and `config_applied` events just before them. They name the cause and the keys that changed.
- No events: anypod never saw it, or it is older than the history, which holds nothing before `recorded_since` in the result. `preview_feed` with no edit shows whether the source lists it.
  - Listed and selected: `sync_feed` takes it. If the sync does not, the entry's upload date is before the sync cursor; sync again with `since` set to that date.
  - Listed and rejected: the result gives the rule. `beyond_keep_last` needs a higher `keep_last`. `not_reached` means a sync stops reading before that entry: if it is older than `since`, move `since` back; if it is newer, `add_download` takes it by URL.
  - Not listed: `add_download` adds it by URL.

No event does not mean no rejection. A sync stops reading the source at the first entry older than the sync cursor, so an older entry behind it leaves no event. A filter on a field the source's listing already carries, such as a YouTube title, drops an entry before anypod sees it. `preview_feed` shows both.

Two downloads for one episode: find a filter in `preview_feed` that keeps one, apply it with `set_feed`, then pass the downloads listed under `no_longer_selected` to `remove_downloads`.

A feed whose every sync fails (`consecutive_failures` in `get_status`) usually has expired cookies or a source that moved. A filter does not cause that.

A feed in state `apply_failed` did not take its config, usually because its source could not be read; `error` says why. Every run applies the config again before doing its work, so `sync_feed` retries it now and the schedule retries it later. If the `url` is the cause, fix it with `set_feed`.

`purge` on `remove_feed` cannot be undone. Use it only when the user asks to delete the feed's episodes.

## Topics

- `filters`: read before writing or changing `yt_args`.
- `patreon`: read for any feed whose source is Patreon.
- `sources`: read when adding a feed or pointing one at a new URL.
- `config`: what each config field means and what changing it does.
- `clips`: read before searching transcripts or cutting a clip.
