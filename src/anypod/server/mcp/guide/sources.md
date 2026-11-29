# Sources

## YouTube

- A playlist lists only what its owner adds to it. A video can be public on the channel and absent from the playlist; a sync will never see it.
- A channel has tabs: `/videos`, `/streams`, `/shorts`. Use the tab that holds the episodes as the `url`. `preview_feed` on a new `feed_id` shows what each choice lists before the feed exists.
- A live stream shows as `UPCOMING` while it is on air and is downloaded once the recording is available. One that is only announced can show in history as `rejected` with rule `unavailable` until it starts.
- A private or members-only video in a playlist or channel shows in history as `rejected` with rule `unavailable`. When it becomes public, the next sync takes it if its upload date is on or after the sync cursor; if it is older, `sync_feed` with `since` set to that upload date.

## X

Single posts from X go into a feed with `schedule: manual`, one `add_download` per post.

## Pointing a feed at a new URL

When a show moves to another channel or playlist, change `url` on the same `feed_id` so subscribers and existing downloads are kept.

- Videos uploaded again on the new channel have new IDs, and anypod sees them as new episodes. To avoid downloading the back catalogue a second time, set `since` to the date of the move in the same edit.
- Check with `preview_feed` first: `would_add` should hold only episodes the feed does not already have.
