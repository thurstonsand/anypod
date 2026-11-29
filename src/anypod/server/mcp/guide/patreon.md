# Patreon feeds

The `url` is the creator's page. Paid posts need the server's cookies file (the `cookies_path` setting) to belong to an account with access.

## One episode, several entries

Creators post the same episode in more than one form. Two patterns:

- One post with several attachments, such as a video and an audio file. anypod takes one attachment per post: the video, or the audio when the feed sets `prefer_audio: true`. The others appear in history as `rejected` with rule `duplicate`, or `filter` when the feed's filter rejects them first.
- A separate post with the audio of a video post. These are different posts, so anypod takes both unless a filter says otherwise. Use the video-only recipe in the `filters` topic and check the result with `preview_feed`.

## Errors that are not failures

- "You do not have access to this post" on some posts, while others download: those posts belong to a higher tier than the account has. `preview_feed` counts them under `capture.errors`. Nothing is wrong with the cookies.
- Every post failing from one date on: the cookies have expired. Replacing the cookies file is outside these tools; tell the user. After it is replaced, run `sync_feed` with `since` set to the date of the last good download.

## Fields Patreon does not report

Patreon entries carry no `duration`. A duration filter needs the `?` form.
