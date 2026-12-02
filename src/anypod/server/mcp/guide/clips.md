# Finding what was said, and clipping it

1. `search_transcripts` with words a speaker would have said aloud: a name, a product, a number. A summary of the point finds nothing.
2. `read_transcript` from a minute before the best passage. A passage is a few sentences; the thought it belongs to starts earlier and ends later. Read on from `next_start` until the thought ends.
3. `create_clip` from the `start` of the thought's first sentence to the `end` of its last. Give the user `url`, the speaker and the episode.

When the user only asks where something was said, answer with the passage and its `source_url_at_start`. Cut a clip when they want the excerpt itself.

When the section the user asked for is not there, say so. A passage that shares the words and says something else is not a match.

Burned-in captions show the transcript as it is. When the passage has a wrong word in it, cut the clip with `captions` set to `none`.

## Which transcript an episode has

`transcript` on `list_downloads` and `read_transcript` is `source` for the source's captions and `anypod` for the server's own. A feed with `transcribe` on gets `anypod` for every episode, a while after each download; `transcription` in `get_status` shows the queue. A feed without it keeps `source`, if `transcript_lang` is set.

A wrong word or a wrong speaker in an `anypod` transcript cannot be corrected through these tools. Tell the user.
