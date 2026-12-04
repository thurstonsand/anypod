# Finding what was said, and clipping it

1. `search_transcripts` with words a speaker would have said aloud: a name, a product, a number. A summary of the point finds nothing. When nothing comes back, search again with fewer words.
2. When the user asks for a section of an episode, `get_download` first. Otherwise, `read_transcript` from a minute before the best passage. A passage is a few sentences; the thought it belongs to starts earlier and ends later. Read on from `next_start` until the thought ends.
3. `create_clip` from the `start` of the thought's first sentence to the `end` of its last. Give the user `url`, the speaker and the episode.

When the user only asks where something was said, answer with the passage and its `source_url_at_start`. Cut a clip when they want the excerpt itself.

When the section the user asked for is not there, say so. A passage that shares the words and says something else is not a match.

Burned-in captions show the transcript as it is. When the passage has a wrong word in it, correct it before you cut the clip.

## Which transcript an episode has

`transcript` on `list_downloads` and `read_transcript` is `source` for the source's captions and `anypod` for the server's own. A feed with `transcribe` on gets `anypod` for every episode: a new one before it enters the RSS, an older one when the queue reaches it; `transcription` in `get_status` shows the queue. A feed without it keeps `source`, if `transcript_lang` is set.

## Correcting a transcript

Only an `anypod` transcript can be corrected.

- A wrong or missing name: `name_speaker`.
- A wrong word: `fix_spelling`, with `download_id` when the words could be right in another episode, without it when they are wrong wherever this podcast says them.
- A wrong word that a remembered spelling put there: find it with `list_spellings`, then `remove_spelling`.

Before a change that reaches past one episode, which is `name_speaker` and `fix_spelling` without `download_id`, call it with `dry_run` and read what it would change. When that is more than the user meant, tell them before going on.

A clip cut before a correction keeps the captions burned into it. `remove_clip`, then cut it again.
