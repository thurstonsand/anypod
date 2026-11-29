# Filters in yt_args

`yt_args` is one string of yt-dlp arguments. anypod passes it to yt-dlp both when listing the source and when downloading.

## Selecting entries: --match-filters

`--match-filters "EXPR"` keeps an entry when EXPR is true.

- `field OP value`, with `=`, `!=`, `<`, `>`, `<=`, `>=` for numbers and exact text, and `*=` (contains), `^=` (starts with), `$=` (ends with), `~=` (regular expression) for text.
- `!` before a text operator negates it: `title !*= 'Trailer'`.
- A bare `field` is true when the entry has that field; `!field` is true when it does not.
- `&` joins conditions that must all hold, inside one expression.
- Repeating `--match-filters` gives alternatives: an entry is kept when any one of them is true.
- `?` after an operator keeps entries that lack the field: `duration >? 600`. Without it, a filter on a field the source does not report rejects every entry.

Quote the expression with double quotes and text values with single quotes. In a `set` edit the string is JSON, so the double quotes are escaped: `"yt_args": "--match-filters \"vcodec & vcodec != 'none'\""`.

## Recipes

- Video only: `--match-filters "vcodec & vcodec != 'none'"`. Verified: 87 of 187 on the Patreon capture. Bare `vcodec` gives the same result there, but on sources that report audio-only formats with the text `none` it lets them through.
- Title matches a pattern: `--match-filters "title ~= '(?i)^ep'"`. Verified.
- Title does not match: `--match-filters "title !~= '(?i)audio'"`. Verified.
- Longer than ten minutes: `--match-filters "duration >? 600"`. Verified that without the `?` this rejects every entry on a source that reports no duration, which Patreon does not.

Prefer a filter on what the media is (`vcodec`, `ext`, `duration`) over a filter on the title. Titles are typed by hand: a title filter for audio duplicates on one Patreon feed would have missed an episode tagged `[ADUIO]`.

## Choosing the format: -f and -S

`-f` and `-S` change which file is downloaded for an entry, not which entries are taken. For audio instead of video, set `prefer_audio: true` on the feed instead of writing a format expression.
