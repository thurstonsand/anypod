"""A clip's public page: one HTML document with its styles and script inline.

Top to bottom: the podcast's artwork and title, the episode's title and
publish date, the clip's title, the player, a line with a link to the full
episode from the clip's first moment and a download link, the clip's
transcript, and a footer. The player stays pinned at the top while the
transcript scrolls under it; while the clip plays, the sentence being spoken
is marked and kept in view, until the reader scrolls by hand. Tapping a
sentence plays from there and follows again.

Open Graph tags give a link pasted into a chat a card: the clip's title, a
line naming the podcast and the clip's length, and a picture.
"""

from dataclasses import dataclass
from datetime import datetime
import html
import math
import re

from ..transcripts import Sentence, format_time


@dataclass(frozen=True, slots=True)
class ClipPage:
    """Everything a clip's page shows.

    Attributes:
        title: The clip's title.
        podcast: The podcast's title.
        artwork_url: The podcast's artwork, or None when it has none.
        episode_title: The episode's title.
        published: When the episode was published.
        start: Where the clip starts in the episode, in seconds.
        duration: How long the clip is, in seconds.
        video: Whether the clip has the picture.
        ready: Whether the clip's file is ready to play.
        frame: The width and height of a ready video clip's picture, read
            from its file; None while the clip is cut or for one without a
            picture.
        page_url: The page's own URL.
        file_url: The clip's media file.
        thumbnail_url: A frame of a video clip; None for an audio clip.
        source_url_at_start: The episode at its source, opened at the clip's
            start, or None when the source's links cannot carry a time.
        sentences: What is said in the clip, from its episode's transcript.
    """

    title: str
    podcast: str
    artwork_url: str | None
    episode_title: str
    published: datetime
    start: float
    duration: float
    video: bool
    ready: bool
    frame: tuple[int, int] | None
    page_url: str
    file_url: str
    thumbnail_url: str | None
    source_url_at_start: str | None
    sentences: list[Sentence]


_STYLE = """
:root {
  color-scheme: light dark;
  --bg: #ffffff;
  --fg: #16161a;
  --muted: #66666f;
  --border: #e3e3e8;
  --card: #f5f5f7;
  --mark: #e9e9ee;
  --link: #0b63ce;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #111113;
    --fg: #ececf0;
    --muted: #9c9ca6;
    --border: #2b2b31;
    --card: #1a1a1e;
    --mark: #2a2a30;
    --link: #74b2ff;
  }
}
* { box-sizing: border-box; }
html { -webkit-text-size-adjust: 100%; }
body {
  margin: 0;
  background: var(--bg);
  color: var(--fg);
  font: 16px/24px system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
}
main { max-width: 640px; margin: 0 auto; padding: 16px; }
a { color: var(--link); text-decoration: none; }
a:focus-visible, button:focus-visible {
  outline: 2px solid var(--link);
  outline-offset: 1px;
}
.src { display: flex; align-items: flex-start; gap: 12px; }
.src > div { min-width: 0; }
.art {
  display: block;
  flex: none;
  width: 48px;
  height: 48px;
  border-radius: 6px;
  object-fit: cover;
  background: var(--card);
}
.pod { font-size: 15px; line-height: 20px; font-weight: 600; }
.ep, .date { font-size: 14px; line-height: 20px; color: var(--muted); }
.ep { overflow-wrap: anywhere; }
h1 {
  margin: 20px 0 12px;
  font-size: 22px;
  line-height: 28px;
  font-weight: 650;
  text-wrap: balance;
  overflow-wrap: anywhere;
}
.player {
  position: sticky;
  top: 0;
  z-index: 1;
  margin: 0 -16px;
  padding: 8px 16px;
  background: var(--bg);
}
.player.pinned { box-shadow: 0 1px 0 var(--border); }
video {
  display: block;
  width: min(100%, calc(40vh * var(--ratio)));
  margin: 0 auto;
  aspect-ratio: var(--ratio);
  border-radius: 8px;
  background: #000;
}
.audio {
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 12px;
  border-radius: 8px;
  background: var(--card);
  box-shadow: 0 0 0 1px var(--border);
}
.audio > img {
  display: block;
  flex: none;
  width: 104px;
  height: 104px;
  border-radius: 4px;
  object-fit: cover;
}
.audio > div { flex: 1 1 0; min-width: 0; }
.ctl { display: flex; align-items: center; gap: 12px; }
.pp {
  all: unset;
  display: grid;
  place-items: center;
  flex: none;
  width: 44px;
  height: 44px;
  border-radius: 50%;
  background: var(--fg);
  color: var(--bg);
  cursor: pointer;
}
.pp:active { transform: scale(0.97); }
.audio[data-playing="true"] .play, .audio[data-playing="false"] .pause { display: none; }
.time {
  font-size: 13px;
  line-height: 20px;
  color: var(--muted);
  font-variant-numeric: tabular-nums;
}
.seek {
  display: block;
  width: 100%;
  height: 44px;
  margin: 4px 0 0;
  accent-color: var(--fg);
  cursor: pointer;
}
.wait {
  margin: 0;
  padding: 24px 16px;
  border-radius: 8px;
  background: var(--card);
  color: var(--muted);
  text-align: center;
}
.links {
  display: flex;
  flex-wrap: wrap;
  gap: 4px 16px;
  margin: 8px 0 0;
  font-size: 14px;
  line-height: 20px;
}
.links a { margin: -12px 0; padding: 12px 0; }
.th {
  margin: 24px 0 0;
  padding-top: 16px;
  border-top: 1px solid var(--border);
  font-size: 14px;
  line-height: 20px;
  font-weight: 600;
}
.speaker {
  margin: 12px 0 2px;
  font-size: 13px;
  line-height: 18px;
  font-weight: 600;
  color: var(--muted);
}
.sent {
  all: unset;
  display: grid;
  grid-template-columns: 48px minmax(0, 1fr);
  gap: 8px;
  box-sizing: border-box;
  width: calc(100% + 16px);
  margin: 0 -8px;
  padding: 10px 8px;
  border-radius: 8px;
  cursor: pointer;
  text-wrap: pretty;
  overflow-wrap: anywhere;
}
.sent span:first-child {
  font-size: 13px;
  color: var(--muted);
  font-variant-numeric: tabular-nums;
}
.sent[aria-current="true"] { background: var(--mark); }
.sent[aria-current="true"] span:first-child { color: var(--fg); }
footer {
  margin: 20px 0 0;
  padding-top: 12px;
  border-top: 1px solid var(--border);
  font-size: 13px;
  line-height: 20px;
  color: var(--muted);
}
@media (hover: hover) {
  .links a:hover { text-decoration: underline; }
  .sent:hover:not([aria-current="true"]) { background: var(--card); }
}
"""

# Marks the sentence being spoken and keeps it in view below the pinned
# player, until the reader scrolls by hand; tapping a sentence plays from it
# and follows again.
_SCRIPT = """
(() => {
  const media = document.getElementById('media');
  const player = document.querySelector('.player');
  const rows = [...document.querySelectorAll('.sent')];
  if (!media) return;
  const starts = rows.map((row) => Number(row.dataset.t));
  let current = -1;
  let following = true;
  let frame = 0;

  function follow(row) {
    const top = player.getBoundingClientRect().bottom;
    const box = row.getBoundingClientRect();
    const room = innerHeight - top;
    const offset = Math.max(8, (room - box.height) / 3);
    scrollTo({ top: scrollY + box.top - top - offset, behavior: 'smooth' });
  }
  function mark() {
    const now = media.currentTime + 0.05;
    let found = -1;
    for (let i = 0; i < starts.length && starts[i] <= now; i++) found = i;
    if (found === current) return;
    if (current >= 0) rows[current].removeAttribute('aria-current');
    if (found >= 0) rows[found].setAttribute('aria-current', 'true');
    current = found;
    if (found >= 0 && following && !media.paused) follow(rows[found]);
  }
  function tick() {
    mark();
    frame = media.paused ? 0 : requestAnimationFrame(tick);
  }
  media.addEventListener('play', () => { if (!frame) frame = requestAnimationFrame(tick); });
  media.addEventListener('seeked', mark);
  media.addEventListener('timeupdate', mark);
  rows.forEach((row) => row.addEventListener('click', () => {
    following = true;
    media.currentTime = Number(row.dataset.t);
    media.play();
    mark();
    follow(row);
  }));
  const stop = () => { following = false; };
  addEventListener('wheel', stop, { passive: true });
  addEventListener('touchmove', stop, { passive: true });
  addEventListener('keydown', (event) => {
    if (['ArrowUp', 'ArrowDown', 'PageUp', 'PageDown', 'Home', 'End', ' '].includes(event.key)
        && event.target === document.body) stop();
  });
  const box = document.querySelector('.audio');
  if (box) {
    const button = box.querySelector('.pp');
    const seek = box.querySelector('.seek');
    const time = box.querySelector('.time');
    const total = Number(seek.max);
    const clock = (seconds) => {
      const whole = Math.max(0, Math.floor(seconds));
      const [h, m, s] = [Math.floor(whole / 3600), Math.floor(whole / 60) % 60, whole % 60];
      const pad = (n) => String(n).padStart(2, '0');
      return h ? `${h}:${pad(m)}:${pad(s)}` : `${m}:${pad(s)}`;
    };
    const show = () => {
      seek.value = media.currentTime;
      time.textContent = `${clock(media.currentTime)} / ${clock(total)}`;
    };
    const playing = (on) => {
      box.dataset.playing = String(on);
      button.setAttribute('aria-label', on ? 'Pause' : 'Play');
    };
    button.addEventListener('click', () => (media.paused ? media.play() : media.pause()));
    seek.addEventListener('input', () => { media.currentTime = Number(seek.value); });
    media.addEventListener('play', () => playing(true));
    media.addEventListener('pause', () => playing(false));
    media.addEventListener('timeupdate', show);
    media.addEventListener('seeked', show);
  }
  const pinned = () => player.classList.toggle('pinned', player.getBoundingClientRect().top <= 0);
  addEventListener('scroll', pinned, { passive: true });
  pinned();
})();
"""


def _e(text: str) -> str:
    """Escape text for an HTML element or a double-quoted attribute."""
    return html.escape(text, quote=True)


def clip_length(seconds: float) -> str:
    """Write a clip's length for people, such as ``1 min 18 s``."""
    whole = round(seconds)
    hours, rest = divmod(whole, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours} h {minutes} min"
    if minutes:
        return f"{minutes} min {secs} s" if secs else f"{minutes} min"
    return f"{secs} s"


def _download_name(title: str, ext: str) -> str:
    """Name the downloaded file after the clip's title."""
    name = re.sub(r"[^\w\- ]+", "", title).strip()[:80].strip()
    return f"{name or 'clip'}.{ext}"


def _meta(page: ClipPage) -> list[str]:
    """Write the Open Graph and Twitter tags of a page."""
    image = page.thumbnail_url if page.video else page.artwork_url
    tags = [
        ("og:type", "video.other" if page.video else "website"),
        ("og:site_name", "anypod"),
        ("og:title", page.title),
        ("og:description", f"{page.podcast} \u00b7 {clip_length(page.duration)} clip"),
        ("og:url", page.page_url),
    ]
    if image is not None:
        tags.append(("og:image", image))
    if page.ready and page.video:
        tags += [("og:video", page.file_url), ("og:video:type", "video/mp4")]
    elif page.ready:
        tags += [("og:audio", page.file_url), ("og:audio:type", "audio/mp4")]
    lines = [f'<meta property="{name}" content="{_e(value)}">' for name, value in tags]
    card = "summary_large_image" if page.video and image else "summary"
    lines.append(f'<meta name="twitter:card" content="{card}">')
    return lines


_PLAY_ICON = (
    '<svg class="play" viewBox="0 0 24 24" width="22" height="22" aria-hidden="true">'
    '<path d="M8.5 5.5v13l10.5-6.5z" fill="currentColor"/></svg>'
)
_PAUSE_ICON = (
    '<svg class="pause" viewBox="0 0 24 24" width="22" height="22" aria-hidden="true">'
    '<path d="M7 5.5h3.5v13H7zM13.5 5.5H17v13h-3.5z" fill="currentColor"/></svg>'
)


def _player(page: ClipPage) -> str:
    """Write the player, or a note while the clip is still being cut."""
    if not page.ready:
        return '<p class="wait">This clip is still being cut. Reload in a minute.</p>'
    if page.frame is not None:
        width, height = page.frame
        poster = f' poster="{_e(page.thumbnail_url)}"' if page.thumbnail_url else ""
        return (
            f'<video id="media" src="{_e(page.file_url)}"{poster} '
            f'style="--ratio: {width / height:.4f}" controls '
            'playsinline preload="metadata"></video>'
        )
    art = f'<img src="{_e(page.artwork_url)}" alt="">' if page.artwork_url else ""
    return (
        f'<div class="audio" data-playing="false">{art}<div><div class="ctl">'
        '<button class="pp" type="button" aria-label="Play">'
        f"{_PLAY_ICON}{_PAUSE_ICON}</button>"
        f'<span class="time">0:00 / {format_time(math.floor(page.duration), False)}</span></div>'
        f'<input class="seek" type="range" min="0" max="{page.duration:.1f}" '
        'step="0.1" value="0" aria-label="Position in the clip"></div>'
        f'<audio id="media" src="{_e(page.file_url)}" preload="metadata"></audio>'
        "</div>"
    )


def _transcript(page: ClipPage) -> list[str]:
    """Write the clip's sentences, each with its time in the episode."""
    if not page.sentences:
        return []
    lines = ['<div class="th">Transcript</div>', '<div id="transcript">']
    speaker: str | None = None
    for sentence in page.sentences:
        if sentence.speaker is not None and sentence.speaker != speaker:
            lines.append(f'<p class="speaker">{_e(sentence.speaker)}</p>')
        speaker = sentence.speaker
        offset = max(0.0, sentence.start - page.start)
        lines.append(
            f'<button class="sent" data-t="{offset:.1f}">'
            f"<span>{format_time(sentence.start, tenths=False)}</span>"
            f"<span>{_e(sentence.text)}</span></button>"
        )
    lines.append("</div>")
    return lines


def render_page(page: ClipPage) -> str:
    """Write a clip's page.

    Args:
        page: What the page shows.

    Returns:
        The whole HTML document.
    """
    ext = "mp4" if page.video else "m4a"
    published = page.published
    links: list[str] = []
    if page.source_url_at_start is not None:
        links.append(
            f'<a href="{_e(page.source_url_at_start)}" target="_blank" '
            'rel="noopener">Full episode from this moment</a>'
        )
    if page.ready:
        links.append(
            f'<a href="{_e(page.file_url)}" '
            f'download="{_e(_download_name(page.title, ext))}">Download</a>'
        )
    art = (
        f'<img class="art" src="{_e(page.artwork_url)}" alt="">'
        if page.artwork_url
        else ""
    )
    return "\n".join(
        [
            "<!doctype html>",
            '<html lang="en">',
            "<head>",
            '<meta charset="utf-8">',
            '<meta name="viewport" content="width=device-width, initial-scale=1">',
            f"<title>{_e(page.title)} \u00b7 {_e(page.podcast)}</title>",
            *_meta(page),
            f"<style>{_STYLE}</style>",
            "</head>",
            "<body>",
            "<main>",
            '<div class="src">',
            art,
            "<div>",
            f'<div class="pod">{_e(page.podcast)}</div>',
            f'<div class="ep">{_e(page.episode_title)}</div>',
            f'<div class="date">{published:%b} {published.day}, {published.year}</div>',
            "</div>",
            "</div>",
            f"<h1>{_e(page.title)}</h1>",
            f'<div class="player">{_player(page)}</div>',
            f'<p class="links">{"".join(links)}</p>' if links else "",
            *_transcript(page),
            "<footer>Clipped with anypod</footer>",
            "</main>",
            f"<script>{_SCRIPT}</script>",
            "</body>",
            "</html>",
            "",
        ]
    )
