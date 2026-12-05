# pyright: reportPrivateUsage=false

"""Tests for clips: cut, listed and removed through the admin API, and served publicly.

ffmpeg and ffprobe are faked (see the server conftest); everything else is
real: the database, the transcripts, the clip library and both routers.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
import re
from typing import Any
from unittest.mock import MagicMock

from fastapi import FastAPI
from helpers.admin_seed import SCHEDULED, make_download
from helpers.downloads import seed_download
from helpers.transcripts import captions, store_captions, store_raw_transcript
import httpx
import pytest
import pytest_asyncio
from pytest_mock import MockerFixture

from anypod.clips import ClipLibrary, ClipPages
from anypod.clips.captions import FONTS_DIR
from anypod.db import ClipDatabase, DownloadDatabase, FeedDatabase, LayerDatabase
from anypod.db.sqlalchemy_core import SqlalchemyCore
from anypod.db.types import (
    ArchiveRule,
    Clip,
    ClipCaptions,
    ClipStatus,
    DownloadStatus,
)
from anypod.exceptions import FFmpegError, FFProbeError
from anypod.ffmpeg import (
    BurnedCaptions,
    ClipPicture,
    FFmpeg,
    SourcePicture,
    StillPicture,
)
from anypod.ffprobe import MediaStreamInfo
from anypod.path_manager import PathManager
from anypod.server.routers.clips import router
from anypod.transcripts import RawTurn, RawWord, TranscriptIndex, TranscriptStore

QUOTAS = {
    "feed_id": SCHEDULED,
    "download_id": "talk",
    "start": "0:58",
    "end": "2:10",
    "title": "Quotas",
}


@pytest_asyncio.fixture
async def client(admin_app: FastAPI) -> AsyncGenerator[httpx.AsyncClient]:
    """An HTTP client for the admin API, running in the test's event loop."""
    transport = httpx.ASGITransport(app=admin_app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://anypod.test/admin"
    ) as http:
        yield http


@pytest_asyncio.fixture
async def public(
    core: SqlalchemyCore, clip_library: ClipLibrary, path_manager: PathManager
) -> AsyncGenerator[httpx.AsyncClient]:
    """An HTTP client for the public clip routes."""
    app = FastAPI()
    app.include_router(router)
    app.state.clip_pages = ClipPages(
        ClipDatabase(core),
        DownloadDatabase(core),
        FeedDatabase(core),
        TranscriptStore(path_manager, LayerDatabase(core)),
        clip_library,
        path_manager,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://anypod.test"
    ) as http:
        yield http


@pytest_asyncio.fixture(autouse=True)
async def talk(core: SqlalchemyCore, path_manager: PathManager) -> None:
    """A ten-minute YouTube episode with captions, one without, and one whose media is archived."""
    download_db = DownloadDatabase(core)
    episode = make_download(
        "talk", DownloadStatus.DOWNLOADED, "The talk", datetime(2026, 11, 1, tzinfo=UTC)
    ).model_copy(
        update={"duration": 600, "source_url": "https://www.youtube.com/watch?v=talk"}
    )
    await store_captions(
        download_db,
        path_manager,
        episode,
        captions(
            (0, 5, "We start with dairy."),
            (60, 65, "Then quotas came up."),
            (120, 125, "Finally the trade deal."),
            (180, 185, "Thanks for listening."),
        ),
    )
    await seed_download(
        download_db,
        make_download(
            "gone", DownloadStatus.ARCHIVED, "Gone", datetime(2026, 10, 1, tzinfo=UTC)
        ),
    )
    await seed_download(
        download_db,
        make_download(
            "bare", DownloadStatus.DOWNLOADED, "Bare", datetime(2026, 10, 2, tzinfo=UTC)
        ).model_copy(update={"duration": 600}),
    )


async def _transcribed(
    core: SqlalchemyCore,
    path_manager: PathManager,
    download_id: str,
    words: list[tuple[float, float, str]],
) -> None:
    """Store a one-minute episode anypod transcribed with these words and no speakers."""
    episode = make_download(
        download_id,
        DownloadStatus.DOWNLOADED,
        download_id,
        datetime(2026, 11, 3, tzinfo=UTC),
    ).model_copy(update={"duration": 60})
    await store_raw_transcript(
        DownloadDatabase(core),
        path_manager,
        episode,
        [RawWord(start=start, end=end, text=text) for start, end, text in words],
        [],
    )


@pytest_asyncio.fixture
async def interview(core: SqlalchemyCore, path_manager: PathManager) -> None:
    """A one-minute episode anypod transcribed: two speakers, a silence, then a short word close before another."""
    episode = make_download(
        "interview",
        DownloadStatus.DOWNLOADED,
        "The interview",
        datetime(2026, 11, 3, tzinfo=UTC),
    ).model_copy(update={"duration": 60})
    words = [
        (10.0, 10.3, "So,"),
        (10.4, 10.7, "tell"),
        (10.7, 10.9, "me"),
        (10.9, 11.3, "about"),
        (11.3, 11.9, "dairy."),
        (12.6, 13.1, "Quotas"),
        (13.1, 13.4, "came"),
        (13.4, 14.05, "first."),
        (17.0, 17.3, "Then"),
        (17.3, 17.9, "trade."),
        (20.95, 20.97, "a"),
        (21.1, 21.4, "word"),
        (22.0, 22.4, "here."),
    ]
    await store_raw_transcript(
        DownloadDatabase(core),
        path_manager,
        episode,
        [RawWord(start=start, end=end, text=text) for start, end, text in words],
        [
            RawTurn(start=9.9, end=12.0, label="a"),
            RawTurn(start=12.5, end=18.0, label="b"),
        ],
    )


async def _cut(client: httpx.AsyncClient, **changes: Any) -> dict[str, Any]:
    """Cut a clip, holding until it renders, and return it."""
    response = await client.post("/clips", params={"wait": 5}, json=QUOTAS | changes)
    assert response.status_code == 200, response.text
    return response.json()


async def _listed(client: httpx.AsyncClient, **params: str) -> list[str]:
    """Return the titles of the clips a listing returns, newest first."""
    response = await client.get("/clips", params=params)
    assert response.status_code == 200, response.text
    return [clip["title"] for clip in response.json()["clips"]]


def _held(gate: asyncio.Event, then: Callable[..., Any] | None) -> Callable[..., Any]:
    """Make a cut that waits for ``gate``, then writes the clip or raises."""

    async def cut(
        source: Path,
        output: Path,
        start: float,
        duration: float,
        picture: ClipPicture | None,
        captions: BurnedCaptions | None,
        on_progress: Callable[[float], None],
    ) -> None:
        on_progress(duration / 4)
        await gate.wait()
        if then is not None:
            await then(source, output, start, duration, picture, captions, on_progress)

    return cut


# --- Cutting ---


@pytest.mark.asyncio
async def test_create_clip_cuts_once_and_the_same_arguments_return_the_same_clip(
    client: httpx.AsyncClient, ffmpeg: MagicMock
) -> None:
    """The second call returns the first clip without cutting; audio_only is another clip."""
    first = await _cut(client)
    again = await _cut(client)
    sound = await _cut(client, audio_only=True)

    assert again["clip_id"] == first["clip_id"]
    assert ffmpeg.cut_clip.await_count == 2
    assert {key: first[key] for key in first if key not in ("clip_id", "created")} == {
        "title": "Quotas",
        "feed_id": SCHEDULED,
        "download_id": "talk",
        "episode_title": "The talk",
        "start": "0:58",
        "end": "2:10",
        "duration": "1:12",
        "video": True,
        "captions": "none",
        "status": "ready",
        "note": None,
        "url": f"http://anypod.test/clips/{first['clip_id']}",
        "file_url": f"http://anypod.test/clips/{first['clip_id']}.mp4",
        "source_url_at_start": "https://www.youtube.com/watch?v=talk&t=58s",
        "first_sentence": "Then quotas came up.",
        "last_sentence": "Finally the trade deal.",
    }
    assert sound["clip_id"] != first["clip_id"]
    assert (sound["video"], sound["file_url"][-4:]) == (False, ".m4a")


@pytest.mark.asyncio
async def test_a_clip_of_an_episode_without_a_picture_is_audio_and_needs_no_transcript(
    client: httpx.AsyncClient, ffprobe: MagicMock, core: SqlalchemyCore
) -> None:
    """No picture makes an M4A; no transcript leaves the sentences null."""
    ffprobe.probe_media_streams.return_value = MediaStreamInfo(
        video_codec=None,
        video_codec_tag=None,
        display_size=None,
        audio_codec="aac",
        has_attached_pic=True,
    )
    await seed_download(
        DownloadDatabase(core),
        make_download(
            "radio",
            DownloadStatus.DOWNLOADED,
            "Radio",
            datetime(2026, 11, 2, tzinfo=UTC),
        ),
    )

    clip = await _cut(client, download_id="radio", start="0:10", end="0:20.5")

    assert (clip["video"], clip["file_url"][-4:], clip["duration"]) == (
        False,
        ".m4a",
        "0:10.5",
    )
    assert (clip["first_sentence"], clip["last_sentence"]) == (None, None)


@pytest.mark.asyncio
async def test_a_clip_still_rendering_says_how_long_is_left_until_listed_ready(
    client: httpx.AsyncClient,
    public: httpx.AsyncClient,
    ffmpeg: MagicMock,
    clip_library: ClipLibrary,
) -> None:
    """The call returns while the cut runs; its page waits and its file is not served."""
    gate = asyncio.Event()
    ffmpeg.cut_clip.side_effect = _held(gate, ffmpeg.cut_clip.side_effect)

    rendering = (await client.post("/clips", json=QUOTAS)).json()
    clip_id = rendering["clip_id"]
    waiting_page = (await public.get(f"/clips/{clip_id}")).text
    waiting_file = await public.get(f"/clips/{clip_id}.mp4")
    gate.set()
    await clip_library.wait(clip_id, 5)
    [ready] = (await client.get("/clips", params={"clip_id": clip_id})).json()["clips"]

    assert rendering["status"] == "rendering"
    assert re.fullmatch(
        r"Still rendering, about \d+ (seconds|minutes?) to go\. "
        r"list_clips with this clip_id shows when it is ready\.",
        rendering["note"],
    )
    assert "still being cut" in waiting_page
    assert waiting_file.status_code == 404
    assert (ready["status"], ready["note"]) == ("ready", None)
    assert (await public.get(f"/clips/{clip_id}.mp4")).status_code == 200


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("changes", "status_code", "sentence"),
    [
        (
            {"download_id": "gone"},
            409,
            "This episode's media is not stored, so there is nothing to cut. "
            "Its status is ARCHIVED.",
        ),
        (
            {"start": "9:00", "end": "11:00"},
            409,
            "The episode is 10:00 long, and end is 11:00.",
        ),
        (
            {"start": "2:00", "end": "1:59.9"},
            422,
            "end (1:59.9) is not after start (2:00); give a later end.",
        ),
        ({"download_id": "nope"}, 404, f'No download "nope" in feed "{SCHEDULED}".'),
        (
            {"audio_only": True, "captions": "speakers"},
            409,
            "Captions need a picture. Leave out audio_only or captions.",
        ),
        (
            {"captions": "highlight"},
            409,
            "highlight and pop need a time for every word, which the source's "
            "captions do not have. Use speakers or none.",
        ),
        (
            {"captions": "pop"},
            409,
            "highlight and pop need a time for every word, which the source's "
            "captions do not have. Use speakers or none.",
        ),
        (
            {"download_id": "bare", "captions": "speakers"},
            409,
            "This episode has no transcript, so it has no captions. "
            "Leave out captions.",
        ),
    ],
)
async def test_create_clip_refuses_in_one_sentence(
    client: httpx.AsyncClient,
    ffmpeg: MagicMock,
    changes: dict[str, str],
    status_code: int,
    sentence: str,
) -> None:
    """Nothing is cut when the episode, the times or the captions cannot make a clip."""
    response = await client.post("/clips", json=QUOTAS | changes)

    assert response.status_code == status_code
    assert response.json() == {"error": sentence}
    assert ffmpeg.cut_clip.await_count == 0


@pytest.mark.asyncio
@pytest.mark.usefixtures("interview")
async def test_a_cut_on_anypods_transcript_starts_and_ends_on_whole_words(
    client: httpx.AsyncClient, ffmpeg: MagicMock
) -> None:
    """The cut moves to the nearest word's start and end within a second, and reports it.

    Asked from inside "tell" to inside "first.", it starts where "tell" ends
    and "me" starts, and ends a tenth after "first." ends, short of "Then".
    The same arguments return the same clip. Asked at the times it reports,
    it is cut at the same times. A start in a silence more than a second from
    any word stays as asked.
    """
    asked = {"download_id": "interview", "start": "0:10.6", "end": "0:13.9"}

    clip = await _cut(client, **asked)
    again = await _cut(client, **asked)
    reported = await _cut(
        client, download_id="interview", start=clip["start"], end=clip["end"]
    )
    silence = await _cut(client, download_id="interview", start="0:15.5", end="0:17.8")

    assert (clip["start"], clip["end"]) == ("0:10.7", "0:14.2")
    assert ffmpeg.cut_clip.await_args_list[0].args[2:4] == (10.7, pytest.approx(3.45))
    assert again["clip_id"] == clip["clip_id"]
    assert (reported["start"], reported["end"]) == (clip["start"], clip["end"])
    assert (silence["start"], silence["end"]) == ("0:15.5", "0:18")


@pytest.mark.asyncio
@pytest.mark.usefixtures("interview")
async def test_asked_again_at_a_reported_start_that_is_also_a_sentences_the_cut_takes_its_first_word(
    client: httpx.AsyncClient, ffmpeg: MagicMock
) -> None:
    """The one place asking again at a clip's reported times cuts it differently.

    Asked from 0:21.1, the cut starts on "word", a tenth before it, and
    reports 0:21. "a word here." is also reported to start at 0:21, a few
    hundredths into its short first word "a", so asked again from 0:21 the
    cut takes that sentence from "a".
    """
    short = await _cut(client, download_id="interview", start="0:21.1", end="0:22.4")
    again = await _cut(
        client, download_id="interview", start=short["start"], end=short["end"]
    )

    assert (short["start"], short["end"]) == ("0:21", "0:22.5")
    assert ffmpeg.cut_clip.await_args_list[0].args[2] == 21.0
    assert ffmpeg.cut_clip.await_args_list[1].args[2] == 20.85
    assert again["first_sentence"] == "a word here."


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("words", "start", "end", "cut"),
    [
        (
            [(9.0, 10.06, "Hello"), (10.06, 11.07, "there.")],
            "0:10",
            "0:10.1",
            (10.06, 11.17),
        ),
        (
            [(8.0, 9.5, "Well"), (9.73, 10.3, "tell"), (10.46, 11.5, "me.")],
            "0:10",
            "0:11.6",
            (10.36, 11.6),
        ),
    ],
    ids=["adjacent words", "nearer of two leads"],
)
async def test_a_time_that_names_no_sentence_cuts_at_the_nearest_place(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    ffmpeg: MagicMock,
    words: list[tuple[float, float, str]],
    start: str,
    end: str,
    cut: tuple[float, float],
) -> None:
    """Whole seconds, or any time no sentence is reported at, cut at the places nearest them.

    Asked from 0:10 to 0:10.1 across "Hello" and "there.", the cut is all of
    "there.", 0.06 s from the start asked, not all of "Hello", 1.1 s from it.
    Asked from 0:10, a cut 0.36 s after it, a tenth before "me.", is nearer
    than one 0.37 s before it, a tenth before "tell".
    """
    await _transcribed(core, path_manager, "near", words)

    await _cut(client, download_id="near", start=start, end=end)

    at, duration = ffmpeg.cut_clip.await_args_list[0].args[2:4]
    assert (at, at + duration) == (cut[0], pytest.approx(cut[1]))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("hello_ends", "there_starts"),
    [(10.35, 10.37), (10.36, 10.36)],
    ids=["apart", "touching"],
)
async def test_a_cut_never_starts_after_its_last_word(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    ffmpeg: MagicMock,
    hello_ends: float,
    there_starts: float,
) -> None:
    """The start and end are chosen together, so a short cut between two words holds a whole word.

    Asked from inside "Hello" to inside "there.", the nearest start is
    "there."'s and the nearest end is "Hello"'s; taken apart, they cross, or
    meet and leave the cut as asked, through both words. Together, the
    nearest pair is all of "there.".
    """
    await _transcribed(
        core,
        path_manager,
        "pair",
        [(10.0, hello_ends, "Hello"), (there_starts, 10.8, "there.")],
    )

    clip = await _cut(client, download_id="pair", start="0:10.3", end="0:10.5")

    start, duration = ffmpeg.cut_clip.await_args_list[0].args[2:4]
    assert (start, start + duration) == (hello_ends, pytest.approx(10.9))
    assert clip["end"] == "0:10.9"


QUICK_WORDS = [
    (33.76, 34.48, "attention."),
    (34.56, 34.64, "The"),
    (34.64, 34.96, "deal"),
    (35.04, 35.36, "holds"),
    (35.44, 35.52, "up."),
    (35.64, 35.92, "Well"),
    (36.0, 36.4, "then."),
]
"""Three sentences whose words are timed in 80 ms steps, as the transcriber times them.

"The deal holds up." is reported from 0:34.6 to 0:35.5: its first and last
words are 80 ms long, and each rounded time lands inside one of them. The
sentences around it are reported to end and start a few hundredths into the
silences beside it.
"""


@pytest.mark.asyncio
async def test_a_cut_at_a_sentences_reported_times_holds_its_first_and_last_words(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    ffmpeg: MagicMock,
) -> None:
    """Asked at the start and end a transcript reports for a sentence, the cut holds all of it.

    0:34.6 is nearer the place to cut after "The" than before it, and 0:35.5
    nearer the place before "up." than after it, but each is the time the
    sentence is reported at, so neither word is lost.
    """
    await _transcribed(core, path_manager, "quick", QUICK_WORDS)

    clip = await _cut(client, download_id="quick", start="0:34.6", end="0:35.5")

    start, duration = ffmpeg.cut_clip.await_args_list[0].args[2:4]
    assert (start, start + duration) == (34.48, pytest.approx(35.62))
    assert (clip["start"], clip["end"]) == ("0:34.5", "0:35.6")


@pytest.mark.asyncio
async def test_what_is_said_in_a_clip_leaves_out_sentences_that_only_touch_it(
    client: httpx.AsyncClient,
    public: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
    mocker: MockerFixture,
) -> None:
    """A sentence reported to end after the cut starts, or start before it ends, with no word in it, is not said in it.

    The cut runs from the end of "attention." to just short of "Well", inside
    the times those sentences are reported at. A listing reads it from the
    search index, which holds the transcript as it is, without loading it.
    """
    await _transcribed(core, path_manager, "quick", QUICK_WORDS)

    clip = await _cut(client, download_id="quick", start="0:34.5", end="0:35.6")
    page = (await public.get(f"/clips/{clip['clip_id']}")).text
    await transcript_index.sync()
    load = mocker.spy(TranscriptStore, "load_with_fingerprint")
    listed = (await client.get("/clips", params={"clip_id": clip["clip_id"]})).json()

    assert (clip["start"], clip["end"]) == ("0:34.5", "0:35.6")
    assert clip["first_sentence"] == clip["last_sentence"] == "The deal holds up."
    assert "The deal holds up." in page
    assert "attention." not in page and "Well then." not in page
    assert listed["clips"] == [clip]
    assert load.call_count == 0


@pytest.mark.asyncio
async def test_a_word_too_far_away_does_not_hide_a_near_one(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
) -> None:
    """Only words within a second compete: "after." starts 1.05 s from the start, "Before" 0.97 s.

    "after."'s place to cut, a tenth before it, is nearer the asked start than
    "Before"'s, but "after." itself is too far to snap to.
    """
    await _transcribed(
        core,
        path_manager,
        "far",
        [(4.03, 4.5, "Before"), (6.05, 6.9, "after.")],
    )

    clip = await _cut(client, download_id="far", start="0:05", end="0:07")

    assert (clip["start"], clip["end"]) == ("0:03.9", "0:07")


@pytest.mark.asyncio
@pytest.mark.usefixtures("interview")
async def test_the_same_arguments_return_the_clip_after_its_episode_is_pruned(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    ffmpeg: MagicMock,
) -> None:
    """A clip is found from what was asked, without the media or transcript that settled its cut and captions."""
    asked = {"download_id": "interview", "start": "0:10.6", "end": "0:13.9"}
    clip = await _cut(client, **asked)
    await DownloadDatabase(core).archive_download(
        SCHEDULED, "interview", DownloadStatus.DOWNLOADED, ArchiveRule.KEEP_LAST, None
    )
    path_manager.raw_transcript_path(SCHEDULED, "interview").unlink()

    again = await _cut(client, **asked)

    assert (clip["start"], clip["end"], clip["captions"]) == (
        "0:10.7",
        "0:14.2",
        "highlight",
    )
    assert again["clip_id"] == clip["clip_id"]
    assert ffmpeg.cut_clip.await_count == 1


@pytest.mark.asyncio
@pytest.mark.usefixtures("interview")
async def test_captions_are_highlight_by_default_on_anypods_transcript_and_part_of_the_clip(
    client: httpx.AsyncClient,
    clip_library: ClipLibrary,
    core: SqlalchemyCore,
    ffmpeg: MagicMock,
) -> None:
    """Omitted, captions are highlight on a transcribed video and none on captions or sound alone.

    They are drawn from the words said in the clip, in the episode's frame.
    A clip is what was asked, so naming a style, even the one the default
    gave, cuts another clip.
    """
    interview = {"download_id": "interview", "start": "0:12.6", "end": "0:14"}

    default = await _cut(client, **interview)
    named = await _cut(client, **interview, captions="highlight")
    speakers = await _cut(client, **interview, captions="speakers")
    plain = await _cut(client, **interview, captions="none")
    sound = await _cut(client, **interview, audio_only=True)
    source = await _cut(client)
    source_speakers = await _cut(client, captions="speakers")

    assert (default["captions"], named["captions"]) == ("highlight", "highlight")
    assert (named["start"], named["end"]) == (default["start"], default["end"])
    ids = {default["clip_id"], named["clip_id"], speakers["clip_id"], plain["clip_id"]}
    assert len(ids) == 4
    assert [sound["captions"], source["captions"]] == ["none", "none"]
    assert (source_speakers["captions"], source_speakers["video"]) == ("speakers", True)
    stored = await ClipDatabase(core).get_clip(default["clip_id"])
    assert stored is not None
    drawn = clip_library.media_path(stored).read_text()
    assert "QUOTAS" in drawn and "FIRST." in drawn and "DAIRY" not in drawn
    _, _, _, _, picture, captions, _ = ffmpeg.cut_clip.await_args_list[0].args
    assert picture == SourcePicture(1280, 720)
    assert captions is not None and captions.fonts == FONTS_DIR
    assert not captions.script.exists()
    assert "\\p1" not in drawn


@pytest.mark.asyncio
@pytest.mark.usefixtures("interview")
async def test_captions_on_an_episode_without_a_picture_make_a_video_of_the_artwork(
    client: httpx.AsyncClient,
    clip_library: ClipLibrary,
    ffprobe: MagicMock,
    ffmpeg: MagicMock,
    core: SqlalchemyCore,
    path_manager: PathManager,
) -> None:
    """A style makes an MP4 of the podcast's artwork under the captions; omitted, the sound alone.

    Over artwork, whose colours nothing controls, the captions are drawn on a
    shade; over an episode's own picture, they are not.
    """
    ffprobe.probe_media_streams.return_value = MediaStreamInfo(
        video_codec=None,
        video_codec_tag=None,
        display_size=None,
        audio_codec="aac",
        has_attached_pic=False,
    )
    feed_db = FeedDatabase(core)
    feed = await feed_db.get_feed_by_id(SCHEDULED)
    await feed_db.upsert_feed(feed.model_copy(update={"image_ext": "jpg"}))
    interview = {"download_id": "interview", "start": "0:12.6", "end": "0:14"}

    sound = await _cut(client, **interview)
    artwork = await _cut(client, **interview, captions="pop")
    stored = await ClipDatabase(core).get_clip(artwork["clip_id"])

    assert (sound["captions"], sound["video"], sound["file_url"][-4:]) == (
        "none",
        False,
        ".m4a",
    )
    assert (artwork["captions"], artwork["video"], artwork["file_url"][-4:]) == (
        "pop",
        True,
        ".mp4",
    )
    picture = ffmpeg.cut_clip.await_args_list[1].args[4]
    assert picture == StillPicture(
        image=await path_manager.image_path(SCHEDULED, None, "jpg"), side=720
    )
    assert stored is not None
    assert "\\p1" in clip_library.media_path(stored).read_text()


@pytest.mark.asyncio
async def test_a_failed_cut_deletes_the_clip_so_the_same_arguments_cut_it_again(
    client: httpx.AsyncClient, ffmpeg: MagicMock
) -> None:
    """The failure reaches the caller holding the call, and leaves no clip behind."""
    cut = ffmpeg.cut_clip.side_effect
    ffmpeg.cut_clip.side_effect = FFmpegError("no audio stream")

    failed = await client.post("/clips", params={"wait": 5}, json=QUOTAS)
    listed = await _listed(client)
    ffmpeg.cut_clip.side_effect = cut
    retried = await _cut(client)

    assert failed.status_code == 500
    assert listed == []
    assert retried["status"] == "ready"


@pytest.mark.asyncio
async def test_a_cut_whose_ffmpeg_dies_while_the_server_runs_fails_instead_of_rendering(
    client: httpx.AsyncClient, ffmpeg: MagicMock, mocker: MockerFixture
) -> None:
    """A killed ffmpeg is a failed render, so no clip is left rendering for an agent to poll."""
    spawn = asyncio.create_subprocess_exec

    async def killed(*_args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        return await spawn("sh", "-c", "kill -KILL $$", **kwargs)

    mocker.patch.object(asyncio, "create_subprocess_exec", side_effect=killed)
    ffmpeg.cut_clip.side_effect = FFmpeg().cut_clip

    response = await client.post("/clips", params={"wait": 5}, json=QUOTAS)

    assert response.status_code == 500
    assert await _listed(client) == []


@pytest.mark.asyncio
async def test_a_cut_stopped_by_shutdown_is_cut_again_at_the_next_start(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    ffmpeg: MagicMock,
    ffprobe: MagicMock,
    clip_library: ClipLibrary,
) -> None:
    """Shutdown leaves cuts rendering; the next start cuts them again, unless the media is gone."""
    download_db = DownloadDatabase(core)
    other = (await download_db.get_download_by_id(SCHEDULED, "talk")).model_copy(
        update={"id": "other"}
    )
    await seed_download(download_db, other)
    cut = ffmpeg.cut_clip.side_effect
    ffmpeg.cut_clip.side_effect = _held(asyncio.Event(), None)
    stopped = (await client.post("/clips", json=QUOTAS)).json()
    orphan = (
        await client.post(
            "/clips", json=QUOTAS | {"download_id": "other", "title": "Orphan"}
        )
    ).json()
    await clip_library.shutdown()
    left = await _listed(client)
    await seed_download(
        download_db, other.model_copy(update={"status": DownloadStatus.ARCHIVED})
    )
    ffmpeg.cut_clip.side_effect = cut
    restarted = ClipLibrary(
        ClipDatabase(core),
        download_db,
        FeedDatabase(core),
        TranscriptStore(path_manager, LayerDatabase(core)),
        path_manager,
        ffmpeg,
        ffprobe,
    )

    resumed = await restarted.resume()
    await restarted.wait(stopped["clip_id"], 5)
    await restarted.shutdown()

    assert sorted(left) == ["Orphan", "Quotas"]
    assert (stopped["status"], orphan["status"]) == ("rendering", "rendering")
    assert resumed == 1
    [again] = (await client.get("/clips")).json()["clips"]
    assert (again["clip_id"], again["status"]) == (stopped["clip_id"], "ready")


@pytest.mark.asyncio
async def test_the_same_arguments_pick_up_a_clip_whose_render_was_lost(
    client: httpx.AsyncClient, core: SqlalchemyCore
) -> None:
    """A clip stored rendering with nothing rendering it, as when its request was cancelled, is cut again."""
    lost = Clip(
        id="lostclip0001",
        feed_id=SCHEDULED,
        download_id="talk",
        asked_start=58,
        asked_end=130,
        asked_captions=None,
        start=58,
        end=130,
        title="Quotas",
        audio_only=False,
        captions=ClipCaptions.NONE,
        video=True,
        ext="mp4",
        status=ClipStatus.RENDERING,
        created_at=datetime.now(UTC),
        last_opened_at=datetime.now(UTC),
    )
    await ClipDatabase(core).add_clip(lost)

    again = await _cut(client)

    assert (again["clip_id"], again["status"]) == ("lostclip0001", "ready")


@pytest.mark.asyncio
async def test_removing_a_clip_while_a_call_holds_for_it_refuses_that_call(
    client: httpx.AsyncClient, ffmpeg: MagicMock
) -> None:
    """The holding call says the clip is gone rather than handing out dead links."""
    gate = asyncio.Event()
    ffmpeg.cut_clip.side_effect = _held(gate, ffmpeg.cut_clip.side_effect)
    holding = asyncio.create_task(
        client.post("/clips", params={"wait": 5}, json=QUOTAS)
    )
    while not (clips := (await client.get("/clips")).json()["clips"]):
        await asyncio.sleep(0.01)
    clip_id = clips[0]["clip_id"]

    removed = await client.delete(f"/clips/{clip_id}")
    held = await holding

    assert removed.status_code == 200
    assert (held.status_code, held.json()) == (404, {"error": f'No clip "{clip_id}".'})


# --- Listing and removing ---


@pytest.mark.asyncio
@pytest.mark.parametrize("indexed", [False, True], ids=["transcripts", "index"])
async def test_list_clips_query_matches_the_title_or_what_is_said_in_the_clip(
    client: httpx.AsyncClient,
    transcript_index: TranscriptIndex,
    mocker: MockerFixture,
    indexed: bool,
) -> None:
    """A word in the title or in the clip's sentences matches; -word excludes either.

    Before the search index's first sync each listing loads the episode's
    transcript once for its three clips; after it, the index alone answers.
    """
    await _cut(client, start="0:00", end="0:10", title="Opening")
    await _cut(client, start="0:58", end="1:10", title="Dairy follow-up")
    await _cut(client, start="2:58", end="3:10", title="Goodbye")
    if indexed:
        await transcript_index.sync()
    load = mocker.spy(TranscriptStore, "load_with_fingerprint")

    assert await _listed(client, q="dairy") == ["Dairy follow-up", "Opening"]
    assert await _listed(client, q="quota") == ["Dairy follow-up"]
    assert await _listed(client, q="dairy -quota") == ["Opening"]
    assert await _listed(client, q='"start with dairy"') == ["Opening"]
    assert await _listed(client) == ["Goodbye", "Dairy follow-up", "Opening"]
    assert load.call_count == (0 if indexed else 5)


@pytest.mark.asyncio
@pytest.mark.usefixtures("interview")
async def test_a_correction_shows_in_the_listing_before_the_index_reads_it(
    client: httpx.AsyncClient,
    transcript_index: TranscriptIndex,
    mocker: MockerFixture,
) -> None:
    """A listing loads a transcript the index holds at an older version, once for all its clips, so a fix shows at once."""
    await _cut(client, download_id="interview", start="0:10", end="0:14", title="A")
    clip = await _cut(client, download_id="interview", start="0:12.6", end="0:14")
    await _cut(client, download_id="interview", start="0:17", end="0:18", title="C")
    await transcript_index.sync()
    mocker.patch.object(transcript_index, "request_sync")

    fixed = await client.post(
        f"/feeds/{SCHEDULED}/spellings",
        json={
            "wrong": "Quotas came",
            "right": "Tariffs came",
            "download_id": "interview",
        },
    )
    load = mocker.spy(TranscriptStore, "load_with_fingerprint")
    listed = (await client.get("/clips")).json()["clips"]

    assert fixed.status_code == 200, fixed.text
    assert clip["first_sentence"] == "Quotas came first."
    assert [(c["first_sentence"], c["last_sentence"]) for c in listed] == [
        ("Then trade.", "Then trade."),
        ("Tariffs came first.", "Tariffs came first."),
        ("So, tell me about dairy.", "Tariffs came first."),
    ]
    assert load.call_count == 1


INTERLEAVED_WORDS = [
    (10.0, 13.6, "Yes."),
    (10.4, 10.6, "Red"),
    (14.0, 14.4, "fox."),
]
"""One speaker's long "Yes." spans another's "Red fox.", whose words fall either side of 0:11.7 to 0:12.4."""


@pytest.mark.asyncio
async def test_a_sentence_spanning_a_clip_with_no_word_in_it_is_not_said_in_it(
    client: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
    transcript_index: TranscriptIndex,
) -> None:
    """Listed from the transcript or the index, a clip inside interleaved sentences holds only the one with a word in it."""
    episode = make_download(
        "crosstalk",
        DownloadStatus.DOWNLOADED,
        "Crosstalk",
        datetime(2026, 11, 3, tzinfo=UTC),
    ).model_copy(update={"duration": 60})
    await store_raw_transcript(
        DownloadDatabase(core),
        path_manager,
        episode,
        [
            RawWord(start=start, end=end, text=text)
            for start, end, text in INTERLEAVED_WORDS
        ],
        [
            RawTurn(start=9.9, end=10.39, label="a"),
            RawTurn(start=10.35, end=10.65, label="b"),
            RawTurn(start=10.61, end=13.7, label="a"),
            RawTurn(start=13.9, end=14.5, label="b"),
        ],
    )
    clip = await _cut(client, download_id="crosstalk", start="0:11.7", end="0:12.4")

    before = (await client.get("/clips")).json()["clips"]
    before_fox = await _listed(client, q="fox")
    await transcript_index.sync()
    after = (await client.get("/clips")).json()["clips"]
    after_fox = await _listed(client, q="fox")

    assert (clip["start"], clip["end"]) == ("0:11.7", "0:12.4")
    assert [(c["first_sentence"], c["last_sentence"]) for c in before] == [
        ("Yes.", "Yes.")
    ]
    assert after == before
    assert before_fox == after_fox == []


@pytest.mark.asyncio
async def test_a_clip_outlives_its_episodes_removal_and_remove_clip_deletes_it(
    client: httpx.AsyncClient,
    public: httpx.AsyncClient,
    clip_library: ClipLibrary,
    core: SqlalchemyCore,
) -> None:
    """Removing the episode keeps the clip's own file; removing the clip deletes it."""
    clip = await _cut(client)
    stored = await ClipDatabase(core).get_clip(clip["clip_id"])
    assert stored is not None
    files = [clip_library.media_path(stored), clip_library.thumbnail_path(stored)]

    removed_episode = await client.delete(
        f"/feeds/{SCHEDULED}/downloads/talk", params={"reason": "Done with it."}
    )
    kept = await public.get(f"/clips/{clip['clip_id']}.mp4")
    removed = await client.delete(f"/clips/{clip['clip_id']}")
    again = await client.delete(f"/clips/{clip['clip_id']}")

    assert removed_episode.status_code == 200
    assert kept.status_code == 200
    assert removed.json() == {"clip_id": clip["clip_id"], "title": "Quotas"}
    assert [path.exists() for path in files] == [False, False]
    assert await _listed(client) == []
    assert (await public.get(f"/clips/{clip['clip_id']}")).status_code == 404
    assert (again.status_code, again.json()) == (
        404,
        {"error": f'No clip "{clip["clip_id"]}".'},
    )


@pytest.mark.asyncio
async def test_expire_deletes_only_clips_not_opened_within_the_retention(
    client: httpx.AsyncClient,
    public: httpx.AsyncClient,
    clip_library: ClipLibrary,
    core: SqlalchemyCore,
) -> None:
    """Opening a clip's page keeps it; a clip nobody opened since the cutoff goes."""
    old = await _cut(client, title="Old")
    opened = await _cut(client, title="Opened")
    clip_db = ClipDatabase(core)
    now = datetime.now(UTC)
    for clip_id in (old["clip_id"], opened["clip_id"]):
        await clip_db.mark_opened(clip_id, now - timedelta(days=100), now)

    await public.get(f"/clips/{opened['clip_id']}")
    expired = await clip_library.expire(timedelta(days=90))

    assert expired == 1
    assert await _listed(client) == ["Opened"]


# --- The public page and file ---


@pytest.mark.asyncio
async def test_clip_page_reads_the_transcript_when_opened_and_escapes_the_title(
    client: httpx.AsyncClient,
    public: httpx.AsyncClient,
    core: SqlalchemyCore,
    path_manager: PathManager,
) -> None:
    """A transcript corrected after the cut shows corrected; the title cannot inject markup."""
    clip = await _cut(client, title='<script>alert("x")</script> & co')
    talk = await DownloadDatabase(core).get_download_by_id(SCHEDULED, "talk")
    await store_captions(
        DownloadDatabase(core),
        path_manager,
        talk,
        captions((60, 65, "Then quotas came up, corrected."), (120, 125, "Fine.")),
    )

    page = (await public.get(f"/clips/{clip['clip_id']}")).text

    assert "Then quotas came up, corrected." in page
    assert "Finally the trade deal." not in page
    assert '<script>alert("x")' not in page
    assert (
        '<meta property="og:title" content="&lt;script&gt;alert(&quot;x&quot;)'
        '&lt;/script&gt; &amp; co">'
    ) in page
    assert (
        f'<meta property="og:description" content="{SCHEDULED} · 1 min 12 s clip">'
        in page
    )
    assert (
        f'<meta property="og:image" content="http://anypod.test/clips/{clip["clip_id"]}.jpg">'
    ) in page
    assert 'href="https://www.youtube.com/watch?v=talk&amp;t=58s"' in page


@pytest.mark.asyncio
async def test_clip_page_opens_without_reading_the_clips_file(
    client: httpx.AsyncClient,
    public: httpx.AsyncClient,
    ffprobe: MagicMock,
) -> None:
    """A video clip's page does not read the clip's file, so one ffprobe cannot read still opens."""
    clip = await _cut(client)
    ffprobe.probe_media_streams.side_effect = FFProbeError("unreadable")

    response = await public.get(f"/clips/{clip['clip_id']}")

    assert response.status_code == 200
    assert '<video id="media"' in response.text


@pytest.mark.asyncio
async def test_opening_a_clip_writes_only_a_real_open_over_an_hour_after_the_last(
    client: httpx.AsyncClient,
    public: httpx.AsyncClient,
    core: SqlalchemyCore,
    mocker: MockerFixture,
) -> None:
    """A player's many requests write nothing; a file that is not the clip's records no open."""
    clip_id = (await _cut(client))["clip_id"]
    clip_db = ClipDatabase(core)
    writes = mocker.spy(ClipDatabase, "mark_opened")

    await public.get(f"/clips/{clip_id}")
    await public.get(f"/clips/{clip_id}.mp4", headers={"Range": "bytes=0-1"})
    writes_when_fresh = writes.call_count
    now = datetime.now(UTC)
    await clip_db.mark_opened(clip_id, now - timedelta(days=2), now)
    wrong = await public.get(f"/clips/{clip_id}.m4a")
    stored = await clip_db.get_clip(clip_id)
    assert stored is not None
    opened_after_wrong = stored.last_opened_at
    await public.get(f"/clips/{clip_id}.mp4", headers={"Range": "bytes=0-1"})
    stored = await clip_db.get_clip(clip_id)
    assert stored is not None

    assert writes_when_fresh == 0
    assert wrong.status_code == 404
    assert opened_after_wrong < now - timedelta(days=1)
    assert stored.last_opened_at >= now


@pytest.mark.asyncio
async def test_clip_file_is_served_in_ranges_and_only_under_its_own_extension(
    client: httpx.AsyncClient, public: httpx.AsyncClient
) -> None:
    """A player can seek in the file; another extension or a crafted ID finds nothing."""
    clip = await _cut(client)
    clip_id = clip["clip_id"]

    whole = await public.get(f"/clips/{clip_id}.mp4")
    part = await public.get(f"/clips/{clip_id}.mp4", headers={"Range": "bytes=2-5"})

    assert (whole.status_code, whole.headers["content-type"]) == (200, "video/mp4")
    assert (part.status_code, part.content) == (206, whole.content[2:6])
    assert part.headers["content-range"] == f"bytes 2-5/{len(whole.content)}"
    assert (await public.get(f"/clips/{clip_id}.m4a")).status_code == 404
    assert (await public.get("/clips/..%2Fanypod.db")).status_code in (404, 422)
    assert (await public.get("/clips/unknownclip1")).status_code == 404
