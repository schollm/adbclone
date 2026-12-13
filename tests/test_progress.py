import asyncio
import io

import pytest
from rich.console import Console

from adbclone.core import FileDetail, FileType
from adbclone.io import AdbT
from adbclone.progress import (
    RichProgress,
    describe_batch,
    format_bytes,
    format_duration,
)
from adbclone.transfer import pull_files


def fd(name: str, size: int = 1, type: FileType = FileType.FILE) -> FileDetail:
    return FileDetail(name=name, size=size, creation_time=1, modified_time=1, type=type)


@pytest.mark.parametrize(
    ("size", "expected"),
    [
        (0, "0 B"),
        (1023, "1023 B"),
        (1024, "1.0 KB"),
        (1536 * 1024, "1.5 MB"),
        (3 * 1024**3, "3.0 GB"),
        (5 * 1024**4, "5.0 TB"),
    ],
)
def test_format_bytes(size, expected):
    assert format_bytes(size) == expected


def test_describe_batch():
    assert describe_batch([]) == "idle"
    assert describe_batch(["/a/b/one.txt"]) == "one.txt"
    assert describe_batch(["/a/one.txt", "/a/two.txt"]) == "one.txt (+1 more)"


class Recorder:
    def __init__(self):
        self.events = []

    def start(self, total_files, total_bytes, streams):
        self.events.append(("start", total_files, total_bytes, streams))

    def batch_started(self, stream, remotes):
        self.events.append(("started", stream, tuple(remotes)))

    def batch_finished(self, stream, remotes, size):
        self.events.append(("finished", stream, tuple(remotes), size))

    def close(self):
        self.events.append(("close",))

    def notice(self, message):
        self.events.append(("notice", message))


def test_pull_files_reports_progress(adb: AdbT, monkeypatch, tmp_path):
    async def pull(source, target):
        del source, target

    monkeypatch.setattr(adb, "pull", pull)
    recorder = Recorder()
    files = [fd("a", size=3), fd("b", size=4), fd("d", type=FileType.DIRECTORY)]
    asyncio.run(pull_files(adb, tmp_path, files, streams=2, progress=recorder))

    assert recorder.events[0] == ("start", 2, 7, 2)
    assert recorder.events[-1] == ("close",)
    finished = [event for event in recorder.events if event[0] == "finished"]
    assert sum(len(event[2]) for event in finished) == 2
    assert sum(event[3] for event in finished) == 7
    assert len([e for e in recorder.events if e[0] == "started"]) == len(finished)


def test_progress_closes_on_failure(adb: AdbT, monkeypatch, tmp_path):
    async def pull(sources, target):
        del sources, target
        raise RuntimeError("boom")

    monkeypatch.setattr(adb, "pull", pull)
    recorder = Recorder()
    with pytest.raises(ExceptionGroup):
        asyncio.run(pull_files(adb, tmp_path, [fd("a")], progress=recorder))
    assert recorder.events[-1] == ("close",)


def test_rich_progress_without_terminal_prints_plain_lines():
    out = io.StringIO()
    progress = RichProgress(Console(file=out, force_terminal=False, width=200))
    progress.start(2, 2048, 1)
    progress.batch_started(0, ["/a/one"])
    progress.batch_finished(0, ["/a/one"], 1024)
    progress.close()
    text = out.getvalue()
    assert "\x1b" not in text
    assert "0 copied, 2 remaining of 2 files" in text
    assert "1 copied, 1 remaining of 2 files · 1.0 KB of 2.0 KB" in text


def test_rich_progress_shows_speed():
    out = io.StringIO()
    now = [0.0]
    progress = RichProgress(
        Console(file=out, force_terminal=False, width=200), clock=lambda: now[0]
    )
    progress.start(1, 4 * 1024**2, 1)
    now[0] = 2.0
    progress.batch_finished(0, ["/a/one"], 4 * 1024**2)
    assert (
        "4.0 MB of 4.0 MB · 2.0 MB/s · elapsed 0:02 · remaining 0:00" in out.getvalue()
    )


def test_rich_progress_estimates_remaining_time():
    out = io.StringIO()
    now = [0.0]
    progress = RichProgress(
        Console(file=out, force_terminal=False, width=200), clock=lambda: now[0]
    )
    progress.start(2, 2048, 1)
    assert "remaining --:--" in out.getvalue()
    now[0] = 10.0
    progress.batch_finished(0, ["/a/one"], 1024)
    assert "elapsed 0:10 · remaining 0:10" in out.getvalue()


def test_format_duration():
    assert format_duration(None) == "--:--"
    assert format_duration(75) == "1:15"
    assert format_duration(3725) == "1:02:05"


def test_rich_progress_notice_shown_in_live_display():
    out = io.StringIO()
    progress = RichProgress(Console(file=out, force_terminal=True, width=100))
    progress.start(1, 10, 1)
    progress.notice("Stopping: waiting")
    progress.close()
    assert "Stopping: waiting" in out.getvalue()


def test_rich_progress_speed_uses_only_last_ten_batches():
    out = io.StringIO()
    now = [0.0]
    progress = RichProgress(
        Console(file=out, force_terminal=False, width=500), clock=lambda: now[0]
    )
    mb = 1024**2
    progress.start(20, 20 * mb, 1)
    # Ten slow batches (1 MB/s), then ten fast ones (10 MB/s).
    for _ in range(10):
        now[0] += 1.0
        progress.batch_finished(0, ["/a"], mb)
    for _ in range(10):
        now[0] += 0.1
        progress.batch_finished(0, ["/a"], mb)
    assert "10.0 MB/s" in out.getvalue().splitlines()[-1]


def test_rich_progress_remaining_follows_recent_speed():
    out = io.StringIO()
    now = [0.0]
    progress = RichProgress(
        Console(file=out, force_terminal=False, width=500), clock=lambda: now[0]
    )
    mb = 1024**2
    progress.start(30, 30 * mb, 1)
    for _ in range(10):
        now[0] += 1.0
        progress.batch_finished(0, ["/a"], mb)
    for _ in range(10):
        now[0] += 0.1
        progress.batch_finished(0, ["/a"], mb)
    # 10 MB left at 10 MB/s recent speed -> 1 s (a whole-run average would say 5 s).
    assert "remaining 0:01" in out.getvalue().splitlines()[-1]


def test_rich_progress_prints_summary_on_close():
    out = io.StringIO()
    now = [0.0]
    progress = RichProgress(
        Console(file=out, force_terminal=False, width=500), clock=lambda: now[0]
    )
    progress.start(2, 8 * 1024**2, 1)
    now[0] = 4.0
    progress.batch_finished(0, ["/a", "/b"], 8 * 1024**2)
    progress.close()
    progress.close()
    lines = out.getvalue().splitlines()
    assert lines[-1] == "Done: 2 files, 8.0 MB copied in 0:04 · average 2.0 MB/s"
    assert sum(line.startswith("Done:") for line in lines) == 1


def test_rich_progress_terminal_shows_stream_lines_and_total():
    out = io.StringIO()
    progress = RichProgress(Console(file=out, force_terminal=True, width=100))
    progress.start(3, 3000, 2)
    progress.batch_started(0, ["/a/one.txt", "/a/two.txt"])
    progress.batch_started(1, ["/a/three.txt"])
    progress.close()
    text = out.getvalue()
    assert "[1] one.txt (+1 more)" in text
    assert "[2] three.txt" in text
    assert "0 copied, 3 remaining of 3 files" in text
