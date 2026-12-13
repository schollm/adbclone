"""Progress reporting for file transfers."""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable, Sequence
from typing import Protocol

from rich.console import Console, Group
from rich.live import Live
from rich.text import Text

SPEED_WINDOW = 10

_UNITS = ("B", "KB", "MB", "GB", "TB")


def format_bytes(size: float) -> str:
    """Format a byte count using B, KB, MB, GB or TB (1024 based)."""
    value = float(size)
    for unit in _UNITS[:-1]:
        if value < 1024:
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} {_UNITS[-1]}"


def format_duration(seconds: float | None) -> str:
    """Format seconds as H:MM:SS or M:SS; None means unknown."""
    if seconds is None:
        return "--:--"
    total = round(seconds)
    hours, rest = divmod(total, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes}:{secs:02d}"


def describe_batch(remotes: Sequence[str]) -> str:
    """Describe a batch of remote files by its first file and the remainder."""
    if not remotes:
        return "idle"
    first = remotes[0].rsplit("/", 1)[-1]
    return first if len(remotes) == 1 else f"{first} (+{len(remotes) - 1} more)"


class Progress(Protocol):
    """Receives progress events from a running transfer."""

    def start(self, total_files: int, total_bytes: int, streams: int) -> None: ...

    def batch_started(self, stream: int, remotes: Sequence[str]) -> None: ...

    def batch_finished(
        self, stream: int, remotes: Sequence[str], size: int
    ) -> None: ...

    def close(self) -> None: ...

    def notice(self, message: str) -> None: ...


class NullProgress:
    """Progress implementation that reports nothing."""

    def notice(self, message: str) -> None:
        pass

    def start(self, total_files: int, total_bytes: int, streams: int) -> None:
        pass

    def batch_started(self, stream: int, remotes: Sequence[str]) -> None:
        pass

    def batch_finished(self, stream: int, remotes: Sequence[str], size: int) -> None:
        pass

    def close(self) -> None:
        pass


class RichProgress:
    """Shows one line per stream plus a total line, or plain lines without a terminal."""

    def __init__(
        self,
        console: Console | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._console = console or Console()
        self._clock = clock
        self._started_at = 0.0
        self._started = False
        # (time, size) per finished batch; the first entry is the start baseline.
        self._finishes: deque[tuple[float, int]] = deque(maxlen=SPEED_WINDOW + 1)
        self._live: Live | None = None
        self._lines: list[str] = []
        self._total_files = 0
        self._total_bytes = 0
        self._done_files = 0
        self._done_bytes = 0
        self._notice = ""

    def notice(self, message: str) -> None:
        self._notice = message
        if self._live is None:
            self._console.print(message)
        else:
            self._refresh()

    def start(self, total_files: int, total_bytes: int, streams: int) -> None:
        self._started_at = self._clock()
        self._started = True
        self._finishes.clear()
        self._finishes.append((self._started_at, 0))
        self._total_files = total_files
        self._total_bytes = total_bytes
        self._lines = [describe_batch([])] * streams
        if self._console.is_terminal:
            self._live = Live(self._render(), console=self._console, auto_refresh=False)
            self._live.start()
        else:
            self._console.print(self._total_line())

    def batch_started(self, stream: int, remotes: Sequence[str]) -> None:
        self._lines[stream] = describe_batch(remotes)
        self._refresh()

    def batch_finished(self, stream: int, remotes: Sequence[str], size: int) -> None:
        self._done_files += len(remotes)
        self._done_bytes += size
        self._finishes.append((self._clock(), size))
        self._lines[stream] = describe_batch([])
        if self._live is None:
            self._console.print(self._total_line())
        else:
            self._refresh()

    def close(self) -> None:
        if self._live is not None:
            self._live.update(self._render(), refresh=True)
            self._live.stop()
            self._live = None
        if self._started:
            self._started = False
            self._console.print(self._summary())

    def _summary(self) -> str:
        elapsed = self._elapsed()
        average = self._done_bytes / elapsed / 1024**2 if elapsed > 0 else 0.0
        return (
            f"Done: {self._done_files} files, {format_bytes(self._done_bytes)} copied"
            f" in {format_duration(elapsed)} · average {average:.1f} MB/s"
        )

    def _refresh(self) -> None:
        if self._live is not None:
            self._live.update(self._render(), refresh=True)

    def _total_line(self) -> str:
        remaining = self._total_files - self._done_files
        return (
            f"{self._done_files} copied, {remaining} remaining of {self._total_files} files"
            f" · {format_bytes(self._done_bytes)} of {format_bytes(self._total_bytes)}"
            f" · {self._speed():.1f} MB/s"
            f" · elapsed {format_duration(self._elapsed())}"
            f" · remaining {format_duration(self._remaining())}"
        )

    def _elapsed(self) -> float:
        return max(self._clock() - self._started_at, 0.0)

    def _remaining(self) -> float | None:
        """Estimate the time left from the recent speed (bytes), or files if no sizes."""
        if self._total_files and self._done_files >= self._total_files:
            return 0.0
        if self._total_bytes:
            speed = self._speed() * 1024**2
            if speed <= 0:
                return None
            return (self._total_bytes - self._done_bytes) / speed
        if self._done_files <= 0 or self._elapsed() <= 0:
            return None
        return (
            self._elapsed() * (self._total_files - self._done_files) / self._done_files
        )

    def _speed(self) -> float:
        """Average speed over the last SPEED_WINDOW finished batches."""
        if len(self._finishes) < 2:
            return 0.0
        span = self._finishes[-1][0] - self._finishes[0][0]
        if span <= 0:
            return 0.0
        copied = sum(size for _, size in list(self._finishes)[1:])
        return copied / span / 1024**2

    def _render(self) -> Group:
        lines = [
            Text(f"[{index + 1}] {line}", overflow="ellipsis", no_wrap=True)
            for index, line in enumerate(self._lines)
        ]
        lines.append(Text(self._total_line(), style="bold", no_wrap=True))
        if self._notice:
            lines.append(Text(self._notice, style="bold yellow", no_wrap=True))
        return Group(*lines)
