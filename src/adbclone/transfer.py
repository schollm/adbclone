import asyncio
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from adbclone.core import FileDetail, files_to_copy
from adbclone.io import AdbT, local_files_for
from adbclone.progress import NullProgress, Progress


async def copy(
    adb: AdbT,
    source: str,
    target: Path,
    progress: Progress | None = None,
    stop: asyncio.Event | None = None,
    grace: float = 15.0,
):
    """Copy all files from a source to a target, preserving timestamps and modes."""
    if not source:
        raise ValueError("source must not be empty")
    if not target:
        raise ValueError("target must not be empty")

    source_files = await adb.list_files(source)
    destination_files = await local_files_for(target, source_files)
    files = list(files_to_copy(source_files, destination_files))
    print(
        f"Will copy {len(files)} files out of {len(source_files)} from {source} to {target}"
    )
    await copy_files(
        adb, source, target, files, progress=progress, stop=stop, grace=grace
    )


async def copy_files(
    adb: AdbT,
    source: str,
    target: Path,
    files: Iterable[FileDetail],
    streams: int = 3,
    max_size: int = 20_000_000,
    max_files: int = 100,
    max_chars: int = 30_000,
    progress: Progress | None = None,
    stop: asyncio.Event | None = None,
    grace: float = 15.0,
) -> None:
    """Copy relative file names from an adb directory using bounded parallelism.

    When ``stop`` is set, no new batches start and running ones get ``grace``
    seconds to finish before being cancelled. ``Interrupted`` is raised if any
    batch was left uncopied.
    """
    stop = stop or asyncio.Event()
    finished: list[Batch] = []
    if streams < 1:
        raise ValueError("streams must be at least 1")
    if not source:
        raise ValueError("source must not be empty")
    resolved_target = target.resolve()
    prefix = source.rstrip("/")

    # Validate every name before touching the filesystem or the device.
    directories: list[Path] = []
    groups: dict[Path, list[tuple[str, int]]] = {}
    for file_detail in files:
        destination = (resolved_target / file_detail.name).resolve()
        is_directory = file_detail.is_directory()
        # A directory entry such as "." may be the target itself; a file may not.
        if not destination.is_relative_to(resolved_target) or (
            destination == resolved_target and not is_directory
        ):
            raise ValueError(f"invalid relative file name: {file_detail.name!r}")
        if is_directory:
            directories.append(destination)
        else:
            groups.setdefault(destination.parent, []).append(
                (f"{prefix}/{file_detail.name}", file_detail.size)
            )

    for directory in directories:
        await asyncio.to_thread(directory.mkdir, parents=True, exist_ok=True)

    batches = _plan_batches(groups, streams, max_size, max_files, max_chars)
    pending = iter(enumerate(batches))
    workers = min(streams, len(batches))
    progress = progress or NullProgress()
    progress.start(
        sum(len(batch.remotes) for batch in batches),
        sum(batch.size for batch in batches),
        workers,
    )

    async def worker(stream: int) -> None:
        for _, batch in pending:
            if stop.is_set():
                return
            progress.batch_started(stream, batch.remotes)
            await adb.copy(batch.remotes, batch.directory)
            progress.batch_finished(stream, batch.remotes, batch.size)
            finished.append(batch)

    async def start_grace_period(timeout: asyncio.Timeout) -> None:
        await stop.wait()
        progress.notice(
            f"Stopping: waiting up to {grace:.0f}s for running transfers "
            "(Ctrl+C again to abort)"
        )
        timeout.reschedule(asyncio.get_running_loop().time() + grace)

    try:
        async with asyncio.timeout(None) as timeout:
            watcher = asyncio.create_task(start_grace_period(timeout))
            try:
                async with asyncio.TaskGroup() as group:
                    for stream in range(workers):
                        group.create_task(worker(stream))
            finally:
                watcher.cancel()
    except TimeoutError:
        raise Interrupted("running adb pull did not finish in time") from None
    finally:
        progress.close()
    if len(finished) < len(batches):
        raise Interrupted("stopped before all files were copied")


class Interrupted(Exception):
    """The transfer was stopped before all files were copied."""


@dataclass(frozen=True)
class Batch:
    """Files pulled with a single adb call into one local directory."""

    directory: Path
    remotes: list[str]
    size: int


def _plan_batches(
    groups: dict[Path, list[tuple[str, int]]],
    streams: int,
    max_size: int,
    max_files: int,
    max_chars: int,
) -> list[Batch]:
    """Split files into per-directory batches within the limits, using all streams."""
    batches: list[Batch] = []
    for directory, entries in groups.items():
        remotes: list[str] = []
        size = chars = 0
        for remote, file_size in entries:
            if remotes and (
                size + file_size > max_size
                or len(remotes) >= max_files
                or chars + len(remote) + 1 > max_chars
            ):
                batches.append(Batch(directory, remotes, size))
                remotes, size, chars = [], 0, 0
            remotes.append(remote)
            size += file_size
            chars += len(remote) + 1
        if remotes:
            batches.append(Batch(directory, remotes, size))

    # Halving a batch keeps it within the limits, so splitting is always safe.
    sizes = {
        remote: file_size
        for entries in groups.values()
        for remote, file_size in entries
    }
    while len(batches) < streams:
        index = max(
            range(len(batches)), key=lambda i: len(batches[i].remotes), default=None
        )
        if index is None or len(batches[index].remotes) < 2:
            break
        batch = batches[index]
        half = len(batch.remotes) // 2
        parts = (batch.remotes[:half], batch.remotes[half:])
        batches[index : index + 1] = [
            Batch(batch.directory, part, sum(sizes[remote] for remote in part))
            for part in parts
        ]
    return batches
