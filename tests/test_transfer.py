import asyncio
import os
from collections.abc import Iterable
from pathlib import Path

import pytest
from pytest import MonkeyPatch

from adbclone.core import FileDetail, FileType, files_to_copy
from adbclone.io import AdbT
from adbclone.transfer import Interrupted, pull_files


def test_stop_lets_running_batch_finish_and_skips_the_rest(
    adb: AdbT, tmp_path: Path, monkeypatch: MonkeyPatch
):
    copied = []

    async def run():
        stop = asyncio.Event()

        async def pull(sources, target):
            stop.set()
            await asyncio.sleep(0.05)
            copied.extend(sources)

        monkeypatch.setattr(adb, "pull", pull)
        await pull_files(
            adb,
            tmp_path,
            [fd(f"d{i}/f") for i in range(4)],
            streams=1,
            stop=stop,
            grace=5,
        )

    with pytest.raises(Interrupted):
        asyncio.run(run())
    assert copied == ["d0/f"]


def test_stop_cancels_batch_after_grace_period(
    adb: AdbT, tmp_path: Path, monkeypatch: MonkeyPatch
):
    cancelled = []

    async def run():
        stop = asyncio.Event()

        async def pull(sources, target):
            stop.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.append(sources)
                raise

        monkeypatch.setattr(adb, "pull", pull)
        await pull_files(
            adb, tmp_path, [fd("a"), fd("d/b")], streams=1, stop=stop, grace=0.1
        )

    with pytest.raises(Interrupted, match="did not finish"):
        asyncio.run(run())
    assert len(cancelled) == 1


def test_stop_not_set_completes_normally(
    adb: AdbT, tmp_path: Path, monkeypatch: MonkeyPatch
):
    async def pull(sources, target):
        pass

    monkeypatch.setattr(adb, "pull", pull)
    asyncio.run(pull_files(adb, tmp_path, [fd("a")], stop=asyncio.Event()))


def fd(
    name: str,
    size: int = 1,
    modified_time: int = 1,
    creation_time: int = 1,
    type: FileType = FileType.FILE,
) -> FileDetail:
    return FileDetail(
        name=name,
        size=size,
        modified_time=modified_time,
        creation_time=creation_time,
        type=type,
    )


@pytest.mark.parametrize("streams", [1, 3, 5])
def test_pull_files_limits_concurrency(
    adb: AdbT, monkeypatch: MonkeyPatch, tmp_path: Path, streams
):
    active = 0
    peak = 0
    started = asyncio.Event()
    copied = []
    sources = dict(fd(f"file {i}.txt").item for i in range(8))

    async def pull(source: list[str], target: Path):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == streams:
            started.set()
        await asyncio.wait_for(started.wait(), timeout=1)
        copied.extend((source1, target) for source1 in source)
        active -= 1

    monkeypatch.setattr(adb, "pull", pull)
    asyncio.run(pull_files(adb, tmp_path, files_to_copy(sources, {}), streams))

    assert peak == streams
    assert set(copied) == {(name, tmp_path) for name in sources}


def test_default_concurrency_and_nested_names(
    adb: AdbT, tmp_path: Path, monkeypatch: MonkeyPatch
):
    active = 0
    started = asyncio.Event()
    paths = []

    async def pull(sources, target):
        nonlocal active
        active += 1
        paths.extend((source1, target) for source1 in sources)
        if active == 3:
            started.set()
        await asyncio.wait_for(started.wait(), timeout=2)
        active -= 1

    monkeypatch.setattr(adb, "pull", pull)
    asyncio.run(
        pull_files(
            adb,
            tmp_path,
            (fd(name=f"dir/{i}") for i in range(3)),
        )
    )
    assert set(paths) == {(f"dir/{i}", tmp_path / "dir") for i in range(3)}


@pytest.mark.parametrize("streams", [0, -1])
def test_invalid_stream_count(adb: AdbT, tmp_path: Path, streams: int):
    with pytest.raises(ValueError, match="streams"):
        asyncio.run(pull_files(adb, tmp_path, [], streams))


@pytest.mark.parametrize("name", ["", ".", "../file", "/file"])
def test_invalid_file_name(adb: AdbT, tmp_path: Path, name: str):
    with pytest.raises(ValueError, match="invalid relative file name"):
        asyncio.run(pull_files(adb, tmp_path, [fd(name)]))


@pytest.mark.skipif(os.name != "nt", reason="Windows-specific test")
@pytest.mark.parametrize("name", ["C:/file", r"..\file"])
def test_invalid_file_name_windows_only(adb: AdbT, tmp_path: Path, name: str):
    with pytest.raises(ValueError, match="invalid relative file name"):
        asyncio.run(pull_files(adb, tmp_path, [fd(name)]))


def test_invalid_name_prevents_any_pull(
    adb: AdbT, tmp_path: Path, monkeypatch: MonkeyPatch
):
    async def pull(sources, target):
        del sources, target
        pytest.fail("nothing should be copied when any name is invalid")

    monkeypatch.setattr(adb, "pull", pull)
    with pytest.raises(ValueError):
        asyncio.run(pull_files(adb, tmp_path, [fd("ok"), fd("../bad")]))


def test_failure_cancels_other_workers(
    adb: AdbT, tmp_path: Path, monkeypatch: MonkeyPatch
):
    started = asyncio.Event()
    cancelled = []

    async def pull(sources: Iterable[str], target):
        if next(iter(sources), "") == "bad":
            await started.wait()
            raise RuntimeError("pull failed")
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(target)

    monkeypatch.setattr(adb, "pull", pull)
    with pytest.raises(ExceptionGroup) as exc:
        asyncio.run(
            asyncio.wait_for(
                pull_files(
                    adb,
                    tmp_path,
                    [fd(name="bad"), fd(name="other")],
                    streams=2,
                    max_files=1,
                ),
                timeout=0.5,
            ),
        )
    assert isinstance(exc.value.exceptions[0], RuntimeError)
    assert cancelled == [tmp_path]


def test_dot_directory_creates_target(
    adb: AdbT, tmp_path: Path, monkeypatch: MonkeyPatch
):
    async def pull(sources, target):
        pytest.fail("no files should be copied")

    monkeypatch.setattr(adb, "pull", pull)
    target = tmp_path / "new"
    asyncio.run(pull_files(adb, target, [fd(".", type=FileType.DIRECTORY)]))
    assert target.is_dir()


def test_empty_input_does_not_pull(adb: AdbT, tmp_path: Path, monkeypatch: MonkeyPatch):
    async def pull(sources, target):
        pytest.fail("no files should be copied")

    monkeypatch.setattr(adb, "pull", pull)
    asyncio.run(pull_files(adb, tmp_path, iter(())))
