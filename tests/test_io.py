import asyncio
import subprocess
import sys
import textwrap
import threading
from pathlib import Path

import pytest

from adbclone.core import FileDetail, FileType
from adbclone.io import Adb, _own_process_group, local_files, local_files_for


def test_adb_files(monkeypatch):
    """Test the adb_files function with a mocked subprocess.run."""

    # Mock the subprocess.run to return a predefined output
    class MockCompletedProcess:
        def __init__(self, stdout):
            self.stdout = stdout

    output = textwrap.dedent("""\
        0:100:1797085730:regular empty file:/foo/bar/A.txt
        1:100:1797085731:regular file:/foo/bar/B.txt
        2:100:1797085732:regular file:/foo/bar/C.txt
        4096:100:1797085733:directory:/foo/bar/dir
        """)

    def mock_run(*args, **kwargs):
        return MockCompletedProcess(stdout=output)

    monkeypatch.setattr(subprocess, "run", mock_run)
    adb = Adb()
    res = asyncio.run(adb.list_files("/foo/bar"))

    assert res == {
        "A.txt": FileDetail("A.txt", 0, 100, 1797085730, type=FileType.FILE),
        "B.txt": FileDetail("B.txt", 1, 100, 1797085731, type=FileType.FILE),
        "C.txt": FileDetail("C.txt", 2, 100, 1797085732, type=FileType.FILE),
        "dir": FileDetail("dir", 4096, 100, 1797085733, type=FileType.DIRECTORY),
    }


def test_local_files(tmp_path):
    """Test the local_files function."""

    # Create some test files in the temporary directory
    file1 = tmp_path / "file1.txt"
    file1.write_text("Hello, World!")
    file2 = tmp_path / "file2.txt"
    file2.write_text("Another file.")

    res = asyncio.run(local_files(tmp_path))

    def fd(file):
        stat = file.stat()
        return FileDetail(
            name=file.relative_to(tmp_path).as_posix(),
            size=stat.st_size,
            creation_time=int(stat.st_ctime),
            modified_time=int(stat.st_mtime),
            type=FileType.FILE,
        )

    assert res == {
        "file1.txt": fd(file1),
        "file2.txt": fd(file2),
    }


def test_local_files_for_only_stats_requested_names(tmp_path):
    (tmp_path / "a.txt").write_text("a")
    (tmp_path / "other.txt").write_text("other")
    (tmp_path / "sub").mkdir()

    res = asyncio.run(local_files_for(tmp_path, [".", "a.txt", "sub", "missing"]))

    assert set(res) == {".", "a.txt", "sub"}
    assert res["a.txt"].type == FileType.FILE
    assert res["sub"].type == FileType.DIRECTORY
    assert res["."].type == FileType.DIRECTORY


def test_scans_run_concurrently(monkeypatch, tmp_path):
    adb = Adb()
    adb_started = threading.Event()
    local_started = threading.Event()
    original_rglob = Path.rglob

    def mock_run(*args, **kwargs):
        adb_started.set()
        if not local_started.wait(timeout=5):
            raise TimeoutError("local scan did not start while adb was running")
        return subprocess.CompletedProcess(args[0], 0, stdout="", stderr="")

    def blocking_rglob(path, *args, **kwargs):
        local_started.set()
        if not adb_started.wait(timeout=5):
            raise TimeoutError("adb scan did not start while local scan was running")
        return original_rglob(path, *args, **kwargs)

    monkeypatch.setattr(subprocess, "run", mock_run)
    monkeypatch.setattr(Path, "rglob", blocking_rglob)

    async def scan():
        return await asyncio.gather(adb.list_files("/foo/bar"), local_files(tmp_path))

    assert asyncio.run(scan()) == [{}, {}]


def test_adb_failure_propagates(monkeypatch):
    def mock_run(*args, **kwargs):
        raise subprocess.CalledProcessError(1, args[0], stderr="adb failed")

    adb = Adb()
    monkeypatch.setattr(subprocess, "run", mock_run)
    with pytest.raises(subprocess.CalledProcessError, match="returned non-zero"):
        asyncio.run(adb.list_files("/foo/bar"))


def test_local_missing_dir_is_ok(tmp_path):
    asyncio.run(local_files(tmp_path / "missing"))


def test_device_selection_precedes_subcommand(monkeypatch, tmp_path):
    commands = []

    class Process:
        returncode = 0

        async def communicate(self):
            return b"", b""

    async def create_process(*args, **kwargs):
        commands.append(args)
        return Process()

    def mock_run(args, **kwargs):
        commands.append(tuple(args))
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", create_process)
    monkeypatch.setattr(subprocess, "run", mock_run)
    adb = Adb(device=("-s", "emulator-5554"))
    asyncio.run(adb.copy(["/a"], tmp_path))
    asyncio.run(adb.list_files("/a"))

    assert commands[0][:5] == ("adb", "-s", "emulator-5554", "pull", "-a")
    assert commands[1][:4] == ("adb", "-s", "emulator-5554", "shell")


@pytest.mark.parametrize("returncode", [0, 1])
def test_copy_adb_files(monkeypatch, tmp_path, returncode):
    adb = Adb()
    calls = []

    class Process:
        def __init__(self, returncode):
            self.returncode = returncode

        async def communicate(self):
            return b"output", b"error"

    process = Process(returncode)

    async def create_process(*args, **kwargs):
        calls.append((args, kwargs))
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", create_process)
    target = tmp_path / "nested" / "dir"
    sources = ["/sdcard/file name", "/sdcard/other"]
    if returncode:
        with pytest.raises(subprocess.CalledProcessError) as exc:
            asyncio.run(adb.copy(sources, target))
        assert exc.value.stderr == b"error"
    else:
        asyncio.run(adb.copy(sources, target))
    assert target.is_dir()
    assert calls == [
        (
            ("adb", "pull", "-a", *sources, str(target)),
            {
                "stdout": asyncio.subprocess.PIPE,
                "stderr": asyncio.subprocess.PIPE,
                **_own_process_group(),
            },
        )
    ]


def test_copy_adb_files_cancellation_terminates_process(monkeypatch, tmp_path):
    class Process:
        returncode = None
        killed = False

        async def communicate(self):
            if not self.killed:
                await asyncio.Event().wait()
            return b"", b""

        def kill(self):
            self.killed = True
            self.returncode = -1

    process = Process()
    started = asyncio.Event()

    async def create_process(*args, **kwargs):
        started.set()
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", create_process)
    adb = Adb()

    async def cancel_copy():
        task = asyncio.create_task(adb.copy(["/source/file"], tmp_path / "dir"))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(cancel_copy())
    assert process.killed


def test_copy_adb_files_with_real_subprocess(monkeypatch, tmp_path):
    adb = Adb()
    create_process = asyncio.create_subprocess_exec

    async def fake_adb(*args, **kwargs):
        assert args[:4] == ("adb", "pull", "-a", "/source/file")
        assert len(args) == 5
        return await create_process(
            sys.executable,
            "-c",
            "from pathlib import Path; import sys; "
            "(Path(sys.argv[1]) / 'file').write_text('copied')",
            args[4],
            **kwargs,
        )

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_adb)
    target = tmp_path / "nested" / "dir"
    asyncio.run(adb.copy(["/source/file"], target))
    assert (target / "file").read_text() == "copied"
