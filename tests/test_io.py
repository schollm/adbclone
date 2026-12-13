import asyncio
import subprocess
import sys
import textwrap
import threading
from pathlib import Path

import pytest

from adbclone.core import FileDetail, FileType
from adbclone.io import Adb, AdbT, _own_process_group, local_files, local_files_for


@pytest.fixture
def real_adb() -> Adb:
    """Return a real Adb instance for testing."""
    return Adb(cwd="/foo/bar", device=("-s", "test-123"))


def test_adb_files(real_adb: AdbT, monkeypatch):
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
    res = asyncio.run(real_adb.list_files())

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


def test_local_files_for_only_stats_requested_names(tmp_path: Path):
    (tmp_path / "a.txt").write_text("a")
    (tmp_path / "other.txt").write_text("other")
    (tmp_path / "sub").mkdir()

    res = asyncio.run(local_files_for(tmp_path, [".", "a.txt", "sub", "missing"]))

    assert set(res) == {".", "a.txt", "sub"}
    assert res["a.txt"].type == FileType.FILE
    assert res["sub"].type == FileType.DIRECTORY
    assert res["."].type == FileType.DIRECTORY


def test_scans_run_concurrently(real_adb: AdbT, monkeypatch, tmp_path):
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
        return await asyncio.gather(
            real_adb.list_files("/foo/bar"), local_files(tmp_path)
        )

    assert asyncio.run(scan()) == [{}, {}]


def test_adb_failure_propagates(real_adb: AdbT, monkeypatch: pytest.MonkeyPatch):
    def mock_run(*args, **kwargs):
        raise subprocess.CalledProcessError(1, args[0], stderr="adb failed")

    monkeypatch.setattr(subprocess, "run", mock_run)
    with pytest.raises(subprocess.CalledProcessError, match="returned non-zero"):
        asyncio.run(real_adb.list_files("/foo/bar"))


def test_local_missing_dir_is_ok(tmp_path):
    asyncio.run(local_files(tmp_path / "missing"))


def test_device_selection_precedes_subcommand(
    real_adb: AdbT, monkeypatch: pytest.MonkeyPatch, tmp_path
):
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

    asyncio.run(real_adb.pull(["."], tmp_path))
    asyncio.run(real_adb.list_files())

    assert commands[0][:5] == (*real_adb.adb, "pull", "-a")
    assert commands[1][:4] == (*real_adb.adb, "shell")


@pytest.mark.parametrize("returncode", [0, 1])
def test_pull_adb_files(
    real_adb: AdbT, tmp_path, returncode: int, monkeypatch: pytest.MonkeyPatch
):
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
    sources = ["file name", "other"]
    if returncode:
        with pytest.raises(subprocess.CalledProcessError) as exc:
            asyncio.run(real_adb.pull(sources, target))
        assert exc.value.stderr == b"error"
    else:
        asyncio.run(real_adb.pull(sources, target))
    assert target.is_dir()
    assert calls == [
        (
            (
                "adb",
                "-s",
                "test-123",
                "pull",
                "-a",
                *(f"{real_adb.cwd}/{source}" for source in sources),
                str(target),
            ),
            {
                "stdout": asyncio.subprocess.PIPE,
                "stderr": asyncio.subprocess.PIPE,
                **_own_process_group(),
            },
        )
    ]


def test_pull_adb_files_cancellation_terminates_process(
    real_adb: AdbT, monkeypatch, tmp_path
):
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

    async def cancel_pull():
        task = asyncio.create_task(real_adb.pull(["/source/file"], tmp_path / "dir"))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(cancel_pull())
    assert process.killed


def test_pull_adb_files_with_real_subprocess(real_adb: AdbT, monkeypatch, tmp_path):
    create_process = asyncio.create_subprocess_exec

    async def fake_adb(*args, **kwargs):
        assert args[:6] == (*real_adb.adb, "pull", "-a", "/foo/bar/file")
        assert len(args) == 7
        return await create_process(
            sys.executable,
            "-c",
            "from pathlib import Path; import sys; "
            "(Path(sys.argv[1]) / 'file').write_text('copied')",
            args[-1],
            **kwargs,
        )

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_adb)
    target = tmp_path / "nested" / "dir"
    asyncio.run(real_adb.pull(["file"], target))
    assert (target / "file").read_text() == "copied"
