import asyncio
import subprocess
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path, PurePath
from typing import Any, Protocol

from adbclone.core import FileDetail, FileType


def _own_process_group() -> dict[str, Any]:
    """Keep a child from receiving the terminal's Ctrl+C so it can finish cleanly."""
    if sys.platform == "win32":
        return {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
    return {"start_new_session": True}


class AdbT(Protocol):
    adb: tuple[str, ...]
    cwd: str

    async def copy(self, sources: Iterable[str], target: Path) -> None:
        """Copy one device file, preserving its timestamp and mode."""

    async def list_files(self, location: str | None = None) -> Mapping[str, FileDetail]:
        """Get a mapping of file names to their details from an adb location."""


class Adb:
    adb: tuple[str, ...]
    cwd: str

    def __init__(self, *, cwd: str, adb_path: str = "adb", device: Sequence[str] = ()):
        """Create an adb wrapper.

        :param adb_path: The adb executable.
        :param device: Device selection options placed before the subcommand,
            e.g. ``("-s", "SERIAL")``, ``("-t", "ID")``, ``("-d",)`` or ``("-e",)``.
        """
        self.adb = (adb_path, *device)
        self.cwd = cwd

    async def copy(self, sources: Iterable[str], target: Path) -> None:
        """Copy one device file, preserving its timestamp and mode."""
        command = [
            *self.adb,
            "pull",
            "-a",
            *(f"{self.cwd}/{source}" for source in sources),
            str(target),
        ]
        target.mkdir(parents=True, exist_ok=True)
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            **_own_process_group(),
        )
        try:
            stdout, stderr = await process.communicate()
        except asyncio.CancelledError:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.communicate()
            raise
        return_code = process.returncode
        if return_code is None:
            raise RuntimeError("adb pull did not exit after communication completed")
        if return_code != 0:
            raise subprocess.CalledProcessError(
                return_code, command, output=stdout, stderr=stderr
            )

    async def list_files(self, location: str | None = None) -> Mapping[str, FileDetail]:
        """Get a mapping of file names to their details from an adb location.

        :param location: The adb location to inspect.
        :return: A mapping of file names to their details.
        """
        if location is None:
            location = self.cwd

        result = await asyncio.to_thread(
            subprocess.run,
            [
                *self.adb,
                "shell",
                "find",
                location,
                "-print0",
                "|",
                "xargs",
                "-0",
                "stat",
                "-c",
                "%s:%W:%Y:%F:%N",
            ],
            capture_output=True,
            text=True,
            check=True,
        )

        files: dict[str, FileDetail] = {}
        for line in result.stdout.splitlines():
            fs_str, birth_str, mtime_str, file_type_str, file_name = str(line).split(
                ":", maxsplit=4
            )
            name = PurePath(file_name).relative_to(location).as_posix()
            files |= FileDetail(
                name=name,
                size=int(fs_str),
                creation_time=int(birth_str) if birth_str.isdigit() else int(mtime_str),
                modified_time=int(mtime_str),
                type=(
                    FileType.FILE
                    if file_type_str.startswith("regular")
                    else FileType.DIRECTORY
                    if file_type_str.startswith("directory")
                    else FileType.SYMLINK
                    if file_type_str.startswith("sym")
                    else FileType.UNKNOWN
                ),
            ).dict

        return files


async def local_files(location: Path) -> Mapping[str, FileDetail]:
    """Get a mapping of file names to their details from a local directory.

    :param location: The local directory to inspect.
    :return: A mapping of file names to their details.
    """
    return await asyncio.to_thread(_local_files, location)


async def local_files_for(
    location: Path, names: Iterable[str]
) -> Mapping[str, FileDetail]:
    """Get details for only the given relative names that exist in a local directory.

    :param location: The local directory to inspect.
    :param names: Relative POSIX names to look up.
    :return: A mapping of existing file names to their details.
    """
    return await asyncio.to_thread(_local_files_for, location, list(names))


def _local_files_for(location: Path, names: list[str]) -> Mapping[str, FileDetail]:
    details: dict[str, FileDetail] = {}
    for name in names:
        path = location / name
        try:
            stat = path.stat()
        except OSError:
            continue
        if path.is_file():
            file_type = FileType.FILE
        elif path.is_dir():
            file_type = FileType.DIRECTORY
        else:
            continue
        details[name] = FileDetail(
            name=name,
            size=stat.st_size,
            creation_time=int(stat.st_ctime),  # ty: ignore[deprecated]
            modified_time=int(stat.st_mtime),
            type=file_type,
        )
    return details


def _local_files(location: Path) -> Mapping[str, FileDetail]:

    def file_type_from_path(file: Path) -> FileType:
        if file.is_file():
            return FileType.FILE
        elif file.is_dir():
            return FileType.DIRECTORY
        elif file.is_symlink():
            return FileType.SYMLINK
        else:
            return FileType.UNKNOWN

    def file_detail_items() -> Iterable[tuple[str, FileDetail]]:
        for file in location.rglob("*"):
            if file.is_file() or file.is_dir():
                stat = file.stat()
                yield FileDetail(
                    name=file.relative_to(location).as_posix(),
                    size=stat.st_size,
                    creation_time=int(stat.st_ctime),  # ty: ignore[deprecated]
                    modified_time=int(stat.st_mtime),
                    type=file_type_from_path(file),
                ).item

    return dict(file_detail_items())
