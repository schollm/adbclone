import pytest

from adbclone.core import FileDetail, FileType
from adbclone.io import AdbT


class DummyAdb(AdbT):
    adb: tuple[str, ...]
    cwd: str

    def __init__(self):
        self.copied = []
        self.adb = ("adb",)
        self.cwd = "/dummy"

    async def pull(self, sources, target):
        self.copied.append((sources, target))

    async def list_files(self, location: str | None = None) -> dict[str, FileDetail]:
        """Get a mapping of file names to their details from an adb location."""
        location = location or self.cwd
        return {
            f"{location}/file.txt": FileDetail(
                name=f"{location}/file.txt",
                size=1,
                modified_time=1,
                creation_time=1,
                type=FileType.FILE,
            )
        }


@pytest.fixture
def adb() -> DummyAdb:
    return DummyAdb()
