import pytest

from adbclone.core import FileDetail, FileType


class DummyAdb:
    def __init__(self):
        self.copied = []

    async def copy(self, sources, target):
        self.copied.append((sources, target))

    @staticmethod
    async def list_files(location: str) -> dict[str, FileDetail]:
        """Get a mapping of file names to their details from an adb location."""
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
