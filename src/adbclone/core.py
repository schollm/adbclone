import builtins
import datetime as dt
import enum
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Self

BASE_TIME = dt.datetime(1970, 1, 1, 0, 0, 0, tzinfo=dt.UTC)


class FileType(enum.Enum):
    FILE = "regular file"
    DIRECTORY = "directory"
    SYMLINK = "symlink"
    UNKNOWN = "unknown"


@dataclass
class FileDetail:
    name: str
    size: int
    creation_time: int
    modified_time: int
    type: FileType

    @property
    def item(self) -> tuple[str, Self]:
        """Return a tuple of the file name and the FileDetail instance."""
        return self.name, self

    @property
    def dict(self) -> builtins.dict[str, Self]:
        """Return a dictionary representation of the FileDetail instance."""
        return {self.name: self}

    def is_directory(self) -> bool:
        """Check if the file is a directory.

        :return: True if the file is a directory, False otherwise.
        """
        return self.type == FileType.DIRECTORY

    def is_candidate_for_copy(self, other: Self) -> bool:
        """Determine if this file is a candidate for copying based on size and modified time.

        :param other: The FileDetail of the destination file.
        :return: True if the file should be copied, False otherwise.
        """
        if self.is_directory() and other.is_directory():
            return False
        return (
            self.size != other.size
            or self.type != other.type
            or self.modified_time > other.modified_time
        )


def files_to_copy(
    source_files: Mapping[str, FileDetail],
    destination_files: Mapping[str, FileDetail],
) -> Iterable[FileDetail]:
    """Determine which files need to be copied from source to destination.

    :param source_files: A mapping of file names to their details in the source.
    :param destination_files: A mapping of file names to their details in the destination.
    :return: An iterable of FileDetail instances that need to be copied.
    """
    yield from (
        source_details
        for file_name, source_details in source_files.items()
        if (dest_details := destination_files.get(file_name)) is None
        or (source_details.is_candidate_for_copy(dest_details))
    )
