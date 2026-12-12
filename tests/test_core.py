import pytest

from adbclone.core import FileDetail, FileType, files_to_copy


@pytest.mark.parametrize(
    "sources,dests,expected",
    [
        ({}, {}, []),
        (
            FileDetail(
                name="file1.txt",
                size=100,
                modified_time=1000,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            {},
            ["file1.txt"],
        ),
        (
            FileDetail(
                name="file2.txt",
                size=100,
                modified_time=1000,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            FileDetail(
                name="file2.txt",
                size=100,
                modified_time=1000,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            [],
        ),
        (
            FileDetail(
                name="file3.txt",
                size=100,
                modified_time=1000,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            FileDetail(
                name="file3.txt",
                size=101,
                modified_time=1000,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            ["file3.txt"],
        ),
        (
            FileDetail(
                name="file4.txt",
                size=100,
                modified_time=1001,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            FileDetail(
                name="file4.txt",
                size=100,
                modified_time=1000,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            ["file4.txt"],
        ),
        (
            FileDetail(
                name="file5.txt",
                size=100,
                modified_time=1000,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            FileDetail(
                name="file5.txt",
                size=100,
                modified_time=1001,
                creation_time=500,
                type=FileType.FILE,
            ).dict,
            [],
        ),
    ],
)
def test_files_top_copy(sources, dests, expected):
    res = files_to_copy(sources, dests)
    fq_expected = [sources[name] for name in expected]
    assert list(res) == fq_expected
