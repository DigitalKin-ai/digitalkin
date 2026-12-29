"""DefaultFilesystem on disk: where the bytes live, and what a file name may reach.

The contract shared with the service runs in ``test_filesystem_backend_parity.py``. This file
covers what only the local strategy has: its directory. Each test reads the directory itself, so a
record that merely claims a path proves nothing.
"""

import contextlib
import logging
import tempfile
from pathlib import Path

import anyio
import pytest
from pydantic import BaseModel

from digitalkin.models.services.filesystem import FileType
from digitalkin.services.filesystem import DefaultFilesystem, FileFilter, UploadFileData
from digitalkin.services.filesystem.exceptions import FilesystemServiceError
from tests.services.storage.storage_backend import SdkLogTap

pytestmark = [pytest.mark.comp_services]


class StrictMeta(BaseModel, extra="forbid"):
    author: str


class Disk:
    """Reads what a local filesystem really holds on disk."""

    @staticmethod
    def upload(name: str, content: bytes = b"content") -> UploadFileData:
        return UploadFileData(content=content, name=name, type=FileType.DOCUMENT)

    @staticmethod
    def tree(root: str | Path) -> dict[str, bytes]:
        """Return every file under ``root`` as {relative posix path: bytes}."""
        base = Path(root)
        return {path.relative_to(base).as_posix(): path.read_bytes() for path in base.rglob("*") if path.is_file()}


@pytest.fixture
def filesystem(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> DefaultFilesystem:
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    return DefaultFilesystem("missions:m1", "setups:s1", "setup_versions:sv1")


@pytest.mark.security
class TestLogs:
    async def test_a_file_lost_by_a_batch_is_told_once_without_its_name_or_metadata(
        self, filesystem: DefaultFilesystem
    ) -> None:
        filesystem.config = {"metadata_model": StrictMeta}
        lost = UploadFileData(content=b"lost", name="pr1vate.txt", type=FileType.DOCUMENT, metadata={"ssn": "1-85-07"})
        kept = UploadFileData(content=b"ok", name="pr1vate2.txt", type=FileType.DOCUMENT, metadata={"author": "ada"})

        with SdkLogTap() as log:
            _records, uploaded, failed = await filesystem.upload_files([lost, kept])
            await filesystem.get_files(FileFilter(names=["pr1vate2.txt"]))

        assert (uploaded, failed) == (1, 1)
        assert log.messages(logging.WARNING) == [
            "File 1 of 2 not stored (no content type, 4 bytes): FilesystemServiceError"
        ]
        assert not [message for _level, message in log.entries if "pr1vate" in message or "1-85-07" in message]


@pytest.mark.regression
class TestBytesOnDisk:
    """A record's ``storage_uri`` is where its bytes are, before and after every change."""

    async def test_an_upload_writes_each_file_under_the_mission_directory(
        self, filesystem: DefaultFilesystem, tmp_path: Path
    ) -> None:
        records, _uploaded, _failed = await filesystem.upload_files([
            Disk.upload("a.txt", b"alpha"),
            Disk.upload("b.bin", b"\x00\x01beta"),
        ])

        assert Path(filesystem.temp_root).parent == tmp_path
        assert Disk.tree(filesystem.temp_root) == {"missions_m1/a.txt": b"alpha", "missions_m1/b.bin": b"\x00\x01beta"}
        assert [Path(record.storage_uri) for record in records] == [
            (Path(filesystem.temp_root) / "missions_m1" / "a.txt").resolve(),
            (Path(filesystem.temp_root) / "missions_m1" / "b.bin").resolve(),
        ]
        assert [record.file_url for record in records] == [record.storage_uri for record in records]
        assert [record.context for record in records] == ["missions:m1", "missions:m1"]

    async def test_a_content_update_rewrites_the_same_file_and_leaves_no_orphan(
        self, filesystem: DefaultFilesystem
    ) -> None:
        records, _uploaded, _failed = await filesystem.upload_files([
            Disk.upload("keep.txt", b"keep"),
            Disk.upload("a.txt", b"v1"),
        ])

        updated = await filesystem.update_file(records[1].id, content=b"version two")

        assert Disk.tree(filesystem.temp_root) == {"missions_m1/keep.txt": b"keep", "missions_m1/a.txt": b"version two"}
        assert (updated.storage_uri, updated.size_bytes) == (records[1].storage_uri, 11)

    async def test_a_rename_moves_the_bytes_and_both_urls(self, filesystem: DefaultFilesystem) -> None:
        records, _uploaded, _failed = await filesystem.upload_files([Disk.upload("a.txt", b"payload")])

        renamed = await filesystem.update_file(records[0].id, new_name="b.txt")
        rewritten = await filesystem.update_file(records[0].id, content=b"after the rename")

        expected = str((Path(filesystem.temp_root) / "missions_m1" / "b.txt").resolve())
        assert (renamed.storage_uri, renamed.file_url) == (expected, expected)
        assert (rewritten.storage_uri, rewritten.file_url) == (expected, expected)
        assert Disk.tree(filesystem.temp_root) == {"missions_m1/b.txt": b"after the rename"}

    async def test_a_soft_deletion_keeps_the_bytes_and_a_permanent_one_removes_them(
        self, filesystem: DefaultFilesystem
    ) -> None:
        await filesystem.upload_files([
            Disk.upload("soft.txt", b"s"),
            Disk.upload("hard.txt", b"h"),
            Disk.upload("keep.txt", b"k"),
        ])

        await filesystem.delete_files(FileFilter(names=["soft.txt"]))
        await filesystem.delete_files(FileFilter(names=["hard.txt"]), permanent=True)

        assert Disk.tree(filesystem.temp_root) == {"missions_m1/soft.txt": b"s", "missions_m1/keep.txt": b"k"}

    @pytest.mark.edge_case
    @pytest.mark.parametrize("permanent", [False, True], ids=["soft", "permanent"])
    async def test_a_file_reported_deleted_is_deleted_even_when_its_bytes_vanished(
        self, filesystem: DefaultFilesystem, permanent: bool
    ) -> None:
        records, _uploaded, _failed = await filesystem.upload_files([
            Disk.upload("vanished.txt", b"v"),
            Disk.upload("kept.txt", b"k"),
        ])
        # Another process removed the bytes behind the index's back.
        await anyio.Path(records[0].storage_uri).unlink()

        results, deleted, failed = await filesystem.delete_files(
            FileFilter(names=["vanished.txt", "kept.txt"]), permanent=permanent
        )

        left = {record.id: record.status for record in (await filesystem.get_files(FileFilter()))[0]}
        # Whatever the vanished file's outcome, the report must describe what is left.
        for file_id, reported in results.items():
            assert not reported or left.get(file_id, "FILE_STATUS_DELETED") == "FILE_STATUS_DELETED", file_id
        assert results[records[1].id] is True
        assert (deleted, failed) == (sum(results.values()), len(results) - sum(results.values()))
        assert Disk.tree(filesystem.temp_root) == ({} if permanent else {"missions_m1/kept.txt": b"k"})

    async def test_a_refused_file_leaves_no_bytes_and_keeps_the_file_it_collided_with(
        self, filesystem: DefaultFilesystem
    ) -> None:
        filesystem.config = {"metadata_model": StrictMeta}
        await filesystem.upload_files([
            UploadFileData(content=b"first", name="taken.txt", type=FileType.DOCUMENT, metadata={"author": "ada"})
        ])

        records, uploaded, failed = await filesystem.upload_files([
            UploadFileData(content=b"second", name="taken.txt", type=FileType.DOCUMENT, metadata={"author": "bob"}),
            UploadFileData(content=b"bad", name="bad-meta.txt", type=FileType.DOCUMENT, metadata={"nope": 1}),
            UploadFileData(content=b"ok", name="ok.txt", type=FileType.DOCUMENT, metadata={"author": "cy"}),
        ])

        assert ([record.name for record in records], uploaded, failed) == (["ok.txt"], 1, 2)
        assert Disk.tree(filesystem.temp_root) == {"missions_m1/taken.txt": b"first", "missions_m1/ok.txt": b"ok"}

    async def test_two_instances_never_write_over_each_other_s_bytes(self, filesystem: DefaultFilesystem) -> None:
        # Each instance keeps its own in-memory index, so a shared directory would mean collisions.
        other = DefaultFilesystem("missions:m1", "setups:s1", "setup_versions:sv1")

        mine, _uploaded, _failed = await filesystem.upload_files([Disk.upload("a.txt", b"mine")])
        theirs, uploaded, failed = await other.upload_files([Disk.upload("a.txt", b"theirs")])
        await other.update_file(theirs[0].id, content=b"theirs, rewritten")

        assert (uploaded, failed) == (1, 0)
        assert (await filesystem.get_file(mine[0].id, include_content=True)).content == b"mine"
        assert Disk.tree(filesystem.temp_root) == {"missions_m1/a.txt": b"mine"}
        assert Disk.tree(other.temp_root) == {"missions_m1/a.txt": b"theirs, rewritten"}


@pytest.mark.security
class TestNamesStayInsideTheMissionDirectory:
    """A file name is data from a module or a model: it must never reach outside the mission directory."""

    @pytest.mark.parametrize("escape", ["parent", "absolute", "rename"])
    async def test_a_name_cannot_write_outside_the_mission_directory(
        self, filesystem: DefaultFilesystem, tmp_path: Path, escape: str
    ) -> None:
        outside = tmp_path / "outside"
        outside.mkdir()
        records, _uploaded, _failed = await filesystem.upload_files([Disk.upload("inside.txt", b"inside")])

        with contextlib.suppress(FilesystemServiceError, OSError, ValueError):
            if escape == "parent":
                await filesystem.upload_files([Disk.upload("../../outside/escaped.txt", b"escaped")])
            elif escape == "absolute":
                await filesystem.upload_files([Disk.upload(str(outside / "escaped.txt"), b"escaped")])
            else:
                await filesystem.update_file(records[0].id, new_name="../../outside/escaped.txt")

        assert Disk.tree(outside) == {}
        assert Disk.tree(filesystem.temp_root) == {"missions_m1/inside.txt": b"inside"}
