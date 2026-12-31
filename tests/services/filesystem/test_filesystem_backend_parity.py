"""One filesystem contract, two backends.

Each test states something ``filesystem_strategy.py`` or the filesystem protocol promises and runs
it on ``DefaultFilesystem`` and on ``GrpcFilesystem`` (real client against ``FilesystemBackend``, a
``grpc.aio`` service that enforces the protocol's own validation rules). A statement one backend
breaks is a strict xfail on that backend only.
"""

import contextlib
import datetime as dt
import hashlib
import tempfile
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel
from tests.services.filesystem.filesystem_backend import FilesystemBackend

from digitalkin.grpc_servers.exceptions import ServerError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.models.services.filesystem import FileType, FileUploadMetadata
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import Visibility
from digitalkin.services.filesystem import DefaultFilesystem, FileFilter, GrpcFilesystem, UploadFileData
from digitalkin.services.filesystem.exceptions import FilesystemServiceError
from digitalkin.services.filesystem.filesystem_strategy import FilesystemRecord, FilesystemStrategy

pytestmark = [pytest.mark.comp_services, pytest.mark.parity, pytest.mark.timeout(30)]


class ReportMeta(BaseModel, extra="forbid"):
    author: str
    reviewed: bool = False


class Files:
    """Builds uploads and seeds a filesystem with them."""

    @staticmethod
    def upload(
        name: str, content: bytes = b"content", file_type: FileType = FileType.DOCUMENT, **fields: Any
    ) -> UploadFileData:
        return UploadFileData(content=content, name=name, type=file_type, **fields)

    @staticmethod
    async def seed(filesystem: FilesystemStrategy, *uploads: UploadFileData) -> dict[str, FilesystemRecord]:
        records, uploaded, failed = await filesystem.upload_files(list(uploads))
        assert (uploaded, failed) == (len(uploads), 0)
        return {record.name: record for record in records}

    @staticmethod
    async def gallery(filesystem: FilesystemStrategy) -> dict[str, FilesystemRecord]:
        """Five files that differ in every filterable field."""
        return await Files.seed(
            filesystem,
            Files.upload("report.pdf", b"r" * 3000, content_type="application/pdf", visibility=Visibility.PUBLIC),
            Files.upload(
                "img_cat.png", b"c" * 10, FileType.IMAGE, content_type="image/png", visibility=Visibility.PRIVATE
            ),
            Files.upload(
                "img_dog.jpeg", b"d" * 500, FileType.IMAGE, content_type="image/jpeg", visibility=Visibility.INTERNAL
            ),
            Files.upload(
                "clip.mp4", b"v" * 9000, FileType.VIDEO, content_type="video/mp4", visibility=Visibility.PUBLIC
            ),
            Files.upload(
                "main.py", b"p" * 120, FileType.CODE, content_type="text/x-python", visibility=Visibility.PRIVATE
            ),
        )

    @staticmethod
    async def names(filesystem: FilesystemStrategy, filters: FileFilter, **paging: Any) -> list[str]:
        records, _total = await filesystem.get_files(filters, **paging)
        return [record.name for record in records]


@pytest.fixture
def request_ids() -> Iterator[None]:
    token = RequestContext.bind(task_id="tasks:t1", setup_id="setups:s1", mission_id="missions:m1")
    yield
    RequestContext.reset(token)


@pytest.fixture(params=["default", "grpc"])
async def filesystem(
    request: pytest.FixtureRequest, request_ids: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[FilesystemStrategy]:
    if request.param == "default":
        monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
        yield DefaultFilesystem("missions:m1", "setups:s1", "setup_versions:sv1")
        return
    async with FilesystemBackend() as backend:
        client = GrpcFilesystem("missions:m1", "setups:s1", "setup_versions:sv1", backend.client_config())
        yield client
        await client.close()


@pytest.mark.contract
class TestUploadAndRead:
    """What an upload returns and what reading the file back gives."""

    async def test_an_upload_returns_one_described_record_per_file_in_order(
        self, filesystem: FilesystemStrategy
    ) -> None:
        records, uploaded, failed = await filesystem.upload_files([
            Files.upload(
                "a.txt", b"alpha", content_type="text/plain", visibility=Visibility.PUBLIC, metadata={"lang": "fr"}
            ),
            Files.upload(
                "b.png", b"\x89PNG\x00raw", FileType.IMAGE, content_type="image/png", visibility=Visibility.INTERNAL
            ),
            Files.upload("c.bin", b"c" * 2048, FileType.OTHER, visibility=Visibility.PRIVATE),
        ])

        assert (uploaded, failed) == (3, 0)
        assert [
            (r.name, r.type, r.content_type, r.size_bytes, r.checksum, r.context, r.visibility, r.metadata)
            for r in records
        ] == [
            (
                "a.txt",
                FileType.DOCUMENT,
                "text/plain",
                5,
                hashlib.sha256(b"alpha").hexdigest(),
                "missions:m1",
                Visibility.PUBLIC,
                {"lang": "fr"},
            ),
            (
                "b.png",
                FileType.IMAGE,
                "image/png",
                8,
                hashlib.sha256(b"\x89PNG\x00raw").hexdigest(),
                "missions:m1",
                Visibility.INTERNAL,
                {},
            ),
            (
                "c.bin",
                FileType.OTHER,
                "application/octet-stream",
                2048,
                hashlib.sha256(b"c" * 2048).hexdigest(),
                "missions:m1",
                Visibility.PRIVATE,
                {},
            ),
        ]
        assert len({record.id for record in records}) == 3
        assert all(record.id and record.file_url and record.storage_uri for record in records)

    async def test_a_file_uploaded_without_a_scope_gets_a_concrete_one(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt"))

        concrete = [Visibility.PUBLIC, Visibility.PRIVATE, Visibility.INTERNAL]
        assert files["a.txt"].visibility in concrete
        assert await Files.names(filesystem, FileFilter(visibilities=concrete)) == ["a.txt"]

    async def test_a_status_is_reported_with_the_wire_prefix(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt"), Files.upload("b.txt"))
        await filesystem.delete_files(FileFilter(names=["b.txt"]))
        archived = await filesystem.update_file(files["a.txt"].id, status="ARCHIVED")
        processing = await filesystem.update_file(files["a.txt"].id, status="file_status_processing")
        unknown = await filesystem.update_file(files["a.txt"].id, status="archivd", content_type="text/markdown")

        assert files["a.txt"].status.startswith("FILE_STATUS_")
        assert archived.status == "FILE_STATUS_ARCHIVED"
        assert processing.status == "FILE_STATUS_PROCESSING"
        # An unknown status changes nothing, as on the wire; the rest of the update applies.
        assert (unknown.status, unknown.content_type) == ("FILE_STATUS_PROCESSING", "text/markdown")
        deleted, _total = await filesystem.get_files(FileFilter(names=["b.txt"], status="DELETED"))
        assert [record.status for record in deleted] == ["FILE_STATUS_DELETED"]

    async def test_content_is_read_back_and_follows_an_update(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("decoy.txt", b"decoy"), Files.upload("a.txt", b"ORIGINAL"))
        file_id = files["a.txt"].id

        # The listing is asked first, so no earlier single read can have left the bytes on a record.
        listed, total = await filesystem.get_files(FileFilter(names=["a.txt", "decoy.txt"]), include_content=True)
        assert (sorted((record.name, record.content) for record in listed), total) == (
            [("a.txt", b"ORIGINAL"), ("decoy.txt", b"decoy")],
            2,
        )
        assert (await filesystem.get_file(file_id, include_content=True)).content == b"ORIGINAL"
        updated = await filesystem.update_file(file_id, content=b"new and longer content", content_type="text/markdown")

        assert (updated.id, updated.name, updated.size_bytes, updated.checksum, updated.content_type) == (
            file_id,
            "a.txt",
            22,
            hashlib.sha256(b"new and longer content").hexdigest(),
            "text/markdown",
        )
        assert (await filesystem.get_file(file_id, include_content=True)).content == b"new and longer content"
        assert (await filesystem.get_file(files["decoy.txt"].id, include_content=True)).content == b"decoy"
        listed, total = await filesystem.get_files(FileFilter(names=["a.txt"]), include_content=True)
        assert ([record.content for record in listed], total) == ([b"new and longer content"], 1)

    async def test_a_read_without_content_carries_none(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt", b"ORIGINAL"))
        file_id = files["a.txt"].id
        await filesystem.get_file(file_id, include_content=True)
        await filesystem.update_file(file_id, content=b"REPLACED")

        assert not (await filesystem.get_file(file_id)).content
        listed, _total = await filesystem.get_files(FileFilter(names=["a.txt"]))
        assert not listed[0].content

    async def test_an_unknown_file_is_an_error_not_an_empty_record(self, filesystem: FilesystemStrategy) -> None:
        await Files.seed(filesystem, Files.upload("a.txt"))
        ghost = "files:" + "0" * 32

        with pytest.raises(FilesystemServiceError):
            await filesystem.get_file(ghost)
        with pytest.raises(FilesystemServiceError):
            await filesystem.update_file(ghost, new_name="b.txt")

        assert await Files.names(filesystem, FileFilter()) == ["a.txt"]

    async def test_a_file_is_got_by_its_id_and_found_by_its_name_through_a_listing(
        self, filesystem: FilesystemStrategy
    ) -> None:
        """``get_file`` takes an id only (``GetFileRequest.file_id``); a name is a ``get_files`` filter."""
        files = await Files.seed(filesystem, Files.upload("decoy.txt", b"decoy"), Files.upload("a.txt", b"wanted"))

        got = await filesystem.get_file(files["a.txt"].id, include_content=True)
        listed, total = await filesystem.get_files(FileFilter(names=["a.txt"]), include_content=True)
        with pytest.raises(FilesystemServiceError):
            await filesystem.get_file("a.txt")

        assert (got.id, got.content) == (files["a.txt"].id, b"wanted")
        assert ([(record.id, record.content) for record in listed], total) == ([(got.id, b"wanted")], 1)

    async def test_metadata_numbers_keep_their_type(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(
            filesystem,
            Files.upload("a.txt", metadata={"pages": 3, "ratio": 1.5, "draft": True, "nested": {"depth": 2}}),
        )

        metadata = (await filesystem.get_file(files["a.txt"].id)).metadata

        assert metadata == {"pages": 3, "ratio": 1.5, "draft": True, "nested": {"depth": 2}}
        assert (type(metadata["pages"]), type(metadata["ratio"]), type(metadata["draft"])) == (int, float, bool)
        assert type(metadata["nested"]["depth"]) is int


@pytest.mark.idempotency
class TestNamesAndReplacement:
    """One name designates one file of a context."""

    async def test_a_taken_name_fails_that_file_and_spares_the_rest_of_the_batch(
        self, filesystem: FilesystemStrategy
    ) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt", b"first"))

        records, uploaded, failed = await filesystem.upload_files([
            Files.upload("a.txt", b"second"),
            Files.upload("fresh.txt", b"fresh"),
        ])

        assert ([record.name for record in records], uploaded, failed) == (["fresh.txt"], 1, 1)
        assert (await filesystem.get_file(files["a.txt"].id, include_content=True)).content == b"first"
        assert sorted(await Files.names(filesystem, FileFilter())) == ["a.txt", "fresh.txt"]

    async def test_a_batch_naming_one_file_twice_is_refused_whole(self, filesystem: FilesystemStrategy) -> None:
        """The real back refuses such a batch with INVALID_ARGUMENT (``upload_files_request.unique_names``)."""
        with pytest.raises(FilesystemServiceError):
            await filesystem.upload_files([Files.upload("d.txt", b"1"), Files.upload("d.txt", b"2")])

        assert await filesystem.get_files(FileFilter()) == ([], 0)

    async def test_an_upload_of_more_than_100_files_stores_every_file(self, filesystem: FilesystemStrategy) -> None:
        records, uploaded, failed = await filesystem.upload_files([
            Files.upload(f"f{index:03d}.txt") for index in range(150)
        ])

        assert (len(records), uploaded, failed) == (150, 150, 0)
        assert len([record async for record in filesystem.iter_files(FileFilter())]) == 150

    async def test_replacing_a_file_leaves_one_file_of_that_name(self, filesystem: FilesystemStrategy) -> None:
        await Files.seed(filesystem, Files.upload("keep.txt", b"keep"), Files.upload("a.txt", b"v1"))

        records, uploaded, failed = await filesystem.upload_files([
            Files.upload("a.txt", b"version two", replace_if_exists=True)
        ])

        assert (uploaded, failed, records[0].size_bytes) == (1, 0, 11)
        listed, total = await filesystem.get_files(FileFilter(names=["a.txt"]), include_content=True)
        assert ([(record.size_bytes, record.content) for record in listed], total) == ([(11, b"version two")], 1)
        assert sorted(await Files.names(filesystem, FileFilter())) == ["a.txt", "keep.txt"]

    async def test_a_rename_moves_the_file_and_keeps_its_bytes(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("keep.txt", b"keep"), Files.upload("a.txt", b"payload"))

        renamed = await filesystem.update_file(files["a.txt"].id, new_name="renamed.txt")

        assert (renamed.id, renamed.name, renamed.size_bytes) == (files["a.txt"].id, "renamed.txt", 7)
        assert await filesystem.get_files(FileFilter(names=["a.txt"])) == ([], 0)
        assert await Files.names(filesystem, FileFilter(names=["renamed.txt"])) == ["renamed.txt"]
        assert (await filesystem.get_file(files["a.txt"].id, include_content=True)).content == b"payload"
        assert (await filesystem.get_file(files["keep.txt"].id, include_content=True)).content == b"keep"

    async def test_a_rename_onto_a_taken_name_is_refused_and_keeps_both_files(
        self, filesystem: FilesystemStrategy
    ) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt", b"a bytes"), Files.upload("b.txt", b"b bytes"))

        with pytest.raises(FilesystemServiceError):
            await filesystem.update_file(files["a.txt"].id, new_name="b.txt")

        assert [
            (record.name, record.content)
            for record in [
                await filesystem.get_file(files[name].id, include_content=True) for name in ("a.txt", "b.txt")
            ]
        ] == [("a.txt", b"a bytes"), ("b.txt", b"b bytes")]

    async def test_a_name_may_hold_a_folder_that_a_prefix_selects(self, filesystem: FilesystemStrategy) -> None:
        await Files.seed(
            filesystem,
            Files.upload("folder2/b.txt", b"b"),
            Files.upload("folder1/a.txt", b"a"),
            Files.upload("folder10.txt", b"c"),
        )

        assert await Files.names(filesystem, FileFilter(prefix="folder1/")) == ["folder1/a.txt"]

    async def test_an_empty_file_is_not_stored(self, filesystem: FilesystemStrategy) -> None:
        with pytest.raises((FilesystemServiceError, ServerError)):
            await filesystem.upload_files([Files.upload("empty.txt", b"")])

        assert await filesystem.get_files(FileFilter()) == ([], 0)

    async def test_a_file_cannot_be_emptied_by_an_update(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt", b"kept"))

        with pytest.raises((FilesystemServiceError, ServerError)):
            await filesystem.update_file(files["a.txt"].id, content=b"")

        kept = await filesystem.get_file(files["a.txt"].id, include_content=True)
        assert (kept.content, kept.size_bytes, kept.checksum) == (b"kept", 4, files["a.txt"].checksum)


@pytest.mark.contract
class TestUpdate:
    """``update_file`` changes what it is given and nothing else."""

    @pytest.mark.parametrize("empty_metadata", [None, {}])
    async def test_an_update_that_changes_nothing_is_refused(
        self, filesystem: FilesystemStrategy, empty_metadata: dict[str, Any] | None
    ) -> None:
        """``update_file_request.not_empty``: at least one of the seven fields must be set."""
        files = await Files.seed(filesystem, Files.upload("a.txt", b"kept"))

        with pytest.raises((FilesystemServiceError, ServerError)):
            await filesystem.update_file(files["a.txt"].id, metadata=empty_metadata)

        kept = await filesystem.get_file(files["a.txt"].id, include_content=True)
        assert (kept.name, kept.content, kept.checksum) == ("a.txt", b"kept", files["a.txt"].checksum)

    async def test_new_metadata_replaces_the_existing_metadata(self, filesystem: FilesystemStrategy) -> None:
        """The back writes the whole object (``SET metadata = $metadata``): nothing is merged."""
        files = await Files.seed(filesystem, Files.upload("a.txt", metadata={"lang": "fr", "pages": 3}))

        updated = await filesystem.update_file(files["a.txt"].id, metadata={"pages": 4, "reviewed": True})

        assert updated.metadata == {"pages": 4, "reviewed": True}
        assert (await filesystem.get_file(files["a.txt"].id)).metadata == {"pages": 4, "reviewed": True}

    async def test_a_soft_deleted_file_is_not_found_by_an_update(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt", b"kept"))
        await filesystem.delete_files(FileFilter(names=["a.txt"]))

        with pytest.raises((FilesystemServiceError, ServerError)):
            await filesystem.update_file(files["a.txt"].id, new_name="b.txt")

    @pytest.mark.parametrize(
        "change", [{"status": "UNSPECIFIED"}, {"status": "archivd"}, {"type": FileType.UNSPECIFIED}]
    )
    async def test_an_unspecified_status_or_type_alone_is_no_change(
        self, filesystem: FilesystemStrategy, change: dict[str, Any]
    ) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt"))

        with pytest.raises((FilesystemServiceError, ServerError)):
            await filesystem.update_file(files["a.txt"].id, **change)

        kept = await filesystem.get_file(files["a.txt"].id)
        assert (kept.status, kept.type) == (files["a.txt"].status, files["a.txt"].type)

    @pytest.mark.parametrize(
        "change", [{"status": "UNSPECIFIED"}, {"status": "archivd"}, {"type": FileType.UNSPECIFIED}]
    )
    async def test_an_unspecified_status_or_type_beside_another_field_is_ignored(
        self, filesystem: FilesystemStrategy, change: dict[str, Any]
    ) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt"))

        updated = await filesystem.update_file(files["a.txt"].id, metadata={"k": 1}, **change)

        assert updated.metadata == {"k": 1}
        assert (updated.status, updated.type) == (files["a.txt"].status, files["a.txt"].type)

    @pytest.mark.parametrize(
        "change", [{"new_name": "a..b"}, {"new_name": ""}, {"new_name": "x" * 256}, {"content_type": ""}]
    )
    async def test_an_invalid_name_or_content_type_is_refused_and_nothing_changes(
        self, filesystem: FilesystemStrategy, change: dict[str, Any]
    ) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt", b"kept"))

        with pytest.raises((FilesystemServiceError, ServerError)):
            await filesystem.update_file(files["a.txt"].id, content=b"changed", metadata={"k": 1}, **change)

        kept = await filesystem.get_file(files["a.txt"].id, include_content=True)
        assert (kept.name, kept.content, kept.metadata, kept.content_type) == (
            "a.txt",
            b"kept",
            files["a.txt"].metadata,
            files["a.txt"].content_type,
        )

    async def test_new_metadata_values_reach_that_file_only(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(
            filesystem,
            Files.upload("a.txt", metadata={"lang": "fr", "pages": 3}),
            Files.upload("b.txt", metadata={"lang": "en", "pages": 9}),
        )

        updated = await filesystem.update_file(files["a.txt"].id, metadata={"pages": 4, "reviewed": True})
        read = await filesystem.get_file(files["a.txt"].id)

        assert [{key: record.metadata.get(key) for key in ("pages", "reviewed")} for record in (updated, read)] == [
            {"pages": 4, "reviewed": True},
            {"pages": 4, "reviewed": True},
        ]
        assert (await filesystem.get_file(files["b.txt"].id)).metadata == {"lang": "en", "pages": 9}

    async def test_an_update_leaves_the_fields_it_was_not_given(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(
            filesystem,
            Files.upload(
                "a.txt", b"payload", content_type="text/plain", visibility=Visibility.PUBLIC, metadata={"k": "v"}
            ),
        )
        file_id = files["a.txt"].id

        retyped = await filesystem.update_file(file_id, type=FileType.CODE)
        after_retype = (retyped.type, retyped.visibility)
        rescoped = await filesystem.update_file(file_id, visibility=Visibility.INTERNAL)

        assert after_retype == (FileType.CODE, Visibility.PUBLIC)
        assert (rescoped.type, rescoped.visibility) == (FileType.CODE, Visibility.INTERNAL)
        final = await filesystem.get_file(file_id, include_content=True)
        assert (final.name, final.content_type, final.size_bytes, final.metadata, final.content) == (
            "a.txt",
            "text/plain",
            7,
            {"k": "v"},
            b"payload",
        )

    async def test_a_returned_record_is_not_rewritten_by_a_later_update(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt", visibility=Visibility.PUBLIC))
        before = await filesystem.get_file(files["a.txt"].id)

        await filesystem.update_file(files["a.txt"].id, new_name="b.txt", visibility=Visibility.INTERNAL)

        assert (before.name, before.visibility) == ("a.txt", Visibility.PUBLIC)
        assert (files["a.txt"].name, files["a.txt"].visibility) == ("a.txt", Visibility.PUBLIC)


@pytest.mark.edge_case
class TestListing:
    """Filters, pages and orders of ``get_files``."""

    @pytest.mark.parametrize(
        ("criteria", "expected"),
        [
            ({}, ["clip.mp4", "img_cat.png", "img_dog.jpeg", "main.py", "report.pdf"]),
            ({"names": ["main.py", "clip.mp4", "ghost.txt"]}, ["clip.mp4", "main.py"]),
            ({"file_types": [FileType.IMAGE]}, ["img_cat.png", "img_dog.jpeg"]),
            ({"file_types": [FileType.CODE, FileType.VIDEO]}, ["clip.mp4", "main.py"]),
            ({"prefix": "img_"}, ["img_cat.png", "img_dog.jpeg"]),
            ({"prefix": "mg_"}, []),
            ({"content_type": "image/jpeg"}, ["img_dog.jpeg"]),
            ({"content_type_prefix": "image/"}, ["img_cat.png", "img_dog.jpeg"]),
            ({"content_type_prefix": "text/"}, ["main.py"]),
            ({"min_size_bytes": 500}, ["clip.mp4", "img_dog.jpeg", "report.pdf"]),
            ({"max_size_bytes": 120}, ["img_cat.png", "main.py"]),
            ({"min_size_bytes": 100, "max_size_bytes": 3000}, ["img_dog.jpeg", "main.py", "report.pdf"]),
            ({"visibilities": [Visibility.PUBLIC]}, ["clip.mp4", "report.pdf"]),
            ({"visibilities": [Visibility.INTERNAL, Visibility.PRIVATE]}, ["img_cat.png", "img_dog.jpeg", "main.py"]),
            ({"file_types": [FileType.IMAGE], "visibilities": [Visibility.INTERNAL]}, ["img_dog.jpeg"]),
            ({"prefix": "img_", "max_size_bytes": 100}, ["img_cat.png"]),
        ],
    )
    async def test_a_filter_selects_exactly_the_matching_files(
        self, filesystem: FilesystemStrategy, criteria: dict[str, Any], expected: list[str]
    ) -> None:
        await Files.gallery(filesystem)

        records, total = await filesystem.get_files(FileFilter(**criteria))

        assert sorted(record.name for record in records) == expected
        assert total == len(expected)

    async def test_an_id_filter_selects_those_files_only(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.gallery(filesystem)

        wanted = FileFilter(file_ids=[files["main.py"].id, files["img_cat.png"].id])

        assert sorted(await Files.names(filesystem, wanted)) == ["img_cat.png", "main.py"]

    async def test_pages_partition_the_matches_and_report_the_whole_count(self, filesystem: FilesystemStrategy) -> None:
        await Files.seed(filesystem, *(Files.upload(f"f{index:02d}.txt", b"x" * (index + 1)) for index in range(12)))
        await Files.seed(filesystem, Files.upload("other.png", b"png", FileType.IMAGE))
        documents = FileFilter(file_types=[FileType.DOCUMENT])

        pages = [await filesystem.get_files(documents, list_size=5, offset=offset) for offset in (0, 5, 10, 15)]

        assert [(len(records), total) for records, total in pages[:3]] == [(5, 12), (5, 12), (2, 12)]
        assert pages[3][0] == []
        assert sorted(record.name for records, _ in pages for record in records) == [f"f{i:02d}.txt" for i in range(12)]

    async def test_iter_files_yields_every_match_once_across_pages(self, filesystem: FilesystemStrategy) -> None:
        await Files.seed(filesystem, *(Files.upload(f"f{index:02d}.txt") for index in range(12)))
        await Files.seed(filesystem, Files.upload("other.png", b"png", FileType.IMAGE))
        documents = FileFilter(file_types=[FileType.DOCUMENT])

        names = [record.name async for record in filesystem.iter_files(documents, page_size=5)]

        assert sorted(names) == [f"f{index:02d}.txt" for index in range(12)]
        assert len(names) == len(set(names))

    async def test_an_order_sorts_the_page(self, filesystem: FilesystemStrategy) -> None:
        await Files.gallery(filesystem)

        assert await Files.names(filesystem, FileFilter(), order="name:desc") == [
            "report.pdf",
            "main.py",
            "img_dog.jpeg",
            "img_cat.png",
            "clip.mp4",
        ]
        assert await Files.names(filesystem, FileFilter(), order="size_bytes", list_size=3) == [
            "img_cat.png",
            "main.py",
            "img_dog.jpeg",
        ]

    async def test_sort_keys_past_the_first_are_named_in_a_warning(
        self, filesystem: FilesystemStrategy, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level("WARNING", logger="digitalkin"):
            await filesystem.get_files(FileFilter(), order="name:desc,created_at")

        assert caplog.messages == ["Files sorted by 'name:desc' only, sort keys ignored: created_at"]

    async def test_a_date_filter_excludes_files_outside_its_range(self, filesystem: FilesystemStrategy) -> None:
        await Files.gallery(filesystem)
        now = dt.datetime.now(dt.timezone.utc)

        assert await filesystem.get_files(FileFilter(created_after=now + dt.timedelta(days=1))) == ([], 0)
        assert await filesystem.get_files(FileFilter(updated_before=now - dt.timedelta(days=1))) == ([], 0)
        records, total = await filesystem.get_files(
            FileFilter(created_after=now - dt.timedelta(days=1), updated_before=now + dt.timedelta(days=1))
        )
        assert (len(records), total) == (5, 5)

    async def test_a_status_set_by_an_update_or_a_deletion_is_what_a_status_filter_selects(
        self, filesystem: FilesystemStrategy
    ) -> None:
        files = await Files.gallery(filesystem)
        await filesystem.update_file(files["img_dog.jpeg"].id, status="ARCHIVED")
        await filesystem.update_file(files["main.py"].id, status="ARCHIVED")
        await filesystem.delete_files(FileFilter(names=["clip.mp4"]))

        # The bare upper-case name is the one spelling both backends match today.
        assert sorted(await Files.names(filesystem, FileFilter(status="ARCHIVED"))) == ["img_dog.jpeg", "main.py"]
        assert await Files.names(filesystem, FileFilter(status="DELETED")) == ["clip.mp4"]
        assert (await filesystem.get_file(files["img_dog.jpeg"].id)).status.removeprefix("FILE_STATUS_") == "ARCHIVED"

    async def test_a_status_filter_accepts_the_spellings_of_a_status(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.gallery(filesystem)
        await filesystem.update_file(files["img_dog.jpeg"].id, status="ARCHIVED")

        for spelling in ("ARCHIVED", "archived", "FILE_STATUS_ARCHIVED"):
            assert await Files.names(filesystem, FileFilter(status=spelling)) == ["img_dog.jpeg"], spelling

    @pytest.mark.parametrize(
        ("operation", "context"),
        [
            ("get", Context.USERS),
            ("get", Context.ORGANIZATIONS),
            ("list", Context.ORGANIZATIONS),
            ("delete", Context.USERS),
            ("delete", Context.ORGANIZATIONS),
        ],
    )
    async def test_a_context_the_service_refuses_is_refused_and_changes_nothing(
        self, filesystem: FilesystemStrategy, operation: str, context: Context
    ) -> None:
        """The real back answers INVALID_ARGUMENT (files/index.ts FILE_CONTEXT_KINDS, middleware.ts resolveContext)."""
        files = await Files.seed(filesystem, Files.upload("a.txt", visibility=Visibility.PRIVATE))
        calls = {
            "get": lambda: filesystem.get_file(files["a.txt"].id, context=context),
            "list": lambda: filesystem.get_files(FileFilter(context=context)),
            "delete": lambda: filesystem.delete_files(FileFilter(context=context, names=["a.txt"]), permanent=True),
        }

        with pytest.raises(FilesystemServiceError):
            await calls[operation]()

        assert await Files.names(filesystem, FileFilter()) == ["a.txt"]

    @pytest.mark.parametrize("context", [Context.SETUP, Context.USERS, Context.ORGANIZATIONS])
    async def test_a_public_file_is_read_under_any_context(self, filesystem: FilesystemStrategy, context: Context) -> None:
        """GetFile of a PUBLIC file skips the context check (files/index.ts unlessPublicFile, middleware.ts:402-424)."""
        files = await Files.seed(filesystem, Files.upload("a.txt", b"open", visibility=Visibility.PUBLIC))

        read = await filesystem.get_file(files["a.txt"].id, context=context, include_content=True)

        assert (read.name, read.content) == ("a.txt", b"open")

    @pytest.mark.parametrize(
        ("scopes", "expected"),
        [
            ([Visibility.UNSPECIFIED], ["clip.mp4", "img_cat.png", "img_dog.jpeg", "main.py", "report.pdf"]),
            ([Visibility.UNSPECIFIED, Visibility.PUBLIC], ["clip.mp4", "report.pdf"]),
        ],
    )
    async def test_an_unspecified_scope_in_a_filter_constrains_nothing(
        self, filesystem: FilesystemStrategy, scopes: list[Visibility], expected: list[str]
    ) -> None:
        await Files.gallery(filesystem)

        assert sorted(await Files.names(filesystem, FileFilter(visibilities=scopes))) == expected

    async def test_another_context_does_not_see_the_mission_files(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt"))

        assert await filesystem.get_files(FileFilter(context=Context.SETUP)) == ([], 0)
        with pytest.raises(FilesystemServiceError):
            await filesystem.get_file(files["a.txt"].id, context=Context.SETUP)

    @pytest.mark.parametrize(("list_size", "offset"), [(-1, 0), (5, -1)])
    async def test_a_negative_page_size_or_offset_never_returns_files(
        self, filesystem: FilesystemStrategy, list_size: int, offset: int
    ) -> None:
        await Files.seed(filesystem, *(Files.upload(f"f{index}.txt") for index in range(3)))

        # The service refuses such a page; refusing and returning nothing both honour the documented bounds.
        with contextlib.suppress(FilesystemServiceError, ServerError):
            records, _total = await filesystem.get_files(FileFilter(), list_size=list_size, offset=offset)
            assert records == []

    async def test_a_page_never_holds_more_than_100_files(self, filesystem: FilesystemStrategy) -> None:
        await Files.seed(filesystem, *(Files.upload(f"a{index:03d}.txt") for index in range(60)))
        await Files.seed(filesystem, *(Files.upload(f"b{index:03d}.txt") for index in range(41)))

        # Refusing the page and capping it both honour the bound; returning 101 files does not.
        with contextlib.suppress(FilesystemServiceError, ServerError):
            records, _total = await filesystem.get_files(FileFilter(), list_size=150)
            assert len(records) <= 100


@pytest.mark.security
class TestDeletion:
    """A deletion reaches the files it names, and only those."""

    async def test_soft_and_permanent_deletions_report_each_file(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(
            filesystem, Files.upload("a.txt", b"keep me"), Files.upload("b.txt"), Files.upload("c.txt")
        )

        soft = await filesystem.delete_files(FileFilter(names=["b.txt"]))
        hard = await filesystem.delete_files(FileFilter(file_ids=[files["c.txt"].id]), permanent=True)
        nothing = await filesystem.delete_files(FileFilter(names=["ghost.txt"]))

        assert soft == ({files["b.txt"].id: True}, 1, 0)
        assert hard == ({files["c.txt"].id: True}, 1, 0)
        assert nothing == ({}, 0, 0)
        # A soft deletion keeps the file listed under the DELETED status only; a permanent one removes it.
        assert await Files.names(filesystem, FileFilter(status="DELETED")) == ["b.txt"]
        for gone in ("b.txt", "c.txt"):
            with pytest.raises(FilesystemServiceError):
                await filesystem.get_file(files[gone].id)
        assert (await filesystem.get_file(files["a.txt"].id, include_content=True)).content == b"keep me"

    async def test_a_soft_deleted_file_is_left_out_unless_its_status_is_asked_for(
        self, filesystem: FilesystemStrategy
    ) -> None:
        """The real back reads every status but DELETED by default (file.repository.ts getFiles), GetFile too."""
        files = await Files.seed(filesystem, Files.upload("a.txt"), Files.upload("b.txt"))
        await filesystem.delete_files(FileFilter(names=["b.txt"]))

        again = await filesystem.delete_files(FileFilter(names=["b.txt"]))
        listed = await Files.names(filesystem, FileFilter())
        with pytest.raises(FilesystemServiceError):
            await filesystem.get_file(files["b.txt"].id)
        purged = await filesystem.delete_files(FileFilter(names=["b.txt"], status="DELETED"), permanent=True)

        assert (again, listed) == (({}, 0, 0), ["a.txt"])
        assert purged == ({files["b.txt"].id: True}, 1, 0)
        assert await filesystem.get_files(FileFilter(status="DELETED")) == ([], 0)

    async def test_a_prefix_deletion_past_100_files_deletes_every_match(self, filesystem: FilesystemStrategy) -> None:
        await Files.seed(filesystem, *(Files.upload(f"tmp_{index:03d}.txt") for index in range(100)))
        await Files.seed(filesystem, *(Files.upload(f"tmp_{index:03d}.txt") for index in range(100, 150)))
        await Files.seed(filesystem, Files.upload("keep.txt"))

        results, deleted, failed = await filesystem.delete_files(FileFilter(prefix="tmp_"), permanent=True)

        assert (len(results), deleted, failed) == (150, 150, 0)
        assert await Files.names(filesystem, FileFilter()) == ["keep.txt"]

    @pytest.mark.parametrize(
        "criteria",
        [{}, {"file_types": [FileType.DOCUMENT]}, {"visibilities": [Visibility.PUBLIC]}, {"min_size_bytes": 1}],
        ids=["empty", "type", "scope", "size"],
    )
    async def test_a_filter_that_names_no_file_deletes_nothing(
        self, filesystem: FilesystemStrategy, criteria: dict[str, Any]
    ) -> None:
        await Files.seed(
            filesystem,
            Files.upload("a.txt", visibility=Visibility.PUBLIC),
            Files.upload("b.txt", visibility=Visibility.PUBLIC),
            Files.upload("c.png", b"png", FileType.IMAGE, visibility=Visibility.PRIVATE),
        )

        with contextlib.suppress(FilesystemServiceError, ServerError):
            await filesystem.delete_files(FileFilter(**criteria), permanent=True)

        assert sorted(await Files.names(filesystem, FileFilter())) == ["a.txt", "b.txt", "c.png"]


@pytest.mark.validation
class TestMetadataSchema:
    """Upload metadata is validated against the registered model, and sent as the caller set it."""

    async def test_valid_metadata_is_stored_without_the_defaults_of_the_model(
        self, filesystem: FilesystemStrategy
    ) -> None:
        filesystem.config = {"metadata_model": ReportMeta}

        files = await Files.seed(filesystem, Files.upload("ok.txt", metadata={"author": "ada"}))

        assert files["ok.txt"].metadata == {"author": "ada"}
        assert (await filesystem.get_file(files["ok.txt"].id)).metadata == {"author": "ada"}

    async def test_without_a_registered_model_any_key_is_kept(self, filesystem: FilesystemStrategy) -> None:
        files = await Files.seed(
            filesystem,
            Files.upload("a.txt", metadata={"anything": "goes", "sdk_created": True, "filename": "orig.txt"}),
        )

        assert files["a.txt"].metadata == {"anything": "goes", "sdk_created": True, "filename": "orig.txt"}

    async def test_invalid_metadata_is_refused_by_name_and_stores_nothing(self, filesystem: FilesystemStrategy) -> None:
        filesystem.config = {"metadata_model": ReportMeta}

        with pytest.raises(FilesystemServiceError, match=r"Invalid metadata for file 'bad\.txt'"):
            await filesystem.upload_files([Files.upload("bad.txt", metadata={"author": "ada", "nope": 1})])
        with pytest.raises(FilesystemServiceError, match=r"Invalid metadata for file 'none\.txt'"):
            await filesystem.upload_files([Files.upload("none.txt")])

        assert await filesystem.get_files(FileFilter()) == ([], 0)

    async def test_invalid_metadata_fails_its_file_and_spares_the_rest_of_the_batch(
        self, filesystem: FilesystemStrategy
    ) -> None:
        filesystem.config = {"metadata_model": ReportMeta}

        records, uploaded, failed = await filesystem.upload_files([
            Files.upload("ok1.txt", metadata={"author": "ada"}),
            Files.upload("bad.txt", metadata={"nope": 1}),
            Files.upload("ok2.txt", metadata={"author": "bob", "reviewed": True}),
        ])

        assert ([record.name for record in records], uploaded, failed) == (["ok1.txt", "ok2.txt"], 2, 1)
        assert sorted(await Files.names(filesystem, FileFilter())) == ["ok1.txt", "ok2.txt"]

    async def test_metadata_given_as_a_model_adds_no_key_the_caller_did_not_set(
        self, filesystem: FilesystemStrategy
    ) -> None:
        files = await Files.seed(filesystem, Files.upload("a.txt", metadata=FileUploadMetadata(sdk_created=True)))

        assert (await filesystem.get_file(files["a.txt"].id)).metadata == {"sdk_created": True}
