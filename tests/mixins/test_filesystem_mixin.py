"""``FilesystemMixin``: file operations a trigger calls, over the filesystem strategy.

The strategy is the real local ``DefaultFilesystem`` (bytes on disk, a record per file) wrapped in a
recorder that can answer like the remote service does when it refuses or is down: a refused upload is
``([], 0, 1)`` as ``GrpcFilesystem`` reports it, an outage raises ``FilesystemServiceError``. Half of
the mixin degrades to a neutral value and half lets the error through; both halves are pinned.
"""

from __future__ import annotations

import logging
import shutil
from typing import TYPE_CHECKING, Any

import pytest
from anyio import Path as AsyncPath

from digitalkin.mixins.filesystem_mixin import FilesystemMixin
from digitalkin.models.services.filesystem import FileMetadata, FileType
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import Visibility
from digitalkin.services.filesystem import DefaultFilesystem
from digitalkin.services.filesystem.exceptions import FilesystemServiceError
from digitalkin.services.filesystem.filesystem_strategy import FileFilter, FilesystemRecord, UploadFileData
from tests.mixins.agui_harness import Contexts

if TYPE_CHECKING:
    from collections.abc import Iterator

    from digitalkin.models.module.module_context import ModuleContext

pytestmark = [pytest.mark.comp_mixins]


class _Service(DefaultFilesystem):
    """The local filesystem, recording each call and able to refuse or fail like the remote service.

    ``upload_answer`` bends the upload reply: ``refused`` is ``([], 0, n)`` as ``GrpcFilesystem`` reports a
    rejection, ``empty`` is a reply naming no file and no failure, ``counted-failed`` stores the file but counts
    it as failed.
    """

    def __init__(self) -> None:
        super().__init__("missions:m1", "setups:s1", "setup_versions:sv1")
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.down: set[str] = set()
        self.upload_answer: str | None = None

    def _enter(self, operation: str, **arguments: Any) -> None:
        self.calls.append((operation, arguments))
        if operation in self.down:
            msg = f"{operation} failed: UNAVAILABLE"
            raise FilesystemServiceError(msg)

    async def upload_files(self, files: list[UploadFileData]) -> tuple[list[FilesystemRecord], int, int]:
        self._enter("upload_files", files=files)
        if self.upload_answer == "refused":
            return [], 0, len(files)
        if self.upload_answer == "empty":
            return [], 0, 0
        records, uploaded, failed = await super().upload_files(files)
        if self.upload_answer == "counted-failed":
            return records, 0, len(files)
        return records, uploaded, failed

    async def get_file(
        self, file_id: str, context: Context = Context.MISSIONS, *, include_content: bool = False
    ) -> FilesystemRecord:
        self._enter("get_file", file_id=file_id, context=context, include_content=include_content)
        return (await super().get_file(file_id, context, include_content=include_content)).model_copy()

    async def get_files(self, filters: FileFilter, **options: Any) -> tuple[list[FilesystemRecord], int]:
        self._enter("get_files", filters=filters, **options)
        return await super().get_files(filters, **options)

    async def update_file(self, file_id: str, *args: Any, **changes: Any) -> FilesystemRecord:
        self._enter("update_file", file_id=file_id, args=args, **changes)
        return await super().update_file(file_id, *args, **changes)

    async def delete_files(self, filters: FileFilter, **options: Any) -> tuple[dict[str, bool], int, int]:
        self._enter("delete_files", filters=filters, **options)
        return await super().delete_files(filters, **options)

    def last(self, operation: str) -> dict[str, Any]:
        """Arguments of the latest call of ``operation``."""
        return next(arguments for called, arguments in reversed(self.calls) if called == operation)


@pytest.fixture
def service() -> Iterator[_Service]:
    """The filesystem of the test; its temporary directory is removed afterwards.

    Yields:
        The recording filesystem.
    """
    service = _Service()
    yield service
    shutil.rmtree(service.temp_root, ignore_errors=True)


@pytest.fixture
def ctx(service: _Service) -> ModuleContext:
    """A real context whose filesystem is ``service``."""
    return Contexts.build(filesystem=service)


@pytest.mark.contract
class TestUploadFile:
    """``upload_file`` builds one upload, infers its category, and answers the stored file."""

    @pytest.mark.parametrize(
        ("content_type", "expected"),
        [
            ("application/pdf", FileType.DOCUMENT),
            ("IMAGE/PNG; q=0.9", FileType.IMAGE),
            ("  audio/mpeg ", FileType.AUDIO),
            ("video/mp4;codecs=avc1", FileType.VIDEO),
            ("application/zip", FileType.ARCHIVE),
            ("text/x-python", FileType.CODE),
            ("text/csv; charset=utf-8", FileType.DOCUMENT),
            ("application/vnd.openxmlformats-officedocument.wordprocessingml.document", FileType.DOCUMENT),
            ("application/octet-stream", FileType.OTHER),
            ("", FileType.OTHER),
        ],
    )
    async def test_the_category_is_inferred_from_the_mime_type(
        self, ctx: ModuleContext, service: _Service, content_type: str, expected: FileType
    ) -> None:
        uploaded = await FilesystemMixin.upload_file(ctx, "a.bin", b"\x00\x01", content_type)

        assert uploaded is not None
        assert uploaded.type is expected
        assert service.db[uploaded.id].type is expected

    @pytest.mark.parametrize("explicit", [FileType.ARCHIVE, FileType.OTHER, FileType.UNSPECIFIED])
    async def test_a_given_category_is_never_second_guessed(
        self, ctx: ModuleContext, service: _Service, explicit: FileType
    ) -> None:
        uploaded = await FilesystemMixin.upload_file(ctx, "a.pdf", b"x", "application/pdf", type=explicit)

        assert uploaded is not None
        assert service.db[uploaded.id].type is explicit

    async def test_the_upload_carries_name_bytes_scope_and_sdk_stamp(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        uploaded = await FilesystemMixin.upload_file(
            ctx,
            "Rapport Été 2026.PDF",
            b"%PDF-1.7 \xff",
            "application/pdf",
            visibility=Visibility.PUBLIC,
            sdk_created=True,
        )

        (sent,) = service.last("upload_files")["files"]
        assert (sent.name, sent.content, sent.content_type) == (
            "Rapport Été 2026.PDF",
            b"%PDF-1.7 \xff",
            "application/pdf",
        )
        assert (sent.visibility, sent.replace_if_exists) == (Visibility.PUBLIC, True)
        assert uploaded is not None
        stored = await service.get_file(uploaded.id, include_content=True)
        assert (stored.name, stored.content, stored.size_bytes) == ("Rapport Été 2026.PDF", b"%PDF-1.7 \xff", 10)
        assert stored.visibility is Visibility.PUBLIC
        assert (stored.metadata or {}).get("sdk_created") is True
        assert (stored.metadata or {}).get("filename") == "Rapport Été 2026.PDF"

    async def test_defaults_leave_the_scope_to_the_service_and_mark_nothing_sdk_made(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        uploaded = await FilesystemMixin.upload_file(ctx, "a.txt", b"x", "text/plain")

        assert uploaded is not None
        assert service.last("upload_files")["files"][0].visibility is Visibility.UNSPECIFIED
        stored = service.db[uploaded.id]
        # UNSPECIFIED lets the service default it: the local one stamps PRIVATE, as the remote service does.
        assert stored.visibility is Visibility.PRIVATE
        assert (stored.metadata or {}).get("sdk_created") is False

    async def test_the_metadata_holds_only_what_the_caller_set(self, ctx: ModuleContext, service: _Service) -> None:
        """``Only keys the caller actually set are kept, so validating adds nothing to the payload``."""
        uploaded = await FilesystemMixin.upload_file(ctx, "a.pdf", b"x", "application/pdf", sdk_created=True)

        assert uploaded is not None
        assert service.db[uploaded.id].metadata == {"sdk_created": True, "filename": "a.pdf"}

    async def test_uploading_the_same_name_again_replaces_the_content(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        await FilesystemMixin.upload_file(ctx, "a.txt", b"first", "text/plain")

        again = await FilesystemMixin.upload_file(ctx, "a.txt", b"second version", "text/plain")

        assert again is not None
        stored = await service.get_file(again.id, include_content=True)
        assert (stored.content, stored.size_bytes) == (b"second version", 14)

    @pytest.mark.parametrize(
        ("failure", "logged", "stored"),
        [
            ("down", "failed (FilesystemServiceError, application/pdf)", ["kept.txt"]),
            ("refused", "refused by the filesystem service (application/pdf, 1 bytes)", ["kept.txt"]),
            ("empty", "refused by the filesystem service (application/pdf, 1 bytes)", ["kept.txt"]),
            ("counted-failed", "refused by the filesystem service (application/pdf, 1 bytes)", ["kept.txt", "a.pdf"]),
        ],
    )
    async def test_an_outage_or_a_refusal_answers_none_and_is_logged(
        self, ctx: ModuleContext, service: _Service, sdk_log: Any, failure: str, logged: str, stored: list[str]
    ) -> None:
        """``The uploaded file, or None when the upload failed``; no failure propagates and each is logged.

        Failures: a raised error, a refusal (``([], 0, 1)``), a reply naming no file, one counting the file failed.
        The line never holds the name: the user chose it.
        """
        await FilesystemMixin.upload_file(ctx, "kept.txt", b"kept", "text/plain")
        if failure == "down":
            service.down.add("upload_files")
        else:
            service.upload_answer = failure

        assert await FilesystemMixin.upload_file(ctx, "a.pdf", b"x", "application/pdf") is None

        [message] = sdk_log.messages(logging.ERROR)
        assert message.startswith(f"Upload of a file {logged}")
        assert [record.name for record in service.db.values()] == stored


@pytest.mark.contract
@pytest.mark.wire
class TestResolveFiles:
    """``resolve_files`` fills what a setup form left empty and never overwrites or drops an entry."""

    async def test_only_empty_fields_are_filled_in_submission_order(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        pdf = await FilesystemMixin.upload_file(ctx, "stored.pdf", b"12345", "application/pdf")
        png = await FilesystemMixin.upload_file(ctx, "stored.png", b"123", "image/png")
        assert pdf is not None
        assert png is not None
        submitted = [
            FileMetadata(id=png.id, name="renamed by the user.png", size_bytes=999),
            FileMetadata(id="files:gone", name="as-sent.pdf", type=FileType.DOCUMENT),
            FileMetadata(id=pdf.id),
            FileMetadata(id=png.id, type=FileType.OTHER, content_type="application/x-custom", file_url="https://cdn/p"),
        ]

        resolved = await FilesystemMixin.resolve_files(ctx, submitted)

        assert resolved == [
            FileMetadata(
                id=png.id,
                name="renamed by the user.png",
                type=FileType.IMAGE,
                content_type="image/png",
                size_bytes=999,
                file_url=png.file_url,
            ),
            FileMetadata(id="files:gone", name="as-sent.pdf", type=FileType.DOCUMENT),
            FileMetadata(
                id=pdf.id,
                name="stored.pdf",
                type=FileType.DOCUMENT,
                content_type="application/pdf",
                size_bytes=5,
                file_url=pdf.file_url,
            ),
            FileMetadata(
                id=png.id,
                name="stored.png",
                type=FileType.OTHER,
                content_type="application/x-custom",
                size_bytes=3,
                file_url="https://cdn/p",
            ),
        ]
        assert all(type(entry) is FileMetadata for entry in resolved)
        assert submitted[2] == FileMetadata(id=pdf.id)

    async def test_the_lookup_is_scoped_and_never_loads_the_bytes(self, ctx: ModuleContext, service: _Service) -> None:
        """Setup-time uploads live in the setup scope, not the mission."""
        uploaded = await FilesystemMixin.upload_file(ctx, "a.txt", b"x", "text/plain")
        assert uploaded is not None

        await FilesystemMixin.resolve_files(ctx, [FileMetadata(id=uploaded.id)], Context.SETUP)
        scoped = service.last("get_file")
        await FilesystemMixin.resolve_files(ctx, [FileMetadata(id=uploaded.id)])

        assert scoped == {"file_id": uploaded.id, "context": Context.SETUP, "include_content": False}
        assert service.last("get_file") == {
            "file_id": uploaded.id,
            "context": Context.MISSIONS,
            "include_content": False,
        }

    async def test_an_outage_keeps_every_entry_as_submitted_and_logs_each(
        self, ctx: ModuleContext, service: _Service, sdk_log: Any
    ) -> None:
        service.down.add("get_file")
        submitted = [FileMetadata(id="files:1", name="one.pdf"), FileMetadata(id="files:2")]

        resolved = await FilesystemMixin.resolve_files(ctx, submitted)

        assert resolved == submitted
        assert sdk_log.messages(logging.WARNING) == [
            "File files:1 could not be read, its entry is kept as submitted",
            "File files:2 could not be read, its entry is kept as submitted",
        ]

    async def test_no_file_means_no_call(self, ctx: ModuleContext, service: _Service) -> None:
        assert await FilesystemMixin.resolve_files(ctx, []) == []
        assert service.calls == []


@pytest.mark.contract
@pytest.mark.edge_case
class TestGetFiles:
    """``get_files`` answers the matching records, or an empty list when the lookup fails."""

    async def test_only_matching_files_come_back_without_their_bytes(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        for name, mime in (("a.png", "image/png"), ("b.pdf", "application/pdf"), ("c.png", "image/png")):
            await FilesystemMixin.upload_file(ctx, name, name.encode(), mime)

        images = await FilesystemMixin.get_files(ctx, FileFilter(content_type_prefix="image/"))
        with_bytes = await FilesystemMixin.get_files(ctx, FileFilter(names=["b.pdf"]), include_content=True)

        assert [(file.name, file.content) for file in images] == [("a.png", None), ("c.png", None)]
        assert [(file.name, file.content) for file in with_bytes] == [("b.pdf", b"b.pdf")]
        assert await FilesystemMixin.get_files(ctx, FileFilter(names=["absent"])) == []

    async def test_an_outage_answers_an_empty_list_and_is_logged(
        self, ctx: ModuleContext, service: _Service, sdk_log: Any
    ) -> None:
        await FilesystemMixin.upload_file(ctx, "a.png", b"x", "image/png")
        service.down.add("get_files")

        assert await FilesystemMixin.get_files(ctx, FileFilter()) == []
        assert sdk_log.messages(logging.ERROR) == ["Files could not be listed, an empty list is returned"]

    @pytest.mark.security
    async def test_a_refused_name_stays_out_of_the_log(
        self, ctx: ModuleContext, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The service quotes the name it refuses, and the content may not even be bytes."""

        async def refuses(*_: Any, **__: Any) -> Any:
            msg = "UploadFiles failed: name 'pr1vate.pdf' is too long"
            raise FilesystemServiceError(msg)

        monkeypatch.setattr(ctx.filesystem, "upload_files", refuses)

        with caplog.at_level("INFO", logger="digitalkin"):
            assert await FilesystemMixin.upload_file(ctx, "pr1vate.pdf", b"x", "application/pdf") is None
            assert await FilesystemMixin.upload_file(ctx, "pr1vate.pdf", None, "text/plain") is None  # type: ignore[arg-type]

        line = refuses.__code__.co_firstlineno + 2
        assert (
            "Upload of a file failed (FilesystemServiceError, application/pdf), "
            f"raised at {__file__}:{line} in {refuses.__qualname__}\n"
        ) in caplog.text
        assert "Upload of a file failed (ValidationError, text/plain), raised at " in caplog.text
        assert "pr1vate" not in caplog.text

    @pytest.mark.parametrize(("count", "warned"), [(99, False), (100, False), (130, True)])
    async def test_a_listing_cut_at_one_page_says_so(
        self, ctx: ModuleContext, service: _Service, sdk_log: Any, count: int, warned: bool
    ) -> None:
        """One page of 100, the service's maximum, and a warning when the service counts more matches."""
        for index in range(count):
            await FilesystemMixin.upload_file(ctx, f"f{index:03}.txt", b"x", "text/plain")
        service.calls.clear()

        listed = await FilesystemMixin.get_files(ctx, FileFilter(content_type="text/plain"))

        assert [file.name for file in listed] == [f"f{index:03}.txt" for index in range(min(count, 100))]
        assert [operation for operation, _ in service.calls] == ["get_files"]
        expected = (
            "Only the first 100 of 130 matching files are listed: use context.filesystem.iter_files to read them all"
        )
        assert sdk_log.messages(logging.WARNING) == ([expected] if warned else [])


@pytest.mark.contract
class TestIterFiles:
    """``FilesystemStrategy.iter_files`` yields every match, one page in memory at a time, in a stable order."""

    @staticmethod
    async def _seed(ctx: ModuleContext, service: _Service, count: int) -> None:
        for index in range(count):
            await FilesystemMixin.upload_file(ctx, f"f{index:03}.txt", b"x", "text/plain")
        await FilesystemMixin.upload_file(ctx, "other.png", b"x", "image/png")
        service.calls.clear()

    @pytest.mark.parametrize("count", [0, 99, 100, 130, 200, 250])
    async def test_every_match_is_yielded_and_no_page_past_the_total_is_asked(
        self, ctx: ModuleContext, service: _Service, count: int
    ) -> None:
        await self._seed(ctx, service, count)

        names = [file.name async for file in service.iter_files(FileFilter(content_type="text/plain"))]

        assert names == [f"f{index:03}.txt" for index in range(count)]
        assert [(call["list_size"], call["offset"], call["order"]) for _, call in service.calls] == [
            (100, offset, "created_at") for offset in range(0, max(count, 1), 100)
        ]

    async def test_a_page_is_read_only_when_the_previous_one_is_consumed(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        await self._seed(ctx, service, 130)
        files = service.iter_files(FileFilter(content_type="text/plain"), page_size=50)

        first = await anext(files)
        offsets_after_first = [call["offset"] for _, call in service.calls]
        rest = [file.name async for file in files]

        assert first.name == "f000.txt"
        assert offsets_after_first == [0]
        assert rest == [f"f{index:03}.txt" for index in range(1, 130)]
        assert [call["offset"] for _, call in service.calls] == [0, 50, 100]

    async def test_a_file_added_during_the_walk_is_yielded_after_the_ones_read(self) -> None:
        class _Growing(_Service):
            async def get_files(self, filters: FileFilter, **options: Any) -> tuple[list[FilesystemRecord], int]:
                if options["offset"] == 100:
                    await DefaultFilesystem.upload_files(
                        self,
                        [
                            UploadFileData(
                                content=b"x", name="late.txt", type=FileType.DOCUMENT, content_type="text/plain"
                            )
                        ],
                    )
                return await super().get_files(filters, **options)

        growing = _Growing()
        ctx = Contexts.build(filesystem=growing)
        try:
            for index in range(120):
                await FilesystemMixin.upload_file(ctx, f"f{index:03}.txt", b"x", "text/plain")
            names = [file.name async for file in growing.iter_files(FileFilter())]
        finally:
            shutil.rmtree(growing.temp_root, ignore_errors=True)

        assert names == [*(f"f{index:03}.txt" for index in range(120)), "late.txt"]

    async def test_an_empty_page_before_the_total_ends_the_walk(self, ctx: ModuleContext, service: _Service) -> None:
        """A total the pages never reach (files removed meanwhile, a miscounting backend) cannot loop forever."""
        await self._seed(ctx, service, 100)
        answer = service.get_files

        async def overcounted(filters: FileFilter, **options: Any) -> tuple[list[FilesystemRecord], int]:
            page, _total = await answer(filters, **options)
            return page, 150

        service.get_files = overcounted  # type: ignore[method-assign]

        names = [file.name async for file in service.iter_files(FileFilter(content_type="text/plain"))]

        assert len(names) == 100
        assert [call["offset"] for _, call in service.calls] == [0, 100]

    async def test_a_page_that_fails_raises_after_the_records_already_yielded(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        """Unlike the mixin's ``get_files``, the iterator never answers a partial listing as a complete one."""
        await self._seed(ctx, service, 130)
        answer = service.get_files

        async def second_page_down(filters: FileFilter, **options: Any) -> tuple[list[FilesystemRecord], int]:
            if options["offset"]:
                msg = "ListFiles failed: UNAVAILABLE"
                raise FilesystemServiceError(msg)
            return await answer(filters, **options)

        service.get_files = second_page_down  # type: ignore[method-assign]
        names: list[str] = []

        with pytest.raises(FilesystemServiceError, match="ListFiles failed: UNAVAILABLE"):
            names.extend([file.name async for file in service.iter_files(FileFilter(content_type="text/plain"))])

        assert names == []


@pytest.mark.contract
class TestDeleteFile:
    """``delete_file`` answers whether that one file was deleted."""

    @pytest.mark.parametrize("permanent", [False, True])
    async def test_only_the_named_file_is_deleted(
        self, ctx: ModuleContext, service: _Service, *, permanent: bool
    ) -> None:
        kept_before = await FilesystemMixin.upload_file(ctx, "before.txt", b"1", "text/plain")
        target = await FilesystemMixin.upload_file(ctx, "target.txt", b"2", "text/plain")
        kept_after = await FilesystemMixin.upload_file(ctx, "after.txt", b"3", "text/plain")
        assert kept_before is not None
        assert target is not None
        assert kept_after is not None

        assert await FilesystemMixin.delete_file(ctx, target.id, permanent=permanent) is True

        statuses = {record.name: record.status for record in service.db.values()}
        assert statuses == (
            {"before.txt": "FILE_STATUS_ACTIVE", "after.txt": "FILE_STATUS_ACTIVE"}
            if permanent
            else {
                "before.txt": "FILE_STATUS_ACTIVE",
                "target.txt": "FILE_STATUS_DELETED",
                "after.txt": "FILE_STATUS_ACTIVE",
            }
        )
        sent = service.last("delete_files")
        assert (sent["filters"].file_ids, sent["filters"].context, sent["permanent"]) == (
            [target.id],
            Context.MISSIONS,
            permanent,
        )

    async def test_an_unknown_file_is_false_and_deletes_nothing(self, ctx: ModuleContext, service: _Service) -> None:
        kept = await FilesystemMixin.upload_file(ctx, "kept.txt", b"1", "text/plain")
        assert kept is not None

        assert await FilesystemMixin.delete_file(ctx, "files:absent", Context.SETUP) is False

        assert service.db[kept.id].status == "FILE_STATUS_ACTIVE"
        assert service.last("delete_files")["filters"].context is Context.SETUP

    async def test_a_delete_the_service_reports_as_failed_is_false(self, ctx: ModuleContext, service: _Service) -> None:
        """The per-file result decides, not the fact that the service answered about the file."""
        target = await FilesystemMixin.upload_file(ctx, "target.txt", b"2", "text/plain")
        assert target is not None
        await AsyncPath(service.db[target.id].storage_uri).unlink()

        assert await FilesystemMixin.delete_file(ctx, target.id) is False

        assert service.db[target.id].status == "FILE_STATUS_ACTIVE"

    async def test_an_outage_is_false_and_logged(self, ctx: ModuleContext, service: _Service, sdk_log: Any) -> None:
        kept = await FilesystemMixin.upload_file(ctx, "kept.txt", b"1", "text/plain")
        assert kept is not None
        service.down.add("delete_files")

        assert await FilesystemMixin.delete_file(ctx, kept.id) is False

        assert f"File {kept.id} could not be deleted" in sdk_log.messages(logging.ERROR)
        assert service.db[kept.id].status == "FILE_STATUS_ACTIVE"


@pytest.mark.unit
class TestPassThrough:
    """The wrappers that do not degrade: they reach the strategy as called and let its errors out."""

    async def test_get_file_loads_the_bytes_unless_told_not_to(self, ctx: ModuleContext, service: _Service) -> None:
        """The mixin's default (content included) is the opposite of the strategy's."""
        uploaded = await FilesystemMixin.upload_file(ctx, "a.txt", b"payload", "text/plain")
        assert uploaded is not None

        with_bytes = await FilesystemMixin.get_file(ctx, uploaded.id)
        default_call = service.last("get_file")
        with pytest.raises(FilesystemServiceError):  # The mission's file is not in the setup context.
            await FilesystemMixin.get_file(ctx, uploaded.id, Context.SETUP, include_content=False)

        assert (with_bytes.id, with_bytes.content) == (uploaded.id, b"payload")
        assert default_call == {"file_id": uploaded.id, "context": Context.MISSIONS, "include_content": True}
        assert service.last("get_file") == {"file_id": uploaded.id, "context": Context.SETUP, "include_content": False}

    async def test_upload_files_hands_the_batch_over_and_answers_the_three_counts(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        # One batch naming a file twice is refused whole (Horizon's rule), so the taken name comes from a first upload.
        await service.upload_files([UploadFileData(content=b"0", name="a.txt", type=FileType.DOCUMENT)])
        batch = [
            UploadFileData(content=b"2", name="a.txt", type=FileType.DOCUMENT),
            UploadFileData(content=b"3", name="b.txt", type=FileType.DOCUMENT),
        ]

        records, uploaded, failed = await FilesystemMixin.upload_files(ctx, batch)

        assert service.last("upload_files")["files"] is batch
        assert ([record.name for record in records], uploaded, failed) == (["b.txt"], 1, 1)

    async def test_set_visibility_changes_the_scope_and_nothing_else(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        uploaded = await FilesystemMixin.upload_file(
            ctx, "a.txt", b"payload", "text/plain", visibility=Visibility.PRIVATE, sdk_created=True
        )
        other = await FilesystemMixin.upload_file(ctx, "b.txt", b"x", "text/plain", visibility=Visibility.PRIVATE)
        assert uploaded is not None
        assert other is not None
        before = service.db[uploaded.id].model_dump(exclude={"visibility"})

        updated = await FilesystemMixin.set_visibility(ctx, uploaded.id, Visibility.PUBLIC)

        assert updated.visibility is Visibility.PUBLIC
        assert service.db[uploaded.id].model_dump(exclude={"visibility"}) == before
        assert service.db[other.id].visibility is Visibility.PRIVATE
        assert service.last("update_file") == {"file_id": uploaded.id, "args": (), "visibility": Visibility.PUBLIC}

    async def test_set_visibility_unspecified_is_refused_and_leaves_the_scope_unchanged(
        self, ctx: ModuleContext, service: _Service
    ) -> None:
        # UNSPECIFIED is "not set" on the wire: the update requests no change, which the service refuses.
        uploaded = await FilesystemMixin.upload_file(ctx, "a.txt", b"x", "text/plain", visibility=Visibility.PRIVATE)
        assert uploaded is not None

        with pytest.raises(FilesystemServiceError, match="must be set"):
            await FilesystemMixin.set_visibility(ctx, uploaded.id, Visibility.UNSPECIFIED)

        assert service.db[uploaded.id].visibility is Visibility.PRIVATE

    @pytest.mark.parametrize("operation", ["get_file", "upload_files", "update_file"])
    async def test_their_errors_reach_the_caller(self, ctx: ModuleContext, service: _Service, operation: str) -> None:
        service.down.add(operation)
        calls = {
            "get_file": lambda: FilesystemMixin.get_file(ctx, "files:1"),
            "upload_files": lambda: FilesystemMixin.upload_files(
                ctx, [UploadFileData(content=b"x", name="a.txt", type=FileType.DOCUMENT)]
            ),
            "update_file": lambda: FilesystemMixin.set_visibility(ctx, "files:1", Visibility.PUBLIC),
        }

        with pytest.raises(FilesystemServiceError, match="UNAVAILABLE"):
            await calls[operation]()
