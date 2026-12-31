"""GrpcFilesystem against a FilesystemService that follows the protocol.

Every test drives the real client (channel, interceptors, retry loop, protobuf serialization)
against ``FilesystemBackend``: a ``grpc.aio`` server that checks each request against its
``buf.validate`` rules and answers as the service does. Only the service itself is faked, and none
of its code comes from the SDK.
"""

import contextlib
import datetime as dt
import hashlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import Any, ClassVar

import grpc
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.filesystem.v1 import filesystem_dto_pb2, filesystem_enums_pb2, filesystem_messages_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from google.protobuf import json_format
from pydantic import BaseModel
from tests.services.filesystem.filesystem_backend import FilesystemBackend
from tests.services.storage.storage_backend import SdkLogTap

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.models.services.filesystem import FileType
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import Visibility
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.filesystem import FileFilter, GrpcFilesystem, UploadFileData
from digitalkin.services.filesystem.exceptions import FilesystemServiceError

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(20)]


class Op:
    """One public operation, picked by name, on the file ``file_id``."""

    rpc: ClassVar[dict[str, str]] = {
        "upload": "UploadFiles",
        "get": "GetFile",
        "list": "ListFiles",
        "update": "UpdateFile",
        "delete": "DeleteFiles",
    }

    @staticmethod
    async def run(filesystem: GrpcFilesystem, operation: str, file_id: str) -> Any:
        match operation:
            case "upload":
                return await filesystem.upload_files([
                    UploadFileData(content=b"new", name="new.txt", type=FileType.DOCUMENT)
                ])
            case "get":
                return await filesystem.get_file(file_id)
            case "list":
                return await filesystem.get_files(FileFilter())
            case "update":
                return await filesystem.update_file(file_id, new_name="renamed.txt")
            case _:
                return await filesystem.delete_files(FileFilter(file_ids=[file_id]), permanent=True)

    @staticmethod
    def state(backend: FilesystemBackend) -> list[tuple[str, int, bytes]]:
        """Return (name, status, bytes) of every stored file, to prove a call changed nothing."""
        return sorted((file.name, file.status, backend.contents[file.id]) for file in backend.files.values())


@pytest.fixture
def request_ids() -> Iterator[None]:
    token = RequestContext.bind(task_id="tasks:t1", setup_id="setups:s1", mission_id="missions:m1")
    yield
    RequestContext.reset(token)


@pytest.fixture
async def backend() -> AsyncIterator[FilesystemBackend]:
    async with FilesystemBackend() as running:
        yield running


@pytest.fixture
async def filesystem(
    backend: FilesystemBackend, request_ids: None, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[GrpcFilesystem]:
    monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
    get_client_settings.cache_clear()
    client = GrpcFilesystem("missions:m1", "setups:s1", "setup_versions:sv1", backend.client_config())
    yield client
    await client.close()
    get_client_settings.cache_clear()


@pytest.mark.wire
class TestRequestsOnTheWire:
    """Each operation sends exactly one request, and the service's own rules accept it."""

    async def test_an_upload_sends_every_field_of_every_file(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        await filesystem.upload_files([
            UploadFileData(content=b"alpha", name="a.txt", type=FileType.DOCUMENT),
            UploadFileData(
                content=b"\x00\xff",
                name="b.png",
                type=FileType.IMAGE,
                content_type="image/png",
                metadata={"lang": "fr", "pages": 3, "tags": ["x", "y"]},
                replace_if_exists=True,
                visibility=Visibility.INTERNAL,
            ),
        ])

        assert backend.rpcs() == ["UploadFiles"]
        assert [
            (
                file.context,
                file.name,
                file.type,
                file.content_type,
                file.content,
                file.status,
                file.replace_if_exists,
                file.visibility,
                json_format.MessageToDict(file.metadata),
            )
            for file in backend.calls[0][1].files
        ] == [
            (1, "a.txt", 1, "application/octet-stream", b"alpha", 1, False, 0, {}),
            (1, "b.png", 2, "image/png", b"\x00\xff", 1, True, 3, {"lang": "fr", "pages": 3, "tags": ["x", "y"]}),
        ]
        assert backend.refused == []

    @pytest.mark.parametrize(
        ("file_type", "wire_type"),
        [
            (FileType.DOCUMENT, 1),
            (FileType.IMAGE, 2),
            (FileType.VIDEO, 3),
            (FileType.AUDIO, 4),
            (FileType.ARCHIVE, 5),
            (FileType.CODE, 6),
            (FileType.OTHER, 7),
        ],
    )
    async def test_a_file_type_is_sent_as_its_wire_number_and_read_back_as_itself(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, file_type: FileType, wire_type: int
    ) -> None:
        records, _uploaded, _failed = await filesystem.upload_files([
            UploadFileData(content=b"x", name="a.bin", type=file_type)
        ])
        await filesystem.update_file(records[0].id, type=file_type)
        await filesystem.get_files(FileFilter(file_types=[file_type]))

        assert backend.requests("UploadFiles")[0].files[0].type == wire_type
        assert backend.requests("UpdateFile")[0].type == wire_type
        assert list(backend.requests("ListFiles")[0].filter.types) == [wire_type]
        assert records[0].type is file_type
        assert (await filesystem.get_file(records[0].id)).type is file_type

    @pytest.mark.parametrize(
        ("kind", "wire_kind", "owner"),
        [
            (Context.MISSIONS, 1, "missions:m1"),
            (Context.SETUP, 2, "setups:s1"),
        ],
    )
    async def test_a_read_carries_the_caller_context_kind(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, kind: Context, wire_kind: int, owner: str
    ) -> None:
        backend.put("decoy.txt", owner="missions:elsewhere", visibility=common_enums_pb2.PRIVATE)
        stored = backend.put("wanted.txt", b"wanted", owner=owner, visibility=common_enums_pb2.PUBLIC)

        fetched = await filesystem.get_file(stored.id, context=kind, include_content=True)
        listed, total = await filesystem.get_files(FileFilter(context=kind, names=["wanted.txt"]))

        assert [request.context for _, request in backend.calls] == [wire_kind, wire_kind]
        assert (fetched.context, fetched.content) == (owner, b"wanted")
        assert ([record.id for record in listed], total) == ([stored.id], 1)
        assert backend.refused == []

    async def test_a_listing_of_the_user_context_reaches_across_owners(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        backend.put("decoy.txt", owner="missions:elsewhere", visibility=common_enums_pb2.PRIVATE)
        stored = backend.put("wanted.txt", b"wanted", owner="missions:other", visibility=common_enums_pb2.PUBLIC)

        listed, total = await filesystem.get_files(FileFilter(context=Context.USERS, names=["wanted.txt"]))

        assert [request.context for _, request in backend.calls] == [3]
        assert ([(record.id, record.context) for record in listed], total) == ([(stored.id, "missions:other")], 1)

    @pytest.mark.regression
    async def test_an_update_and_a_deletion_reach_the_context_they_name(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        mission_file = backend.put("shared-name.txt", b"mission", owner="missions:m1")
        setup_file = backend.put("shared-name.txt", b"setup", owner="setups:s1")

        updated = await filesystem.update_file(setup_file.id, content=b"setup v2", context=Context.SETUP)
        deleted = await filesystem.delete_files(
            FileFilter(context=Context.SETUP, names=["shared-name.txt"]), permanent=True
        )

        # A deletion by name is sent again until a call deletes nothing new: the second finds nothing.
        assert backend.rpcs() == ["UpdateFile", "DeleteFiles", "DeleteFiles"]
        assert [request.context for _, request in backend.calls] == [2, 2, 2]
        assert (updated.context, updated.size_bytes) == ("setups:s1", 8)
        assert deleted == ({setup_file.id: True}, 1, 0)
        assert list(backend.files) == [mission_file.id]
        assert backend.contents[mission_file.id] == b"mission"

    async def test_a_filter_is_sent_field_for_field(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        filters = FileFilter(
            context=Context.SETUP,
            names=["b.txt", "a.txt"],
            file_ids=["files:0123456", "files:abcdefg"],
            file_types=[FileType.CODE, FileType.IMAGE],
            created_after=dt.datetime(2026, 1, 1, 2, tzinfo=dt.timezone(dt.timedelta(hours=2))),
            created_before=dt.datetime(2026, 2, 1, tzinfo=dt.timezone.utc),
            updated_after=dt.datetime(2026, 1, 15, 12, 30, tzinfo=dt.timezone(dt.timedelta(hours=-5))),
            updated_before=dt.datetime(2026, 3, 1, 0, 0, 1, tzinfo=dt.timezone.utc),
            status="archived",
            content_type_prefix="text/",
            min_size_bytes=10,
            max_size_bytes=2000,
            prefix="src/",
            content_type="text/x-python",
            visibilities=[Visibility.INTERNAL, Visibility.PUBLIC],
        )

        await filesystem.get_files(filters, list_size=25, offset=50, order="updated_at:desc", include_content=True)

        request = backend.requests("ListFiles")[0]
        sent = request.filter
        assert (request.context, request.include_content) == (2, True)
        assert (list(sent.names), list(sent.ids)) == (["b.txt", "a.txt"], ["files:0123456", "files:abcdefg"])
        assert (list(sent.types), sent.status, list(sent.visibilities)) == ([6, 2], 4, [3, 1])
        assert (sent.prefix, sent.content_type, sent.content_type_prefix) == ("src/", "text/x-python", "text/")
        assert (sent.min_size_bytes, sent.max_size_bytes) == (10, 2000)
        assert (
            sent.created_after.ToJsonString(),
            sent.created_before.ToJsonString(),
            sent.updated_after.ToJsonString(),
            sent.updated_before.ToJsonString(),
        ) == ("2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z", "2026-01-15T17:30:00Z", "2026-03-01T00:00:01Z")
        page = request.pagination
        assert (page.limit, page.offset, page.order, page.descending) == (25, 50, "updated_at", True)
        assert backend.refused == []

    async def test_an_empty_filter_constrains_nothing_and_asks_for_the_default_page(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        await filesystem.get_files(FileFilter())

        request = backend.requests("ListFiles")[0]
        assert request.filter == filesystem_messages_pb2.FileFilter()
        assert (request.context, request.include_content) == (1, False)
        assert request.pagination == pagination_pb2.PaginationRequest(limit=100)
        assert backend.refused == []

    @pytest.mark.parametrize(
        ("status", "wire_status"),
        [
            ("ACTIVE", 2),
            ("active", 2),
            ("FILE_STATUS_ACTIVE", 2),
            ("file_status_deleted", 5),
            ("Processing", 3),
            ("UPLOADING", 1),
            (None, 0),
            ("", 0),
        ],
    )
    async def test_a_status_filter_is_sent_as_its_wire_number_in_any_spelling(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, status: str | None, wire_status: int
    ) -> None:
        await filesystem.get_files(FileFilter(status=status))

        assert backend.requests("ListFiles")[0].filter.status == wire_status
        assert backend.refused == []

    @pytest.mark.parametrize(
        ("order", "sent"),
        [
            (None, ("", False)),
            ("", ("", False)),
            ("name", ("name", False)),
            ("name:asc", ("name", False)),
            ("created_at:desc", ("created_at", True)),
            ("size_bytes:DESC", ("size_bytes", True)),
        ],
    )
    async def test_an_order_is_split_into_its_field_and_direction(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, order: str | None, sent: tuple[str, bool]
    ) -> None:
        await filesystem.get_files(FileFilter(), order=order)

        page = backend.requests("ListFiles")[0].pagination
        assert (page.order, page.descending) == sent
        assert backend.refused == []

    async def test_extra_sort_keys_are_dropped_and_named(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        with SdkLogTap() as log:
            await filesystem.get_files(FileFilter(), order="name:desc,size_bytes:desc,created_at")

        page = backend.requests("ListFiles")[0].pagination
        assert (page.order, page.descending) == ("name", True)
        assert log.messages(logging.WARNING) == [
            "Files sorted by 'name:desc' only, sort keys ignored: size_bytes:desc,created_at"
        ]

    @pytest.mark.parametrize(
        ("change", "sent"),
        [
            ({"new_name": "b.txt"}, {"new_name": "b.txt"}),
            ({"content": b"new"}, {"content": "bmV3"}),
            ({"content_type": "text/markdown"}, {"content_type": "text/markdown"}),
            ({"type": FileType.CODE}, {"type": "CODE"}),
            ({"status": "archived"}, {"status": "ARCHIVED"}),
            ({"status": "FILE_STATUS_PROCESSING"}, {"status": "PROCESSING"}),
            ({"visibility": Visibility.INTERNAL}, {"visibility": "INTERNAL"}),
            ({"metadata": {"k": "v", "n": 2}}, {"metadata": {"k": "v", "n": 2}}),
            # UNSPECIFIED and an unknown status leave the field unchanged: they are not sent at all.
            ({"new_name": "b.txt", "type": FileType.UNSPECIFIED, "status": "archivd"}, {"new_name": "b.txt"}),
            (
                {"new_name": "c.md", "content": b"new", "visibility": Visibility.PUBLIC, "metadata": {"k": None}},
                {"new_name": "c.md", "content": "bmV3", "visibility": "PUBLIC", "metadata": {"k": None}},
            ),
        ],
    )
    async def test_an_update_sends_only_what_it_was_given(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, change: dict[str, Any], sent: dict[str, Any]
    ) -> None:
        stored = backend.put("a.txt", owner="missions:m1")

        await filesystem.update_file(stored.id, **change)

        assert [json_format.MessageToDict(r, preserving_proto_field_name=True) for _, r in backend.calls] == [
            {"context": "MISSIONS", "file_id": stored.id, **sent}
        ]
        assert backend.refused == []

    async def test_a_deletion_sends_its_filter_and_both_flags(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        await filesystem.delete_files(FileFilter(prefix="tmp/", file_types=[FileType.ARCHIVE]), permanent=True)
        await filesystem.delete_files(FileFilter(names=["a.txt"]), force=True)

        first, second = backend.requests("DeleteFiles")
        assert (first.context, first.permanent, first.force) == (1, True, False)
        assert (first.filter.prefix, list(first.filter.types)) == ("tmp/", [5])
        assert (second.context, second.permanent, second.force, list(second.filter.names)) == (
            1,
            False,
            True,
            ["a.txt"],
        )
        assert backend.refused == []

    async def test_every_request_carries_the_ambient_ids(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        stored = backend.put("a.txt", owner="missions:m1")
        for operation in ("upload", "get", "list", "update", "delete"):
            await Op.run(filesystem, operation, stored.id)

        assert len(backend.headers) == 5
        for headers in backend.headers:
            assert {key: headers.get(key) for key in ("x-task-id", "x-setup-id", "x-mission-id")} == {
                "x-task-id": "tasks:t1",
                "x-setup-id": "setups:s1",
                "x-mission-id": "missions:m1",
            }


@pytest.mark.contract
class TestRecordsFromTheService:
    """A returned record is the service's file, field for field."""

    @pytest.mark.smoke
    async def test_an_upload_returns_what_the_service_stored(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        records, uploaded, failed = await filesystem.upload_files([
            UploadFileData(content=b"alpha", name="a.txt", type=FileType.DOCUMENT),
            UploadFileData(
                content=b"\x89PNG",
                name="b.png",
                type=FileType.IMAGE,
                content_type="image/png",
                metadata={"lang": "fr"},
                visibility=Visibility.PUBLIC,
            ),
        ])

        first, second = backend.files.values()
        assert (uploaded, failed) == (2, 0)
        assert [record.model_dump() for record in records] == [
            {
                "id": first.id,
                "name": "a.txt",
                "type": FileType.DOCUMENT,
                "content_type": "application/octet-stream",
                "size_bytes": 5,
                "file_url": first.url,
                "context": "missions:m1",
                "checksum": hashlib.sha256(b"alpha").hexdigest(),
                "metadata": {},
                "storage_uri": "s3://bucket/missions:m1/a.txt",
                "status": "FILE_STATUS_UPLOADING",
                "content": b"",
                "visibility": Visibility.PRIVATE,
            },
            {
                "id": second.id,
                "name": "b.png",
                "type": FileType.IMAGE,
                "content_type": "image/png",
                "size_bytes": 4,
                "file_url": second.url,
                "context": "missions:m1",
                "checksum": hashlib.sha256(b"\x89PNG").hexdigest(),
                "metadata": {"lang": "fr"},
                "storage_uri": "s3://bucket/missions:m1/b.png",
                "status": "FILE_STATUS_UPLOADING",
                "content": b"",
                "visibility": Visibility.PUBLIC,
            },
        ]
        assert first.id.startswith("files:")
        assert first.id != second.id

    async def test_a_file_written_by_someone_else_is_read_with_its_own_fields(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        backend.put("decoy.txt", b"decoy", owner="missions:m1")
        theirs = backend.put(
            "theirs.mp4",
            b"\x00video bytes",
            owner="missions:m1",
            file_type=3,
            status=3,
            visibility=common_enums_pb2.INTERNAL,
            content_type="video/mp4",
            metadata={"codec": "h264", "audio": False},
        )

        with_content = await filesystem.get_file(theirs.id, include_content=True)
        without_content = await filesystem.get_file(theirs.id)

        assert with_content.model_dump() == {
            "id": theirs.id,
            "name": "theirs.mp4",
            "type": FileType.VIDEO,
            "content_type": "video/mp4",
            "size_bytes": 12,
            "file_url": theirs.url,
            "context": "missions:m1",
            "checksum": hashlib.sha256(b"\x00video bytes").hexdigest(),
            "metadata": {"codec": "h264", "audio": False},
            "storage_uri": "s3://bucket/missions:m1/theirs.mp4",
            "status": "FILE_STATUS_PROCESSING",
            "content": b"\x00video bytes",
            "visibility": Visibility.INTERNAL,
        }
        assert not without_content.content
        assert without_content.model_dump(exclude={"content"}) == with_content.model_dump(exclude={"content"})

    async def test_a_taken_name_is_dropped_from_the_batch_and_logged_without_it(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        taken = backend.put("b.txt", b"first writer", owner="missions:m1")

        with SdkLogTap() as log:
            records, uploaded, failed = await filesystem.upload_files([
                UploadFileData(content=b"a", name="a.txt", type=FileType.DOCUMENT),
                UploadFileData(content=b"second writer", name="b.txt", type=FileType.DOCUMENT),
                UploadFileData(content=b"c", name="c.txt", type=FileType.DOCUMENT),
            ])

        assert ([record.name for record in records], uploaded, failed) == (["a.txt", "c.txt"], 2, 1)
        assert log.messages(logging.WARNING) == [
            "File 2 of 3 (application/octet-stream, 13 bytes) not stored by UploadFiles: [ALREADY_EXISTS]"
        ]
        assert not [message for level, message in log.entries if level > logging.DEBUG and "b.txt" in message]
        assert backend.contents[taken.id] == b"first writer"
        assert sorted(file.name for file in backend.files.values()) == ["a.txt", "b.txt", "c.txt"]

    async def test_a_page_comes_with_the_count_of_all_matches(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        for index in range(7):
            backend.put(f"f{index}.txt", b"x" * (index + 1), owner="missions:m1")
        backend.put("other.txt", owner="missions:other")

        records, total = await filesystem.get_files(FileFilter(), list_size=3, offset=3, order="size_bytes:desc")

        assert ([(record.name, record.size_bytes) for record in records], total) == (
            [("f3.txt", 4), ("f2.txt", 3), ("f1.txt", 2)],
            7,
        )

    async def test_a_deletion_reports_each_file_the_service_answered_for(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        kept = backend.put("in-use.txt", owner="missions:m1")
        gone = backend.put("gone.txt", owner="missions:m1")
        # The real back answers INTERNAL "The file could not be deleted" (files/index.ts deleteFiles), and the
        # next call selects that file again: it is still ACTIVE.
        failure = backend.error(kept.id, "INTERNAL", "The file could not be deleted")
        backend.answer_next(
            "DeleteFiles",
            filesystem_dto_pb2.DeleteFilesResponse(
                results=[failure, filesystem_messages_pb2.FileResult(identifier=gone.id, file=gone)],
                bulk=bulk_pb2.BulkResponse(total_processed=2, total_failed=1),
            ),
        )
        backend.answer_next(
            "DeleteFiles",
            filesystem_dto_pb2.DeleteFilesResponse(
                results=[failure], bulk=bulk_pb2.BulkResponse(total_processed=1, total_failed=1)
            ),
        )

        with SdkLogTap() as log:
            outcome = await filesystem.delete_files(FileFilter(names=["in-use.txt", "gone.txt"]))

        assert outcome == ({kept.id: False, gone.id: True}, 1, 1)
        assert backend.rpcs() == ["DeleteFiles", "DeleteFiles"]
        assert (
            log.messages(logging.WARNING)
            == [f"Result #{rank} of DeleteFiles dropped: [INTERNAL]" for rank in (1, 3)]
        )


@pytest.mark.edge_case
class TestServiceFailures:
    """A failed call raises with the service's status, after the documented number of attempts."""

    @pytest.mark.parametrize("operation", ["upload", "get", "list", "update", "delete"])
    @pytest.mark.parametrize(
        ("code", "attempts"),
        [
            (grpc.StatusCode.UNAVAILABLE, 3),
            (grpc.StatusCode.INTERNAL, 3),
            (grpc.StatusCode.DEADLINE_EXCEEDED, 3),
            (grpc.StatusCode.UNAUTHENTICATED, 1),
            (grpc.StatusCode.RESOURCE_EXHAUSTED, 1),
        ],
    )
    async def test_a_failed_call_raises_with_the_status_and_changes_nothing(
        self,
        filesystem: GrpcFilesystem,
        backend: FilesystemBackend,
        operation: str,
        code: grpc.StatusCode,
        attempts: int,
    ) -> None:
        stored = backend.put("a.txt", b"kept", owner="missions:m1")
        before = Op.state(backend)
        # The back does not read x-idempotency-key on UploadFiles: a resent upload would store the files again.
        sent = 1 if operation == "upload" else attempts
        backend.fail_next(code, "backend said no", times=sent)

        # The exception class is the subject of the next test; here: status, details, attempts.
        with pytest.raises((FilesystemServiceError, ServerError), match=rf"\[{code.name}\] backend said no") as failure:
            await Op.run(filesystem, operation, stored.id)

        assert not isinstance(failure.value, PermissionDeniedError)
        assert backend.rpcs() == [Op.rpc[operation]] * sent
        assert Op.state(backend) == before
        # The fault queue is drained: the very next call goes through.
        assert (await filesystem.get_file(stored.id, include_content=True)).content == b"kept"

    @pytest.mark.parametrize("operation", ["upload", "get", "list", "update", "delete"])
    async def test_a_failed_call_raises_the_filesystem_error(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, operation: str
    ) -> None:
        stored = backend.put("a.txt", owner="missions:m1")
        backend.fail_next(grpc.StatusCode.UNAVAILABLE, "down", times=3)

        with pytest.raises(FilesystemServiceError, match=r"\[UNAVAILABLE\] down"):
            await Op.run(filesystem, operation, stored.id)

    @pytest.mark.parametrize(
        ("operation", "outcome"), [("get", r"\[NOT_FOUND\] File not found"), ("update", "{id}: NOT_FOUND File {id}")]
    )
    async def test_a_missing_file_raises_the_filesystem_error_with_the_outcome(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, operation: str, outcome: str
    ) -> None:
        backend.put("a.txt", owner="missions:m1")
        foreign = backend.put("theirs.txt", b"theirs", owner="missions:other")

        with pytest.raises(FilesystemServiceError, match=outcome.format(id=foreign.id)):
            await Op.run(filesystem, operation, foreign.id)

        assert backend.rpcs() == [Op.rpc[operation]]
        assert (backend.files[foreign.id].name, backend.contents[foreign.id]) == ("theirs.txt", b"theirs")

    @pytest.mark.parametrize(
        ("label", "rpc", "call"),
        [
            ("delete-everything", "DeleteFiles", lambda fs, _id: fs.delete_files(FileFilter(), permanent=True)),
            (
                "delete-by-type",
                "DeleteFiles",
                lambda fs, _id: fs.delete_files(FileFilter(file_types=[FileType.DOCUMENT]), permanent=True),
            ),
            ("update-nothing", "UpdateFile", lambda fs, file_id: fs.update_file(file_id)),
            ("update-empty-metadata", "UpdateFile", lambda fs, file_id: fs.update_file(file_id, metadata={})),
            ("update-unknown-status", "UpdateFile", lambda fs, file_id: fs.update_file(file_id, status="archivd")),
            ("update-empty-content", "UpdateFile", lambda fs, file_id: fs.update_file(file_id, content=b"")),
            ("page-of-zero", "ListFiles", lambda fs, _id: fs.get_files(FileFilter(), list_size=0)),
            ("page-of-101", "ListFiles", lambda fs, _id: fs.get_files(FileFilter(), list_size=101)),
            ("negative-offset", "ListFiles", lambda fs, _id: fs.get_files(FileFilter(), offset=-1)),
            ("order-not-a-field", "ListFiles", lambda fs, _id: fs.get_files(FileFilter(), order="Name")),
            (
                "upload-parent-folder",
                "UploadFiles",
                lambda fs, _id: fs.upload_files([UploadFileData(content=b"x", name="../x.txt", type=FileType.OTHER)]),
            ),
            (
                "upload-empty",
                "UploadFiles",
                lambda fs, _id: fs.upload_files([UploadFileData(content=b"", name="e.txt", type=FileType.OTHER)]),
            ),
        ],
    )
    async def test_a_request_the_protocol_forbids_is_refused_loudly_and_changes_nothing(
        self,
        filesystem: GrpcFilesystem,
        backend: FilesystemBackend,
        label: str,
        rpc: str,
        call: Callable[[GrpcFilesystem, str], Awaitable[Any]],
    ) -> None:
        stored = backend.put("a.txt", b"kept", owner="missions:m1")
        backend.put("b.txt", b"kept too", owner="missions:m1")
        before = Op.state(backend)

        with pytest.raises((FilesystemServiceError, ServerError), match=r"\[INVALID_ARGUMENT\]"):
            await call(filesystem, stored.id)

        assert [refused_rpc for refused_rpc, _details in backend.refused] == [rpc], label
        assert backend.rpcs() == [rpc]
        assert Op.state(backend) == before

    @pytest.mark.parametrize("status", ["ARCHIVD", "FILE_STATUS_", "deleted "])
    async def test_an_unknown_status_filter_does_not_widen_the_selection(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, status: str
    ) -> None:
        backend.put("tmp_a.txt", owner="missions:m1", status=2)
        backend.put("tmp_b.txt", owner="missions:m1", status=4)
        before = Op.state(backend)

        # Raising and selecting nothing are both sound; treating the typo as "any status" is not.
        with contextlib.suppress(FilesystemServiceError, ServerError, ValueError):
            records, _total = await filesystem.get_files(FileFilter(status=status))
            assert records == []
        with contextlib.suppress(FilesystemServiceError, ServerError, ValueError):
            await filesystem.delete_files(FileFilter(prefix="tmp_", status=status), permanent=True)

        assert Op.state(backend) == before


@pytest.mark.security
class TestRefusals:
    """A refusal by the service reaches the caller as a refusal."""

    @pytest.mark.parametrize("operation", ["upload", "get", "list", "update", "delete"])
    async def test_a_permission_denied_status_propagates_after_one_request(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, operation: str
    ) -> None:
        stored = backend.put("a.txt", b"kept", owner="missions:m1")
        before = Op.state(backend)
        backend.fail_next(grpc.StatusCode.PERMISSION_DENIED, "mission m1 may not touch files")

        with pytest.raises(PermissionDeniedError, match="mission m1 may not touch files"):
            await Op.run(filesystem, operation, stored.id)

        assert backend.rpcs() == [Op.rpc[operation]]
        assert Op.state(backend) == before

    async def test_another_owner_s_private_file_is_not_reachable(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        theirs = backend.put("secret.txt", b"secret", owner="missions:other", visibility=common_enums_pb2.PRIVATE)
        backend.put("mine.txt", b"mine", owner="missions:m1")

        with pytest.raises(FilesystemServiceError, match="NOT_FOUND"):
            await filesystem.get_file(theirs.id, include_content=True)
        with pytest.raises(FilesystemServiceError, match="INVALID_ARGUMENT"):
            await filesystem.get_file(theirs.id, context=Context.USERS)
        with pytest.raises(FilesystemServiceError, match="NOT_FOUND"):
            await filesystem.update_file(theirs.id, content=b"overwritten")
        listed, total = await filesystem.get_files(FileFilter(names=["secret.txt", "mine.txt"]))
        deleted = await filesystem.delete_files(FileFilter(file_ids=[theirs.id]), permanent=True)

        assert ([record.name for record in listed], total) == (["mine.txt"], 1)
        assert deleted == ({}, 0, 0)
        assert backend.contents[theirs.id] == b"secret"


@pytest.mark.wire
@pytest.mark.edge_case
class TestAnswersFromAPeer:
    """Answers the SDK did not write: mixed pages, unknown enum numbers, missing fields."""

    @staticmethod
    def file(file_id: str, name: str, **fields: Any) -> filesystem_messages_pb2.FileResult:
        return filesystem_messages_pb2.FileResult(
            identifier=file_id, file=filesystem_messages_pb2.File(id=file_id, name=name, **fields)
        )

    async def test_a_page_keeps_its_files_in_order_and_names_each_dropped_result(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        backend.answer_next(
            "ListFiles",
            filesystem_dto_pb2.ListFilesResponse(
                results=[
                    backend.error("files:broken1", "INTERNAL", "blob missing"),
                    self.file("files:second", "second.txt", type=1, status=2, visibility=2),
                    backend.error("files:denied1", "PERMISSION_DENIED", "owner mismatch"),
                    self.file("files:bare000", "bare.bin", type=7),
                ],
                bulk=bulk_pb2.BulkResponse(
                    total_processed=4, total_failed=2, pagination=pagination_pb2.PaginationResponse(total_count=40)
                ),
            ),
        )

        with SdkLogTap() as log:
            records, total = await filesystem.get_files(FileFilter())

        assert total == 40
        assert [(r.id, r.name, r.type, r.status, r.visibility, r.metadata) for r in records] == [
            ("files:second", "second.txt", FileType.DOCUMENT, "FILE_STATUS_ACTIVE", Visibility.PRIVATE, {}),
            ("files:bare000", "bare.bin", FileType.OTHER, "FILE_STATUS_UNSPECIFIED", Visibility.UNSPECIFIED, {}),
        ]
        assert log.messages(logging.WARNING) == [
            "Result #1 of ListFiles dropped: [INTERNAL]",
            "Result #3 of ListFiles dropped: [PERMISSION_DENIED]",
        ]

    @pytest.mark.parametrize("unknown", [{"type": 99}, {"type": 1, "status": 42}, {"type": 1, "visibility": 17}])
    async def test_an_enum_number_from_a_newer_service_fails_loudly(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, unknown: dict[str, int]
    ) -> None:
        backend.answer_next(
            "ListFiles",
            filesystem_dto_pb2.ListFilesResponse(
                results=[
                    self.file("files:known00", "known.txt", type=1),
                    self.file("files:future0", "f.txt", **unknown),
                ]
            ),
        )

        with pytest.raises(FilesystemServiceError, match="Unexpected error in ListFiles"):
            await filesystem.get_files(FileFilter())

    @pytest.mark.parametrize(
        ("operation", "answer"),
        [
            ("get", filesystem_dto_pb2.GetFileResponse()),
            ("get", filesystem_dto_pb2.GetFileResponse(result=filesystem_messages_pb2.FileResult(identifier="x"))),
            ("update", filesystem_dto_pb2.UpdateFileResponse()),
        ],
        ids=["get-no-result", "get-no-outcome", "update-no-result"],
    )
    async def test_an_answer_without_a_file_is_an_error_not_an_empty_record(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, operation: str, answer: Any
    ) -> None:
        stored = backend.put("a.txt", owner="missions:m1")
        backend.answer_next(Op.rpc[operation], answer)

        with pytest.raises(FilesystemServiceError):
            await Op.run(filesystem, operation, stored.id)


@pytest.mark.wire
class TestHorizonLimits:
    """What the real back refuses or cuts (horizon-back files/index.ts, local.file-store.ts, the protocol rules)."""

    async def test_a_file_without_a_type_is_sent_as_other(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        """``UploadFileData.type`` is ``not_in: [0]``: the back refuses the whole batch for one untyped file."""
        records, uploaded, failed = await filesystem.upload_files([
            UploadFileData(content=b"x", name="u.txt", type=FileType.UNSPECIFIED),
            UploadFileData(content=b"y", name="d.txt", type=FileType.DOCUMENT),
        ])

        assert [file.type for file in backend.requests("UploadFiles")[0].files] == [7, 1]
        assert ([(record.name, record.type) for record in records], uploaded, failed) == (
            [("u.txt", FileType.OTHER), ("d.txt", FileType.DOCUMENT)],
            2,
            0,
        )
        assert backend.refused == []

    async def test_an_upload_of_more_than_100_files_is_sent_100_per_call(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        """``UploadFilesRequest.files`` is ``max_items: 100``: one call of 150 files is refused whole."""
        records, uploaded, failed = await filesystem.upload_files([
            UploadFileData(content=b"x", name=f"f{index:03d}.txt", type=FileType.DOCUMENT) for index in range(150)
        ])

        assert [len(request.files) for request in backend.requests("UploadFiles")] == [100, 50]
        assert ([record.name for record in records], uploaded, failed) == (
            [f"f{index:03d}.txt" for index in range(150)],
            150,
            0,
        )
        assert len(backend.files) == 150
        assert backend.refused == []

    async def test_a_failed_later_upload_call_fails_its_files_and_returns_the_rest(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        """A failed call answers ``Error uploading files: <cause>`` (files/index.ts:211): its files only failed."""
        backend.fail_next(grpc.StatusCode.INTERNAL, "Error uploading files: socket hang up", after=1)

        with SdkLogTap() as log:
            records, uploaded, failed = await filesystem.upload_files([
                UploadFileData(content=b"x", name=f"f{index:03d}.txt", type=FileType.DOCUMENT) for index in range(250)
            ])

        stored = [f"f{index:03d}.txt" for index in [*range(100), *range(200, 250)]]
        assert [len(request.files) for request in backend.requests("UploadFiles")] == [100, 100, 50]
        assert ([record.name for record in records], uploaded, failed) == (stored, 150, 100)
        assert sorted(file.name for file in backend.files.values()) == stored
        assert log.messages(logging.WARNING, containing="Upload of") == [
            "Upload of 100 files (100 bytes) among files 101 to 200 of 250 not confirmed, counted as failed"
        ]

    async def test_a_failed_first_upload_call_raises_and_sends_no_other(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        backend.fail_next(grpc.StatusCode.INTERNAL, "Error uploading files: socket hang up")

        with pytest.raises(FilesystemServiceError, match=r"\[INTERNAL\] Error uploading files"):
            await filesystem.upload_files([
                UploadFileData(content=b"x", name=f"f{index:03d}.txt", type=FileType.DOCUMENT) for index in range(150)
            ])

        assert backend.rpcs() == ["UploadFiles"]
        assert backend.files == {}

    async def test_a_batch_naming_one_file_twice_is_refused_before_any_call(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        """The back refuses such a batch whole (``upload_files_request.unique_names``), even split in calls."""
        with pytest.raises(FilesystemServiceError, match="cannot share a name"):
            await filesystem.upload_files([
                UploadFileData(content=b"1", name="d.txt", type=FileType.OTHER),
                UploadFileData(content=b"2", name="d.txt", type=FileType.OTHER),
            ])

        assert backend.rpcs() == []

    @pytest.mark.parametrize("code", [grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.INTERNAL])
    async def test_an_upload_is_sent_once_under_the_upload_deadline(
        self,
        filesystem: GrpcFilesystem,
        backend: FilesystemBackend,
        monkeypatch: pytest.MonkeyPatch,
        code: grpc.StatusCode,
    ) -> None:
        """The back never reads x-idempotency-key on UploadFiles: a resent batch is stored again."""
        monkeypatch.setenv("CLIENT_UPLOAD_TIMEOUT", "600")
        get_client_settings.cache_clear()
        backend.fail_next(code, "slow batch", times=3)

        with pytest.raises(FilesystemServiceError, match=rf"\[{code.name}\] slow batch"):
            await filesystem.upload_files([UploadFileData(content=b"x", name="a.txt", type=FileType.DOCUMENT)])

        assert backend.rpcs() == ["UploadFiles"]
        assert backend.deadlines[0] is not None
        assert backend.deadlines[0] == pytest.approx(600, abs=10)

    async def test_a_file_dropped_for_its_metadata_is_logged_by_size_and_reason_only(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        class Meta(BaseModel, extra="forbid"):
            author: str

        filesystem.config = {"metadata_model": Meta}

        with SdkLogTap() as log:
            _records, uploaded, failed = await filesystem.upload_files([
                UploadFileData(content=b"ok", name="ok.txt", type=FileType.DOCUMENT, metadata={"author": "ada"}),
                UploadFileData(content=b"bad!", name="bad.txt", type=FileType.DOCUMENT, metadata={"ssn": "1-85-07"}),
            ])

        assert (uploaded, failed) == (1, 1)
        (dropped,) = log.messages(logging.WARNING)
        assert dropped.startswith("File 2 of 2 (no content type, 4 bytes) not uploaded, its metadata does not match the schema")
        assert "author: Field required" in dropped
        assert not [message for _level, message in log.entries if "1-85-07" in message or "bad.txt" in message]

    @pytest.mark.security
    async def test_invalid_metadata_of_a_single_file_is_logged_without_its_name_or_values(
        self, filesystem: GrpcFilesystem
    ) -> None:
        class Meta(BaseModel):
            pages: int

        filesystem.config = {"metadata_model": Meta}

        with SdkLogTap() as log, pytest.raises(FilesystemServiceError):
            await filesystem.upload_files([
                UploadFileData(content=b"x", name="pr1vate.txt", type=FileType.DOCUMENT, metadata={"pages": "s3cret"})
            ])

        (refused,) = log.messages(logging.WARNING)
        assert refused.startswith("UploadFiles failed on invalid data: ")
        assert not [message for _level, message in log.entries if "pr1vate" in message or "s3cret" in message]

    @pytest.mark.parametrize("permanent", [True, False])
    async def test_a_prefix_deletion_past_100_files_deletes_every_match(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, permanent: bool
    ) -> None:
        """The back resolves 100 files per DeleteFiles call (DELETE_BATCH_SIZE) and only logs the rest."""
        for index in range(250):
            backend.put(f"tmp_{index:03d}.txt", owner="missions:m1")
        kept = backend.put("keep.txt", owner="missions:m1")

        results, deleted, failed = await filesystem.delete_files(FileFilter(prefix="tmp_"), permanent=permanent)

        assert (len(results), all(results.values()), deleted, failed) == (250, True, 250, 0)
        assert backend.rpcs() == ["DeleteFiles"] * 4
        remaining = [file for file in backend.files.values() if file.status != 5]
        assert [file.id for file in remaining] == [kept.id]

    async def test_an_id_deletion_past_100_files_is_sent_100_ids_per_call(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        ids = [backend.put(f"f{index:03d}.txt", owner="missions:m1").id for index in range(150)]

        results, deleted, failed = await filesystem.delete_files(FileFilter(file_ids=ids), permanent=True)

        assert [len(request.filter.ids) for request in backend.requests("DeleteFiles")] == [100, 50]
        assert (sorted(results), all(results.values()), deleted, failed) == (sorted(ids), True, 150, 0)
        assert backend.files == {}

    async def test_a_failed_later_id_deletion_call_fails_its_ids_and_returns_the_rest(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        """A failed call answers ``Error deleting files: <cause>`` (files/index.ts:380): its ids only failed."""
        ids = [backend.put(f"f{index:03d}.txt", owner="missions:m1").id for index in range(250)]
        backend.fail_next(grpc.StatusCode.INTERNAL, "Error deleting files: socket hang up", times=3, after=1)

        with SdkLogTap() as log:
            results, deleted, failed = await filesystem.delete_files(FileFilter(file_ids=ids), permanent=True)

        assert [len(request.filter.ids) for request in backend.requests("DeleteFiles")] == [100, *[100] * 3, 50]
        assert results == {identifier: not 100 <= index < 200 for index, identifier in enumerate(ids)}
        assert (deleted, failed) == (150, 100)
        assert sorted(backend.files) == sorted(ids[100:200])
        unconfirmed = log.messages(logging.WARNING, containing="Deletion of")
        assert unconfirmed == [
            f"Deletion of 100 files not confirmed, counted as failed: {', '.join(ids[100:200])}"
        ]

    async def test_a_failed_first_id_deletion_call_raises_and_sends_no_other(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        ids = [backend.put(f"f{index:03d}.txt", owner="missions:m1").id for index in range(150)]
        backend.fail_next(grpc.StatusCode.INTERNAL, "Error deleting files: socket hang up", times=3)

        with pytest.raises(FilesystemServiceError, match=r"\[INTERNAL\] Error deleting files"):
            await filesystem.delete_files(FileFilter(file_ids=ids), permanent=True)

        assert backend.rpcs() == ["DeleteFiles"] * 3
        assert sorted(backend.files) == sorted(ids)

    async def test_a_deletion_that_selects_the_same_files_again_stops(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        """Soft-deleting DELETED files marks the same 100 again on every call: no call may be sent forever."""
        for index in range(150):
            backend.put(f"tmp_{index:03d}.txt", owner="missions:m1", status=5)

        results, deleted, _failed = await filesystem.delete_files(FileFilter(prefix="tmp_", status="DELETED"))

        assert (len(results), deleted) == (100, 100)
        assert backend.rpcs() == ["DeleteFiles"] * 2

    @pytest.mark.parametrize(
        ("operation", "context"),
        [
            ("list", Context.ORGANIZATIONS),
            ("delete", Context.USERS),
            ("delete", Context.ORGANIZATIONS),
        ],
    )
    async def test_a_context_the_route_refuses_raises_before_any_call(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, operation: str, context: Context
    ) -> None:
        """The back answers INVALID_ARGUMENT "Missing or unsupported context" (middleware.ts resolveContext)."""
        stored = backend.put("a.txt", owner="missions:m1")
        calls = {
            "list": lambda: filesystem.get_files(FileFilter(context=context)),
            "delete": lambda: filesystem.delete_files(FileFilter(context=context, file_ids=[stored.id])),
        }

        with pytest.raises(FilesystemServiceError, match=f"no {context.name} context"):
            await calls[operation]()

        assert backend.rpcs() == []

    @pytest.mark.parametrize(
        ("context", "kind"),
        [(Context.USERS, filesystem_enums_pb2.USERS), (Context.ORGANIZATIONS, filesystem_enums_pb2.ORGANIZATIONS)],
    )
    async def test_a_public_file_is_read_under_any_context(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend, context: Context, kind: int
    ) -> None:
        """GetFile of a PUBLIC file skips the context check (files/index.ts unlessPublicFile, middleware.ts:402-424)."""
        public = backend.put("public.txt", b"open", owner="missions:other", visibility=common_enums_pb2.PUBLIC)
        private = backend.put("private.txt", owner="missions:other", visibility=common_enums_pb2.PRIVATE)

        read = await filesystem.get_file(public.id, context=context, include_content=True)
        with pytest.raises(FilesystemServiceError, match=r"\[INVALID_ARGUMENT\] Missing or unsupported context"):
            await filesystem.get_file(private.id, context=context)

        assert (read.id, read.content) == (public.id, b"open")
        assert [request.context for request in backend.requests("GetFile")] == [kind] * 2

    async def test_an_unspecified_scope_in_a_filter_constrains_nothing(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        """``FileFilter.visibilities`` items are ``not_in: [0]``: the back refuses UNSPECIFIED."""
        public = backend.put("public.txt", owner="missions:m1", visibility=common_enums_pb2.PUBLIC)
        private = backend.put("private.txt", owner="missions:m1", visibility=common_enums_pb2.PRIVATE)

        alone, _ = await filesystem.get_files(FileFilter(visibilities=[Visibility.UNSPECIFIED]))
        mixed, _ = await filesystem.get_files(FileFilter(visibilities=[Visibility.UNSPECIFIED, Visibility.PUBLIC]))

        assert [list(request.filter.visibilities) for request in backend.requests("ListFiles")] == [[], [1]]
        assert sorted(record.id for record in alone) == sorted([public.id, private.id])
        assert [record.id for record in mixed] == [public.id]
        assert backend.refused == []

    async def test_iter_files_reads_every_page_when_the_backend_reports_no_total(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        files = [backend.put(f"f{index}.txt", owner="missions:m1") for index in range(3)]
        for page in (files[:2], files[2:]):
            backend.answer_next(
                "ListFiles",
                filesystem_dto_pb2.ListFilesResponse(
                    results=[filesystem_messages_pb2.FileResult(identifier=file.id, file=file) for file in page],
                    bulk=bulk_pb2.BulkResponse(total_processed=len(page)),
                ),
            )

        names = [record.name async for record in filesystem.iter_files(FileFilter(), page_size=2)]

        assert names == ["f0.txt", "f1.txt", "f2.txt"]
        assert [request.pagination.offset for request in backend.requests("ListFiles")] == [0, 2]

    async def test_iter_files_stops_on_a_page_repeated_by_a_backend_ignoring_the_offset(
        self, filesystem: GrpcFilesystem, backend: FilesystemBackend
    ) -> None:
        files = [backend.put(f"f{index}.txt", owner="missions:m1") for index in range(2)]
        page = filesystem_dto_pb2.ListFilesResponse(
            results=[filesystem_messages_pb2.FileResult(identifier=file.id, file=file) for file in files],
            bulk=bulk_pb2.BulkResponse(total_processed=2),
        )
        backend.answer_next("ListFiles", page)
        backend.answer_next("ListFiles", page)

        names = [record.name async for record in filesystem.iter_files(FileFilter(), page_size=2)]

        assert names == ["f0.txt", "f1.txt"]
        assert backend.rpcs() == ["ListFiles"] * 2
