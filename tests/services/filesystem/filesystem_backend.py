"""In-memory FilesystemService behind a real ``grpc.aio`` server (not a test module).

The backend follows the protocol, never the SDK: every request is checked against its
``buf.validate`` rules, the owner comes from the request metadata, a stored file gets a
``files:`` id, a concrete visibility, a checksum and timestamps, and domain failures are
``OperationError`` outcomes on an OK status. Requests and responses cross a real channel, so
metadata is really serialized as a protobuf ``Struct`` and every reply is checked against the
rules of its own message before it leaves.

As the real back (horizon-back ``files/index.ts``, ``local.file-store.ts``, ``file.repository.ts``):
a soft-deleted file is left out unless a status filter names it, GetFile answers a NOT_FOUND
status, a deletion resolves at most 100 files per call, and a context the route does not take
(ORGANIZATIONS everywhere, USERS outside ListFiles) is refused with INVALID_ARGUMENT, except a
GetFile of a PUBLIC file, which skips the context check.
"""

from __future__ import annotations

import hashlib
import uuid
from typing import Any

import grpc
import grpc.aio
import protovalidate
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.filesystem.v1 import (
    filesystem_dto_pb2,
    filesystem_enums_pb2,
    filesystem_messages_pb2,
    filesystem_service_pb2_grpc,
)
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from google.protobuf import struct_pb2
from typing_extensions import Self

from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import ControlFlow, SecurityMode


class FilesystemBackend(filesystem_service_pb2_grpc.FilesystemServiceServicer):
    """FilesystemService double: owner-scoped files, protocol validation, queued faults and answers.

    Attributes:
        files: Stored files by id, in insertion order; ``File.context`` is the owner.
        contents: Stored bytes by file id.
        calls: Every request that reached the service, as (rpc name, request), in order.
        refused: (rpc name, details) of every request refused by the validation rules.
        headers: Request metadata of every call, in order.
        deadlines: Seconds left before the deadline of every call, None for a call without one, in order.
        default_visibility: Scope stamped on a file uploaded with ``VISIBILITY_UNSPECIFIED``.
    """

    DELETE_BATCH_SIZE = 100
    FILE_KINDS = frozenset({
        filesystem_enums_pb2.FILE_CONTEXT_UNSPECIFIED,
        filesystem_enums_pb2.MISSIONS,
        filesystem_enums_pb2.SETUPS,
    })

    def __init__(self) -> None:
        """Create an empty store behind a server that is not started yet."""
        self.files: dict[str, filesystem_messages_pb2.File] = {}
        self.contents: dict[str, bytes] = {}
        self.calls: list[tuple[str, Any]] = []
        self.refused: list[tuple[str, str]] = []
        self.headers: list[dict[str, str]] = []
        self.deadlines: list[float | None] = []
        self.default_visibility = common_enums_pb2.PRIVATE
        self.port = 0
        self._faults: list[tuple[grpc.StatusCode, str] | None] = []
        self._answers: dict[str, list[Any]] = {}
        self._server = grpc.aio.server()
        filesystem_service_pb2_grpc.add_FilesystemServiceServicer_to_server(self, self._server)

    async def __aenter__(self) -> Self:
        """Bind a free local port and start serving."""
        self.port = self._server.add_insecure_port("127.0.0.1:0")
        await self._server.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Stop the server at once."""
        await self._server.stop(None)

    def client_config(self) -> ClientConfig:
        """Return the config a ``GrpcFilesystem`` needs to dial this backend."""
        return ClientConfig(host="127.0.0.1", port=self.port, mode=ControlFlow.ASYNC, security=SecurityMode.INSECURE)

    def fail_next(self, code: grpc.StatusCode, details: str = "", times: int = 1, after: int = 0) -> None:
        """Abort ``times`` calls with a gRPC status, before any processing, once ``after`` calls went through."""
        self._faults.extend([None] * after + [(code, details)] * times)

    def answer_next(self, rpc: str, response: Any) -> None:
        """Answer the next valid ``rpc`` call with ``response`` instead of processing it."""
        self._answers.setdefault(rpc, []).append(response)

    def requests(self, rpc: str) -> list[Any]:
        """Return the requests received for ``rpc``, in order."""
        return [request for name, request in self.calls if name == rpc]

    def rpcs(self) -> list[str]:
        """Return the names of the RPCs received, in order."""
        return [name for name, _ in self.calls]

    def put(
        self,
        name: str,
        content: bytes = b"content",
        owner: str = "missions:backend",
        file_type: int = filesystem_enums_pb2.DOCUMENT,
        status: int = filesystem_enums_pb2.ACTIVE,
        visibility: int = common_enums_pb2.PRIVATE,
        content_type: str = "text/plain",
        metadata: dict[str, Any] | None = None,
    ) -> filesystem_messages_pb2.File:
        """Store a file as another writer would, without going through the client under test."""
        payload = struct_pb2.Struct()
        payload.update(metadata or {})
        file = filesystem_messages_pb2.File(
            id=f"files:{uuid.uuid4().hex}",
            context=owner,
            name=name,
            type=file_type,
            status=status,
            visibility=visibility,
            content_type=content_type,
            size_bytes=len(content),
            checksum=hashlib.sha256(content).hexdigest(),
            storage_uri=f"s3://bucket/{owner}/{name}",
            metadata=payload,
        )
        file.url = f"https://files.example.test/v1/files/{file.id}"
        file.created_at.GetCurrentTime()
        file.updated_at.CopyFrom(file.created_at)
        self.files[file.id] = file
        self.contents[file.id] = content
        return file

    @staticmethod
    def error(identifier: str, code: str, message: str) -> filesystem_messages_pb2.FileResult:
        """Build a ``FileResult`` holding an ``OperationError``."""
        return filesystem_messages_pb2.FileResult(
            identifier=identifier, error=bulk_pb2.OperationError(code=code, message=message)
        )

    @staticmethod
    def _owner(kind: int, context: grpc.aio.ServicerContext) -> str:
        """Resolve the owner context of a call from its metadata, as the service does."""
        headers = dict(context.invocation_metadata())
        if kind == filesystem_enums_pb2.SETUPS:
            return str(headers.get("x-setup-id", "setups:backend"))
        return str(headers.get("x-mission-id", "missions:backend"))

    def _visible(self, kind: int, context: grpc.aio.ServicerContext) -> list[filesystem_messages_pb2.File]:
        """Return the files a call of this context kind may read."""
        if kind in {filesystem_enums_pb2.USERS, filesystem_enums_pb2.ORGANIZATIONS}:
            return [file for file in self.files.values() if file.visibility != common_enums_pb2.PRIVATE]
        owner = self._owner(kind, context)
        return [file for file in self.files.values() if file.context == owner]

    @staticmethod
    def _matches(file: filesystem_messages_pb2.File, criteria: filesystem_messages_pb2.FileFilter) -> bool:
        """Check a stored file against a wire filter; an unset criterion matches everything."""
        return (
            (not criteria.ids or file.id in criteria.ids)
            and (not criteria.names or file.name in criteria.names)
            and (not criteria.types or file.type in criteria.types)
            and (file.status == criteria.status if criteria.status else file.status != filesystem_enums_pb2.DELETED)
            and (not criteria.visibilities or file.visibility in criteria.visibilities)
            and (not criteria.prefix or file.name.startswith(criteria.prefix))
            and (not criteria.content_type or file.content_type == criteria.content_type)
            and (not criteria.content_type_prefix or file.content_type.startswith(criteria.content_type_prefix))
            and file.size_bytes >= criteria.min_size_bytes
            and (not criteria.max_size_bytes or file.size_bytes <= criteria.max_size_bytes)
            and (
                not criteria.HasField("created_after")
                or file.created_at.ToNanoseconds() > criteria.created_after.ToNanoseconds()
            )
            and (
                not criteria.HasField("created_before")
                or file.created_at.ToNanoseconds() < criteria.created_before.ToNanoseconds()
            )
            and (
                not criteria.HasField("updated_after")
                or file.updated_at.ToNanoseconds() > criteria.updated_after.ToNanoseconds()
            )
            and (
                not criteria.HasField("updated_before")
                or file.updated_at.ToNanoseconds() < criteria.updated_before.ToNanoseconds()
            )
        )

    async def _admit(self, rpc: str, request: Any, context: grpc.aio.ServicerContext) -> Any:
        """Record the call, then apply a queued fault, the validation rules and a queued answer."""
        self.calls.append((rpc, request))
        self.headers.append({key: str(value) for key, value in context.invocation_metadata()})
        self.deadlines.append(context.time_remaining())
        if self._faults and (fault := self._faults.pop(0)) is not None:
            await context.abort(*fault)
        try:
            protovalidate.validate(request)
        except protovalidate.ValidationError as e:
            details = "; ".join(
                f"{'.'.join(el.field_name for el in (v.proto.field.elements if v.proto.field else ())) or v.proto.rule_id}: {v.proto.message}"
                for v in e.violations
            )
            self.refused.append((rpc, details))
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"invalid {request.DESCRIPTOR.name}: {details}")
        answers = self._answers.get(rpc)
        return answers.pop(0) if answers else None

    @staticmethod
    async def _refuse_context(kind: int, allowed: frozenset[int], context: grpc.aio.ServicerContext) -> None:
        """Abort a call naming a context kind its route does not take, as ``resolveContext`` does."""
        if kind not in allowed:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Missing or unsupported context")

    def _result(
        self, file: filesystem_messages_pb2.File, *, with_content: bool = False
    ) -> filesystem_messages_pb2.FileResult:
        """Wrap a stored file in a result, checked against the rules of ``File``."""
        sent = filesystem_messages_pb2.File()
        sent.CopyFrom(file)
        if with_content:
            sent.content = self.contents[file.id]
        protovalidate.validate(sent)
        return filesystem_messages_pb2.FileResult(identifier=file.id, file=sent)

    async def UploadFiles(
        self, request: filesystem_dto_pb2.UploadFilesRequest, context: grpc.aio.ServicerContext
    ) -> filesystem_dto_pb2.UploadFilesResponse:
        if (answer := await self._admit("UploadFiles", request, context)) is not None:
            return answer
        results = []
        for data in request.files:
            owner = self._owner(data.context, context)
            existing = next((f for f in self.files.values() if f.context == owner and f.name == data.name), None)
            if existing is not None and not data.replace_if_exists:
                results.append(self.error(data.name, "ALREADY_EXISTS", f"File {data.name} already exists"))
                continue
            file = existing if existing is not None else filesystem_messages_pb2.File(id=f"files:{uuid.uuid4().hex}")
            file.context = owner
            file.name = data.name
            file.type = data.type
            file.status = data.status
            file.visibility = data.visibility or self.default_visibility
            file.content_type = data.content_type
            file.size_bytes = len(data.content)
            file.checksum = hashlib.sha256(data.content).hexdigest()
            file.storage_uri = f"s3://bucket/{owner}/{data.name}"
            file.url = f"https://files.example.test/v1/files/{file.id}"
            file.metadata.CopyFrom(data.metadata)
            file.updated_at.GetCurrentTime()
            if existing is None:
                file.created_at.CopyFrom(file.updated_at)
            self.files[file.id] = file
            self.contents[file.id] = data.content
            results.append(self._result(file))
        return filesystem_dto_pb2.UploadFilesResponse(
            results=results,
            bulk=bulk_pb2.BulkResponse(
                total_processed=len(results),
                total_failed=sum(result.WhichOneof("outcome") == "error" for result in results),
            ),
        )

    async def GetFile(
        self, request: filesystem_dto_pb2.GetFileRequest, context: grpc.aio.ServicerContext
    ) -> filesystem_dto_pb2.GetFileResponse:
        if (answer := await self._admit("GetFile", request, context)) is not None:
            return answer
        file = self.files.get(request.file_id)
        if file is None or file.visibility != common_enums_pb2.PUBLIC:
            # A PUBLIC file is read by any caller under any context, unscoped (files/index.ts unlessPublicFile)
            await self._refuse_context(request.context, self.FILE_KINDS, context)
            file = next((f for f in self._visible(request.context, context) if f.id == request.file_id), None)
        if file is None or file.status == filesystem_enums_pb2.DELETED:
            await context.abort(grpc.StatusCode.NOT_FOUND, "File not found")
        return filesystem_dto_pb2.GetFileResponse(result=self._result(file, with_content=request.include_content))

    async def ListFiles(
        self, request: filesystem_dto_pb2.ListFilesRequest, context: grpc.aio.ServicerContext
    ) -> filesystem_dto_pb2.ListFilesResponse:
        if (answer := await self._admit("ListFiles", request, context)) is not None:
            return answer
        await self._refuse_context(request.context, self.FILE_KINDS | {filesystem_enums_pb2.USERS}, context)
        matched = [f for f in self._visible(request.context, context) if self._matches(f, request.filter)]
        if request.pagination.order == "name":
            matched.sort(key=lambda f: f.name, reverse=request.pagination.descending)
        elif request.pagination.order == "size_bytes":
            matched.sort(key=lambda f: f.size_bytes, reverse=request.pagination.descending)
        elif request.pagination.order in {"created_at", "updated_at"}:
            matched.sort(
                key=lambda f: (
                    f.created_at if request.pagination.order == "created_at" else f.updated_at
                ).ToNanoseconds(),
                reverse=request.pagination.descending,
            )
        limit = request.pagination.limit if request.HasField("pagination") else 100
        page = matched[request.pagination.offset : request.pagination.offset + limit]
        return filesystem_dto_pb2.ListFilesResponse(
            results=[self._result(file, with_content=request.include_content) for file in page],
            bulk=bulk_pb2.BulkResponse(
                total_processed=len(page), pagination=pagination_pb2.PaginationResponse(total_count=len(matched))
            ),
        )

    async def UpdateFile(
        self, request: filesystem_dto_pb2.UpdateFileRequest, context: grpc.aio.ServicerContext
    ) -> filesystem_dto_pb2.UpdateFileResponse:
        if (answer := await self._admit("UpdateFile", request, context)) is not None:
            return answer
        owner = self._owner(request.context, context)
        file = self.files.get(request.file_id)
        if file is None or file.context != owner or file.status == filesystem_enums_pb2.DELETED:
            # The real back reads only ACTIVE, UPLOADING, PROCESSING, ARCHIVED and ERROR files.
            return filesystem_dto_pb2.UpdateFileResponse(
                result=self.error(request.file_id, "NOT_FOUND", f"File {request.file_id} does not exist")
            )
        if request.HasField("new_name"):
            if any(f.context == owner and f.name == request.new_name and f.id != file.id for f in self.files.values()):
                return filesystem_dto_pb2.UpdateFileResponse(
                    result=self.error(request.file_id, "ALREADY_EXISTS", f"File {request.new_name} already exists")
                )
            # The real back allows a name another file holds (it keys bytes by id and name); this fake still
            # refuses it above. The storage key never changes on a rename.
            file.name = request.new_name
        if request.HasField("content"):
            self.contents[file.id] = request.content
            file.size_bytes = len(request.content)
            file.checksum = hashlib.sha256(request.content).hexdigest()
        if request.HasField("content_type"):
            file.content_type = request.content_type
        if request.HasField("type"):
            file.type = request.type
        if request.HasField("status"):
            file.status = request.status
        if request.visibility:
            file.visibility = request.visibility
        if request.HasField("metadata"):
            file.metadata.CopyFrom(request.metadata)  # replaced as a whole, not merged, as the real back does
        file.updated_at.GetCurrentTime()
        return filesystem_dto_pb2.UpdateFileResponse(result=self._result(file))

    async def DeleteFiles(
        self, request: filesystem_dto_pb2.DeleteFilesRequest, context: grpc.aio.ServicerContext
    ) -> filesystem_dto_pb2.DeleteFilesResponse:
        if (answer := await self._admit("DeleteFiles", request, context)) is not None:
            return answer
        await self._refuse_context(request.context, self.FILE_KINDS, context)
        owner = self._owner(request.context, context)
        results = []
        selected = [f for f in self.files.values() if f.context == owner and self._matches(f, request.filter)]
        for file in selected[: self.DELETE_BATCH_SIZE]:
            if request.permanent:
                del self.files[file.id]
                del self.contents[file.id]
            else:
                file.status = filesystem_enums_pb2.DELETED
                file.updated_at.GetCurrentTime()
            results.append(self._result(file))
        return filesystem_dto_pb2.DeleteFilesResponse(
            results=results, bulk=bulk_pb2.BulkResponse(total_processed=len(results))
        )
