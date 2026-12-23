"""In-memory StorageService behind a real ``grpc.aio`` server (not a test module).

The backend follows the protocol, never the SDK: every request is checked against its
``buf.validate`` rules, the owner comes from the request metadata, a stored record gets a
``storage:`` id, a concrete visibility and timestamps, a create is an upsert and an empty payload is
refused (as Horizon's ``storage.repository.ts:119-123`` and ``storage.schema.ts:88-90,104-106``), and
domain failures are ``OperationError`` outcomes on an OK status. Requests and responses cross a real channel, so the payload is really
serialized as a protobuf ``Struct``, and every stored record is checked against the rules of its
own message before it leaves.
"""

from __future__ import annotations

import logging
import uuid
from typing import Any

import grpc
import grpc.aio
import protovalidate
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.storage.v1 import (
    storage_dto_pb2,
    storage_enums_pb2,
    storage_messages_pb2,
    storage_service_pb2_grpc,
)
from google.protobuf import struct_pb2, timestamp_pb2
from typing_extensions import Self

from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import ControlFlow, SecurityMode


class SdkLogTap(logging.Handler):
    """Collects what the SDK logs while attached to the ``digitalkin`` logger.

    Attributes:
        entries: (level, rendered message) of every record, in order.
    """

    def __init__(self) -> None:
        """Start with no captured entry."""
        super().__init__(logging.DEBUG)
        self.entries: list[tuple[int, str]] = []
        self._previous_level = logging.NOTSET

    def emit(self, record: logging.LogRecord) -> None:
        self.entries.append((record.levelno, record.getMessage()))

    def __enter__(self) -> Self:
        """Attach to the SDK logger at DEBUG."""
        target = logging.getLogger("digitalkin")
        self._previous_level = target.level
        target.setLevel(logging.DEBUG)
        target.addHandler(self)
        return self

    def __exit__(self, *_exc: object) -> None:
        """Detach and restore the logger level."""
        target = logging.getLogger("digitalkin")
        target.removeHandler(self)
        target.setLevel(self._previous_level)

    def messages(self, level: int = logging.DEBUG, containing: str = "") -> list[str]:
        """Return the messages logged at ``level`` or above that contain ``containing``."""
        return [message for logged, message in self.entries if logged >= level and containing in message]


class StorageBackend(storage_service_pb2_grpc.StorageServiceServicer):
    """StorageService double: owner-scoped records, protocol validation, queued faults and answers.

    Attributes:
        records: Stored records keyed by (owner context, collection, record id), in insertion order.
        calls: Every request that reached the service, as (rpc name, request), in order.
        refused: (rpc name, details) of every request refused by the validation rules.
        headers: Request metadata of every call, in order.
        default_visibility: Scope stamped on a record created with ``VISIBILITY_UNSPECIFIED``.
        not_found_as_status: Answer an absent record with a ``NOT_FOUND`` status instead of an outcome.
        without_total: Leave ``total_count`` at 0 in listings, as a backend that does not count.
    """

    def __init__(self) -> None:
        """Create an empty store behind a server that is not started yet."""
        self.records: dict[tuple[str, str, str], storage_messages_pb2.StorageRecord] = {}
        self.calls: list[tuple[str, Any]] = []
        self.refused: list[tuple[str, str]] = []
        self.headers: list[dict[str, str]] = []
        self.default_visibility = common_enums_pb2.PRIVATE
        self.not_found_as_status = False
        self.without_total = False
        self.port = 0
        self._faults: list[tuple[grpc.StatusCode, str]] = []
        self._answers: dict[str, list[Any]] = {}
        self._server = grpc.aio.server()
        storage_service_pb2_grpc.add_StorageServiceServicer_to_server(self, self._server)

    async def __aenter__(self) -> Self:
        """Bind a free local port and start serving."""
        self.port = self._server.add_insecure_port("127.0.0.1:0")
        await self._server.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Stop the server at once."""
        await self._server.stop(None)

    def client_config(self) -> ClientConfig:
        """Return the config a ``GrpcStorage`` needs to dial this backend."""
        return ClientConfig(host="127.0.0.1", port=self.port, mode=ControlFlow.ASYNC, security=SecurityMode.INSECURE)

    def fail_next(self, code: grpc.StatusCode, details: str = "", times: int = 1) -> None:
        """Abort the next ``times`` calls with a gRPC status, before any processing."""
        self._faults.extend([(code, details)] * times)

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
        owner: str,
        collection: str,
        record_id: str,
        data: dict[str, Any],
        visibility: int = common_enums_pb2.PRIVATE,
        data_type: int = storage_enums_pb2.OUTPUT,
    ) -> storage_messages_pb2.StorageRecord:
        """Store a record as another writer would, without going through the client under test."""
        payload = struct_pb2.Struct()
        payload.update(data)
        now = timestamp_pb2.Timestamp()
        now.GetCurrentTime()
        record = storage_messages_pb2.StorageRecord(
            storage_id=f"storage:{uuid.uuid4().hex}",
            context=owner,
            collection=collection,
            record_id=record_id,
            data_type=data_type,
            visibility=visibility,
            data=payload,
            created_at=now,
            updated_at=now,
        )
        self.records[owner, collection, record_id] = record
        return record

    @staticmethod
    def error(identifier: str, code: str, message: str) -> storage_messages_pb2.StorageResult:
        """Build a ``StorageResult`` holding an ``OperationError``."""
        return storage_messages_pb2.StorageResult(
            identifier=identifier, error=bulk_pb2.OperationError(code=code, message=message)
        )

    @staticmethod
    def _owner(kind: int, context: grpc.aio.ServicerContext) -> str:
        """Resolve the owner context of a call from its metadata, as the service does."""
        headers = dict(context.invocation_metadata())
        if kind == storage_enums_pb2.SETUP_VERSIONS:
            return "setup_versions:" + headers.get("x-setup-id", "setups:backend").split(":", 1)[-1]
        return headers.get("x-mission-id", "missions:backend")

    async def _admit(self, rpc: str, request: Any, context: grpc.aio.ServicerContext) -> Any:
        """Record the call, then apply a queued fault, the validation rules and a queued answer."""
        self.calls.append((rpc, request))
        self.headers.append({key: str(value) for key, value in context.invocation_metadata()})
        if self._faults:
            code, details = self._faults.pop(0)
            await context.abort(code, details)
        try:
            protovalidate.validate(request)
        except protovalidate.ValidationError as e:
            details = "; ".join(
                f"{'.'.join(el.field_name for el in (v.proto.field.elements if v.proto.field else ())) or v.proto.rule_id}: {v.proto.message}"
                for v in e.violations
            )
            self.refused.append((rpc, details))
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"invalid {request.DESCRIPTOR.name}: {details}")
        if request.context == storage_enums_pb2.ORGANIZATIONS:
            # The services provider has no organization scope for storage, on any RPC.
            self.refused.append((rpc, "context: organization"))
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Missing or unsupported context")
        answers = self._answers.get(rpc)
        return answers.pop(0) if answers else None

    @staticmethod
    def _result(record: storage_messages_pb2.StorageRecord) -> storage_messages_pb2.StorageResult:
        """Wrap a stored record in a result, checked against the rules of ``StorageRecord``."""
        protovalidate.validate(record)
        return storage_messages_pb2.StorageResult(identifier=record.record_id, record=record)

    @staticmethod
    async def _refuse_empty(data: struct_pb2.Struct, context: grpc.aio.ServicerContext) -> None:
        """Refuse a payload without any field, as Horizon's ``zStorageCreate`` / ``zStorageUpdate`` do."""
        if not data.fields:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Data cannot be empty")

    async def _absent(self, record_id: str, context: grpc.aio.ServicerContext) -> storage_messages_pb2.StorageResult:
        """Report an absent record, as a status or as an outcome."""
        if self.not_found_as_status:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"Record {record_id} not found")
        return self.error(record_id, "NOT_FOUND", f"Record {record_id} not found")

    async def CreateRecord(
        self, request: storage_dto_pb2.CreateRecordRequest, context: grpc.aio.ServicerContext
    ) -> storage_dto_pb2.CreateRecordResponse:
        if (answer := await self._admit("CreateRecord", request, context)) is not None:
            return answer
        if request.context == storage_enums_pb2.USERS:
            return storage_dto_pb2.CreateRecordResponse(
                result=self.error(request.record_id, "PERMISSION_DENIED", "cross-owner scopes are read-only")
            )
        await self._refuse_empty(request.data, context)
        owner = self._owner(request.context, context)
        replaced = self.records.get((owner, request.collection, request.record_id))
        if replaced is not None:
            # Horizon's CreateRecord is an upsert on (context, collection, record_id, owner).
            replaced.data.CopyFrom(request.data)
            replaced.data_type = request.data_type
            replaced.visibility = request.visibility or self.default_visibility
            replaced.updated_at.GetCurrentTime()
            return storage_dto_pb2.CreateRecordResponse(result=self._result(replaced))
        now = timestamp_pb2.Timestamp()
        now.GetCurrentTime()
        record = storage_messages_pb2.StorageRecord(
            storage_id=f"storage:{uuid.uuid4().hex}",
            context=owner,
            collection=request.collection,
            record_id=request.record_id,
            data_type=request.data_type,
            visibility=request.visibility or self.default_visibility,
            data=request.data,
            created_at=now,
            updated_at=now,
        )
        self.records[owner, request.collection, request.record_id] = record
        return storage_dto_pb2.CreateRecordResponse(result=self._result(record))

    async def GetRecord(
        self, request: storage_dto_pb2.GetRecordRequest, context: grpc.aio.ServicerContext
    ) -> storage_dto_pb2.GetRecordResponse:
        if (answer := await self._admit("GetRecord", request, context)) is not None:
            return answer
        record = self.records.get((self._owner(request.context, context), request.collection, request.record_id))
        if record is None or (request.HasField("storage_id") and request.storage_id != record.storage_id):
            return storage_dto_pb2.GetRecordResponse(result=await self._absent(request.record_id, context))
        return storage_dto_pb2.GetRecordResponse(result=self._result(record))

    async def UpdateRecord(
        self, request: storage_dto_pb2.UpdateRecordRequest, context: grpc.aio.ServicerContext
    ) -> storage_dto_pb2.UpdateRecordResponse:
        if (answer := await self._admit("UpdateRecord", request, context)) is not None:
            return answer
        record = self.records.get((self._owner(request.context, context), request.collection, request.record_id))
        if record is None:
            return storage_dto_pb2.UpdateRecordResponse(result=await self._absent(request.record_id, context))
        await self._refuse_empty(request.data, context)
        record.data.CopyFrom(request.data)
        record.updated_at.GetCurrentTime()
        if request.visibility:
            record.visibility = request.visibility
        return storage_dto_pb2.UpdateRecordResponse(result=self._result(record))

    async def DeleteRecord(
        self, request: storage_dto_pb2.DeleteRecordRequest, context: grpc.aio.ServicerContext
    ) -> storage_dto_pb2.DeleteRecordResponse:
        if (answer := await self._admit("DeleteRecord", request, context)) is not None:
            return answer
        record = self.records.pop((self._owner(request.context, context), request.collection, request.record_id), None)
        if record is None:
            return storage_dto_pb2.DeleteRecordResponse(result=await self._absent(request.record_id, context))
        return storage_dto_pb2.DeleteRecordResponse(result=self._result(record))

    async def ListRecords(
        self, request: storage_dto_pb2.ListRecordsRequest, context: grpc.aio.ServicerContext
    ) -> storage_dto_pb2.ListRecordsResponse:
        if (answer := await self._admit("ListRecords", request, context)) is not None:
            return answer
        owner = self._owner(request.context, context)
        cross_owner = request.context == storage_enums_pb2.USERS
        matched = [
            record
            for (record_owner, collection, record_id), record in self.records.items()
            if collection == request.collection
            and (record.visibility != common_enums_pb2.PRIVATE if cross_owner else record_owner == owner)
            and (not request.visibilities or record.visibility in request.visibilities)
            and (not request.HasField("record_id") or record_id == request.record_id)
        ]
        limit = request.pagination.limit if request.HasField("pagination") else 20
        offset = request.pagination.offset if request.HasField("pagination") else 0
        page = matched[offset : offset + limit]
        return storage_dto_pb2.ListRecordsResponse(
            results=[self._result(record) for record in page],
            bulk=bulk_pb2.BulkResponse(
                total_processed=len(page),
                pagination=pagination_pb2.PaginationResponse(total_count=0 if self.without_total else len(matched)),
            ),
        )

    async def DeleteCollection(
        self, request: storage_dto_pb2.DeleteCollectionRequest, context: grpc.aio.ServicerContext
    ) -> storage_dto_pb2.DeleteCollectionResponse:
        if (answer := await self._admit("DeleteCollection", request, context)) is not None:
            return answer
        owner = self._owner(request.context, context)
        removed = [key for key in self.records if key[0] == owner and key[1] == request.collection]
        for key in removed:
            del self.records[key]
        return storage_dto_pb2.DeleteCollectionResponse(bulk=bulk_pb2.BulkResponse(total_processed=len(removed)))
