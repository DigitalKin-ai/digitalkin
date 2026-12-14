"""In-memory Storage *service* for the agno db and compaction tests.

It sits behind the gRPC stub of a real ``GrpcStorage`` and speaks real protobuf, so every record a
test reads went through the ``Struct`` round-trip, the 100-record page cap and Horizon's answers:
a create is an upsert (``storage.repository.ts:119-123``), an absent record is a ``NOT_FOUND`` status
(``storage/index.ts:201-203,231-233,298-300``), a payload over 4 MiB of JSON is an ``INVALID_ARGUMENT``
status (``storage.schema.ts:91,107``, ``storage/index.ts:151-153,265-268``), and a listing result can
be an ``OperationError``. Nothing here imports SDK conversion code: the SDK side under test is the
only one converting.
"""

import asyncio
import json
from typing import Any, ClassVar

import grpc
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.storage.v1 import storage_dto_pb2, storage_enums_pb2, storage_messages_pb2
from google.protobuf.json_format import MessageToDict
from google.protobuf.struct_pb2 import Struct, Value
from pydantic import BaseModel

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.grpc_servers.models import ClientConfig, ControlFlow, SecurityMode
from digitalkin.services.storage.grpc_storage import GrpcStorage


class StorageBackend:
    """The storage service of one mission: records keyed by (context kind, collection, record id).

    Attributes:
        records: Stored protobuf records, in creation order.
        calls: ``(rpc, request)`` of every call received, in order.
        failures: Outcome of the next calls of an RPC, by RPC name: an exception to raise, or None to answer.
        refusals: ``OperationError`` codes the next ``DeleteRecord`` calls answer under an OK status.
        unreadable: Record ids a listing answers with an ``OperationError`` result.
        page_cap: Most records one ``ListRecords`` call returns.
        drop_nulls: Store payloads without their null fields, as the production database does.
        writes: Creates and updates that changed a record.
        max_data_bytes: Largest payload stored, in UTF-8 bytes of its JSON (``STORAGE_MAX_DATA_BYTES``).
        opened: Every ``GrpcStorage`` built over any backend and not yet released by :meth:`close_all`.
    """

    opened: ClassVar[list[GrpcStorage]] = []

    def __init__(self) -> None:
        self.records: dict[tuple[int, str, str], storage_messages_pb2.StorageRecord] = {}
        self.calls: list[tuple[str, Any]] = []
        self.failures: dict[str, list[Exception | None]] = {}
        self.refusals: list[str] = []
        self.unreadable: set[str] = set()
        self.page_cap = 100
        self.drop_nulls = False
        self.writes = 0
        self.max_data_bytes = 4 * 1024 * 1024
        self._created = 0

    @classmethod
    async def close_all(cls) -> None:
        """Release the channel ref of every client built so far.

        An unreleased ref keeps the ``StorageService`` circuit breaker alive for the tests that follow.
        """
        while cls.opened:
            await cls.opened.pop().close()

    def client(self, config: dict[str, type[BaseModel]], mission_id: str = "missions:m1") -> GrpcStorage:
        """Build a real ``GrpcStorage`` whose stub is this backend.

        Args:
            config: Collection name to model, as registered on the storage service.
            mission_id: Mission the strategy belongs to.

        Returns:
            The storage strategy, talking protobuf to this backend.
        """
        CircuitBreaker.clear_all()
        storage = GrpcStorage(
            mission_id,
            "setups:s1",
            "setup_versions:v1",
            config,
            ClientConfig(
                host="localhost",
                port=50051,
                mode=ControlFlow.ASYNC,
                security=SecurityMode.INSECURE,
                credentials=None,
            ),
        )
        storage.stub = self
        StorageBackend.opened.append(storage)
        return storage

    def fail_next(self, rpc: str, *errors: Exception | None) -> None:
        """Queue the outcome of the next calls of one RPC.

        Args:
            rpc: RPC name (``GetRecord``, ``UpdateRecord``, ...).
            *errors: One per call, in order: an exception to raise, or None to answer normally.
        """
        self.failures.setdefault(rpc, []).extend(errors)

    @staticmethod
    def refusal(code: grpc.StatusCode = grpc.StatusCode.ABORTED) -> grpc.aio.AioRpcError:
        """Build the error a failed call raises on the client.

        Args:
            code: Status of the failed call; the default is not one the client retries.

        Returns:
            The gRPC error.
        """
        return grpc.aio.AioRpcError(code, grpc.aio.Metadata(), grpc.aio.Metadata(), details="storage refused the call")

    @staticmethod
    def _without_nulls(value: Value) -> None:
        kind = value.WhichOneof("kind")
        if kind == "struct_value":
            for key in [k for k, v in value.struct_value.fields.items() if v.WhichOneof("kind") == "null_value"]:
                del value.struct_value.fields[key]
            for child in value.struct_value.fields.values():
                StorageBackend._without_nulls(child)
        elif kind == "list_value":
            for child in value.list_value.values:
                StorageBackend._without_nulls(child)

    def _payload(self, data: Struct) -> Struct:
        if not self.drop_nulls:
            return data
        wrapper = Value(struct_value=data)
        StorageBackend._without_nulls(wrapper)
        return wrapper.struct_value

    def seed(self, collection: str, record_id: str, data: dict[str, Any]) -> None:
        """Store a record as another writer would, whatever its shape.

        Args:
            collection: Collection of the record.
            record_id: Id of the record.
            data: Payload, not validated against any model.
        """
        payload = Struct()
        payload.update(data)
        self._put(storage_enums_pb2.MISSIONS, collection, record_id, payload, storage_enums_pb2.OUTPUT, 0)

    def data(self, collection: str, record_id: str) -> dict[str, Any] | None:
        """Read a stored payload as the service holds it (numbers are doubles).

        Args:
            collection: Collection of the record.
            record_id: Id of the record.

        Returns:
            The payload as a plain dict, or None when the record does not exist.
        """
        record = self.records.get((storage_enums_pb2.MISSIONS, collection, record_id))
        if record is None:
            return None
        return MessageToDict(record.data)

    def count(self, rpc: str) -> int:
        """Count the calls one RPC received.

        Args:
            rpc: RPC name.

        Returns:
            Number of calls.
        """
        return sum(1 for name, _ in self.calls if name == rpc)

    def _put(
        self,
        context: int,
        collection: str,
        record_id: str,
        data: Struct,
        data_type: int,
        visibility: int,
    ) -> storage_messages_pb2.StorageRecord:
        self._created += 1
        record = storage_messages_pb2.StorageRecord(
            storage_id=f"storage:{self._created}",
            context="missions:m1",
            collection=collection,
            record_id=record_id,
            data_type=data_type,
            visibility=visibility,
            data=data,
        )
        record.created_at.GetCurrentTime()
        record.updated_at.GetCurrentTime()
        self.records[context, collection, record_id] = record
        return record

    async def _enter(self, rpc: str, request: Any) -> None:
        self.calls.append((rpc, request))
        await asyncio.sleep(0)  # a real call leaves the event loop: concurrent callers interleave here
        queued = self.failures.get(rpc)
        if queued:
            error = queued.pop(0)
            if error is not None:
                raise error

    @staticmethod
    def _missing(record_id: str) -> grpc.aio.AioRpcError:
        """Horizon's answer for an absent record: a ``NOT_FOUND`` status, not an outcome.

        Returns:
            The error the stub raises.
        """
        return grpc.aio.AioRpcError(
            grpc.StatusCode.NOT_FOUND, grpc.aio.Metadata(), grpc.aio.Metadata(), details=f"No data found: {record_id}"
        )

    @staticmethod
    def _js(value: Any) -> Any:
        """A decoded payload as JavaScript holds it: a whole double prints without a fraction."""
        if isinstance(value, dict):
            return {key: StorageBackend._js(child) for key, child in value.items()}
        if isinstance(value, list):
            return [StorageBackend._js(child) for child in value]
        return int(value) if isinstance(value, float) and value.is_integer() else value

    def _check_size(self, data: Struct) -> None:
        """Refuse a payload over ``max_data_bytes``, measured as ``getDataByteSize`` does (``storage.limits.ts:47-49``).

        Raises:
            grpc.aio.AioRpcError: ``INVALID_ARGUMENT`` with Horizon's message, for a payload too large.
        """
        text = json.dumps(self._js(MessageToDict(data)), separators=(",", ":"), ensure_ascii=False)
        if len(text.encode()) > self.max_data_bytes:
            raise grpc.aio.AioRpcError(
                grpc.StatusCode.INVALID_ARGUMENT,
                grpc.aio.Metadata(),
                grpc.aio.Metadata(),
                details=f"data exceeds maximum size of {self.max_data_bytes} bytes",
            )

    async def CreateRecord(
        self, request: storage_dto_pb2.CreateRecordRequest, **_: Any
    ) -> storage_dto_pb2.CreateRecordResponse:
        """Create a record, or replace the one stored under its key (Horizon's upsert).

        A replaced record keeps its ``storage_id`` and creation time.

        Args:
            request: The create request.
            **_: ``timeout`` and ``metadata`` of the call.

        Returns:
            The stored record.
        """
        await self._enter("CreateRecord", request)
        self._check_size(request.data)
        self.writes += 1
        replaced = self.records.get((request.context, request.collection, request.record_id))
        if replaced is not None:
            replaced.data.CopyFrom(self._payload(request.data))
            replaced.data_type = request.data_type
            replaced.visibility = request.visibility
            replaced.updated_at.GetCurrentTime()
            return storage_dto_pb2.CreateRecordResponse(
                result=storage_messages_pb2.StorageResult(identifier=request.record_id, record=replaced)
            )
        record = self._put(
            request.context,
            request.collection,
            request.record_id,
            self._payload(request.data),
            request.data_type,
            request.visibility,
        )
        return storage_dto_pb2.CreateRecordResponse(
            result=storage_messages_pb2.StorageResult(identifier=request.record_id, record=record)
        )

    async def GetRecord(self, request: storage_dto_pb2.GetRecordRequest, **_: Any) -> storage_dto_pb2.GetRecordResponse:
        """Read a record.

        Args:
            request: The read request.
            **_: ``timeout`` and ``metadata`` of the call.

        Returns:
            The record.

        Raises:
            grpc.aio.AioRpcError: ``NOT_FOUND`` for an absent record.
        """
        await self._enter("GetRecord", request)
        record = self.records.get((request.context, request.collection, request.record_id))
        if record is None:
            raise self._missing(request.record_id)
        return storage_dto_pb2.GetRecordResponse(
            result=storage_messages_pb2.StorageResult(identifier=request.record_id, record=record)
        )

    async def UpdateRecord(
        self, request: storage_dto_pb2.UpdateRecordRequest, **_: Any
    ) -> storage_dto_pb2.UpdateRecordResponse:
        """Replace a record's payload.

        Args:
            request: The update request.
            **_: ``timeout`` and ``metadata`` of the call.

        Returns:
            The updated record.

        Raises:
            grpc.aio.AioRpcError: ``NOT_FOUND`` for an absent record, ``INVALID_ARGUMENT`` for a payload too large.
        """
        await self._enter("UpdateRecord", request)
        record = self.records.get((request.context, request.collection, request.record_id))
        if record is None:
            raise self._missing(request.record_id)
        self._check_size(request.data)
        self.writes += 1
        record.data.CopyFrom(self._payload(request.data))
        if request.visibility:
            record.visibility = request.visibility
        record.updated_at.GetCurrentTime()
        return storage_dto_pb2.UpdateRecordResponse(
            result=storage_messages_pb2.StorageResult(identifier=request.record_id, record=record)
        )

    async def DeleteRecord(
        self, request: storage_dto_pb2.DeleteRecordRequest, **_: Any
    ) -> storage_dto_pb2.DeleteRecordResponse:
        """Delete a record.

        Args:
            request: The delete request.
            **_: ``timeout`` and ``metadata`` of the call.

        Returns:
            The deleted record, or a queued refusal.

        Raises:
            grpc.aio.AioRpcError: ``NOT_FOUND`` for an absent record.
        """
        await self._enter("DeleteRecord", request)
        if self.refusals:
            error = bulk_pb2.OperationError(code=self.refusals.pop(0), message="the service refused the delete")
            return storage_dto_pb2.DeleteRecordResponse(
                result=storage_messages_pb2.StorageResult(identifier=request.record_id, error=error)
            )
        record = self.records.pop((request.context, request.collection, request.record_id), None)
        if record is None:
            raise self._missing(request.record_id)
        return storage_dto_pb2.DeleteRecordResponse(
            result=storage_messages_pb2.StorageResult(identifier=request.record_id, record=record)
        )

    async def ListRecords(
        self, request: storage_dto_pb2.ListRecordsRequest, **_: Any
    ) -> storage_dto_pb2.ListRecordsResponse:
        """List one page of a collection: 20 records by default, never more than ``page_cap``.

        Args:
            request: The list request.
            **_: ``timeout`` and ``metadata`` of the call.

        Returns:
            The page, with the collection's ``total_count`` as the back's ``listingBulk`` sets it; a
            record named in ``unreadable`` comes back as an ``OperationError`` result.
        """
        await self._enter("ListRecords", request)
        matching = [
            record
            for (context, collection, record_id), record in self.records.items()
            if context == request.context
            and collection == request.collection
            and (not request.record_id or record_id == request.record_id)
        ]
        limit = min(request.pagination.limit or 20, self.page_cap) if request.HasField("pagination") else 20
        offset = request.pagination.offset if request.HasField("pagination") else 0
        return storage_dto_pb2.ListRecordsResponse(
            results=[
                storage_messages_pb2.StorageResult(
                    identifier=record.record_id,
                    error=bulk_pb2.OperationError(code="INTERNAL", message="record unreadable"),
                )
                if record.record_id in self.unreadable
                else storage_messages_pb2.StorageResult(identifier=record.record_id, record=record)
                for record in matching[offset : offset + limit]
            ],
            bulk=bulk_pb2.BulkResponse(pagination=pagination_pb2.PaginationResponse(total_count=len(matching))),
        )
