"""gRPC client strategy for the storage service."""

import datetime as dt
import logging
from typing import Any

import grpc
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from agentic_mesh_protocol.storage.v1 import (
    storage_dto_pb2,
    storage_enums_pb2,
    storage_messages_pb2,
    storage_service_pb2_grpc,
)
from google.protobuf.struct_pb2 import Struct, Value
from pydantic import BaseModel

from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.exceptions import (
    CircuitOpenError,
    OperationRefusedError,
    PermissionDeniedError,
    ServerError,
)
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import DataType, Visibility
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.storage_strategy import (
    StorageRecord,
    StorageStrategy,
)


class GrpcStorage(StorageStrategy, GrpcClientWrapper, GrpcErrorHandlerMixin):
    """gRPC client implementation for the Storage service."""

    service_name: str = "StorageService"

    @staticmethod
    def _is_circuit_open(error: Exception) -> bool:
        """Whether ``error`` is a fast-fail from an open circuit breaker.

        An open breaker is an expected, already-logged condition (the
        CLOSED -> OPEN transition is logged once), so a deletion it rejects is
        logged quietly to avoid flooding logs during an outage window.

        Args:
            error: The exception raised by ``exec_grpc_query``.

        Returns:
            True if the error's cause is a ``CircuitOpenError``.
        """
        return isinstance(error.__cause__, CircuitOpenError)

    @staticmethod
    def _is_not_found(error: Exception) -> bool:
        """Whether ``error`` is the service's answer that the record does not exist.

        Args:
            error: The exception raised by ``exec_grpc_query``.

        Returns:
            True for a ``NOT_FOUND`` status, False for any failure (timeout, open circuit, ...).
        """
        cause = error.__cause__
        if isinstance(cause, grpc.aio.AioRpcError | grpc.Call):
            return cause.code() == grpc.StatusCode.NOT_FOUND
        return isinstance(error, ServerError) and "[NOT_FOUND]" in str(error)

    @staticmethod
    def _is_not_found_outcome(result: storage_messages_pb2.StorageResult) -> bool:
        """Whether a single-item ``StorageResult`` is a ``NOT_FOUND`` ``OperationError``.

        Args:
            result: The result of a Get/Update record RPC.

        Returns:
            True when the outcome reports the record as absent.
        """
        return result.WhichOneof("outcome") == "error" and result.error.code == "NOT_FOUND"

    def _context_enum(self, context: str) -> storage_enums_pb2.StorageContext:
        """Map a resolved context string to the wire's context-kind enum.

        Since dev4 the request carries only the kind; the concrete id is resolved
        server-side from the request metadata stamped by ``RequestIdClientInterceptor``.
        USERS is a read-only cross-owner listing scope — only the kind is sent; the
        server derives the user from the request context (no id is transmitted by the
        client). ``_resolve_context`` refuses UNSPECIFIED and ORGANIZATIONS, which the
        service refuses too, so neither reaches the wire.

        Args:
            context: The resolved context string from ``_resolve_context``.

        Returns:
            The matching ``StorageContext`` wire enum.
        """
        if context == self.setup_version_id or context.startswith("setup_versions:"):
            return storage_enums_pb2.SETUP_VERSIONS
        if context.startswith(f"{Context.USERS.value}:"):
            return storage_enums_pb2.USERS
        return storage_enums_pb2.MISSIONS

    @staticmethod
    def _visibility_enum(visibility: Visibility) -> common_enums_pb2.Visibility:
        """Map an SDK ``Visibility`` to its common-proto wire enum.

        Args:
            visibility: The SDK visibility level.

        Returns:
            The matching wire enum (``VISIBILITY_UNSPECIFIED`` by default).
        """
        match visibility:
            case Visibility.PUBLIC:
                return common_enums_pb2.PUBLIC
            case Visibility.PRIVATE:
                return common_enums_pb2.PRIVATE
            case Visibility.INTERNAL:
                return common_enums_pb2.INTERNAL
            case _:
                return common_enums_pb2.VISIBILITY_UNSPECIFIED

    def _build_record_from_proto(self, proto: storage_messages_pb2.StorageRecord) -> StorageRecord:
        """Convert a protobuf StorageRecord message into our Pydantic model.

        Uses direct field access for scalar fields and walks the nested Struct payload once,
        avoiding full-message deserialization.

        Args:
            proto: gRPC StorageRecord

        Returns:
            A fully validated StorageRecord.
        """
        # Direct field access for scalars (avoids full MessageToDict overhead)
        ctx = proto.context
        coll = proto.collection
        rid = proto.record_id
        dtype = DataType[storage_enums_pb2.DataType.Name(proto.data_type)]
        visibility = Visibility[common_enums_pb2.Visibility.Name(proto.visibility).removeprefix("VISIBILITY_")]

        # Struct holds every number as a double: whole numbers come back as int
        payload = (
            {k: self._from_struct_value(v) for k, v in proto.data.fields.items()} if proto.HasField("data") else {}
        )

        # Timestamps are UTC instants: read them as aware datetimes, like DefaultStorage and the rest of the SDK
        creation_date = proto.created_at.ToDatetime(tzinfo=dt.UTC) if proto.HasField("created_at") else None
        update_date = proto.updated_at.ToDatetime(tzinfo=dt.UTC) if proto.HasField("updated_at") else None

        validated = self._validate_data(coll, payload)
        return StorageRecord(
            context=ctx,
            collection=coll,
            record_id=rid,
            data=validated,
            data_type=dtype,
            visibility=visibility,
            creation_date=creation_date,
            update_date=update_date,
            storage_id=proto.storage_id,
        )

    @staticmethod
    def _from_struct_value(value: Value) -> Any:
        """Convert one ``google.protobuf.Value`` of a record payload to Python.

        Struct stores every number as a double, so ``MessageToDict`` turned a stored ``1`` into ``1.0``.
        A whole number below 2**53 in magnitude reads back as int (see ``_struct_number``).

        Args:
            value: The protobuf value.

        Returns:
            The Python value: dict, list, str, bool, int, float or None.
        """
        match value.WhichOneof("kind"):
            case "number_value":
                return GrpcStorage._struct_number(value.number_value)
            case "string_value":
                return value.string_value
            case "bool_value":
                return value.bool_value
            case "struct_value":
                return {k: GrpcStorage._from_struct_value(v) for k, v in value.struct_value.fields.items()}
            case "list_value":
                return [GrpcStorage._from_struct_value(v) for v in value.list_value.values]
            case _:
                return None

    def _raise_on_outcome_error(
        self, method: str, collection: str, record_id: str, result: storage_messages_pb2.StorageResult
    ) -> None:
        """Log and raise when a single-item ``StorageResult`` holds an ``OperationError``.

        The call itself succeeded, so no other layer logs the refusal. A denial is left to the caller, which logs the
        gRPC status and this one alike.

        Args:
            method: The RPC that answered.
            collection: The collection of the record.
            record_id: The id of the record.
            result: The result of a Create/Get/Update/Delete record RPC.

        Raises:
            PermissionDeniedError: If the error code is ``PERMISSION_DENIED``, like the gRPC status.
            StorageServiceError: For any other ``OperationError``.
        """
        if result.WhichOneof("outcome") == "error":
            if result.error.code == "PERMISSION_DENIED":
                msg = f"{result.identifier}: {result.error.code} {result.error.message}"
                raise PermissionDeniedError(msg) from OperationRefusedError(result.error.code, msg)
            # A record not deleted loses nothing: a warning, as when the refusal is a gRPC status. The message may
            # quote a user: only the code is logged.
            logger.log(
                logging.WARNING if method == "DeleteRecord" else logging.ERROR,
                "Record %s:%s refused by %s: [%s]",
                collection,
                record_id,
                method,
                result.error.code,
            )
        self.raise_on_error(result, StorageServiceError)

    def _build_record_or_skip(self, proto: storage_messages_pb2.StorageRecord) -> StorageRecord | None:
        """Convert a proto record, or log and return None if conversion/validation fails.

        Keeps one foreign-shaped record (e.g. written by another module) from
        failing an entire ListRecords result.

        Args:
            proto: gRPC StorageRecord

        Returns:
            The converted record, or None if it could not be validated.
        """
        try:
            return self._build_record_from_proto(proto)
        except Exception as exc:
            # By id, size and reason: the record's data (an agno session holds the conversation) never reaches the log.
            logger.warning(
                "Record %s:%s (%d bytes) left out of the listing, it cannot be read: %s",
                proto.collection,
                proto.record_id,
                proto.ByteSize(),
                exc if type(exc) is ValueError else type(exc).__name__,
            )
            DebugValue.tell_failure(exc)
            return None

    async def _store(self, record: StorageRecord) -> StorageRecord:
        """Create a new record in the database.

        Parameters:
            record: The record to store

        Returns:
            StorageRecord: The corresponding record

        Raises:
            PermissionDeniedError: If the service rejects the call with PERMISSION_DENIED.
            StorageServiceError: If the call fails or its result holds an OperationError.
        """
        data_struct = Struct()
        data_struct.update(record.data.model_dump(mode="json", by_alias=True))
        req = storage_dto_pb2.CreateRecordRequest(
            data=data_struct,
            context=self._context_enum(record.context),
            collection=record.collection,
            record_id=record.record_id,
            data_type=record.data_type.name,
            visibility=self._visibility_enum(record.visibility),
        )
        try:
            resp = await self.exec_grpc_query("CreateRecord", req)
            self._raise_on_outcome_error("CreateRecord", record.collection, record.record_id, resp.result)
        except PermissionDeniedError:
            logger.warning(
                "Record %s:%s refused by CreateRecord: [PERMISSION_DENIED]", record.collection, record.record_id
            )
            raise
        except Exception as e:
            # A failed or refused call is logged where it was answered.
            if not isinstance(e, ServerError | StorageServiceError):
                # Not at the top: digitalkin.modules imports the services.
                from digitalkin.modules.tool_error import ToolError

                logger.error(
                    "The call to create record %s:%s failed on an unexpected error",
                    record.collection,
                    record.record_id,
                    exc_info=ToolError.redact_exception(e),
                )
            msg = f"CreateRecord failed for {record.collection}:{record.record_id}: {e}"
            raise StorageServiceError(msg) from e

        try:
            return self._build_record_from_proto(resp.result.record)
        except Exception as e:
            # Not at the top: digitalkin.modules imports the services.
            from digitalkin.modules.tool_error import ToolError

            logger.error(
                "Record %s:%s created, but the record the service answered cannot be read",
                record.collection,
                record.record_id,
                exc_info=ToolError.redact_exception(e),
            )
            msg = f"CreateRecord failed for {record.collection}:{record.record_id}: {e}"
            raise StorageServiceError(msg) from e

    async def _read(self, collection: str, record_id: str, context: str, storage_id: str = "") -> StorageRecord | None:
        """Fetch a single document scoped to a specific context.

        Only an absent record reads as None, whether the service answers with a NOT_FOUND status
        or with a NOT_FOUND OperationError. Any other failure raises: a caller must never take an
        unreachable or unreadable record for a missing one and write a fresh record over it.

        Returns:
            StorageData: The record, or None if absent.

        Raises:
            PermissionDeniedError: If the service rejects the call with PERMISSION_DENIED.
            StorageServiceError: If the call failed (timeout, open circuit, ...) or the stored
                data is invalid.
        """
        try:
            req = storage_dto_pb2.GetRecordRequest(
                context=self._context_enum(context),
                collection=collection,
                record_id=record_id,
                storage_id=storage_id or None,
            )
            resp = await self.exec_grpc_query("GetRecord", req)
            if self._is_not_found_outcome(resp.result):
                return None
            self._raise_on_outcome_error("GetRecord", collection, record_id, resp.result)
        except PermissionDeniedError:
            logger.warning("Record %s:%s refused by GetRecord: [PERMISSION_DENIED]", collection, record_id)
            raise
        except Exception as e:
            if self._is_not_found(e):
                return None
            msg = f"GetRecord failed for {collection}:{record_id}: {e}"
            raise StorageServiceError(msg) from e

        try:
            return self._build_record_from_proto(resp.result.record)
        except Exception as e:
            # Not at the top: digitalkin.modules imports the services.
            from digitalkin.modules.tool_error import ToolError

            logger.error("Record %s:%s cannot be read", collection, record_id, exc_info=ToolError.redact_exception(e))
            msg = f"Invalid record data for {collection}:{record_id}: {e}"
            raise StorageServiceError(msg) from e

    async def _update(
        self,
        collection: str,
        record_id: str,
        data: BaseModel,
        context: str,
        visibility: Visibility = Visibility.UNSPECIFIED,
    ) -> StorageRecord | None:
        """Overwrite a document via gRPC scoped to a specific context.

        Returns:
            StorageRecord: The updated record, or None when the record does not exist.

        Raises:
            PermissionDeniedError: If the service rejects the call with PERMISSION_DENIED.
            StorageServiceError: If the call failed for any other reason (timeout, open circuit, ...).
        """
        struct = Struct()
        struct.update(data.model_dump(mode="json", by_alias=True))
        req = storage_dto_pb2.UpdateRecordRequest(
            data=struct,
            context=self._context_enum(context),
            collection=collection,
            record_id=record_id,
            visibility=self._visibility_enum(visibility),
        )
        try:
            resp = await self.exec_grpc_query("UpdateRecord", req)
            if self._is_not_found_outcome(resp.result):
                return None
            self._raise_on_outcome_error("UpdateRecord", collection, record_id, resp.result)
        except PermissionDeniedError:
            logger.warning("Record %s:%s refused by UpdateRecord: [PERMISSION_DENIED]", collection, record_id)
            raise
        except Exception as e:
            if self._is_not_found(e):
                return None
            if not isinstance(e, ServerError | StorageServiceError):
                # Not at the top: digitalkin.modules imports the services.
                from digitalkin.modules.tool_error import ToolError

                logger.error(
                    "The call to update record %s:%s failed on an unexpected error",
                    collection,
                    record_id,
                    exc_info=ToolError.redact_exception(e),
                )
            msg = f"UpdateRecord failed for {collection}:{record_id}: {e}"
            raise StorageServiceError(msg) from e

        try:
            return self._build_record_from_proto(resp.result.record)
        except Exception as e:
            # Not at the top: digitalkin.modules imports the services.
            from digitalkin.modules.tool_error import ToolError

            logger.error(
                "Record %s:%s updated, but the record the service answered cannot be read",
                collection,
                record_id,
                exc_info=ToolError.redact_exception(e),
            )
            msg = f"UpdateRecord failed for {collection}:{record_id}: {e}"
            raise StorageServiceError(msg) from e

    async def _remove(self, collection: str, record_id: str, context: str) -> bool:
        """Delete a document via gRPC scoped to a specific context.

        Returns:
            bool: True if the record was deleted; False when it is absent or the call fails (timeout,
                open circuit), logged and never raised.

        Raises:
            PermissionDeniedError: If the service rejects the call with PERMISSION_DENIED.
        """
        try:
            req = storage_dto_pb2.DeleteRecordRequest(
                context=self._context_enum(context),
                collection=collection,
                record_id=record_id,
            )
            resp = await self.exec_grpc_query("DeleteRecord", req)
            if self._is_not_found_outcome(resp.result):
                return False
            self._raise_on_outcome_error("DeleteRecord", collection, record_id, resp.result)
        except PermissionDeniedError:
            logger.warning("Record %s:%s refused by DeleteRecord: [PERMISSION_DENIED]", collection, record_id)
            raise
        except Exception as e:
            # The caller reads False, as for a record already gone: only the log tells them apart.
            if self._is_circuit_open(e):
                logger.warning(
                    "Record %s:%s not deleted: the circuit of the storage service is open", collection, record_id
                )
            elif not self._is_not_found(e) and not isinstance(e, StorageServiceError):
                logger.warning("Record %s:%s not deleted: %s", collection, record_id, DebugValue.visible(e))
            return False
        return True

    async def _list(
        self,
        collection: str,
        context: str,
        visibilities: list[Visibility] | None = None,
        record_id: str = "",
        limit: int = 0,
        offset: int = 0,
    ) -> list[StorageRecord]:
        """List the records read from one page of a collection via gRPC.

        Returns:
            list[StorageRecord]: The records read, as ``_list_page`` returns them.
        """
        return (await self._list_page(collection, context, visibilities, record_id, limit, offset))[0]

    async def _list_page(
        self,
        collection: str,
        context: str,
        visibilities: list[Visibility] | None,
        record_id: str,
        limit: int,
        offset: int,
    ) -> tuple[list[StorageRecord], int | None]:
        """List one page of a collection via gRPC, its end decided from the page the service cut.

        A result holding an OperationError, or a record failing validation, is logged by identifier
        (a record with its size and the reason, never its data) and left out; it still counts in the
        page, so a page this client could not read at all does not end the listing. The listing ends
        at the total the service counts, or, when the service leaves that total at 0, at the first
        page shorter than the limit.

        Returns:
            The records read, and the offset of the next page (None when the service has no more).

        Raises:
            PermissionDeniedError: If the service rejects the call with PERMISSION_DENIED.
            StorageServiceError: If the call failed (timeout, open circuit, ...).
        """
        req = storage_dto_pb2.ListRecordsRequest(
            context=self._context_enum(context),
            collection=collection,
            visibilities=[self._visibility_enum(v) for v in visibilities or ()],
            record_id=record_id or None,
            pagination=pagination_pb2.PaginationRequest(limit=limit or 20, offset=offset) if limit or offset else None,
        )
        try:
            resp = await self.exec_grpc_query("ListRecords", req)
        except PermissionDeniedError:
            raise
        except Exception as e:
            msg = f"ListRecords failed for {collection}: {e}"
            raise StorageServiceError(msg) from e

        records = [
            record
            for r in self.successful_results("ListRecords", resp.results, by_id=True)
            if (record := self._build_record_or_skip(r.record)) is not None
        ]
        end = offset + len(resp.results)
        total = resp.bulk.pagination.total_count
        logger.debug(
            "%d of the %d results of collection %s read at offset %d, the service counts %d records",
            len(records),
            len(resp.results),
            collection,
            offset,
            total,
        )
        # An empty page ends the listing whatever the total says: the next offset would be this one again.
        return records, (
            end if resp.results and (end < total or (not total and len(resp.results) == (limit or 20))) else None
        )

    async def _remove_collection(self, collection: str, context: str) -> bool:
        """Delete an entire collection via gRPC scoped to a specific context.

        Returns:
            bool: True if the collection was removed without any failed record, False otherwise.

        Raises:
            PermissionDeniedError: If the service rejects the call with PERMISSION_DENIED.
        """
        try:
            req = storage_dto_pb2.DeleteCollectionRequest(
                context=self._context_enum(context),
                collection=collection,
            )
            resp = await self.exec_grpc_query("DeleteCollection", req)
        except PermissionDeniedError:
            logger.warning("Collection %s not deleted: [PERMISSION_DENIED]", collection)
            raise
        except Exception as e:
            if self._is_circuit_open(e):
                logger.warning("Collection %s not deleted: the circuit of the storage service is open", collection)
            else:
                logger.warning("Collection %s not deleted: %s", collection, DebugValue.visible(e))
            return False
        if resp.bulk.total_failed:
            logger.warning(
                "%d of the %d records of collection %s not deleted",
                resp.bulk.total_failed,
                resp.bulk.total_processed,
                collection,
            )
            return False
        return True

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        config: dict[str, type[BaseModel]],
        client_config: ClientConfig,
    ) -> None:
        """Initialize the storage."""
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id, config=config)

        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(storage_service_pb2_grpc.StorageServiceStub)

    async def close(self) -> None:
        """Release this instance's pooled gRPC channel ref."""
        await self.close_channel()
