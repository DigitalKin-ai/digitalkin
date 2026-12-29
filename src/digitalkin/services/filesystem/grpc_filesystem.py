"""gRPC filesystem implementation."""

from typing import Any, cast

import grpc
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.filesystem.v1 import (
    filesystem_dto_pb2,
    filesystem_enums_pb2,
    filesystem_messages_pb2,
    filesystem_service_pb2_grpc,
)
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from google.protobuf import struct_pb2
from google.protobuf.json_format import MessageToDict
from pydantic import ValidationError

from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.services.filesystem import FileType
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import Visibility
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.filesystem.exceptions import FilesystemServiceError
from digitalkin.services.filesystem.filesystem_strategy import (
    FileFilter,
    FilesystemRecord,
    FilesystemStrategy,
    UploadFileData,
)


class GrpcFilesystem(FilesystemStrategy, GrpcClientWrapper, GrpcErrorHandlerMixin):
    """gRPC client implementation for the Filesystem service."""

    service_name: str = "FilesystemService"
    failed_call_as_service_error = True

    @staticmethod
    def _file_type_to_enum(file_type: FileType) -> filesystem_enums_pb2.FileType:
        """Convert a file type to the wire enum.

        Args:
            file_type: The file type.

        Returns:
            The matching ``FileType``, ``FILE_TYPE_UNSPECIFIED`` for UNSPECIFIED.
        """
        name = file_type.value.removeprefix("FILE_TYPE_")
        if name not in filesystem_enums_pb2.FileType.DESCRIPTOR.values_by_name:
            return filesystem_enums_pb2.FILE_TYPE_UNSPECIFIED
        return cast("filesystem_enums_pb2.FileType", filesystem_enums_pb2.FileType.Value(name))

    @staticmethod
    def _file_status_to_enum(file_status: str) -> filesystem_enums_pb2.FileStatus:
        """Convert a file status name to the wire enum.

        Args:
            file_status: The file status name, with or without the legacy ``FILE_STATUS_`` prefix.

        Returns:
            The matching ``FileStatus``, ``FILE_STATUS_UNSPECIFIED`` for an unknown name.
        """
        name = file_status.upper().removeprefix("FILE_STATUS_")
        if name not in filesystem_enums_pb2.FileStatus.DESCRIPTOR.values_by_name:
            return filesystem_enums_pb2.FILE_STATUS_UNSPECIFIED
        return cast("filesystem_enums_pb2.FileStatus", filesystem_enums_pb2.FileStatus.Value(name))

    @staticmethod
    def _file_proto_to_data(file: filesystem_messages_pb2.File) -> FilesystemRecord:
        """Convert a File proto message to FilesystemRecord.

        ``status`` keeps the prefixed name (``FILE_STATUS_ACTIVE``) this client has always returned.
        The metadata ``Struct`` holds every number as a double: a whole number below 2**53 in magnitude,
        which no other integer is stored as, reads back as int; any other number (±2**53 too, which
        ±(2**53 + 1) is stored as) stays a float.

        Args:
            file: The File proto message to convert

        Returns:
            FilesystemRecord: The converted data
        """
        metadata = MessageToDict(file.metadata)
        stack: list[dict[str, Any] | list[Any]] = [metadata]
        while stack:
            node = stack.pop()
            for key, value in node.items() if isinstance(node, dict) else enumerate(node):
                if isinstance(value, float) and value.is_integer() and abs(value) < 2**53:
                    node[key] = int(value)  # type: ignore[index]
                elif isinstance(value, dict | list):
                    stack.append(value)
        return FilesystemRecord(
            id=file.id,
            context=file.context,
            name=file.name,
            type=FileType(filesystem_enums_pb2.FileType.Name(file.type)),
            content_type=file.content_type,
            size_bytes=file.size_bytes,
            checksum=file.checksum,
            metadata=metadata,
            storage_uri=file.storage_uri,
            file_url=file.url,
            status="FILE_STATUS_" + filesystem_enums_pb2.FileStatus.Name(file.status).removeprefix("FILE_STATUS_"),
            content=file.content,
            visibility=Visibility[common_enums_pb2.Visibility.Name(file.visibility).removeprefix("VISIBILITY_")],
        )

    @classmethod
    def _file_of(cls, operation: str, file_id: str, result: filesystem_messages_pb2.FileResult) -> FilesystemRecord:
        """Read the file a single-file result holds.

        Args:
            operation: RPC name, for the error.
            file_id: The file asked for, for the error.
            result: The ``FileResult`` of a GetFile or UpdateFile answer.

        Returns:
            The file of the result.

        Raises:
            FilesystemServiceError: If the result holds an ``OperationError``, or no file at all.
        """
        cls.raise_on_error(result, FilesystemServiceError)
        if result.WhichOneof("outcome") != "file":
            msg = f"{operation} answered no file for {file_id!r}"
            raise FilesystemServiceError(msg)
        return cls._file_proto_to_data(result.file)

    @staticmethod
    def _context_enum(context: Context) -> filesystem_enums_pb2.FileContext:
        """Map a context kind to the wire's context-kind enum.

        The request carries only the kind; the concrete id is resolved server-side from
        the request metadata stamped by ``RequestIdClientInterceptor``. USERS is the
        listing-only scope of the caller's files, whose owner is derived server-side as well.

        Args:
            context: The context kind.

        Returns:
            The matching ``FileContext`` wire enum, ``FILE_CONTEXT_UNSPECIFIED`` otherwise.
        """
        match context:
            case Context.SETUP:
                return filesystem_enums_pb2.SETUPS
            case Context.MISSIONS:
                return filesystem_enums_pb2.MISSIONS
            case Context.USERS:
                return filesystem_enums_pb2.USERS
            case Context.ORGANIZATIONS:
                return filesystem_enums_pb2.ORGANIZATIONS
        return filesystem_enums_pb2.FILE_CONTEXT_UNSPECIFIED

    @staticmethod
    def _visibility_enum(visibility: Visibility) -> common_enums_pb2.Visibility:
        """Map an SDK ``Visibility`` to its wire enum.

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

    def _filter_to_proto(self, filters: FileFilter) -> filesystem_messages_pb2.FileFilter:
        """Convert a FileFilter to a FileFilter proto message.

        The filter context is not part of the wire filter; it rides on the request.

        Args:
            filters: The FileFilter to convert

        Returns:
            filesystem_messages_pb2.FileFilter: The converted FileFilter proto message

        Raises:
            FilesystemServiceError: If the status names no file status: sent as UNSPECIFIED, it
                would select every status.
        """
        status = self._file_status_to_enum(filters.status or "")
        if filters.status and not status:
            msg = f"Unknown file status in filter: {filters.status!r}"
            raise FilesystemServiceError(msg)
        return filesystem_messages_pb2.FileFilter(
            **filters.model_dump(exclude={"context", "file_ids", "file_types", "status", "visibilities"}),
            ids=filters.file_ids,
            types=[self._file_type_to_enum(file_type) for file_type in filters.file_types or []],
            status=status,
            visibilities=[self._visibility_enum(v) for v in filters.visibilities or []],
        )

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        client_config: ClientConfig,
        config: dict[str, Any] | None = None,
    ) -> None:
        """Initialize the gRPC filesystem strategy.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup
            setup_version_id: The ID of the setup version this strategy is associated with
            client_config: Configuration for the gRPC client connection
            config: Configuration for the filesystem strategy
        """
        super().__init__(mission_id, setup_id, setup_version_id, config)
        self.service_name = "FilesystemService"
        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(filesystem_service_pb2_grpc.FilesystemServiceStub)

    async def close(self) -> None:
        """Release this instance's pooled gRPC channel ref."""
        await self.close_channel()

    @staticmethod
    def _failure_of(error: ServerError) -> str:
        """Name what ended a failed call, without the details the service wrote.

        Args:
            error: The error of ``exec_grpc_query``.

        Returns:
            The gRPC status name, or the type of the error when the call got no status (open circuit).
        """
        if isinstance(error, PermissionDeniedError):
            return "PERMISSION_DENIED"
        cause = error.__cause__
        return cause.code().name if isinstance(cause, grpc.RpcError) else type(cause or error).__name__

    async def upload_files(
        self,
        files: list[UploadFileData],
    ) -> tuple[list[FilesystemRecord], int, int]:
        """Upload multiple files to the filesystem.

        Files the service rejects, and files whose metadata does not match the schema, are logged,
        counted as failed and left out of the returned list. A single file with invalid metadata
        raises instead.
        The files are sent 100 per call (the service's cap), each call once under
        ``CLIENT_UPLOAD_TIMEOUT``: the service cannot recognise a resent upload. A file without a
        type is sent as OTHER.

        Args:
            files: The files to upload.

        Returns:
            tuple[list[FilesystemRecord], int, int]: List of uploaded files, total uploaded count, total failed count

        Raises:
            FilesystemServiceError: If the only file of the upload has invalid metadata, two files share a
                name, or the first call fails; a later call's failure counts its files as failed.
        """  # ruff: ignore[docstring-missing-exception]
        self._check_names(files)
        async with self.handle_grpc_errors("UploadFiles", FilesystemServiceError):
            upload_files: list[filesystem_messages_pb2.UploadFileData] = []
            # The names are the user's: a line tells a file by its rank in the upload.
            ranks = {file.name: rank for rank, file in enumerate(files, 1)}
            for file in files:
                metadata_struct = struct_pb2.Struct()
                try:
                    metadata_struct.update(self._validate_metadata(file))
                except FilesystemServiceError as error:  # Per-file isolation, as DefaultFilesystem
                    if len(files) == 1:
                        raise
                    cause = error.__cause__
                    logger.warning(
                        "File %d of %d (%s, %d bytes) not uploaded, its metadata does not match the schema: %s",
                        ranks[file.name],
                        len(files),
                        file.content_type or "no content type",
                        len(file.content),
                        DebugValue.refusals(cause) if isinstance(cause, ValidationError) else type(cause).__name__,
                        extra={"mission_id": self.mission_id},
                    )
                    DebugValue.tell_failure(error)
                    continue
                file_type = self._file_type_to_enum(file.type)
                if not file_type:
                    logger.debug(
                        "File %d of %d (%s, %d bytes) has no file type: sent as OTHER",
                        ranks[file.name],
                        len(files),
                        file.content_type or "no content type",
                        len(file.content),
                        extra={"mission_id": self.mission_id},
                    )
                    file_type = filesystem_enums_pb2.OTHER
                upload_files.append(
                    filesystem_messages_pb2.UploadFileData(
                        context=filesystem_enums_pb2.MISSIONS,
                        name=file.name,
                        type=file_type,
                        content_type=file.content_type or "application/octet-stream",
                        content=file.content,
                        metadata=metadata_struct,
                        status=filesystem_enums_pb2.UPLOADING,
                        replace_if_exists=file.replace_if_exists,
                        visibility=self._visibility_enum(file.visibility),
                    )
                )
            results: list[FilesystemRecord] = []
            uploaded = 0
            failed = len(files) - len(upload_files)
            timeout = get_client_settings().upload_timeout
            for start in range(0, len(upload_files), 100):
                request = filesystem_dto_pb2.UploadFilesRequest(files=upload_files[start : start + 100])
                try:
                    response: filesystem_dto_pb2.UploadFilesResponse = await self.exec_grpc_query(
                        "UploadFiles", request, timeout=timeout, retry=False
                    )
                except ServerError as error:
                    if not start:
                        logger.warning(
                            "Upload of %d files (%d bytes) not confirmed: [%s]",
                            len(upload_files),
                            sum(len(unsent.content) for unsent in upload_files),
                            self._failure_of(error),
                            extra={"mission_id": self.mission_id},
                        )
                        raise
                    # A file skipped for its metadata may stand between the first and the last one sent.
                    logger.warning(
                        "Upload of %d files (%d bytes) among files %d to %d of %d not confirmed, counted as failed",
                        len(request.files),
                        sum(len(sent.content) for sent in request.files),
                        ranks[request.files[0].name],
                        ranks[request.files[-1].name],
                        len(files),
                        extra={"mission_id": self.mission_id},
                    )
                    failed += len(request.files)
                    continue
                for result in response.results:
                    if result.WhichOneof("outcome") != "error":
                        results.append(self._file_proto_to_data(result.file))
                        continue
                    # A failed upload is identified by its file name, which its message quotes too: neither is logged.
                    refused = next((sent for sent in request.files if sent.name == result.identifier), None)
                    logger.warning(
                        "File %s of %d (%s, %s bytes) not stored by UploadFiles: [%s]",
                        "unknown" if refused is None else ranks[refused.name],
                        len(files),
                        "unknown content type" if refused is None else refused.content_type,
                        "unknown" if refused is None else len(refused.content),
                        result.error.code,
                        extra={"mission_id": self.mission_id},
                    )
                uploaded += response.bulk.total_processed - response.bulk.total_failed
                failed += response.bulk.total_failed
            logger.debug(
                "%d of %d files uploaded: %s",
                len(results),
                len(files),
                ", ".join(record.id for record in results),
                extra={"mission_id": self.mission_id},
            )
            return results, uploaded, failed

    async def get_file(
        self,
        file_id: str,
        context: Context = Context.MISSIONS,
        *,
        include_content: bool = False,
    ) -> FilesystemRecord:
        """Get a file from the filesystem by its id; a name is not looked up (``get_files`` filters by name).

        Args:
            file_id: The ID of the file to be retrieved
            context: The context of the file: mission or setup; a PUBLIC file is read under any context
            include_content: Whether to include file content in response

        Returns:
            FilesystemRecord: Metadata about the retrieved file

        Raises:
            FilesystemServiceError: If there is an error retrieving the file, or the backend refuses the context
        """
        async with self.handle_grpc_errors("GetFile", FilesystemServiceError, file_id):
            request = filesystem_dto_pb2.GetFileRequest(
                context=self._context_enum(context),
                file_id=file_id,
                include_content=include_content,
            )
            response: filesystem_dto_pb2.GetFileResponse = await self.exec_grpc_query("GetFile", request)
            return self._file_of("GetFile", file_id, response.result)

    async def update_file(
        self,
        file_id: str,
        content: bytes | None = None,
        type: FileType | None = None,  # Matches the canonical field name # ruff: ignore[builtin-argument-shadowing]
        content_type: str | None = None,
        metadata: dict[str, Any] | None = None,
        new_name: str | None = None,
        status: str | None = None,
        visibility: Visibility = Visibility.UNSPECIFIED,
        context: Context = Context.MISSIONS,
    ) -> FilesystemRecord:
        """Update a file in the filesystem.

        Only the given fields are sent; every other field is left unchanged by the service.

        Args:
            file_id: The id of the file to be updated
            content: Optional new content of the file
            type: Optional new type of data; UNSPECIFIED leaves it unchanged
            content_type: Optional new MIME type
            metadata: Optional new metadata, replacing the existing metadata (not merged)
            new_name: Optional new name for the file
            status: Optional new status for the file; an unknown status leaves it unchanged
            visibility: Optional new read-access scope; UNSPECIFIED leaves it unchanged
            context: The owner context of the file

        Returns:
            FilesystemRecord: Metadata about the updated file

        Raises:
            FilesystemServiceError: If there is an error during update
        """  # ruff: ignore[docstring-missing-exception]
        async with self.handle_grpc_errors("UpdateFile", FilesystemServiceError, file_id):
            request = filesystem_dto_pb2.UpdateFileRequest(
                # update/delete now honour the caller's context instead of forcing MISSIONS
                context=self._context_enum(context),
                file_id=file_id,
                new_name=new_name,
                content=content,
                content_type=content_type,
                type=self._file_type_to_enum(type or FileType.UNSPECIFIED) or None,
                status=self._file_status_to_enum(status or "") or None,
                visibility=self._visibility_enum(visibility),
            )
            if metadata:
                request.metadata.update(metadata)

            try:
                response: filesystem_dto_pb2.UpdateFileResponse = await self.exec_grpc_query("UpdateFile", request)
            except ServerError as error:
                logger.warning(
                    "Update of file %s not confirmed: [%s]",
                    file_id,
                    self._failure_of(error),
                    extra={"mission_id": self.mission_id},
                )
                raise
            return self._file_of("UpdateFile", file_id, response.result)

    async def delete_files(
        self,
        filters: FileFilter,
        *,
        permanent: bool = False,
        force: bool = False,
    ) -> tuple[dict[str, bool], int, int]:
        """Delete multiple files from the filesystem.

        The service only accepts a filter naming the files by ids, names or prefix, and deletes at
        most 100 files per call: ids are sent 100 per call, and a name or prefix deletion is sent
        again until a call deletes no file it had not deleted yet.

        Args:
            filters: Filter criteria for the files
            permanent: Whether to permanently delete the files
            force: Whether to force delete even if files are in use

        Returns:
            tuple[dict[str, bool], int, int]: Results per file, total deleted count, total failed count

        Raises:
            FilesystemServiceError: If the first call fails, or the context is refused; a later call's
                failure counts its ids as failed.
        """  # ruff: ignore[docstring-missing-exception]
        self._check_context(filters.context, listing=False)
        ids = filters.file_ids or []
        results: dict[str, bool] = {}
        async with self.handle_grpc_errors("DeleteFiles", FilesystemServiceError):
            for start in range(0, max(len(ids), 1), 100):
                chunk = ids[start : start + 100]
                request = filesystem_dto_pb2.DeleteFilesRequest(
                    # update/delete now honour the caller's context instead of forcing MISSIONS
                    context=self._context_enum(filters.context),
                    filter=self._filter_to_proto(filters.model_copy(update={"file_ids": chunk})),
                    permanent=permanent,
                    force=force,
                )
                answered = 0
                while True:
                    try:
                        response: filesystem_dto_pb2.DeleteFilesResponse = await self.exec_grpc_query(
                            "DeleteFiles", request
                        )
                    except ServerError as error:
                        if not start and chunk:
                            logger.warning(
                                "Deletion of %d files not confirmed: [%s], the first %d are %s",
                                len(ids),
                                self._failure_of(error),
                                len(chunk),
                                ", ".join(chunk),
                                extra={"mission_id": self.mission_id},
                            )
                            raise
                        if not start:
                            logger.warning(
                                "Deletion of files by filter stopped after %d files deleted: [%s]",
                                sum(results.values()),
                                self._failure_of(error),
                                extra={"mission_id": self.mission_id},
                            )
                            raise
                        logger.warning(
                            "Deletion of %d files not confirmed, counted as failed: %s",
                            len(chunk),
                            ", ".join(chunk),
                            extra={"mission_id": self.mission_id},
                        )
                        for identifier in chunk:
                            results.setdefault(identifier, False)
                        break
                    deleted = {
                        r.identifier
                        for r in self.successful_results(
                            "DeleteFiles", response.results, by_id=bool(chunk), offset=answered
                        )
                    }
                    answered += len(response.results)
                    progress = any(not results.get(identifier) for identifier in deleted)
                    for result in response.results:
                        results[result.identifier] = results.get(result.identifier, False) or (
                            result.identifier in deleted
                        )
                    if chunk or not progress:
                        break
                    logger.debug(
                        "%d files deleted, sent again in case more of them match",
                        len(deleted),
                        extra={"mission_id": self.mission_id},
                    )
            total = sum(results.values())
            return results, total, len(results) - total

    async def get_files(
        self,
        filters: FileFilter,
        *,
        list_size: int = 100,
        offset: int = 0,
        order: str | None = None,
        include_content: bool = False,
    ) -> tuple[list[FilesystemRecord], int]:
        """Get multiple files from the filesystem.

        Args:
            filters: Filter criteria for the files
            list_size: Number of files to return per page (1 to 100)
            offset: Offset to start from
            order: Field to order results by, optionally suffixed ``:desc`` (e.g. ``created_at:desc``)
            include_content: Whether to include file content in response

        Returns:
            tuple[list[FilesystemRecord], int]: List of files and total count

        Raises:
            FilesystemServiceError: If the call fails, the filter context is refused, or the filter
                status names no file status.
        """
        self._check_context(filters.context, listing=True)
        async with self.handle_grpc_errors("ListFiles", FilesystemServiceError):
            first, _, dropped = (order or "").partition(",")
            if dropped:
                # PaginationRequest sorts on a single key; extra keys are dropped.
                logger.warning("Files sorted by %r only, sort keys ignored: %s", first, dropped)
            order_field, _, direction = first.partition(":")
            request = filesystem_dto_pb2.ListFilesRequest(
                context=self._context_enum(filters.context),
                filter=self._filter_to_proto(filters),
                include_content=include_content,
                pagination=pagination_pb2.PaginationRequest(
                    order=order_field,
                    descending=direction.lower() == "desc",
                    limit=list_size,
                    offset=offset,
                ),
            )
            response: filesystem_dto_pb2.ListFilesResponse = await self.exec_grpc_query("ListFiles", request)
            return [
                self._file_proto_to_data(result.file)
                for result in self.successful_results("ListFiles", response.results, offset=offset)
            ], response.bulk.pagination.total_count
