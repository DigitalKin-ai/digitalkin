"""Default filesystem implementation."""

import hashlib
import os
import re
import tempfile
import uuid
from datetime import UTC, datetime, timezone
from typing import Any

from agentic_mesh_protocol.filesystem.v1 import filesystem_enums_pb2
from anyio import Path as AsyncPath
from typing_extensions import deprecated

from digitalkin.logger import logger
from digitalkin.models.services.filesystem import FileType
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import Visibility
from digitalkin.services.filesystem.exceptions import FilesystemServiceError
from digitalkin.services.filesystem.filesystem_strategy import (
    FileFilter,
    FilesystemRecord,
    FilesystemStrategy,
    UploadFileData,
)


@deprecated(
    "DefaultFilesystem is deprecated: the local strategies are no longer kept equal to the services; "
    "use the remote strategy (GrpcFilesystem)"
)
class DefaultFilesystem(FilesystemStrategy):
    """Deprecated: no longer kept equal to the filesystem service; use GrpcFilesystem.

    Default filesystem implementation.

    This implementation provides a local filesystem-based storage solution
    with support for all filesystem operations defined in the strategy.
    Files are stored in a temporary directory with proper metadata tracking.
    A stored record is never changed in place: an update stores a new one, so a
    record already handed out keeps what it said, as with the service. As on the
    wire, an empty file is refused and a status reads ``FILE_STATUS_<NAME>``.
    Each instance writes to its own new temporary directory, and every upload is stamped
    with the mission context, so a SETUP context finds no file.
    """

    def __init__(self, mission_id: str, setup_id: str, setup_version_id: str) -> None:
        """Initialize the default filesystem strategy.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup
            setup_version_id: The ID of the setup version this strategy is associated with
        """
        super().__init__(mission_id, setup_id, setup_version_id)
        self.temp_root: str = tempfile.mkdtemp()
        os.makedirs(self.temp_root, exist_ok=True)
        self.db: dict[str, FilesystemRecord] = {}
        # (created, updated) per file id: a FilesystemRecord carries no dates.
        self.times: dict[str, tuple[datetime, datetime]] = {}
        logger.debug("DefaultFilesystem initialized with temp_root: %s", self.temp_root)

    def _file_path(self, name: str) -> str:
        """Map a file name to its path under the mission directory, creating its folders.

        A name may hold folders (``folder1/a.txt``). A name that is absolute or not in normal
        form (``..``, ``.``, doubled or trailing separators) is refused: it could reach outside
        the mission directory.

        Args:
            name: The file name.

        Returns:
            str: Path of the file under the mission directory.

        Raises:
            FilesystemServiceError: If the name is not a path inside the mission directory.
        """
        context_dir = os.path.join(self.temp_root, self.mission_id.replace(":", "_"))
        file_path = os.path.join(context_dir, name)
        if not file_path.startswith(context_dir + os.sep) or os.path.normpath(file_path) != file_path:
            # TODO(validate): FS-LOCAL-NAME-ESCAPE a '..' or absolute file name is refused, nothing is written
            logger.warning(
                "[VALIDATE FS-LOCAL-NAME-ESCAPE] refused file name %r: not a path inside %s", name, context_dir
            )
            msg = f"File name {name!r} is not a path inside the mission directory"
            raise FilesystemServiceError(msg)
        # TODO(validate): FS-LOCAL-FOLDER-NAME a name holding a folder ('folder1/a.txt') is stored under that folder
        logger.debug("[VALIDATE FS-LOCAL-FOLDER-NAME] file name %r stored at %s", name, file_path)
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        return file_path

    @staticmethod
    def _calculate_checksum(content: bytes) -> str:
        """Calculate SHA-256 checksum of content.

        Args:
            content: The content to calculate checksum for

        Returns:
            str: The SHA-256 checksum
        """
        return hashlib.sha256(content).hexdigest()

    def _in_context(self, file: FilesystemRecord, context: Context) -> bool:
        """Tell whether a file belongs to the owner a context names.

        A mission or setup context reaches the files that owner holds only; the user context of a
        listing reaches across owners, so every local file.

        Args:
            file: The stored file.
            context: The context of the call.

        Returns:
            bool: Whether the call reaches the file.
        """
        match context:
            case Context.MISSIONS:
                return file.context == self.mission_id
            case Context.SETUP:
                return file.context == self.setup_id
        return True

    def _filter_db(
        self,
        filters: FileFilter,
    ) -> list[FilesystemRecord]:
        """Filter the in-memory database based on provided filters.

        A status matches in any case, with or without the ``FILE_STATUS_`` prefix; without one, a
        soft-deleted file is left out, as on the wire. A naive date is UTC, as on the wire.

        Args:
            filters: Filter criteria for the files

        Returns:
            list[FilesystemRecord]: List of files matching the filters
        """
        logger.debug("Filtering db with filters: %s", filters)
        status = (filters.status or "").upper().removeprefix("FILE_STATUS_")
        created_after, created_before, updated_after, updated_before = (
            None if bound is None else bound.replace(tzinfo=bound.tzinfo or UTC)
            for bound in (filters.created_after, filters.created_before, filters.updated_after, filters.updated_before)
        )
        # TODO(validate): FS-LOCAL-CONTEXT a mission or setup context lists and reads the files of that owner only
        # TODO(validate): FS-LOCAL-STATUS-SPELLING 'archived', 'FILE_STATUS_ARCHIVED' match ARCHIVED
        # TODO(validate): FS-LOCAL-DATE-FILTER the created/updated date filters exclude files outside their range
        # TODO(validate): FS-LOCAL-DELETED-HIDDEN a soft-deleted file is listed, read and deleted only by its status
        logger.debug(
            "[VALIDATE FS-LOCAL-CONTEXT] [VALIDATE FS-LOCAL-STATUS-SPELLING] [VALIDATE FS-LOCAL-DATE-FILTER] "
            "[VALIDATE FS-LOCAL-DELETED-HIDDEN] filtering the %s context on status %r and dates %s",
            filters.context.name,
            status,
            (created_after, created_before, updated_after, updated_before),
        )
        return [
            f
            for f in self.db.values()
            if self._in_context(f, filters.context)
            and (not filters.names or f.name in filters.names)
            and (not filters.file_ids or f.id in filters.file_ids)
            and (not filters.file_types or f.type in filters.file_types)
            and (
                f.status.upper().removeprefix("FILE_STATUS_") == status
                if filters.status
                else f.status != "FILE_STATUS_DELETED"
            )
            and (not filters.content_type_prefix or f.content_type.startswith(filters.content_type_prefix))
            and (not filters.min_size_bytes or f.size_bytes >= filters.min_size_bytes)
            and (not filters.max_size_bytes or f.size_bytes <= filters.max_size_bytes)
            and (not filters.prefix or f.name.startswith(filters.prefix))
            and (not filters.content_type or f.content_type == filters.content_type)
            and (not filters.visibilities or f.visibility in filters.visibilities)
            and (created_after is None or self.times[f.id][0] > created_after)
            and (created_before is None or self.times[f.id][0] < created_before)
            and (updated_after is None or self.times[f.id][1] > updated_after)
            and (updated_before is None or self.times[f.id][1] < updated_before)
        ]

    async def upload_files(
        self,
        files: list[UploadFileData],
    ) -> tuple[list[FilesystemRecord], int, int]:
        """Upload multiple files to the system.

        This method allows batch uploading of files with validation and
        error handling for each individual file. Files are processed
        atomically - if one fails, others may still succeed. A replaced file
        keeps its record. An empty file fails, as the protocol refuses it.

        Args:
            files: List of files to upload

        Returns:
            tuple[list[FilesystemRecord], int, int]: List of uploaded files, total uploaded count, total failed count

        Raises:
            FilesystemServiceError: If there is an error uploading the files
        """
        self._check_names(files)
        uploaded_files: list[FilesystemRecord] = []
        total_uploaded = 0
        total_failed = 0

        for file in files:
            try:  # ruff: ignore[too-many-statements-in-try-clause]
                if not file.content:
                    # TODO(validate): FS-LOCAL-EMPTY-FILE an empty upload fails locally as on the wire
                    logger.warning("[VALIDATE FS-LOCAL-EMPTY-FILE] refused the empty file %s", file.name)
                    msg = f"File {file.name} is empty: the filesystem service stores 1 byte or more."
                    raise FilesystemServiceError(msg)  # Intentional: wrap in domain exception for caller # ruff: ignore[raise-within-try]
                metadata = self._validate_metadata(file)
                file_path = self._file_path(file.name)
                if await AsyncPath(file_path).exists() and not file.replace_if_exists:
                    msg = f"File with name {file.name} already exists."
                    logger.error(msg)
                    raise FilesystemServiceError(msg)  # Intentional: wrap in domain exception for caller # ruff: ignore[raise-within-try]

                await AsyncPath(file_path).write_bytes(file.content)
                storage_uri = str(await AsyncPath(file_path).resolve())
                file_id = next((f.id for f in self.db.values() if f.storage_uri == storage_uri), None)
                if file_id is None:
                    file_id = str(uuid.uuid4())
                else:
                    # TODO(validate): FS-LOCAL-REPLACE-ONE-RECORD a replaced file keeps one record, not two
                    logger.debug(
                        "[VALIDATE FS-LOCAL-REPLACE-ONE-RECORD] file %s replaced in record %s", file.name, file_id
                    )
                if file.visibility is Visibility.UNSPECIFIED:
                    # TODO(validate): FS-LOCAL-DEFAULT-VISIBILITY a file uploaded without a scope is PRIVATE
                    logger.debug(
                        "[VALIDATE FS-LOCAL-DEFAULT-VISIBILITY] file %s uploaded without a scope: PRIVATE", file.name
                    )
                file_data = FilesystemRecord(
                    id=file_id,
                    # local uploads now stamp the mission context, like the gRPC path
                    context=self.mission_id,
                    name=file.name,
                    type=file.type,
                    content_type=file.content_type or "application/octet-stream",
                    size_bytes=len(file.content),
                    checksum=self._calculate_checksum(file.content),
                    metadata=metadata,
                    storage_uri=storage_uri,
                    file_url=storage_uri,
                    status="FILE_STATUS_ACTIVE",
                    visibility=Visibility.PRIVATE if file.visibility is Visibility.UNSPECIFIED else file.visibility,
                )

                now = datetime.now(UTC)
                self.times[file_id] = (self.times.get(file_id, (now, now))[0], now)
                self.db[file_id] = file_data
                uploaded_files.append(file_data)
                total_uploaded += 1
                # TODO(validate): FS-LOCAL-STATUS-PREFIX local records report FILE_STATUS_* like GrpcFilesystem
                logger.debug("[VALIDATE FS-LOCAL-STATUS-PREFIX] Uploaded file %s as %s", file_id, file_data.status)
            except Exception as e:  # Exception in loop: per-file error isolation in batch upload
                logger.exception("Error uploading file %s: %s", file.name, e)
                total_failed += 1
                if len(files) == 1:
                    raise

        return uploaded_files, total_uploaded, total_failed

    async def get_files(
        self,
        filters: FileFilter,
        *,
        list_size: int = 100,
        offset: int = 0,
        order: str | None = None,
        include_content: bool = False,
    ) -> tuple[list[FilesystemRecord], int]:
        """List files with filtering, sorting, and pagination.

        This method provides flexible file querying capabilities with support for:
        - Multiple filter criteria (name, type, dates, size, etc.)
        - Pagination for large result sets
        - Sorting by various fields
        - Scoped access by context

        Args:
            filters: Filter criteria for the files
            list_size: Number of files to return per page (1 to 100)
            offset: Offset to start listing files from (0 or more)
            order: Field to order results by (``name``, ``size_bytes``, ``created_at`` or ``updated_at``),
                optionally suffixed ``:desc``; as on the wire, keys after the first are dropped
            include_content: Whether to include file content in response

        Returns:
            tuple[list[FilesystemRecord], int]: List of files, total count

        Raises:
            FilesystemServiceError: If the page, the order or the context is invalid, or there is an error listing
                the files
        """
        self._check_context(filters.context, listing=True)
        if not 1 <= list_size <= 100 or offset < 0:  # Bounds of the protocol # ruff: ignore[magic-value-comparison]
            # TODO(validate): FS-LOCAL-PAGE-BOUNDS a page outside 1..100 files or a negative offset is refused
            logger.warning("[VALIDATE FS-LOCAL-PAGE-BOUNDS] refused a page of %d files at offset %d", list_size, offset)
            msg = f"Invalid page: list_size {list_size} (1 to 100), offset {offset} (0 or more)"
            raise FilesystemServiceError(msg)
        first, _, dropped = (order or "").partition(",")
        if dropped:
            logger.warning("ListFiles orders by %r only, dropped sort keys: %s", first, dropped)
        field, _, direction = first.partition(":")
        fields = ("name", "size_bytes", "created_at", "updated_at")
        if field and field not in fields:
            msg = f"Cannot order files by {field!r}: one of {', '.join(fields)}"
            raise FilesystemServiceError(msg)

        try:  # ruff: ignore[too-many-statements-in-try-clause]
            logger.debug("Listing files with filters: %s", filters)
            filtered_files = self._filter_db(filters)
            if field:
                index = fields.index(field)
                # TODO(validate): FS-LOCAL-ORDER the order argument sorts the local listing
                logger.debug("[VALIDATE FS-LOCAL-ORDER] files ordered by %s %s", field, direction or "asc")
                filtered_files.sort(
                    key=lambda f: (f.name, f.size_bytes, *self.times[f.id])[index],
                    reverse=direction.lower() == "desc",
                )
            paginated_files = filtered_files[offset : offset + list_size]

            if include_content:
                # TODO(validate): FS-LOCAL-NO-CACHED-CONTENT a read without content carries none, not stale bytes
                logger.debug(
                    "[VALIDATE FS-LOCAL-NO-CACHED-CONTENT] %d listed files read with content", len(paginated_files)
                )
                paginated_files = [
                    file.model_copy(update={"content": await AsyncPath(file.storage_uri).read_bytes()})
                    for file in paginated_files
                ]

        except Exception as e:
            msg = f"Error listing files: {e!s}"
            logger.exception(msg)
            raise FilesystemServiceError(msg) from e
        else:
            return paginated_files, len(filtered_files)

    async def get_file(
        self,
        file_id: str,
        context: Context = Context.MISSIONS,
        *,
        include_content: bool = False,
    ) -> FilesystemRecord:
        """Get a specific file by its id; a name is not looked up (``get_files`` filters by name).

        Args:
            file_id: The ID of the file to be retrieved
            context: The context of the files (mission or setup); a PUBLIC file is read under any context
            include_content: Whether to include file content in response

        Returns:
            FilesystemRecord: Metadata about the retrieved file

        Raises:
            FilesystemServiceError: If there is an error retrieving the file, or the context is refused
        """
        logger.debug("Getting file with id: %s", file_id)
        file_data = self.db.get(file_id) if file_id else None
        if file_data is None or file_data.visibility is not Visibility.PUBLIC:
            self._check_context(context, listing=False)
            if file_data is not None and not self._in_context(file_data, context):
                file_data = None
        elif not self._in_context(file_data, context):
            # TODO(validate): FS-LOCAL-PUBLIC-ANY-CONTEXT a PUBLIC file is read under any context, as on the wire
            logger.debug("[VALIDATE FS-LOCAL-PUBLIC-ANY-CONTEXT] PUBLIC file %s read under %s", file_id, context.name)
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            if not file_data or file_data.status == "FILE_STATUS_DELETED":
                # TODO(validate): FS-LOCAL-DELETED-HIDDEN a soft-deleted file is not found, as on the wire
                logger.debug("[VALIDATE FS-LOCAL-DELETED-HIDDEN] file %s is absent, soft-deleted or elsewhere", file_id)
                msg = f"File not found with id {file_id}"
                logger.error(msg)
                raise FilesystemServiceError(msg)  # Intentional: wrap in domain exception for caller # ruff: ignore[raise-within-try]

            if include_content:
                file_path = file_data.storage_uri
                if await AsyncPath(file_path).exists():
                    # TODO(validate): FS-LOCAL-NO-CACHED-CONTENT a read without content carries none, not stale bytes
                    logger.debug("[VALIDATE FS-LOCAL-NO-CACHED-CONTENT] file %s read with content on a copy", file_id)
                    file_data = file_data.model_copy(update={"content": await AsyncPath(file_path).read_bytes()})

        except Exception as e:
            msg = f"Error getting file: {e!s}"
            logger.exception(msg)
            raise FilesystemServiceError(msg) from e
        else:
            return file_data

    async def update_file(  # Complex: one independent branch per optional field # ruff: ignore[complex-structure, too-many-statements, too-many-branches]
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
        """Update file metadata, content, or both.

        This method allows updating various aspects of a file:
        - Rename files
        - Update content and content type
        - Modify metadata
        - Create new versions

        Args:
            file_id: The id of the file to be updated
            content: Optional new content of the file; empty is refused, as on the wire
            type: Optional new type of data
            content_type: Optional new MIME type
            metadata: Optional new metadata, replacing the existing metadata (not merged)
            new_name: Optional new name for the file; a name another file holds is refused
            status: Optional new status for the file, stored as ``FILE_STATUS_<NAME>``; an unknown or UNSPECIFIED
                status is no change
            visibility: Optional new read-access scope; UNSPECIFIED leaves it unchanged
            context: The owner context of the file

        Returns:
            FilesystemRecord: Metadata about the updated file

        Raises:
            FilesystemServiceError: If there is an error during update, or no change is requested
        """
        logger.debug("Updating file with id: %s", file_id)
        if status is not None:
            name = status.upper().removeprefix("FILE_STATUS_")
            if name == "UNSPECIFIED" or name not in filesystem_enums_pb2.FileStatus.DESCRIPTOR.values_by_name:
                # TODO(validate): FS-LOCAL-UNSET-VALUES an UNSPECIFIED or unknown status or type is no change
                logger.warning(
                    "[VALIDATE FS-LOCAL-UNSET-VALUES] status %r of file %s ignored: not a change", status, file_id
                )
                status = None
            else:
                status = f"FILE_STATUS_{name}"
        if type is FileType.UNSPECIFIED:
            logger.warning("[VALIDATE FS-LOCAL-UNSET-VALUES] type %r of file %s ignored: not a change", type, file_id)
            type = None  # ruff: ignore[builtin-variable-shadowing]
        if (
            not metadata
            and visibility is Visibility.UNSPECIFIED
            and all(v is None for v in (new_name, content, content_type, type, status))
        ):
            # TODO(validate): FS-LOCAL-EMPTY-UPDATE an update that changes nothing is refused, as the service does
            logger.warning("[VALIDATE FS-LOCAL-EMPTY-UPDATE] refused updating the file %s with no change", file_id)
            msg = "At least one of new_name, content, content_type, type, status, visibility or metadata must be set."
            raise FilesystemServiceError(msg)
        if (
            new_name is not None
            and not (len(new_name) in range(1, 256) and re.fullmatch(r"[^.]*([.][^.]+)*[.]?", new_name))
        ) or (content_type is not None and len(content_type) not in range(1, 256)):
            # TODO(validate): FS-LOCAL-UPDATE-FIELD-RULES an invalid new_name or content_type is refused
            logger.warning(
                "[VALIDATE FS-LOCAL-UPDATE-FIELD-RULES] refused updating the file %s: new_name %r, content_type %r",
                file_id,
                new_name,
                content_type,
            )
            msg = (
                "new_name must be 1 to 255 characters matching ^[^.]*([.][^.]+)*[.]?$ "
                "and content_type 1 to 255 characters."
            )
            raise FilesystemServiceError(msg)
        existing_file = self.db.get(file_id)
        if (
            existing_file is None
            or existing_file.status == "FILE_STATUS_DELETED"
            or not self._in_context(existing_file, context)
        ):
            # TODO(validate): FS-LOCAL-DELETED-NOT-FOUND a soft-deleted file cannot be updated
            logger.debug("[VALIDATE FS-LOCAL-DELETED-NOT-FOUND] file %s is absent or soft-deleted", file_id)
            msg = f"File with id {file_id} does not exist."
            logger.error(msg)
            raise FilesystemServiceError(msg)
        if content is not None and not content:
            # TODO(validate): FS-LOCAL-EMPTY-FILE an update cannot empty a file, as the service refuses it
            logger.warning("[VALIDATE FS-LOCAL-EMPTY-FILE] refused emptying the file %s", file_id)
            msg = f"File {file_id} cannot be emptied: the filesystem service stores 1 byte or more."
            raise FilesystemServiceError(msg)
        new_path = None
        if new_name is not None:
            new_path = self._file_path(new_name)
            if new_name != existing_file.name and await AsyncPath(new_path).exists():
                # TODO(validate): FS-LOCAL-RENAME-TAKEN a rename onto a taken name is refused, both files kept
                logger.warning(
                    "[VALIDATE FS-LOCAL-RENAME-TAKEN] refused renaming %s to the taken name %s", file_id, new_name
                )
                msg = f"File {new_name} already exists."
                raise FilesystemServiceError(msg)

        try:  # ruff: ignore[too-many-statements-in-try-clause]
            # uploads store under the file name, so a path rebuilt from the
            # id missed the bytes: content updates landed in an orphan and reads stayed stale.
            file_path = existing_file.storage_uri or self._file_path(existing_file.name)
            changes: dict[str, Any] = {}

            if content is not None:
                await AsyncPath(file_path).write_bytes(content)
                changes.update(size_bytes=len(content), checksum=self._calculate_checksum(content))

            if type is not None:
                changes["type"] = type

            if content_type is not None:
                changes["content_type"] = content_type

            if metadata:
                # TODO(validate): FS-LOCAL-METADATA-REPLACE new metadata replaces the file's metadata, not merged
                logger.debug(
                    "[VALIDATE FS-LOCAL-METADATA-REPLACE] file %s metadata replaced by %d keys", file_id, len(metadata)
                )
                changes["metadata"] = dict(metadata)

            if status is not None:
                changes["status"] = status

            if visibility is not Visibility.UNSPECIFIED:
                changes["visibility"] = visibility

            if new_path is not None:
                await AsyncPath(file_path).rename(new_path)
                storage_uri = str(await AsyncPath(new_path).resolve())
                # file_url used to keep pointing at the pre-rename path
                changes.update(name=new_name, storage_uri=storage_uri, file_url=storage_uri)

            # TODO(validate): FS-LOCAL-FRESH-RECORDS a record handed out earlier is not rewritten by an update
            logger.debug(
                "[VALIDATE FS-LOCAL-FRESH-RECORDS] file %s updated in a new record: %s", file_id, sorted(changes)
            )
            updated_file = existing_file.model_copy(update=changes)
            self.db[file_id] = updated_file
            self.times[file_id] = (self.times[file_id][0], datetime.now(UTC))

        except Exception as e:
            msg = f"Error updating file {file_id}: {e!s}"
            logger.exception(msg)
            raise FilesystemServiceError(msg) from e
        else:
            return updated_file

    async def delete_files(
        self,
        filters: FileFilter,
        *,
        permanent: bool = False,
        force: bool = False,  # API interface parameter, not used in local filesystem # ruff: ignore[unused-method-argument]
    ) -> tuple[dict[str, bool], int, int]:
        """Delete multiple files.

        This method supports batch deletion of files with options for:
        - Soft deletion (marking as deleted)
        - Permanent deletion
        - Force deletion of files in use
        - Individual error reporting per file

        As the service, it only accepts a filter naming the files by ids, names or prefix, in a mission or
        setup context, and leaves a soft-deleted file alone unless the filter asks for the DELETED status.

        Args:
            filters: Filter criteria for the files to delete
            permanent: Whether to permanently delete the files
            force: Whether to force delete even if files are in use

        Returns:
            tuple[dict[str, bool], int, int]: Results per file, total deleted count, total failed count

        Raises:
            FilesystemServiceError: If the filter names no file or a refused context, or there is an error
                deleting the files
        """
        self._check_context(filters.context, listing=False)
        logger.debug("Deleting files with filters: %s", filters)
        if not (filters.file_ids or filters.names or filters.prefix):
            # TODO(validate): FS-LOCAL-DELETE-NEEDS-NAMES a deletion naming no file by ids, names or prefix is refused
            logger.warning("[VALIDATE FS-LOCAL-DELETE-NEEDS-NAMES] refused a deletion naming no file: %s", filters)
            msg = "A deletion filter must name the files by ids, names or prefix."
            raise FilesystemServiceError(msg)
        results: dict[str, bool] = {}  # id -> success
        total_deleted = 0
        total_failed = 0

        try:  # ruff: ignore[too-many-statements-in-try-clause]
            files_to_delete = [f.id for f in self._filter_db(filters)]

            if not files_to_delete:
                logger.info("No files match the deletion criteria.")
                return results, total_deleted, total_failed

            for file_id in files_to_delete:
                file_data = self.db[file_id]
                if not file_data:
                    results[file_id] = False
                    total_failed += 1
                    continue

                try:  # ruff: ignore[too-many-statements-in-try-clause]
                    file_path = file_data.storage_uri
                    if await AsyncPath(file_path).exists():
                        if permanent:
                            await AsyncPath(file_path).unlink()
                            del self.db[file_id]
                            del self.times[file_id]
                        else:
                            self.db[file_id] = file_data.model_copy(update={"status": "FILE_STATUS_DELETED"})
                            self.times[file_id] = (self.times[file_id][0], datetime.now(UTC))
                        results[file_id] = True
                        total_deleted += 1
                    else:
                        results[file_id] = False
                        total_failed += 1
                except Exception as e:
                    logger.exception("Error deleting file %s: %s", file_id, e)
                    results[file_id] = False
                    total_failed += 1

        except Exception as e:
            msg = f"Error in delete_files: {e!s}"
            logger.exception(msg)
            raise FilesystemServiceError(msg) from e

        else:
            return results, total_deleted, total_failed
