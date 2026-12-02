"""This module contains the abstract base class for filesystem strategies."""

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator

from digitalkin.logger import logger
from digitalkin.models.services.filesystem import FileMetadata, FileType, FileUploadMetadata
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import Visibility
from digitalkin.services.base_strategy import BaseStrategy
from digitalkin.services.filesystem.exceptions import FilesystemServiceError


class FilesystemRecord(FileMetadata):
    """A stored file: the canonical `FileMetadata` plus the service-only fields."""

    context: str = Field(description="The context of the file in the filesystem")
    checksum: str = Field(default="", description="SHA-256 checksum of the file content")
    metadata: dict[str, Any] | None = Field(default=None, description="Additional metadata for the file")
    storage_uri: str = Field(default="", description="Internal URI for accessing the file content")
    status: str = Field(
        default="FILE_STATUS_UNSPECIFIED", description="Current status of the file, as FILE_STATUS_<NAME>"
    )
    content: bytes | None = Field(default=None, description="The content of the file")
    visibility: Visibility = Field(default=Visibility.UNSPECIFIED, description="Read-access scope of the file")


class FileFilter(BaseModel):
    """Filter criteria for querying files."""

    context: Context = Field(
        default=Context.MISSIONS,
        description="The context of the files: mission/setup (owner), or user (listing only, across owners)",
    )
    names: list[str] | None = Field(default=None, description="Filter by file names (exact matches)")
    file_ids: list[str] | None = Field(default=None, description="Filter by file IDs")
    file_types: list[FileType] | None = Field(default=None, description="Filter by file types")
    created_after: datetime | None = Field(default=None, description="Filter files created after this timestamp")
    created_before: datetime | None = Field(default=None, description="Filter files created before this timestamp")
    updated_after: datetime | None = Field(default=None, description="Filter files updated after this timestamp")
    updated_before: datetime | None = Field(default=None, description="Filter files updated before this timestamp")
    status: str | None = Field(default=None, description="Filter by file status; None selects every status but DELETED")
    content_type_prefix: str | None = Field(default=None, description="Filter by content type prefix (e.g., 'image/')")
    min_size_bytes: int | None = Field(default=None, description="Filter files with minimum size")
    max_size_bytes: int | None = Field(default=None, description="Filter files with maximum size")
    prefix: str | None = Field(default=None, description="Filter by path prefix (e.g., 'folder1/')")
    content_type: str | None = Field(default=None, description="Filter by content type")
    visibilities: list[Visibility] | None = Field(
        default=None, description="Filter by read-access scope; None or empty means no filter, UNSPECIFIED is dropped"
    )

    @field_validator("visibilities")
    @classmethod
    def _drop_unspecified(cls, value: list[Visibility] | None) -> list[Visibility] | None:
        """Drop UNSPECIFIED: every stored file carries a concrete scope, and the service refuses it in a filter.

        Returns:
            The scopes to filter by.
        """
        if value and Visibility.UNSPECIFIED in value:
            # TODO(validate): FS-FILTER-UNSPECIFIED-SCOPE an UNSPECIFIED scope in a file filter is dropped, not refused
            logger.info(
                "[VALIDATE FS-FILTER-UNSPECIFIED-SCOPE] UNSPECIFIED dropped from the file filter scopes %s",
                [scope.name for scope in value],
            )
            return [scope for scope in value if scope is not Visibility.UNSPECIFIED]
        return value


class UploadFileData(BaseModel):
    """Data model for uploading a file."""

    content: bytes = Field(description="The content of the file")
    name: str = Field(description="The name of the file")
    type: FileType = Field(description="The type of the file")
    content_type: str | None = Field(default=None, description="The content type of the file")
    metadata: dict[str, Any] | BaseModel | None = Field(default=None, description="The metadata of the file")
    replace_if_exists: bool = Field(default=False, description="Whether to replace the file if it already exists")
    visibility: Visibility = Field(
        default=Visibility.UNSPECIFIED, description="Read-access scope; UNSPECIFIED lets the service default it"
    )

    @field_validator("metadata", mode="before")
    @classmethod
    def _accept_model(cls, value: object) -> object:
        """Accept either a pydantic model or a plain mapping.

        A model keeps only the keys the caller set: its unset defaults are not metadata.

        Returns:
            The value as a mapping.
        """
        if not isinstance(value, BaseModel):
            return value
        # TODO(validate): FS-METADATA-SET-KEYS-ONLY a metadata model is sent with only the keys set
        logger.debug(
            "[VALIDATE FS-METADATA-SET-KEYS-ONLY] metadata model %s dumped without its unset keys", type(value).__name__
        )
        return value.model_dump(exclude_unset=True)


class FilesystemStrategy(BaseStrategy, ABC):
    """Abstract base class for filesystem strategies.

    This strategy provides comprehensive file management capabilities including
    upload, retrieval, update, and deletion operations with rich metadata support,
    filtering, and pagination.
    """

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        config: dict[str, Any] | None = None,
    ) -> None:
        """Initialize the strategy.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup
            setup_version_id: The ID of the setup version this strategy is associated with
            config: Configuration for the filesystem strategy
        """
        super().__init__(mission_id, setup_id, setup_version_id)
        self.config = config

    @staticmethod
    def _check_context(context: Context, *, listing: bool) -> None:
        """Refuse, before any call, a context the filesystem service refuses.

        ORGANIZATIONS is refused by every call, USERS by every call but a listing; a read of a
        PUBLIC file takes any context, so the backend decides it.

        Args:
            context: The context of the call.
            listing: Whether the call lists files.

        Raises:
            FilesystemServiceError: If the service refuses the context for this call.
        """
        if context is Context.ORGANIZATIONS or (context is Context.USERS and not listing):
            # TODO(validate): FS-CONTEXT-REFUSED ORGANIZATIONS, and USERS outside a listing, raise with no RPC sent
            logger.warning("[VALIDATE FS-CONTEXT-REFUSED] filesystem context %s refused", context.name)
            msg = f"The filesystem has no {context.name} context here: use MISSIONS, SETUP or (listing only) USERS"
            raise FilesystemServiceError(msg)

    @staticmethod
    def _check_names(files: list["UploadFileData"]) -> None:
        """Refuse a batch naming one file twice, as the service refuses the whole batch.

        Args:
            files: The files of the upload.

        Raises:
            FilesystemServiceError: If two files of the batch share a name.
        """
        if len({file.name for file in files}) < len(files):
            # TODO(validate): FS-BATCH-DUPLICATE-NAME a batch naming one file twice is refused whole, nothing stored
            logger.warning(
                "[VALIDATE FS-BATCH-DUPLICATE-NAME] refused an upload of %d files naming one file twice", len(files)
            )
            msg = "Two files of one upload cannot share a name."
            raise FilesystemServiceError(msg)

    def _validate_metadata(self, file: "UploadFileData") -> dict[str, Any]:
        """Validate an upload's metadata against the registered schema.

        The model is registered per module as
        ``services_config_params["filesystem"]["config"]["metadata_model"]``,
        mirroring how storage collections register theirs; ``FileUploadMetadata``
        applies when none is. Only ``GrpcFilesystem`` takes that ``config``:
        ``DefaultFilesystem`` has no such argument.

        Args:
            file: The upload whose metadata to validate.

        Returns:
            The validated metadata as a plain dict, ready for the wire. Only keys the
            caller actually set are kept, so validating adds nothing to the payload.

        Raises:
            FilesystemServiceError: If the metadata does not match the schema.
        """
        model_cls = (self.config or {}).get("metadata_model") or FileUploadMetadata
        try:
            return model_cls.model_validate(file.metadata or {}).model_dump(mode="json", exclude_unset=True)
        except Exception as e:
            msg = f"Invalid metadata for file '{file.name}': {e!s}"
            raise FilesystemServiceError(msg) from e

    @abstractmethod
    async def upload_files(
        self,
        files: list[UploadFileData],
    ) -> tuple[list[FilesystemRecord], int, int]:
        """Upload multiple files to the system.

        This method allows batch uploading of files with validation and
        error handling for each individual file. Each file succeeds or fails
        on its own. A batch naming one file twice is refused whole, as the
        service refuses it.

        Args:
            files: The files to upload.

        Returns:
            tuple[list[FilesystemRecord], int, int]: List of uploaded files, total uploaded count, total failed count

        Raises:
            FilesystemServiceError: If two files of the batch share a name.
        """

    @abstractmethod
    async def get_file(
        self,
        file_id: str,
        context: Context = Context.MISSIONS,
        *,
        include_content: bool = False,
    ) -> FilesystemRecord:
        """Get a specific file by its id.

        A name is not an id: names are not unique, so finding a file by name is a ``get_files`` call
        with ``FileFilter(names=[...])``.

        A soft-deleted file is not found.

        Args:
            file_id: The ID of the file to be retrieved
            context: The context of the file: mission or setup; a PUBLIC file is read under any context
            include_content: Whether to include file content in response

        Returns:
            FilesystemRecord: The file, with its content when ``include_content`` is set.

        Raises:
            FilesystemServiceError: No file of that id in the context, or a refused context.
        """

    @abstractmethod
    async def get_files(
        self,
        filters: FileFilter,
        *,
        list_size: int = 100,
        offset: int = 0,
        order: str | None = None,
        include_content: bool = False,
    ) -> tuple[list[FilesystemRecord], int]:
        """Get multiple files by various criteria.

        This method provides efficient retrieval of multiple files using:
        - File IDs
        - File names
        - Path prefix
        With support for:
        - Pagination for large result sets
        - Optional content inclusion
        - Total count of matching files

        Soft-deleted files are left out unless the filter asks for the DELETED status. The filter
        context is mission, setup, or USERS (the caller's files across owners); ORGANIZATIONS is refused.

        Args:
            filters: Filter criteria for the files
            list_size: Number of files to return per page (1 to 100)
            offset: Offset to start listing files from
            order: Field to order results by, optionally suffixed ``:desc`` (e.g. ``created_at:desc``)
            include_content: Whether to include file content in response

        Returns:
            tuple[list[FilesystemRecord], int]: List of files and total count

        Raises:
            FilesystemServiceError: If the filter context is refused, or the page is outside 1-100 files or
                starts at a negative offset.
        """

    async def iter_files(
        self,
        filters: FileFilter,
        *,
        page_size: int = 100,
        order: str = "created_at",
        include_content: bool = False,
    ) -> AsyncIterator[FilesystemRecord]:
        """Yield every file matching the filters, holding one page in memory at a time.

        Pages are read in a stable ``order`` (oldest first by default) until one comes back empty or the
        offset reaches the total the service reports; a backend that reports no total is read until a
        short page, and one that repeats a page (ignoring the offset) is read once. A file added during
        the walk sorts after the files already read and is yielded; a file removed during it shifts the
        later pages, so one file may be skipped.

        Args:
            filters: Filter criteria for the files
            page_size: Files read per call (1 to 100)
            order: Field to order the pages by, optionally suffixed ``:desc``; must keep its order across calls
            include_content: Whether to include file content in each record

        Yields:
            Each matching file record, page after page.
        """
        offset = 0
        first_id = None
        while True:
            page, total = await self.get_files(
                filters, list_size=page_size, offset=offset, order=order, include_content=include_content
            )
            if page and page[0].id == first_id:
                # TODO(validate): FS-ITER-REPEATED-PAGE a backend repeating a page ends the listing, no endless loop
                logger.warning(
                    "[VALIDATE FS-ITER-REPEATED-PAGE] ListFiles ignored offset %d (page repeated), stopped", offset
                )
                return
            for record in page:
                yield record
            offset += len(page)
            if not page or (offset >= total if total else len(page) < page_size):
                # TODO(validate): FS-ITER-NO-TOTAL a backend reporting no total is read to its last page
                logger.debug("[VALIDATE FS-ITER-NO-TOTAL] listing ended at %d files, total reported %d", offset, total)
                return
            first_id = page[0].id

    @abstractmethod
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
        """Update file metadata, content, or both.

        This method allows updating various aspects of a file:
        - Rename files
        - Update content and content type
        - Modify metadata
        - Create new versions

        Args:
            file_id: The ID of the file to be updated
            content: Optional new content of the file
            type: Optional new type of data
            content_type: Optional new MIME type
            metadata: Optional new metadata, replacing the existing metadata (not merged)
            new_name: Optional new name for the file
            status: Optional new status for the file
            visibility: Optional new read-access scope; UNSPECIFIED leaves it unchanged
            context: The owner context of the file

        Returns:
            FilesystemRecord: Metadata about the updated file
        """

    @abstractmethod
    async def delete_files(
        self,
        filters: FileFilter,
        *,
        permanent: bool = False,
        force: bool = False,
    ) -> tuple[dict[str, bool], int, int]:
        """Delete multiple files.

        This method supports batch deletion of files with options for:
        - Soft deletion (marking as deleted)
        - Permanent deletion
        - Force deletion of files in use
        - Individual error reporting per file

        Every matching file is deleted, however many match. The filter must name the files by ids,
        names or prefix, in a mission or setup context; USERS and ORGANIZATIONS are refused.

        Args:
            filters: Filter criteria for the files
            permanent: Whether to permanently delete the files
            force: Whether to force delete even if files are in use

        Returns:
            tuple[dict[str, bool], int, int]: Results per file, total deleted count, total failed count
        """
