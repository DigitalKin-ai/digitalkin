"""Filesystem Mixin to ease filesystem use."""

import traceback

from digitalkin.debug_value import DebugValue
from digitalkin.logger import logger
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.services.filesystem import FileMetadata, FileType, FileUploadMetadata
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import Visibility
from digitalkin.services.filesystem.filesystem_strategy import FileFilter, FilesystemRecord, UploadFileData


class FilesystemMixin:
    """Mixin providing filesystem operations through the filesystem strategy.

    This mixin wraps filesystem strategy calls to provide a cleaner API
    for file operations in trigger handlers.
    """

    @staticmethod
    async def upload_files(
        context: ModuleContext, files: list[UploadFileData]
    ) -> tuple[list[FilesystemRecord], int, int]:
        """Upload files using the filesystem strategy.

        Args:
            context: Module context containing the filesystem strategy
            files: List of files to upload

        Returns:
            Tuple of (uploaded records, uploaded count, failed count)

        Raises:
            FilesystemServiceError: If upload operation fails; a batch naming one file twice is refused whole
        """
        return await context.filesystem.upload_files(files)

    @staticmethod
    async def upload_file(
        context: ModuleContext,
        name: str,
        content: bytes,
        content_type: str,
        type: FileType | None = None,  # Matches the canonical field name # ruff: ignore[builtin-argument-shadowing]
        visibility: Visibility = Visibility.UNSPECIFIED,
        *,
        sdk_created: bool = False,
    ) -> FileMetadata | None:
        """Upload a single file, inferring its type from the MIME type when not given; a file of that name is replaced.

        Args:
            context: Module context containing the filesystem strategy
            name: The name of the file
            content: The content of the file
            content_type: The MIME type of the file
            type: The category of the file; inferred from `content_type` when omitted
            visibility: Read-access scope; UNSPECIFIED lets the service default it
            sdk_created: Whether this file is a module deliverable

        Returns:
            The uploaded file, or None when the upload failed.
        """
        try:
            records, _uploaded, failed = await context.filesystem.upload_files([
                UploadFileData(
                    content=content,
                    name=name,
                    type=type or FileType.from_content_type(content_type),
                    content_type=content_type,
                    metadata=FileUploadMetadata(sdk_created=sdk_created, filename=name),
                    replace_if_exists=True,
                    visibility=visibility,
                )
            ])
        except Exception as error:
            # No traceback: the text of the error can quote the file name, which the user chose.
            *_, (frame, line) = traceback.walk_tb(error.__traceback__)
            logger.error(
                "Upload of a file failed (%s, %s), raised at %s:%d in %s",
                error.__class__.__name__,  # ``type`` is a parameter here
                content_type,
                frame.f_code.co_filename,
                line,
                frame.f_code.co_qualname,
                extra=context.session.current_ids(),
            )
            DebugValue.tell_failure(error)
            return None
        if failed or not records:
            logger.error(
                "Upload of a file refused by the filesystem service (%s, %d bytes)",
                content_type,
                len(content),
                extra=context.session.current_ids(),
            )
            return None
        return records[0]

    @staticmethod
    async def get_file(
        context: ModuleContext,
        file_id: str,
        file_context: Context = Context.MISSIONS,
        *,
        include_content: bool = True,
    ) -> FilesystemRecord:
        """Retrieve a file by ID, with its content by default.

        Args:
            context: Module context containing the filesystem strategy
            file_id: Unique identifier for the file
            file_context: The owner context to look the file up in
            include_content: Whether to include file content in the response

        Returns:
            File object with metadata and optionally content

        Raises:
            FilesystemServiceError: If no file of that id lives in the context (a soft-deleted one included),
                the context is refused or the call fails
        """
        return await context.filesystem.get_file(file_id, context=file_context, include_content=include_content)

    @staticmethod
    async def get_files(
        context: ModuleContext,
        filters: FileFilter,
        *,
        include_content: bool = False,
    ) -> list[FilesystemRecord]:
        """List the first page of files matching the given filters (100 files, the service's maximum).

        A match past the first page is left out with a warning naming both counts; read every match, one page in
        memory at a time, with ``context.filesystem.iter_files(filters)``.

        Args:
            context: Module context containing the filesystem strategy
            filters: Filter criteria for the files
            include_content: Whether to include file content in the response

        Returns:
            Matching file records of the first page, empty when the lookup fails.
        """
        try:
            records, total = await context.filesystem.get_files(filters, include_content=include_content)
        except Exception as error:
            # Not at the top: digitalkin.modules imports the mixins.
            from digitalkin.modules.tool_error import ToolError

            logger.error(
                "Files could not be listed, an empty list is returned",
                exc_info=ToolError.redact_exception(error),
                extra=context.session.current_ids(),
            )
            return []
        if total > len(records):
            logger.warning(
                "Only the first %d of %d matching files are listed: use context.filesystem.iter_files to read them all",
                len(records),
                total,
                extra=context.session.current_ids(),
            )
        return records

    @staticmethod
    async def delete_file(
        context: ModuleContext,
        file_id: str,
        file_context: Context = Context.MISSIONS,
        *,
        permanent: bool = False,
    ) -> bool:
        """Delete a file.

        Args:
            context: Module context containing the filesystem strategy
            file_id: Unique identifier for the file
            file_context: The owner context to look the file up in
            permanent: Whether to permanently delete the file

        Returns:
            True when the file was deleted.
        """
        try:
            results, _deleted, _failed = await context.filesystem.delete_files(
                FileFilter(context=file_context, file_ids=[file_id]),
                permanent=permanent,
            )
        except Exception as error:
            # Not at the top: digitalkin.modules imports the mixins.
            from digitalkin.modules.tool_error import ToolError

            logger.error(
                "File %s could not be deleted",
                file_id,
                exc_info=ToolError.redact_exception(error),
                extra=context.session.current_ids(),
            )
            return False
        return results.get(file_id, False)

    @staticmethod
    async def resolve_files(
        context: ModuleContext,
        files: list[FileMetadata],
        file_context: Context = Context.MISSIONS,
    ) -> list[FileMetadata]:
        """Backfill empty fields from what the filesystem service holds.

        A setup form may submit little more than an id; the persisted entry has to stay
        displayable, so anything the caller left empty is filled from the stored record.
        A file the service cannot return is kept as submitted rather than dropped.

        Args:
            context: Module context containing the filesystem strategy
            files: The files as submitted
            file_context: The owner context the files live in; setup-time uploads are
                scoped to the setup, not the mission

        Returns:
            The files, with empty fields filled in where the service could resolve them.
        """
        resolved: list[FileMetadata] = []
        for file in files:
            try:
                record = await context.filesystem.get_file(file.id, context=file_context, include_content=False)
            except Exception as error:
                # Not at the top: digitalkin.modules imports the mixins.
                from digitalkin.modules.tool_error import ToolError

                logger.warning(
                    "File %s could not be read, its entry is kept as submitted",
                    file.id,
                    exc_info=ToolError.redact_exception(error),
                    extra=context.session.current_ids(),
                )
                resolved.append(file)
                continue
            resolved.append(
                file.model_copy(
                    update={
                        "name": file.name or record.name,
                        "type": file.type if file.type is not FileType.UNSPECIFIED else record.type,
                        "content_type": file.content_type or record.content_type,
                        "size_bytes": file.size_bytes or record.size_bytes,
                        "file_url": file.file_url or record.file_url,
                    }
                )
            )
        return resolved

    @staticmethod
    async def set_visibility(context: ModuleContext, file_id: str, visibility: Visibility) -> FilesystemRecord:
        """Change the read-access scope of an already uploaded file.

        Visibility is otherwise write-once at upload time, so this is the only way to
        widen or narrow access to a file the module has already produced.

        Args:
            context: Module context containing the filesystem strategy
            file_id: Unique identifier for the file
            visibility: The new read-access scope

        Returns:
            The updated file record.

        Raises:
            FilesystemServiceError: The update failed, or ``visibility`` is UNSPECIFIED: no change is requested, which
                the filesystem service refuses.
        """
        return await context.filesystem.update_file(file_id, visibility=visibility)
