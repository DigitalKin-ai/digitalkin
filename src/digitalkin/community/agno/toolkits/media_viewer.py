"""Toolkit letting the agent perceive uploaded media (images, audio, video)."""

from __future__ import annotations

from typing import TYPE_CHECKING

from agno.media import Audio, Image, Video
from agno.tools import Toolkit
from agno.tools.function import ToolResult
from grpc import RpcError, StatusCode

from digitalkin.grpc_servers.exceptions import OperationRefusedError, PermissionDeniedError
from digitalkin.logger import logger
from digitalkin.models.services.services import Context
from digitalkin.modules.tool_error import ToolError

if TYPE_CHECKING:
    from digitalkin.services.filesystem.filesystem_strategy import FilesystemRecord, FilesystemStrategy


class MediaViewerTools(Toolkit):
    """Load uploaded media from the filesystem so the model perceives it.

    Only the tools the model can use are registered: pass the model's capabilities as the
    ``image`` / ``audio`` / ``video`` flags. With every flag off the toolkit has no tools.
    """

    def __init__(self, filesystem: FilesystemStrategy, *, image: bool, audio: bool, video: bool) -> None:
        """Register the tools matching the model's media capabilities.

        Args:
            filesystem: The filesystem strategy the media is fetched from.
            image: Register ``view_image`` (the model accepts image input).
            audio: Register ``listen_audio`` (the model accepts audio input).
            video: Register ``watch_video`` (the model accepts video input).
        """
        tools = []
        lines = []
        if image:
            tools.append(self.view_image)
            lines.append("- `view_image(file_id)` — see an image")
        if audio:
            tools.append(self.listen_audio)
            lines.append("- `listen_audio(file_id)` — hear an audio")
        if video:
            tools.append(self.watch_video)
            lines.append("- `watch_video(file_id)` — watch a video")
        super().__init__(
            name="media_viewer_tools",
            instructions="You can perceive uploaded media using these tools:\n"
            + "\n".join(lines)
            + '\n\nUse the file_id from the conversation context (shown as "ID: xxx").\n'
            "Only call these when you need to perceive the actual content.",
            add_instructions=True,
            tools=tools,
        )
        self._filesystem = filesystem

    @staticmethod
    def media_format(content_type: str | None) -> str | None:
        """Derive Agno's short media ``format`` (``png``, ``mp3``, ``mov``) from a MIME type.

        ``FilesystemRecord.content_type`` is a full MIME type; Agno's ``format`` expects the bare
        subtype, and a MIME type there yields ``data:image/image/png;...``, which providers reject.

        Args:
            content_type: A MIME type such as ``image/png`` or ``audio/mpeg``.

        Returns:
            The short format, or ``None`` for a missing, malformed or non-media MIME type (Agno
            then falls back to magic-byte detection).
        """
        if not content_type or "/" not in content_type:
            return None
        main_type, subtype = content_type.split("/", 1)
        main_type = main_type.strip().lower()
        if main_type not in {"image", "audio", "video"}:
            return None
        subtype = subtype.split(";", 1)[0].strip().lower()
        if not subtype:
            return None
        if subtype == "mpeg" and main_type != "audio":
            # Not the audio format mp3.
            return subtype
        return {
            "jpg": "jpeg",
            "mpeg": "mp3",
            "x-wav": "wav",
            "wave": "wav",
            "x-m4a": "m4a",
            "quicktime": "mov",
            "x-matroska": "mkv",
            "x-msvideo": "avi",
            "x-flv": "flv",
            "x-ms-wmv": "wmv",
            "3gpp": "3gp",
            "svg+xml": "svg",
        }.get(subtype, subtype)

    async def view_image(self, file_id: str) -> ToolResult:
        """Load an uploaded image so you can see it. Call this when you need to perceive the visual content of an image.

        Args:
            file_id: The unique identifier of the image.

        Returns:
            The image content for visual perception.
        """
        fetched = await self._fetch(file_id)
        if isinstance(fetched, ToolResult):
            return fetched
        record, mime_type, short_format = fetched
        return ToolResult(
            content=f"Image: {record.name} ({record.size_bytes} bytes)",
            images=[
                Image(
                    content=record.content,
                    mime_type=mime_type,
                    format=short_format,
                )
            ],
        )

    async def listen_audio(self, file_id: str) -> ToolResult:
        """Load an uploaded audio so you can hear it. Call this when you need to perceive the content of an audio.

        Args:
            file_id: The unique identifier of the audio.

        Returns:
            The audio content for auditory perception.
        """
        fetched = await self._fetch(file_id)
        if isinstance(fetched, ToolResult):
            return fetched
        record, mime_type, short_format = fetched
        return ToolResult(
            content=f"Audio: {record.name} ({record.size_bytes} bytes)",
            audios=[
                Audio(
                    content=record.content,
                    mime_type=mime_type,
                    format=short_format,
                )
            ],
        )

    async def watch_video(self, file_id: str) -> ToolResult:
        """Load an uploaded video so you can watch it. Call this when you need to perceive the content of a video.

        Args:
            file_id: The unique identifier of the video.

        Returns:
            The video content for visual perception.
        """
        fetched = await self._fetch(file_id)
        if isinstance(fetched, ToolResult):
            return fetched
        record, mime_type, short_format = fetched
        return ToolResult(
            content=f"Video: {record.name} ({record.size_bytes} bytes)",
            videos=[
                Video(
                    content=record.content,
                    mime_type=mime_type,
                    format=short_format,
                )
            ],
        )

    async def _fetch(self, file_id: str) -> ToolResult | tuple[FilesystemRecord, str | None, str | None]:
        """Fetch a media file with its content, typed for Agno.

        Args:
            file_id: The unique identifier of the media.

        Returns:
            The record with its MIME type and short format, both ``None`` for a non-media MIME type
            so Agno detects the type itself, or a ToolResult carrying the error for the model.
        """
        try:
            record = await self._filesystem.get_file(file_id, context=Context.MISSIONS, include_content=True)
        except Exception as error:
            root: BaseException = error
            while root.__cause__ is not None:
                root = root.__cause__
            # Told by the gRPC client, which keeps a missing file at debug; the local files tell nothing.
            if isinstance(root, (PermissionDeniedError, OperationRefusedError)) or (
                isinstance(root, RpcError) and root.code() != StatusCode.NOT_FOUND
            ):
                logger.debug("Media %s could not be read: %s", file_id, type(root).__name__)
            else:
                logger.warning(
                    "Media %s could not be read: the model does not get it",
                    file_id,
                    exc_info=ToolError.bare_exception(error),
                )
            return ToolResult(content=f"Error: could not fetch media {file_id}: {error}")
        if not record.content:
            return ToolResult(content=f"Media '{record.name}' has no content available.")
        short_format = self.media_format(record.content_type)
        logger.debug(
            "Media %s given to the model: stored as %s, format %s, %d bytes",
            record.id,
            record.content_type,
            short_format or "left to detect",
            len(record.content),
        )
        if short_format is None:
            return record, None, None
        return record, record.content_type, short_format
