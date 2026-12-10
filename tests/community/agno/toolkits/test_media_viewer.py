"""MediaViewerTools: fetching an uploaded media file and handing it to the model in Agno's shape.

``FilesystemRecord.content_type`` is a full MIME type (``image/png``). Agno's ``format`` field
expects the bare subtype (``png``); a MIME type there makes Agno build
``data:image/image/png;base64,...``, which providers reject.

The files live in a real ``DefaultFilesystem`` holding several uploads, so the toolkit must ask for
the right id and for the content: a record read without ``include_content`` has none.
"""

import base64
from collections.abc import Callable
from typing import Any

import pytest
from agno.models.aws.bedrock import BEDROCK_SUPPORTED_VIDEO_FORMATS
from agno.utils.openai import process_image

from digitalkin.community.agno.toolkits import MediaViewerTools
from digitalkin.models.services.filesystem import FileType
from digitalkin.models.services.services import Context
from digitalkin.services.filesystem.default_filesystem import DefaultFilesystem
from digitalkin.services.filesystem.filesystem_strategy import FilesystemRecord, UploadFileData

pytestmark = [pytest.mark.comp_community]

PNG = b"\x89PNG\r\n\x1a\n" + b"\0" * 16
MP3 = b"\xff\xfb\x90\x00" + b"\0" * 8
MOV = b"\0\0\0\x14ftypqt  " + b"\0" * 8
MPEG = b"\0\0\x01\xba" + b"\0" * 12


class Library:
    """A mission's uploads in a real ``DefaultFilesystem`` that records how each file is asked for."""

    class Filesystem(DefaultFilesystem):
        """``DefaultFilesystem`` recording every ``get_file`` request.

        A file named ``empty.png`` is read back without its content, as the service answers a file it holds no bytes
        for: the filesystem refuses an empty upload, so the record cannot be made by uploading one.
        """

        def __init__(self) -> None:
            """Start empty."""
            super().__init__("missions:m1", "setups:agent", "setup_versions:v1")
            self.requests: list[tuple[str, Context, bool]] = []

        async def get_file(
            self, file_id: str, context: Context = Context.MISSIONS, *, include_content: bool = False
        ) -> FilesystemRecord:
            """Record the request, then read the file.

            Returns:
                The stored record.
            """
            self.requests.append((file_id, context, include_content))
            record = await super().get_file(file_id, context, include_content=include_content)
            return record.model_copy(update={"content": None}) if record.name == "empty.png" else record

    def __init__(self) -> None:
        """Create the filesystem and a toolkit with every capability on."""
        self.filesystem = Library.Filesystem()
        self.toolkit = MediaViewerTools(filesystem=self.filesystem, image=True, audio=True, video=True)
        self.ids: dict[str, str] = {}

    async def upload(self) -> "Library":
        """Upload a decoy, an image, an audio, a video, an untyped image and one read back without content.

        Returns:
            This library, with ``ids`` mapping each file name to its id.
        """
        files = [
            ("notes.txt", FileType.DOCUMENT, "text/plain", b"decoy uploaded first"),
            ("logo.png", FileType.IMAGE, "image/png", PNG),
            ("voice.mp3", FileType.AUDIO, "audio/mpeg", MP3),
            ("clip.mov", FileType.VIDEO, "video/quicktime", MOV),
            ("scan.bin", FileType.IMAGE, None, PNG),
            ("empty.png", FileType.IMAGE, "image/png", PNG),
        ]
        records, _uploaded, failed = await self.filesystem.upload_files([
            UploadFileData(content=content, name=name, type=kind, content_type=mime)
            for name, kind, mime, content in files
        ])
        assert failed == 0
        self.ids = {record.name: record.id for record in records}
        return self


@pytest.mark.contract
class TestPerception:
    """Each tool returns the asked file as the media kind the model perceives, typed for the provider."""

    async def test_view_image_returns_the_asked_image_with_a_bare_format(self) -> None:
        library = await Library().upload()

        result = await library.toolkit.view_image(library.ids["logo.png"])

        assert result.content == "Image: logo.png (24 bytes)"
        assert (result.audios, result.videos) == (None, None)
        (image,) = result.images or []
        assert (image.content, image.mime_type, image.format) == (PNG, "image/png", "png")
        assert process_image(image)["image_url"]["url"] == "data:image/png;base64," + base64.b64encode(PNG).decode()
        assert library.filesystem.requests == [(library.ids["logo.png"], Context.MISSIONS, True)]

    async def test_listen_audio_returns_the_asked_audio_with_a_bare_format(self) -> None:
        library = await Library().upload()

        result = await library.toolkit.listen_audio(library.ids["voice.mp3"])

        assert result.content == "Audio: voice.mp3 (12 bytes)"
        assert (result.images, result.videos) == (None, None)
        (audio,) = result.audios or []
        assert (audio.content, audio.mime_type, audio.format) == (MP3, "audio/mpeg", "mp3")
        assert library.filesystem.requests == [(library.ids["voice.mp3"], Context.MISSIONS, True)]

    async def test_watch_video_returns_the_asked_video_with_a_bare_format(self) -> None:
        library = await Library().upload()

        result = await library.toolkit.watch_video(library.ids["clip.mov"])

        assert result.content == "Video: clip.mov (20 bytes)"
        assert (result.images, result.audios) == (None, None)
        (video,) = result.videos or []
        assert (video.content, video.mime_type, video.format) == (MOV, "video/quicktime", "mov")
        assert library.filesystem.requests == [(library.ids["clip.mov"], Context.MISSIONS, True)]

    async def test_an_mpeg_video_gets_a_video_format_the_provider_accepts(self) -> None:
        """Agno's Bedrock model sends ``Video.format`` as is and refuses one outside its video formats."""
        library = Library()
        (record,), _uploaded, _failed = await library.filesystem.upload_files([
            UploadFileData(content=MPEG, name="talk.mpg", type=FileType.VIDEO, content_type="video/mpeg")
        ])

        result = await library.toolkit.watch_video(record.id)

        (video,) = result.videos or []
        assert (video.content, video.mime_type) == (MPEG, "video/mpeg")
        assert video.format in BEDROCK_SUPPORTED_VIDEO_FORMATS

    async def test_an_untyped_upload_is_typed_by_agnos_magic_byte_detection(self) -> None:
        """``media_format``: for a non-media MIME type "Agno then falls back to magic-byte detection"."""
        library = await Library().upload()

        result = await library.toolkit.view_image(library.ids["scan.bin"])

        (image,) = result.images or []
        assert image.format is None
        assert process_image(image)["image_url"]["url"] == "data:image/png;base64," + base64.b64encode(PNG).decode()


@pytest.mark.edge_case
class TestUnreadableMedia:
    """A file that cannot be perceived is explained to the model as text, with no media attached."""

    @pytest.mark.parametrize(
        "tool",
        [MediaViewerTools.view_image, MediaViewerTools.listen_audio, MediaViewerTools.watch_video],
        ids=["view_image", "listen_audio", "watch_video"],
    )
    async def test_an_unknown_id_is_reported_with_the_backend_reason(self, tool: Callable[..., Any]) -> None:
        library = await Library().upload()

        result = await tool(library.toolkit, "files:ghost")

        assert result.content == (
            "Error: could not fetch media files:ghost: Error getting file: File not found with id files:ghost"
        )
        assert (result.images, result.audios, result.videos) == (None, None, None)

    @pytest.mark.parametrize(
        "tool",
        [MediaViewerTools.view_image, MediaViewerTools.listen_audio, MediaViewerTools.watch_video],
        ids=["view_image", "listen_audio", "watch_video"],
    )
    async def test_a_file_without_content_is_reported_by_name(self, tool: Callable[..., Any]) -> None:
        library = await Library().upload()

        result = await tool(library.toolkit, library.ids["empty.png"])

        assert result.content == "Media 'empty.png' has no content available."
        assert (result.images, result.audios, result.videos) == (None, None, None)

    async def test_a_failed_fetch_does_not_break_the_next_one(self) -> None:
        library = await Library().upload()
        await library.toolkit.view_image("files:ghost")

        result = await library.toolkit.view_image(library.ids["logo.png"])

        assert [image.content for image in result.images or []] == [PNG]


@pytest.mark.contract
class TestCapabilityGating:
    """Only the tools the model can use are registered, and the instructions name exactly those."""

    @pytest.mark.parametrize(
        ("image", "audio", "video", "names"),
        [
            (True, True, True, ["view_image", "listen_audio", "watch_video"]),
            (True, False, False, ["view_image"]),
            (False, True, False, ["listen_audio"]),
            (False, False, True, ["watch_video"]),
            (True, False, True, ["view_image", "watch_video"]),
            (False, True, True, ["listen_audio", "watch_video"]),
            (False, False, False, []),
        ],
    )
    def test_each_flag_registers_its_own_tool(self, image: bool, audio: bool, video: bool, names: list[str]) -> None:
        toolkit = MediaViewerTools(filesystem=DefaultFilesystem("m", "s", "v"), image=image, audio=audio, video=video)

        assert [tool.__name__ for tool in toolkit.tools] == names
        assert list(toolkit.async_functions) == names
        instructions = toolkit.instructions or ""
        assert [
            name for name in ("view_image", "listen_audio", "watch_video") if f"`{name}(file_id)`" in instructions
        ] == names


@pytest.mark.unit
class TestMediaFormat:
    """``media_format`` maps a MIME type to Agno's short format, or to ``None`` when it is not media."""

    @pytest.mark.parametrize(
        ("mime", "expected"),
        [
            ("image/png", "png"),
            ("image/jpeg", "jpeg"),
            ("image/jpg", "jpeg"),
            ("IMAGE/WEBP", "webp"),
            (" Image / PNG ", "png"),
            ("image/svg+xml", "svg"),
            ("audio/mpeg", "mp3"),
            ("audio/x-wav", "wav"),
            ("audio/wave", "wav"),
            ("audio/x-m4a", "m4a"),
            ("audio/wav; codecs=1", "wav"),
            ("audio/MPEG;rate=44100", "mp3"),
            ("video/quicktime", "mov"),
            ("video/x-matroska", "mkv"),
            ("video/x-msvideo", "avi"),
            ("video/x-flv", "flv"),
            ("video/x-ms-wmv", "wmv"),
            ("video/3gpp", "3gp"),
            ("video/mp4", "mp4"),
            ("video/mpeg", "mpeg"),
            ("application/octet-stream", None),
            ("application/png", None),
            ("text/plain", None),
            ("image/", None),
            ("image/ ; q=1", None),
            ("/png", None),
            ("", None),
            (None, None),
            ("png", None),
        ],
    )
    def test_media_format(self, mime: str | None, expected: str | None) -> None:
        assert MediaViewerTools.media_format(mime) == expected

    @pytest.mark.parametrize("mime", ["image/png", "audio/mpeg", "video/quicktime", "image/svg+xml"])
    def test_a_format_never_carries_the_main_type(self, mime: str) -> None:
        """The regression this guards: ``format="image/png"`` yields ``data:image/image/png``."""
        result: Any = MediaViewerTools.media_format(mime)

        assert "/" not in result
        assert "+" not in result
