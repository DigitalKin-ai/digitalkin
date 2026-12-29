"""AgUiContent: an AG-UI 1.0 user message to the prompt, images and attachment markers of an agno run.

Content goes through ``AgUiStreamInput`` first, like a real run input, so pre-1.0 ``binary`` parts
arrive upgraded. Platform files are resolved through a real ``DefaultFilesystem``.
"""

from __future__ import annotations

import logging
import tempfile
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, Mock

import pytest

from digitalkin.community.agno.agui_content import AgUiContent
from digitalkin.community.agno.models import AgUiStreamInput
from digitalkin.grpc_servers.exceptions import OperationRefusedError
from digitalkin.models.settings.agui import get_agui_settings
from digitalkin.services.filesystem.default_filesystem import DefaultFilesystem
from digitalkin.services.filesystem.exceptions import FilesystemServiceError
from digitalkin.services.filesystem.filesystem_strategy import FilesystemRecord, UploadFileData

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = [pytest.mark.comp_community]


class Message:
    """Builders for what the code under test receives."""

    @staticmethod
    def content(*parts: dict[str, Any], text: tuple[str, ...] = ("Read this",)) -> Any:
        """User content as a run input delivers it.

        Args:
            *parts: Attachment parts, 1.0 or pre-1.0 ``binary``.
            text: Text parts, placed ahead of the attachments.

        Returns:
            The validated ``UserMessage.content``.
        """
        data = AgUiStreamInput.model_validate({
            "thread_id": "thread-1",
            "run_id": "run-1",
            "messages": [
                {"id": "u1", "role": "user", "content": [*({"type": "text", "text": item} for item in text), *parts]}
            ],
        })
        return data.messages[0].content

    @staticmethod
    def context(filesystem: Any = None) -> Any:
        """A module context reduced to the one service ``AgUiContent`` reaches.

        Returns:
            The context.
        """
        context = Mock()
        context.filesystem = filesystem if filesystem is not None else Mock(spec_set=[])
        return context


class UrlLessFilesystem(DefaultFilesystem):
    """A backend that knows the file but returns no public URL for it (an unset proto field)."""

    async def get_file(self, *args: Any, **kwargs: Any) -> FilesystemRecord:
        """Return the stored record without its URL.

        Returns:
            The record, ``file_url`` empty.
        """
        return (await super().get_file(*args, **kwargs)).model_copy(update={"file_url": ""})


@pytest.fixture
def filesystem(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> DefaultFilesystem:
    """A real local filesystem rooted in the test's own directory."""
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    return DefaultFilesystem("missions:m1", "setups:s1", "setup_versions:v1")


@pytest.fixture
def inline_limit(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> Iterator[int]:
    """Set ``max_inline_b64_chars`` through its environment variable, the way a deployment does.

    Yields:
        The limit in force.
    """
    monkeypatch.setenv("DIGITALKIN_AGUI_MAX_INLINE_B64_CHARS", str(request.param))
    get_agui_settings.cache_clear()
    yield request.param
    get_agui_settings.cache_clear()


@pytest.mark.unit
class TestPromptAndMarkers:
    """The text an agent reads: one marker per attachment it can refer to, then the user's words."""

    async def test_a_plain_string_is_the_prompt(self) -> None:
        assert await AgUiContent.extract("hello there", Message.context()) == ("hello there", [])

    @pytest.mark.parametrize(
        ("parts", "message"),
        [
            pytest.param([], "Read this now", id="text-parts-joined-by-a-space"),
            pytest.param(
                [
                    {
                        "type": "binary",
                        "mimeType": "application/pdf",
                        "id": "files:doc",
                        "url": "https://s3/x.pdf",
                        "filename": "x.pdf",
                    }
                ],
                "[Attached file id=files:doc (mime=application/pdf, filename=x.pdf)]\nRead this now",
                id="legacy-document",
            ),
            pytest.param(
                [{"type": "binary", "mimeType": "audio/mpeg", "id": "files:voice", "url": "https://s3/v.mp3"}],
                "[Attached file id=files:voice (mime=audio/mpeg, filename=n/a)]\nRead this now",
                id="legacy-audio-without-filename",
            ),
            pytest.param(
                [
                    {
                        "type": "video",
                        "source": {"type": "file", "value": "provider-handle"},
                        "metadata": {"fileId": "files:clip", "filename": "clip.mp4"},
                    }
                ],
                "[Attached file id=files:clip (mime=unknown, filename=clip.mp4)]\nRead this now",
                id="file-source-without-mime",
            ),
            pytest.param(
                [
                    {
                        "type": "document",
                        "source": {"type": "url", "value": "https://s3/y.pdf", "mimeType": "text/plain"},
                    }
                ],
                "[Attached file url=https://s3/y.pdf (mime=text/plain, filename=n/a)]\nRead this now",
                id="url-only-document",
            ),
            pytest.param(
                [{"type": "document", "source": {"type": "url", "value": "https://s3/y"}}],
                "[Attached file url=https://s3/y (mime=unknown, filename=n/a)]\nRead this now",
                id="url-only-document-without-mime",
            ),
            pytest.param(
                [
                    {
                        "type": "document",
                        "id": "part-7",
                        "source": {"type": "url", "value": "https://s3/z.pdf", "mimeType": "application/pdf"},
                    }
                ],
                "[Attached file url=https://s3/z.pdf (mime=application/pdf, filename=n/a)]\nRead this now",
                id="a-part-id-is-not-a-file-id",
            ),
            pytest.param(
                [
                    {
                        "type": "document",
                        "source": {"type": "url", "value": "https://s3/a.pdf", "mimeType": "application/pdf"},
                        "metadata": {"fileId": "files:a", "filename": "a.pdf"},
                    },
                    {
                        "type": "binary",
                        "mimeType": "image/png",
                        "id": "files:img",
                        "url": "https://s3/i.png",
                        "filename": "i.png",
                    },
                    {
                        "type": "document",
                        "source": {"type": "url", "value": "https://s3/b.csv", "mimeType": "text/csv"},
                    },
                ],
                "[Attached file id=files:a (mime=application/pdf, filename=a.pdf)]\n"
                "[Image attached id=files:img filename=i.png]\n"
                "[Attached file url=https://s3/b.csv (mime=text/csv, filename=n/a)]\n"
                "Read this now",
                id="several-in-order-then-the-text",
            ),
        ],
    )
    async def test_markers(self, parts: list[dict[str, Any]], message: str) -> None:
        """A file id wins over a URL; a URL alone still reaches the agent; text always comes last."""
        content = Message.content(*parts, text=("Read this", "now"))

        assert (await AgUiContent.extract(content, Message.context()))[0] == message

    async def test_a_document_the_agent_could_not_refer_to_is_dropped_and_logged(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Inline data with no file id: nothing the agent could name, so no marker; the drop is logged."""
        content = Message.content({
            "type": "document",
            "source": {"type": "data", "value": "aGVsbG8=", "mimeType": "application/pdf"},
        })

        with caplog.at_level(logging.WARNING):
            extracted = await AgUiContent.extract(content, Message.context())

        assert extracted == ("Read this", [])
        assert [record.getMessage() for record in caplog.records] == [
            "Attachment dropped from a user message: document part with neither a file id nor a url "
            "(data source, application/pdf, 8 characters)"
        ]


@pytest.mark.validation
class TestImages:
    """What becomes an agno ``Image``: a URL as is, inline data decoded within a bound."""

    @pytest.mark.parametrize(
        ("part", "message", "image"),
        [
            pytest.param(
                {
                    "type": "binary",
                    "mimeType": "image/png",
                    "id": "files:img",
                    "url": "https://s3/i.png",
                    "filename": "i.png",
                },
                "[Image attached id=files:img filename=i.png]\nRead this",
                ("https://s3/i.png", None, None, "files:img"),
                id="legacy-binary-url",
            ),
            pytest.param(
                {"type": "image", "source": {"type": "url", "value": "https://s3/anon.png"}},
                "Read this",
                ("https://s3/anon.png", None, None, None),
                id="url-without-file-id-has-no-marker",
            ),
            pytest.param(
                {"type": "image", "source": {"type": "url", "value": "https://s3/odd.png"}, "metadata": "not a dict"},
                "Read this",
                ("https://s3/odd.png", None, None, None),
                id="metadata-that-is-not-an-object",
            ),
            pytest.param(
                {"type": "image", "source": {"type": "data", "value": "aGVsbG8=", "mimeType": "image/png"}},
                "Read this",
                (None, b"hello", "image/png", None),
                id="inline-data",
            ),
            pytest.param(
                {
                    "type": "binary",
                    "mimeType": "image/jpeg",
                    "id": "files:inline",
                    "data": "aGVsbG8=",
                    "url": "https://s3/ignored.jpg",
                },
                "[Image attached id=files:inline filename=n/a]\nRead this",
                (None, b"hello", "image/jpeg", "files:inline"),
                id="legacy-binary-data-wins-over-url",
            ),
        ],
    )
    async def test_an_image_part_becomes_an_image(
        self, part: dict[str, Any], message: str, image: tuple[Any, ...]
    ) -> None:
        extracted, images = await AgUiContent.extract(Message.content(part), Message.context())

        assert extracted == message
        # agno gives an image without an id one of its own: only a platform file id is ours to check
        assert [(item.url, item.content, item.mime_type, item.id if image[3] else None) for item in images] == [image]

    @pytest.mark.parametrize(
        "value", ["not base64!", "aGVsbG8", "aGVs bG8="], ids=["alphabet", "padding", "embedded-space"]
    )
    async def test_inline_data_that_is_not_strict_base64_is_dropped_but_keeps_its_marker(
        self, value: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        content = Message.content({
            "type": "image",
            "source": {"type": "data", "value": value, "mimeType": "image/png"},
            "metadata": {"fileId": "files:img"},
        })

        with caplog.at_level(logging.WARNING):
            extracted = await AgUiContent.extract(content, Message.context())

        assert extracted == ("[Image attached id=files:img filename=n/a]\nRead this", [])
        assert [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING] == [
            f"Inline image files:img (image/png, {len(value)} characters) not passed to the model: not valid base64"
        ]

    @pytest.mark.edge_case
    @pytest.mark.parametrize(("inline_limit", "kept"), [(8, True), (7, False)], indirect=["inline_limit"])
    async def test_inline_data_is_bounded_before_it_is_decoded(self, inline_limit: int, kept: bool) -> None:
        """Eight base64 characters: accepted at a limit of eight, refused at seven."""
        content = Message.content({
            "type": "image",
            "source": {"type": "data", "value": "aGVsbG8=", "mimeType": "image/png"},
        })

        _, images = await AgUiContent.extract(content, Message.context())

        assert get_agui_settings().max_inline_b64_chars == inline_limit
        assert [image.content for image in images] == ([b"hello"] if kept else [])


@pytest.mark.edge_case
class TestPlatformFiles:
    """A provider ``file`` handle is never used: only ``metadata.fileId`` is resolved, by the filesystem."""

    @staticmethod
    async def _upload(filesystem: DefaultFilesystem, name: str = "photo.png") -> FilesystemRecord:
        (record,), _, _ = await filesystem.upload_files([
            UploadFileData(content=b"\x89PNG", name=name, type="IMAGE", content_type="image/png")
        ])
        return record

    async def test_the_file_id_is_resolved_to_the_files_url(self, filesystem: DefaultFilesystem) -> None:
        stored = await self._upload(filesystem)
        content = Message.content({
            "type": "image",
            "source": {"type": "file", "value": "provider-handle", "mimeType": "image/png"},
            "metadata": {"fileId": stored.id, "filename": "photo.png"},
        })

        message, images = await AgUiContent.extract(content, Message.context(filesystem))

        assert message == f"[Image attached id={stored.id} filename=photo.png]\nRead this"
        assert [(image.url, image.id) for image in images] == [(stored.file_url, stored.id)]
        assert stored.file_url

    async def test_neither_the_provider_handle_nor_the_parts_own_id_names_a_file(
        self, filesystem: DefaultFilesystem
    ) -> None:
        """Both are ids of a file that exists: resolving either would hand the model that file."""
        stored = await self._upload(filesystem)
        content = Message.content(
            {"type": "image", "id": stored.id, "source": {"type": "file", "value": stored.id, "mimeType": "image/png"}},
        )

        assert await AgUiContent.extract(content, Message.context(filesystem)) == ("Read this", [])

    async def test_a_file_the_filesystem_does_not_know_keeps_its_marker(
        self, filesystem: DefaultFilesystem, caplog: pytest.LogCaptureFixture
    ) -> None:
        content = Message.content({
            "type": "image",
            "source": {"type": "file", "value": "provider-handle", "mimeType": "image/png"},
            "metadata": {"fileId": "files:gone"},
        })

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            extracted = await AgUiContent.extract(content, Message.context(filesystem))

        assert extracted == ("[Image attached id=files:gone filename=n/a]\nRead this", [])
        assert [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING] == [
            "Image files:gone not passed to the model, its file could not be read: FilesystemServiceError: "
            "Error getting file: File not found with id files:gone"
        ]

    async def test_the_words_of_a_refusal_stay_out_of_the_log(self, caplog: pytest.LogCaptureFixture) -> None:
        said = "files:f1: DATA_LOSS pr1vate.png is damaged"
        refusal = FilesystemServiceError(f"FilesystemServiceError in GetFile: {said}")
        refusal.__cause__ = OperationRefusedError("DATA_LOSS", said)
        context = Message.context(SimpleNamespace(get_file=AsyncMock(side_effect=refusal)))

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            await AgUiContent.extract(
                Message.content({
                    "type": "image",
                    "source": {"type": "file", "value": "provider-handle", "mimeType": "image/png"},
                    "metadata": {"fileId": "files:f1"},
                }),
                context,
            )

        assert (
            "Image files:f1 not passed to the model, its file could not be read: FilesystemServiceError: "
            "FilesystemServiceError in GetFile: [DATA_LOSS]"
        ) in [record.getMessage() for record in caplog.records]
        assert "pr1vate" not in caplog.text

    async def test_a_file_without_a_public_url_gives_no_image(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
        filesystem = UrlLessFilesystem("missions:m1", "setups:s1", "setup_versions:v1")
        stored = await self._upload(filesystem)
        content = Message.content({
            "type": "image",
            "source": {"type": "file", "value": "provider-handle"},
            "metadata": {"fileId": stored.id},
        })

        assert await AgUiContent.extract(content, Message.context(filesystem)) == (
            f"[Image attached id={stored.id} filename=n/a]\nRead this",
            [],
        )
