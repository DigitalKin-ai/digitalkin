"""AgUiStreamInput: legacy ``binary`` attachments are upgraded to 1.0 media parts, never rejected."""

from __future__ import annotations

import logging
from typing import Any

import pytest
from ag_ui.core import AssistantMessage, DocumentPart, ImagePart, TextPart, UserMessage
from pydantic import ValidationError

from digitalkin.community.agno import AgUiStreamInput
from digitalkin.models.module.base_types import DataModel

pytestmark = [pytest.mark.comp_community]


class _Input(DataModel[AgUiStreamInput]):
    """A kin input shaped like the archetypes'."""


class Raw:
    """Run inputs as they arrive on the wire."""

    @staticmethod
    def run(*parts: Any) -> dict[str, Any]:
        """A run input whose user message is some text followed by ``parts``.

        Returns:
            The raw input.
        """
        return {
            "root": {
                "protocol": "agui_stream",
                "thread_id": "t1",
                "run_id": "r1",
                "messages": [{"id": "u1", "role": "user", "content": [{"type": "text", "text": "résume"}, *parts]}],
            }
        }

    @staticmethod
    def attachments(*parts: Any) -> list[dict[str, Any]]:
        """Validate a run input and render the attachment parts of its user message.

        Returns:
            Each part after the text, as its 1.0 wire form.
        """
        (message,) = _Input.model_validate(Raw.run(*parts)).root.messages
        assert isinstance(message, UserMessage)
        assert isinstance(message.content[0], TextPart)
        return [part.model_dump(by_alias=True, exclude_none=True) for part in message.content[1:]]


@pytest.mark.validation
class TestLegacyBinaryParts:
    """A pre-1.0 ``binary`` part becomes the 1.0 part its mime type names, the file id kept apart."""

    @pytest.mark.parametrize(
        ("mime", "kind"),
        [
            ("image/png", "image"),
            ("audio/mpeg", "audio"),
            ("video/mp4", "video"),
            ("application/pdf", "document"),
            ("text/csv", "document"),
            ("imagery/x-raw", "document"),
            ("application/image/png", "document"),
            ("", "document"),
        ],
    )
    def test_the_part_type_follows_the_mime_family(self, mime: str, kind: str) -> None:
        """Only a ``<family>/`` prefix counts: a mime that merely contains or resembles one is a document."""
        legacy = {"type": "binary", "mimeType": mime, "url": "https://files.example/x"}

        assert Raw.attachments(legacy) == [
            {"type": kind, "source": {"type": "url", "value": "https://files.example/x", "mimeType": mime}}
        ]

    @pytest.mark.parametrize(
        ("legacy", "upgraded"),
        [
            pytest.param(
                {
                    "type": "binary",
                    "mimeType": "application/pdf",
                    "id": "f1",
                    "url": "https://files.example/f1",
                    "filename": "rapport.pdf",
                },
                {
                    "type": "document",
                    "source": {"type": "url", "value": "https://files.example/f1", "mimeType": "application/pdf"},
                    "metadata": {"fileId": "f1", "filename": "rapport.pdf"},
                },
                id="url-id-filename",
            ),
            pytest.param(
                {"type": "binary", "mimeType": "image/png", "id": "f1", "url": "https://files.example/f1"},
                {
                    "type": "image",
                    "source": {"type": "url", "value": "https://files.example/f1", "mimeType": "image/png"},
                    "metadata": {"fileId": "f1"},
                },
                id="id-without-filename",
            ),
            pytest.param(
                {"type": "binary", "mimeType": "image/png", "filename": "a.png", "url": "https://files.example/a"},
                {
                    "type": "image",
                    "source": {"type": "url", "value": "https://files.example/a", "mimeType": "image/png"},
                    "metadata": {"filename": "a.png"},
                },
                id="filename-without-id",
            ),
            pytest.param(
                {"type": "binary", "mime_type": "image/png", "data": "aGk=", "url": "https://ignored"},
                {"type": "image", "source": {"type": "data", "value": "aGk=", "mimeType": "image/png"}},
                id="inline-data-wins-over-url",
            ),
            pytest.param(
                {"type": "binary", "mimeType": "image/png", "data": "", "url": "https://files.example/a"},
                {
                    "type": "image",
                    "source": {"type": "url", "value": "https://files.example/a", "mimeType": "image/png"},
                },
                id="empty-data-falls-back-to-url",
            ),
            pytest.param(
                {"type": "binary", "mimeType": "audio/ogg", "mime_type": "image/png", "url": "https://files.example/a"},
                {
                    "type": "audio",
                    "source": {"type": "url", "value": "https://files.example/a", "mimeType": "audio/ogg"},
                },
                id="camel-case-mime-wins",
            ),
        ],
    )
    def test_the_upgraded_part(self, legacy: dict[str, Any], upgraded: dict[str, Any]) -> None:
        """Data wins over a URL; ``metadata`` holds only what the legacy part had."""
        assert Raw.attachments(legacy) == [upgraded]

    def test_a_part_with_nothing_to_fetch_is_dropped_and_logged_and_its_neighbours_keep_their_order(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An id alone names a file the SDK cannot read from here: the run still validates."""
        with caplog.at_level(logging.WARNING, logger="digitalkin.community.agno.models"):
            parts = Raw.attachments(
                {"type": "binary", "mimeType": "image/png", "url": "https://files.example/first"},
                {"type": "binary", "mimeType": "application/pdf", "id": "f1", "filename": "a.pdf"},
                {"type": "binary", "mimeType": "text/csv", "url": "", "data": None},
                {"type": "document", "source": {"type": "url", "value": "https://files.example/last"}},
            )

        assert [(part["type"], part["source"]["value"]) for part in parts] == [
            ("image", "https://files.example/first"),
            ("document", "https://files.example/last"),
        ]
        assert [record.getMessage() for record in caplog.records] == [
            "message u1: binary part dropped, no url or data (id=f1, filename=a.pdf, mime=application/pdf)",
            "message u1: binary part dropped, no url or data (id=None, filename=None, mime=text/csv)",
        ]


@pytest.mark.edge_case
class TestWhatTheUpgradeLeavesAlone:
    """Everything that is not a legacy part of a message's content list reaches validation unchanged."""

    def test_modern_parts_and_other_messages_are_untouched(self) -> None:
        modern = {
            "type": "document",
            "id": "part-1",
            "source": {"type": "url", "value": "https://files.example/f1", "mimeType": "application/pdf"},
            "metadata": {"fileId": "f1"},
        }
        raw = Raw.run(modern)
        raw["root"]["messages"] += [
            {"id": "a1", "role": "assistant", "content": "ok"},
            {"id": "u2", "role": "user", "content": "plain"},
            {
                "id": "u3",
                "role": "user",
                "content": [{"type": "binary", "mimeType": "image/png", "url": "https://files.example/late"}],
            },
        ]

        user, assistant, plain, late = _Input.model_validate(raw).root.messages

        assert user.content[1].model_dump(by_alias=True, exclude_none=True) == modern
        assert isinstance(assistant, AssistantMessage)
        assert (assistant.content, plain.content) == ("ok", "plain")
        assert [type(part) for part in late.content] == [ImagePart]
        assert isinstance(user.content[1], DocumentPart)

    @pytest.mark.parametrize(
        ("root", "location"),
        [
            pytest.param({"protocol": "agui_stream", "thread_id": "t1"}, ("run_id",), id="missing-run-id"),
            pytest.param(
                {"protocol": "agui_stream", "thread_id": "t1", "run_id": "r1", "messages": "nope"},
                ("messages",),
                id="messages-not-a-list",
            ),
            pytest.param(
                {"protocol": "agui_stream", "thread_id": "t1", "run_id": "r1", "messages": ["nope"]},
                ("messages", 0),
                id="message-not-an-object",
            ),
            pytest.param(
                {
                    "protocol": "agui_stream",
                    "thread_id": "t1",
                    "run_id": "r1",
                    "messages": [{"id": "u1", "role": "user", "content": [42]}],
                },
                ("messages", 0),
                id="part-not-an-object",
            ),
            pytest.param(
                {
                    "protocol": "agui_stream",
                    "thread_id": "t1",
                    "run_id": "r1",
                    "messages": [{"id": "u1", "role": "user", "content": [{"type": "binary", "data": 7}]}],
                },
                ("messages", 0),
                id="upgraded-part-still-invalid",
            ),
        ],
    )
    def test_an_invalid_input_is_rejected_by_validation_not_by_the_upgrade(
        self, root: dict[str, Any], location: tuple[Any, ...]
    ) -> None:
        """Malformed shapes must end as a ``ValidationError`` naming the field, never as a crash."""
        with pytest.raises(ValidationError) as raised:
            AgUiStreamInput.model_validate(root)

        assert {error["loc"][: len(location)] for error in raised.value.errors()} == {location}

    def test_input_that_is_not_an_object_is_rejected(self) -> None:
        with pytest.raises(ValidationError):
            AgUiStreamInput.model_validate("thread-1")
