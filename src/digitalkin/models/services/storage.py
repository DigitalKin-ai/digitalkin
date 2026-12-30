"""Storage model."""

from enum import Enum, StrEnum
from typing import Any

from pydantic import BaseModel, Field

from digitalkin.models.services.filesystem import FileMetadata


class BaseRole(StrEnum):
    """Officially supported Role Enum for chat messages."""

    ASSISTANT = "assistant"
    USER = "user"
    SYSTEM = "system"


Role = BaseRole | str


class BaseMessage(BaseModel):
    """Base Model representing a simple message in the chat history."""

    role: Role = Field(..., description="Role of the message sender")
    content: Any = Field(..., description="The content of the message | preferably a BaseModel.")


class ChatHistory(BaseModel):
    """Storage chat history model for the OpenAI Archetype module."""

    messages: list[BaseMessage] = Field(..., description="List of messages in the chat history")


class FileHistory(BaseModel):
    """File history model."""

    files: list[FileMetadata] = Field(..., description="List of files")


class MissionRecord(BaseModel):
    """SDK-owned state of one mission, stored in the ``mission`` collection.

    Registered on every module's storage by ``ServicesConfig``.
    """

    title: str | None = Field(default=None, description="Mission title, None until a run produced one")
    title_attempts: int = Field(default=0, ge=0, description="Runs that tried to title the mission")


class DataType(Enum):
    """Enum defining the types of data that can be stored."""

    OUTPUT = "OUTPUT"
    VIEW = "VIEW"
    LOGS = "LOGS"
    OTHER = "OTHER"


class Visibility(Enum):
    """Read-access scope of a record, mirroring the storage proto kinds by name.

    Ownership (who may edit) stays keyed on the record context; this only governs
    who may read. UNSPECIFIED lets the storage service apply its server-side default.
    """

    UNSPECIFIED = "unspecified"
    PUBLIC = "public"
    PRIVATE = "private"
    INTERNAL = "internal"

    @classmethod
    def _missing_(cls, value: object) -> "Visibility | None":
        """Coerce a proto wire name (``VISIBILITY_PRIVATE``) or any-case string; empty → UNSPECIFIED.

        Returns:
            The matching member, or ``None`` for an unrecognised non-empty value.
        """
        if isinstance(value, str):
            key = value.lower().removeprefix("visibility_")
            if not key:
                return cls.UNSPECIFIED
            return next((member for member in cls if member.value == key), None)
        return None
