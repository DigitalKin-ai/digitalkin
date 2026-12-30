"""Knowledge-service data models.

The knowledge service searches the enterprise knowledge base a user has connected
(Google Drive, Notion, ...) through the Context Platform. It answers with citations:
one per document, carrying the passage that matched and the URL to the original.
"""

from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class Modality(StrEnum):
    """What kind of content a citation's passage is.

    Member names mirror the proto ``Modality`` enum, whose values are bare since
    protocol 1.2.0 (``TEXT``, ``IMAGE``, ...) except ``MODALITY_UNSPECIFIED``: they are
    looked up by name from the wire value, so they must match.
    """

    UNSPECIFIED = "unspecified"
    TEXT = "text"
    IMAGE = "image"
    PAGE = "page"
    SLIDE = "slide"
    TABLE = "table"
    AUDIO = "audio"
    VIDEO = "video"


class Citation(BaseModel):
    """One document the search matched, with the passage that matched it.

    A document contributes a single citation however many of its passages matched,
    which is why ``limit`` counts documents and not passages.
    """

    document_id: str = ""
    title: str = ""
    snippet: str = ""
    score: float = 0.0
    """Fused rank, NOT a similarity: comparable only against the other citations of the
    same answer, and never to be shown as a confidence."""
    source: str = ""
    """The connector the document came from, e.g. ``google_drive`` or ``notion``."""
    source_url: str = ""
    modality: Modality = Modality.UNSPECIFIED
    locator: dict[str, Any] = Field(default_factory=dict)
    """Where the passage sits in the document: ``index``, ``start``, ``end``, ``heading_path``."""
    metadata: dict[str, Any] = Field(default_factory=dict)

    @property
    def heading_path(self) -> list[str]:
        """The document headings leading to the passage, outermost first.

        Returns:
            The heading path, or an empty list when the locator carries none.
        """
        path = self.locator.get("heading_path")
        return [str(item) for item in path] if isinstance(path, list) else []


class ConnectionTool(BaseModel):
    """One tool an MCP connection allows, as its server describes it."""

    name: str
    title: str = ""
    description: str = ""
    input_schema: dict[str, Any] = Field(default_factory=dict)
    """The JSON Schema of the tool's arguments, checked by the MCP server, not here."""


class ConnectionToolset(BaseModel):
    """The tools a user allowed on one of their MCP connections.

    Only the allowed ones: a tool the user did not tick never reaches the agent.
    """

    connection_id: str
    provider: str
    title: str
    instructions: str = ""
    """What the server tells its clients about using it, to put before the agent."""
    tools: list[ConnectionTool] = Field(default_factory=list)


class ConnectionErrorCode(StrEnum):
    """Why a connection's tools could not be loaded or called."""

    CONNECTION_NOT_FOUND = "CONNECTION_NOT_FOUND"
    CONNECTION_DISABLED = "CONNECTION_DISABLED"
    CONNECTION_NOT_READY = "CONNECTION_NOT_READY"
    TOOL_NOT_FOUND = "TOOL_NOT_FOUND"
    PROVIDER_ERROR = "PROVIDER_ERROR"
    PROVIDER_UNAVAILABLE = "PROVIDER_UNAVAILABLE"
    """Nothing ran: the call can be sent again later."""
    PROVIDER_TIMEOUT = "PROVIDER_TIMEOUT"
    """The call got no answer: the tool may have run."""
    UNKNOWN = "UNKNOWN"
    """A code added to the protocol after this SDK."""

    @classmethod
    def _missing_(cls, value: object) -> "ConnectionErrorCode":
        """Read a code this SDK does not know.

        Args:
            value: The code.

        Returns:
            ``UNKNOWN``.
        """
        _ = value
        return cls.UNKNOWN


class ConnectionToolOutput(BaseModel):
    """What a tool answered.

    ``is_error`` is the tool's own failure (bad arguments, nothing found): the agent reads it
    like any answer. A refusal to run at all raises ``ConnectionToolError`` instead.
    """

    is_error: bool = False
    text: str = ""
    structured_content: dict[str, Any] | None = None
    """Set only without a ``text``: MCP servers repeat a structured result as text."""
    truncated: bool = False
    """The platform cut the text to fit the protocol's bound."""
