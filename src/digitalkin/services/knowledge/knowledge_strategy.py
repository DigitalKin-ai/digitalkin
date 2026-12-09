"""Abstract base class for knowledge strategies."""

import re
from abc import ABC, abstractmethod
from typing import Any

from digitalkin.models.services.knowledge import Citation, ConnectionToolOutput, ConnectionToolset
from digitalkin.models.settings.knowledge import get_knowledge_settings
from digitalkin.services.base_strategy import BaseStrategy

MAX_QUERY_CHARACTERS = 4000
MAX_SOURCES = 16
MAX_SOURCE_CHARACTERS = 64
MAX_LIMIT = 50
SOURCE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
"""Bounds the protocol itself enforces on ``SearchDocumentsRequest`` (protovalidate). Applied here so a
caller gets a usable answer instead of an ``INVALID_ARGUMENT`` round-trip."""


class KnowledgeStrategy(BaseStrategy, ABC):
    """Abstract base class for knowledge strategies.

    Defines the read-only interface onto the enterprise knowledge base a user has
    connected: sources are connected by the customer through the product, never by an
    agent, so searching is all a module can do.
    """

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        config: dict[str, Any] | None = None,
    ) -> None:
        """Initialize the strategy."""
        super().__init__(mission_id, setup_id, setup_version_id)
        self.config = config

    @abstractmethod
    async def search(
        self,
        query: str,
        sources: list[str] | None = None,
        limit: int | None = None,
    ) -> list[Citation]:
        """Search the knowledge base the current user may read.

        The results are already restricted to what this user is allowed to see — the
        permission filter is compiled into the query, never applied afterwards — so a
        caller has nothing to filter and no identity to pass.

        Args:
            query: What to look for, in natural language.
            sources: Restrict the search to these connectors (e.g. ``["google_drive"]``);
                ``None`` searches every connected source.
            limit: Maximum number of documents to return; ``None`` uses the configured default.

        Returns:
            One citation per matching document, best first. Empty when nothing matched.

        Raises:
            KnowledgeServiceError: If the search could not be answered.
        """
        ...

    @abstractmethod
    async def get_connection_tools(self, connection_id: str) -> ConnectionToolset:
        """The tools the user allowed on one of their connections.

        Args:
            connection_id: The connection, as the ``connection_tools`` context entry names it.

        Returns:
            The connection's toolset, allowed tools only.

        Raises:
            ConnectionToolError: If the connection cannot serve tools now (off in this mission,
                not ready, unknown); ``code`` says which.
            KnowledgeServiceError: If the service could not be reached.
        """
        ...

    @abstractmethod
    async def call_connection_tool(
        self,
        connection_id: str,
        tool_name: str,
        arguments: dict[str, Any],
    ) -> ConnectionToolOutput:
        """Call one allowed tool, once: it may have side effects, so nothing here retries it.

        Args:
            connection_id: The connection the tool belongs to.
            tool_name: The tool's name on the MCP server.
            arguments: The tool's arguments, checked by the server against its input schema.

        Returns:
            What the tool answered, ``is_error`` set when the tool itself failed.

        Raises:
            ConnectionToolError: If the call was refused before the tool ran; ``code`` says why.
            KnowledgeServiceError: If the service could not be reached.
        """
        ...

    @staticmethod
    def check_connection_call(connection_id: str, tool_name: str | None = None) -> None:
        """Refuse an id or a name the protocol would reject (protovalidate), before any round-trip.

        Args:
            connection_id: The connection id.
            tool_name: The tool name, when there is one.

        Raises:
            ValueError: If either is unusable; permanent, so never wrapped as a service error.
        """
        if not re.fullmatch(r"\S{1,256}", connection_id):
            msg = f"connection_id {connection_id!r} is not a connection id"
            raise ValueError(msg)
        if tool_name is not None and not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", tool_name):
            msg = f"tool_name {tool_name!r} is not a tool name"
            raise ValueError(msg)

    @staticmethod
    def normalize(
        query: str,
        sources: list[str] | None,
        limit: int | None,
    ) -> tuple[str, list[str], int]:
        """Clamp a search request to what the protocol accepts.

        Args:
            query: The raw query.
            sources: The requested connectors, if any.
            limit: The requested number of documents, if any.

        Returns:
            The trimmed query, the capped source list, and the bounded limit.

        Raises:
            ValueError: If the query holds nothing to search for, or a source is not a
                connector name.
        """
        trimmed = query.strip()
        if not trimmed:
            msg = "query must not be empty"
            raise ValueError(msg)
        # A source the protocol would reject cannot be dropped: a list that empties out means
        # "every source", so a typo would silently widen the search instead of narrowing it.
        asked_sources = (sources or [])[:MAX_SOURCES]
        for source in asked_sources:
            if len(source) > MAX_SOURCE_CHARACTERS or not SOURCE_PATTERN.match(source):
                msg = f"{source!r} is not a connector name, e.g. 'google_drive' or 'notion'"
                raise ValueError(msg)
        asked = get_knowledge_settings().default_limit if limit is None else limit
        return (
            trimmed[:MAX_QUERY_CHARACTERS],
            asked_sources,
            max(1, min(asked, MAX_LIMIT)),
        )

    async def wait_for_ready(self, deadline: float = 1.0) -> bool:  # ruff: ignore[no-self-use]
        """Check whether the knowledge backend is reachable.

        Args:
            deadline: gRPC deadline of the health check, in seconds (sent to the server).

        Returns:
            True if ready. Default implementation always returns True.
        """
        _ = deadline
        return True
