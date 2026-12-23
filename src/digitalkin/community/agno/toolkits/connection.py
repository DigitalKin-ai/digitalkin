"""Toolkit exposing the allowed tools of one of the user's MCP connections to the agent.

Built by ``load_manager(action="connection")`` from the toolset the Service Provider returns, then rebuilt at
every later turn of the conversation by :meth:`LoadManager.restore_connections`, from that turn's allowed tools.
"""

from __future__ import annotations

import hashlib
import re
from typing import TYPE_CHECKING, Any

from agno.tools import Toolkit
from agno.tools.function import Function
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from digitalkin.community.agno.toolkits.base import DkToolkit
from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.logger import logger
from digitalkin.services.knowledge.exceptions import ConnectionToolError, KnowledgeServiceError
from digitalkin.utils.llm_ready_schema import LlmReadySchema

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from ag_ui.core.types import Context as AgUiContext

    from digitalkin.models.services.knowledge import ConnectionToolset
    from digitalkin.services.knowledge.knowledge_strategy import KnowledgeStrategy


class ConnectionEntry(BaseModel):
    """One line of the ``connection_tools`` context entry: a connection the agent may load this turn."""

    connection_id: str
    provider: str
    title: str
    tools: list[str] = Field(default_factory=list)
    """The first allowed tool names (the back sends at most 20)."""
    tool_count: int = 0


class ConnectionCatalog:
    """Reads the ``connection_tools`` entry the back adds to every run (and strips from what a client sends)."""

    @staticmethod
    def from_context(context: Sequence[AgUiContext]) -> list[ConnectionEntry]:
        """The connections offered to this run.

        Args:
            context: The run's AG-UI context entries.

        Returns:
            The entries; empty without the entry, or with one that does not parse — the run then simply
            offers no connection.
        """
        value = next((item.value for item in context if item.description == "connection_tools"), None)
        if value is None:
            return []
        try:
            return TypeAdapter(list[ConnectionEntry]).validate_json(value)
        except ValidationError as error:
            logger.warning("connection_tools entry ignored, it does not parse: %s — value: %s", error, value)
            return []


class FunctionName:
    """The name an agent calls a connection tool by, within the function-name rules of every model API."""

    @staticmethod
    def for_tool(provider: str, tool: str, taken: set[str], connection_id: str = "", *, shared: bool = False) -> str:
        """Name ``tool`` as ``<provider>__<tool>``, sanitized, at most 64 characters, and not in ``taken``.

        A name over 64 characters keeps 57 and appends ``_`` + 6 hex of its SHA-1. A provider ``shared`` by two
        offered connections gets the same kind of suffix, from the SHA-1 of ``connection_id + tool``: each
        connection keeps its names whatever the order the connections are loaded or restored in. A name still
        taken gets a further suffix.

        Args:
            provider: The connection's provider, e.g. ``linear_mcp``.
            tool: The tool's name on the MCP server.
            taken: Names already given to this agent; the returned name is added to it.
            connection_id: The connection, distinguishing two connections of one provider.
            shared: Another connection of ``provider`` is offered to this run.

        Returns:
            The function name.
        """
        name = re.sub(r"[^A-Za-z0-9_-]", "_", f"{provider}__{tool}")
        if len(name) > 64:  # ruff: ignore[magic-value-comparison] — the model APIs' bound on a function name
            name = f"{name[:57]}_{hashlib.sha1(name.encode(), usedforsecurity=False).hexdigest()[:6]}"
        base, attempt = name[:57], 0
        if shared:
            name = f"{base}_{hashlib.sha1(f'{connection_id}{tool}'.encode(), usedforsecurity=False).hexdigest()[:6]}"
            attempt = 1
        while name in taken:
            seed = f"{connection_id}{tool}{attempt or ''}".encode()
            name = f"{base}_{hashlib.sha1(seed, usedforsecurity=False).hexdigest()[:6]}"
            attempt += 1
        taken.add(name)
        return name


class ConnectionToolkit(DkToolkit):
    """One agno function per allowed tool of one connection; every call is one ``CallConnectionTool``.

    A function never raises: the tool's text is the success, and the tool's own error, a refusal
    (``CONNECTION_DISABLED``…) or an unreachable service are failure envelopes the agent reads.
    """

    def __init__(
        self, toolset: ConnectionToolset, knowledge: KnowledgeStrategy, taken: set[str], *, shared: bool = False
    ) -> None:
        """Build the functions of ``toolset``.

        Args:
            toolset: The connection's allowed tools.
            knowledge: The strategy the calls go through.
            taken: Function names the agent already has; this toolkit's names are added to it.
            shared: Another connection of the same provider is offered to this run (see :meth:`FunctionName.for_tool`).
        """
        self.connection_id = toolset.connection_id
        self._knowledge = knowledge
        functions: list[Function] = []
        for tool in toolset.tools:
            # An empty schema still has to read as an object, or the model API refuses the function.
            schema = tool.input_schema or {"type": "object", "properties": {}}
            try:
                parameters = LlmReadySchema.inline_refs(schema)
            except (KeyError, RecursionError, TypeError):
                # A dangling or recursive $ref, or malformed $defs: kept as sent, the server checks the arguments.
                logger.warning("Connection %s: schema of %s kept with its $refs", self.connection_id, tool.name)
                parameters = schema
            if parameters.get("type") == "object" and "properties" not in parameters:
                # Some model APIs refuse an object schema without properties.
                parameters = {**parameters, "properties": {}}
            name = FunctionName.for_tool(toolset.provider, tool.name, taken, toolset.connection_id, shared=shared)
            functions.append(
                Function(
                    name=name,
                    title=tool.title or None,
                    # 1024 characters: the longest function description every model API accepts.
                    description=(tool.description or f"Call {tool.name} on {toolset.title}.")[:1024],
                    parameters=parameters,
                    entrypoint=self._entrypoint(name, tool.name),
                    skip_entrypoint_processing=True,
                )
            )
        self.function_names = [function.name for function in functions]
        super().__init__(
            name=f"connection_{re.sub(r'[^A-Za-z0-9_-]', '_', toolset.connection_id)}",
            tools=functions,
            display_name=toolset.title or toolset.provider,
        )

    @staticmethod
    def names_in(tools: list[Any]) -> set[str]:
        """The function names an agent's tool list already gives, which a new toolkit must not reuse.

        Args:
            tools: The agent's live tool list.

        Returns:
            Every function name of its toolkits and functions.
        """
        return {
            name
            for tool in tools
            for name in (
                (*tool.functions, *tool.async_functions)
                if isinstance(tool, Toolkit)
                else (tool.name,)
                if isinstance(tool, Function)
                else ()
            )
        }

    def _entrypoint(self, function_name: str, tool_name: str) -> Callable[..., Awaitable[str]]:
        """The coroutine agno runs for one function.

        Args:
            function_name: The function's name, reported in the envelope.
            tool_name: The tool's name on the MCP server.

        Returns:
            The entrypoint.
        """

        async def call(**arguments: Any) -> str:
            try:
                output = await self._knowledge.call_connection_tool(self.connection_id, tool_name, arguments)
            except ConnectionToolError as error:
                return self._fail(str(error), tool=function_name)
            except (KnowledgeServiceError, PermissionDeniedError, ValueError) as error:
                logger.warning("Connection %s: %s failed: %s", self.connection_id, tool_name, error)
                return self._fail(f"could not call {tool_name}: {error}", tool=function_name)
            if output.is_error:
                return self._fail(output.text, tool=function_name)
            result: dict[str, Any] = {"text": output.text}
            # Only in place of the text: MCP servers repeat a structured result as text, so both double the tokens.
            if not output.text and output.structured_content is not None:
                result["structured_content"] = output.structured_content
            if output.truncated:
                result["truncated"] = True
            return self._ok(result, tool=function_name)

        return call
