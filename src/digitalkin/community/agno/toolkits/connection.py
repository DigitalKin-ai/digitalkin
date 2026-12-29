"""Toolkit exposing the allowed tools of one of the user's MCP connections to the agent.

Built by ``load_manager(action="connection")`` from the toolset the Service Provider returns, then rebuilt at
every later turn of the conversation by :meth:`LoadManager.restore_connections`, from that turn's allowed tools.
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import TYPE_CHECKING, Any

from agno.tools.function import Function
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from digitalkin.community.agno.toolkits.base import DkToolkit
from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.logger import logger
from digitalkin.models.events import ToolInfo
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.knowledge.exceptions import ConnectionToolError, KnowledgeServiceError
from digitalkin.utils.llm_ready_schema import LlmReadySchema

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from ag_ui.core.types import Context as AgUiContext

    from digitalkin.models.services.knowledge import ConnectionToolset
    from digitalkin.services.knowledge.knowledge_strategy import KnowledgeStrategy


class ConnectionEntry(BaseModel):
    """One line of the ``connection_tools`` context entry: a connection the agent may load this turn."""

    connection_id: str = Field(pattern=r"^\S{1,256}$")
    provider: str = Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")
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
            logger.warning(
                "List of connections ignored, the agent is offered none: it does not parse (%d characters): %s",
                len(value),
                DebugValue.refusals(error),
            )
            DebugValue.tell_failure(error)
            return []


class FunctionName:
    """The name an agent calls a connection tool by, within the function-name rules of every model API."""

    @staticmethod
    def for_tool(provider: str, tool: str, connection_id: str) -> str:
        """Name ``tool`` as ``<provider>__<tool>_<hash>``, sanitized and at most 64 characters.

        The hash, 6 hex of the SHA-1 of ``connection_id + tool``, is always there: the name then depends on nothing
        else, so the calls kept in the history name functions that still exist when a second connection of the same
        provider is offered at a later turn. It also keeps apart two names equal once sanitized or cut.

        Args:
            provider: The connection's provider, e.g. ``linear_mcp``.
            tool: The tool's name on the MCP server.
            connection_id: The connection, distinguishing two connections of one provider.

        Returns:
            The function name.
        """
        suffix = hashlib.sha1(f"{connection_id}{tool}".encode(), usedforsecurity=False).hexdigest()[:6]
        return f"{re.sub(r'[^A-Za-z0-9_-]', '_', f'{provider}__{tool}')[:57]}_{suffix}"


class ConnectionToolkit(DkToolkit):
    """One agno function per allowed tool of one connection; every call is one ``CallConnectionTool``.

    A function never raises: the tool's text is the success, and the tool's own error, a refusal
    (``CONNECTION_DISABLED``…) or an unreachable service are failure envelopes the agent reads.
    """

    def __init__(self, toolset: ConnectionToolset, knowledge: KnowledgeStrategy) -> None:
        """Build the functions of ``toolset``.

        Args:
            toolset: The connection's allowed tools.
            knowledge: The strategy the calls go through.
        """
        self.connection_id = toolset.connection_id
        self._knowledge = knowledge
        functions: list[Function] = []
        for tool in toolset.tools:
            # An empty schema still has to read as an object, or the model API refuses the function.
            schema = tool.input_schema or {"type": "object", "properties": {}}
            try:
                if "definitions" in schema:
                    # The older name of $defs, which inline_refs does not read.
                    schema = json.loads(json.dumps(schema).replace('"#/definitions/', '"#/$defs/'))
                    schema["$defs"] = {**schema.pop("definitions"), **schema.get("$defs", {})}
                parameters = {**LlmReadySchema.inline_refs(schema, max_chars=200_000)}
                inlined = '"$ref":' not in json.dumps(parameters)
            except (AttributeError, KeyError, RecursionError, TypeError, ValueError):
                inlined = False
            if not inlined:
                # A dangling $ref, malformed $defs or a runaway expansion. Raising here would fail every later turn,
                # which restores the connection; a $ref left in would be expanded by LiteLLM, without a bound.
                properties = schema.get("properties")
                properties = properties if isinstance(properties, dict) else {}
                untyped = [name for name, sub in properties.items() if '"$ref":' in json.dumps(sub)]
                logger.warning(
                    "Schema of tool %s of connection %s cannot be inlined, arguments sent without a schema: %s",
                    tool.name,
                    self.connection_id,
                    untyped,
                )
                parameters = {
                    "type": "object",
                    "properties": {name: {} if name in untyped else sub for name, sub in properties.items()},
                }
                if isinstance(schema.get("required"), list):
                    parameters["required"] = schema["required"]
            if parameters.get("type") == "object" and not isinstance(parameters.get("properties"), dict):
                # Some model APIs refuse an object schema without properties.
                parameters = {**parameters, "properties": {}}
            name = FunctionName.for_tool(toolset.provider, tool.name, toolset.connection_id)
            functions.append(
                Function(
                    name=name,
                    # Never derived from the function's name, whose hash a user would read.
                    title=tool.title or ToolInfo.humanize(tool.name),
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
            display_name=" ".join(toolset.title.split()) or toolset.provider,
        )

    @staticmethod
    def failure_text(text: str) -> str:
        """The part of a third party's failure text the agent may read: bounded, without a credential.

        Cut before the redaction, whose patterns take quadratic time on a hostile text (over a minute at the
        protocol's 200000 characters, 20 ms at 2000), and at a space, so no half credential escapes its pattern.

        Args:
            text: What the MCP server or the Service Provider said.

        Returns:
            The text to put in a failure envelope or a log.
        """
        if len(text) > 2000:  # ruff: ignore[magic-value-comparison]
            logger.debug("Failure text of a connection cut to 2000 of its %d characters", len(text))
            text = f"{(text[:2000].rsplit(None, 1) or [''])[0]} [cut]"
        text = ToolError.redact(text)
        # JSON held in a JSON string escapes the quotes the patterns look for: redacted again one level at a time, a
        # quote inside a value then being masked with it. Three levels, so a run of backslashes cannot buy more passes.
        for _ in range(3):
            if '\\"' not in text:
                break
            text = ToolError.redact(re.sub(r'\\(["\\])', r"\1", text))
        return text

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
                logger.warning(
                    "Tool %s of connection %s not run or not answered: %s", tool_name, self.connection_id, error.code
                )
                DebugValue.tell_failure(error)
                return self._fail(self.failure_text(str(error)), tool=function_name, code=error.code)
            except (KnowledgeServiceError, PermissionDeniedError, ValueError) as error:
                # The service already told its own failure; a ValueError stopped the call before it.
                (logger.warning if isinstance(error, ValueError) else logger.debug)(
                    "Tool %s of connection %s could not be called: %s",
                    tool_name,
                    self.connection_id,
                    type(error).__name__,
                )
                DebugValue.tell_failure(error)
                # The transport failed: nothing says whether the tool ran, and a blind second call may repeat a write.
                text = (
                    f"no answer from {tool_name}, which may have run: check its effect before calling it again. {error}"
                    if isinstance(error, KnowledgeServiceError)
                    else f"could not call {tool_name}: {error}"
                )
                return self._fail(self.failure_text(text), tool=function_name)
            if output.is_error:
                text = output.text or (
                    f"{tool_name} failed without a message"
                    if output.structured_content is None
                    else json.dumps(output.structured_content, ensure_ascii=False)
                )
                logger.debug(
                    "Tool %s of connection %s answered an error of %d characters",
                    tool_name,
                    self.connection_id,
                    len(text),
                )
                return self._fail(self.failure_text(text), tool=function_name)
            result: dict[str, Any] = {"text": output.text}
            if output.structured_content is not None:
                result["structured_content"] = output.structured_content
            if output.truncated:
                result["truncated"] = True
            return self._ok(result, tool=function_name)

        return call
