"""gRPC knowledge client implementation.

Searches the enterprise knowledge base through the Service Provider's ContextService,
which relays to the Context Platform.

``SearchDocumentsRequest`` carries no identity: *who* is searching travels as the ambient
``x-mission-id`` metadata every outbound call already gets
(:class:`~digitalkin.grpc_servers.interceptors.request_ids.RequestIdClientInterceptor`),
and the Service Provider resolves it into the user and organization the search runs for.
A module therefore cannot widen its own scope, and cannot forget to narrow it.
"""

import asyncio
from typing import Any, ClassVar

import grpc
from agentic_mesh_protocol.context.v1 import (
    context_dto_pb2,
    context_enums_pb2,
    context_messages_pb2,
    context_service_pb2_grpc,
)
from google.protobuf import json_format
from google.protobuf.struct_pb2 import Struct
from grpc_health.v1 import health_pb2, health_pb2_grpc

from digitalkin.grpc_servers.exceptions import OperationRefusedError, PermissionDeniedError, ServerError
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.services.knowledge import (
    Citation,
    ConnectionTool,
    ConnectionToolOutput,
    ConnectionToolset,
    Modality,
)
from digitalkin.models.settings.knowledge import get_knowledge_settings
from digitalkin.services.knowledge.exceptions import ConnectionToolError, KnowledgeServiceError
from digitalkin.services.knowledge.knowledge_strategy import KnowledgeStrategy


class GrpcKnowledge(KnowledgeStrategy, GrpcClientWrapper, GrpcErrorHandlerMixin):
    """gRPC-based knowledge client talking to the Service Provider's ContextService."""

    service_name: str = "ContextService"

    # A search and a toolset read sit on the path of a user's message: their deadline covers every attempt.
    _SHARED_DEADLINE: ClassVar[bool] = True

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        client_config: ClientConfig,
        config: dict[str, Any] | None = None,
    ) -> None:
        """Initialize the gRPC knowledge client."""
        KnowledgeStrategy.__init__(self, mission_id, setup_id, setup_version_id, config)
        self.service_name = "ContextService"
        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(context_service_pb2_grpc.ContextServiceStub)

    async def close(self) -> None:
        """Release this instance's pooled gRPC channel ref."""
        await self.close_channel()

    async def wait_for_ready(self, deadline: float = 1.0) -> bool:
        """Probe the backend via the standard gRPC Health Check service.

        Args:
            deadline: gRPC deadline of the health check, in seconds (sent to the server).

        Returns:
            True if the server responded SERVING, False otherwise.
        """
        if self._channel is None:
            return False
        health_stub = health_pb2_grpc.HealthStub(self._channel)
        try:
            response = await health_stub.Check(
                health_pb2.HealthCheckRequest(service=""),
                timeout=deadline,
            )
        except grpc.aio.AioRpcError:
            return False
        return response.status == health_pb2.HealthCheckResponse.SERVING

    @staticmethod
    def _proto_to_citation(citation: context_messages_pb2.Citation) -> Citation:
        """Convert a proto ``Citation`` to the SDK model.

        Args:
            citation: Proto Citation message.

        Returns:
            Citation with mapped fields.
        """
        # Only ``MODALITY_UNSPECIFIED`` still carries the prefix; the rest are bare since protocol 1.2.0.
        modality_name = context_enums_pb2.Modality.Name(citation.modality).removeprefix("MODALITY_")
        return Citation(
            document_id=citation.document_id,
            title=citation.title,
            snippet=citation.snippet,
            score=citation.score,
            source=citation.source,
            source_url=citation.source_url,
            modality=Modality[modality_name],
            locator=json_format.MessageToDict(citation.locator),
            metadata=json_format.MessageToDict(citation.metadata),
        )

    async def search(
        self,
        query: str,
        sources: list[str] | None = None,
        limit: int | None = None,
    ) -> list[Citation]:
        """Search the knowledge base the current user may read.

        Args:
            query: What to look for, in natural language.
            sources: Restrict the search to these connectors; ``None`` searches every source.
            limit: Maximum number of documents to return; ``None`` uses the configured default.

        Returns:
            One citation per matching document, best first.

        Raises:
            ValueError: If the query holds nothing to search for, or a source is not a
                connector name.
            PermissionDeniedError: If the caller is not permitted.
            KnowledgeServiceError: If the gRPC call fails.
        """
        # Normalized before the error-handler scope: an empty query and an unusable source name
        # are permanent conditions, and must reach the caller as a ValueError rather than be
        # wrapped as a retryable service error.
        text, wanted_sources, bounded = self.normalize(query, sources, limit)

        async with self.handle_grpc_errors("SearchDocuments", KnowledgeServiceError):
            try:
                response = await self.exec_grpc_query(
                    "SearchDocuments",
                    context_dto_pb2.SearchDocumentsRequest(query=text, sources=wanted_sources, limit=bounded),
                    timeout=get_knowledge_settings().search_timeout_s,
                )
            except PermissionDeniedError:
                raise
            except ServerError as e:
                msg = f"Failed to search the knowledge base: {e}"
                raise KnowledgeServiceError(msg) from e

            logger.debug("%d documents found by the knowledge search", len(response.results))
            return [self._proto_to_citation(citation) for citation in response.results]

    async def get_connection_tools(self, connection_id: str) -> ConnectionToolset:
        """The tools the user allowed on one of their connections.

        Like a search, the request names the connection and nothing about who asks: the Service
        Provider reads user, organization and mission from the task, and refuses a connection
        the mission switched off.

        Args:
            connection_id: The connection.

        Returns:
            The connection's toolset.

        Raises:
            ValueError: If the id is not one the protocol accepts.
            ConnectionToolError: If the connection was refused; ``code`` says why.
            KnowledgeServiceError: If the gRPC call fails.
        """
        self.check_connection_call(connection_id)
        response = await self._connection_rpc(
            "GetConnectionTools",
            context_dto_pb2.GetConnectionToolsRequest(connection_id=connection_id),
            deadline=get_knowledge_settings().tools_timeout_s,
            retry=True,
        )
        result = response.result
        if result.WhichOneof("outcome") != "toolset":
            raise ConnectionToolError(result.error.code, result.error.message) from OperationRefusedError(
                result.error.code, f"{result.error.code}: {result.error.message}"
            )
        toolset = result.toolset
        return ConnectionToolset(
            connection_id=toolset.connection_id,
            provider=toolset.provider,
            title=toolset.title,
            instructions=toolset.instructions,
            tools=[
                ConnectionTool(
                    name=tool.name,
                    title=tool.title,
                    description=tool.description,
                    input_schema=self._decode(tool.input_schema),
                )
                for tool in toolset.tools
            ],
        )

    async def call_connection_tool(
        self,
        connection_id: str,
        tool_name: str,
        arguments: dict[str, Any],
    ) -> ConnectionToolOutput:
        """Call one allowed tool, once.

        Args:
            connection_id: The connection the tool belongs to.
            tool_name: The tool's name on the MCP server.
            arguments: The tool's arguments; JSON numbers travel as doubles (``Struct``).

        Returns:
            What the tool answered.

        Raises:
            ValueError: If the id or the name is not one the protocol accepts.
            ConnectionToolError: If the call was refused before the tool ran; ``code`` says why.
            KnowledgeServiceError: If the gRPC call fails.
        """
        self.check_connection_call(connection_id, tool_name)
        request = context_dto_pb2.CallConnectionToolRequest(connection_id=connection_id, tool_name=tool_name)
        request.arguments.update(arguments)
        # Never retried: the tool may have run (an issue created) before the transport failed.
        response = await self._connection_rpc(
            "CallConnectionTool", request, deadline=get_knowledge_settings().call_timeout_s, retry=False
        )
        result = response.result
        if result.WhichOneof("outcome") != "output":
            raise ConnectionToolError(result.error.code, result.error.message) from OperationRefusedError(
                result.error.code, f"{result.error.code}: {result.error.message}"
            )
        output = result.output
        structured_content = None
        # Decoded only in place of the text, which repeats it; off the event loop past 64 KiB (about 5 ms).
        if not output.text and output.HasField("structured_content"):
            structured_content = (
                await asyncio.to_thread(self._decode, output.structured_content)
                if output.structured_content.ByteSize() > 65_536  # ruff: ignore[magic-value-comparison]
                else self._decode(output.structured_content)
            )
        return ConnectionToolOutput(
            is_error=output.is_error,
            text=output.text,
            structured_content=structured_content,
            truncated=output.truncated,
        )

    @staticmethod
    def _decode(struct: Struct) -> dict[str, Any]:
        """Read a Struct as the JSON object the server sent.

        Args:
            struct: The Struct.

        Returns:
            The object, its whole numbers as integers.
        """
        return {key: GrpcKnowledge._whole_numbers(item) for key, item in json_format.MessageToDict(struct).items()}

    @staticmethod
    def _whole_numbers(value: Any) -> Any:
        """Turn every whole float back into an int: a Struct holds every number as a double.

        Args:
            value: A decoded Struct value.

        Returns:
            The same value, ``255.0`` read as ``255``.
        """
        if isinstance(value, float) and value.is_integer():
            return int(value)
        if isinstance(value, dict):
            return {key: GrpcKnowledge._whole_numbers(item) for key, item in value.items()}
        if isinstance(value, list):
            return [GrpcKnowledge._whole_numbers(item) for item in value]
        return value

    async def _connection_rpc(self, method: str, request: Any, *, deadline: float, retry: bool) -> Any:
        """Send one connection RPC; a transport failure is a service error.

        Args:
            method: The ContextService method.
            request: Its request.
            deadline: Seconds the whole call may take, retries included.
            retry: Whether a transient transport failure is retried.

        Returns:
            The response.

        Raises:
            PermissionDeniedError: If the caller is not permitted.
            KnowledgeServiceError: If the gRPC call fails.
        """
        async with self.handle_grpc_errors(method, KnowledgeServiceError):
            try:
                return await self.exec_grpc_query(method, request, timeout=deadline, retry=retry)
            except PermissionDeniedError:
                raise
            except ServerError as e:
                msg = f"{method} failed: {e}"
                raise KnowledgeServiceError(msg) from e
