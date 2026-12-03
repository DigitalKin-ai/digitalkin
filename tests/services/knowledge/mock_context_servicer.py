"""Mock ContextService servicer for testing the GrpcKnowledge client."""

from typing import Any

import grpc
from agentic_mesh_protocol.context.v1 import (
    context_dto_pb2,
    context_enums_pb2,
    context_messages_pb2,
    context_service_pb2_grpc,
)
from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from google.protobuf.struct_pb2 import Struct


class MockContextServicer(context_service_pb2_grpc.ContextServiceServicer):
    """Answers ``Search`` from a canned corpus, filtering the way the real service does."""

    def __init__(self) -> None:
        """Initialize the mock servicer with an empty corpus."""
        super().__init__()
        self.documents: list[dict[str, Any]] = []
        self.last_request: Any = None
        self.next_response: Any = None

    def add_document(self, **fields: Any) -> None:
        """Add one document the mock will cite.

        Args:
            fields: Citation fields; ``source`` drives the ``sources`` filter.
        """
        self.documents.append(fields)

    @staticmethod
    def _citation(fields: dict[str, Any]) -> context_messages_pb2.Citation:
        """Build a proto citation from plain fields.

        Args:
            fields: The citation fields.

        Returns:
            The proto message.
        """
        locator = Struct()
        locator.update(fields.get("locator", {}))
        metadata = Struct()
        metadata.update(fields.get("metadata", {}))
        return context_messages_pb2.Citation(
            document_id=fields.get("document_id", ""),
            title=fields.get("title", ""),
            snippet=fields.get("snippet", ""),
            score=fields.get("score", 0.0),
            source=fields.get("source", ""),
            source_url=fields.get("source_url", ""),
            modality=fields.get("modality", context_enums_pb2.TEXT),
            locator=locator,
            metadata=metadata,
        )

    def SearchDocuments(  # noqa: N802  # gRPC method name
        self,
        request: context_dto_pb2.SearchDocumentsRequest,
        context: grpc.ServicerContext,
    ) -> context_dto_pb2.SearchDocumentsResponse:
        """Return the corpus documents matching the request.

        Args:
            request: The search request.
            context: gRPC context.

        Returns:
            The matching citations, capped at ``request.limit``.
        """
        self.last_request = request
        if not request.query:
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details("query is required")
            return context_dto_pb2.SearchDocumentsResponse()

        wanted = set(request.sources)
        matching = [
            document
            for document in self.documents
            if not wanted or document.get("source", "") in wanted
        ]
        limit = request.limit or len(matching)
        return context_dto_pb2.SearchDocumentsResponse(results=[self._citation(d) for d in matching[:limit]])

    def GetConnectionTools(  # noqa: N802  # gRPC method name
        self,
        request: context_dto_pb2.GetConnectionToolsRequest,
        context: grpc.ServicerContext,
    ) -> context_dto_pb2.GetConnectionToolsResponse:
        """Answer the canned response.

        Args:
            request: The request, recorded.
            context: gRPC context.

        Returns:
            ``next_response``.
        """
        self.last_request = request
        return self.next_response

    def CallConnectionTool(  # noqa: N802  # gRPC method name
        self,
        request: context_dto_pb2.CallConnectionToolRequest,
        context: grpc.ServicerContext,
    ) -> context_dto_pb2.CallConnectionToolResponse:
        """Answer the canned response.

        Args:
            request: The request, recorded.
            context: gRPC context.

        Returns:
            ``next_response``.
        """
        self.last_request = request
        return self.next_response


def _struct(value: dict[str, Any]) -> Struct:
    struct = Struct()
    struct.update(value)
    return struct


def toolset_response(
    connection_id: str, tools: list[tuple[str, dict[str, Any]]]
) -> context_dto_pb2.GetConnectionToolsResponse:
    """A toolset of Linear tools, each ``(name, input_schema)``.

    Returns:
        The response.
    """
    return context_dto_pb2.GetConnectionToolsResponse(
        result=context_messages_pb2.ConnectionToolsResult(
            identifier=connection_id,
            toolset=context_messages_pb2.ConnectionToolset(
                connection_id=connection_id,
                provider="linear_mcp",
                title="Linear",
                instructions="Use team keys.",
                tools=[
                    context_messages_pb2.ConnectionTool(
                        name=name, title=name.title(), description=f"{name} tool", input_schema=_struct(schema)
                    )
                    for name, schema in tools
                ],
            ),
        )
    )


def tools_error_response(identifier: str, code: str) -> context_dto_pb2.GetConnectionToolsResponse:
    """A refusal of the toolset, as data.

    Returns:
        The response.
    """
    return context_dto_pb2.GetConnectionToolsResponse(
        result=context_messages_pb2.ConnectionToolsResult(
            identifier=identifier, error=bulk_pb2.OperationError(code=code, message=f"{code} message")
        )
    )


def output_response(
    tool_name: str,
    text: str,
    *,
    is_error: bool = False,
    structured: dict[str, Any] | None = None,
    truncated: bool = False,
) -> context_dto_pb2.CallConnectionToolResponse:
    """A tool's output.

    Returns:
        The response.
    """
    output = context_messages_pb2.ConnectionToolOutput(is_error=is_error, text=text, truncated=truncated)
    if structured is not None:
        output.structured_content.CopyFrom(_struct(structured))
    return context_dto_pb2.CallConnectionToolResponse(
        result=context_messages_pb2.ConnectionToolCallResult(identifier=tool_name, output=output)
    )


def call_error_response(tool_name: str, code: str) -> context_dto_pb2.CallConnectionToolResponse:
    """A refusal of the call, as data.

    Returns:
        The response.
    """
    return context_dto_pb2.CallConnectionToolResponse(
        result=context_messages_pb2.ConnectionToolCallResult(
            identifier=tool_name, error=bulk_pb2.OperationError(code=code, message=f"{code} message")
        )
    )
