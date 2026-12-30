"""In-process ``GraphService`` servicer over any ``GraphStrategy``: test the gRPC client end to end."""

import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Sequence
from typing import TypeVar

import grpc
import grpc.aio
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_service_pb2_grpc
from google.protobuf.message import Message
from google.rpc import error_details_pb2, status_pb2

from digitalkin.grpc_servers.interceptors.validation import ValidationServerInterceptor
from digitalkin.services.graph.errors import (
    GraphInvalidRequestError,
    GraphServiceError,
    GraphTransportError,
)
from digitalkin.services.graph.graph_strategy import GraphStrategy

_Q = TypeVar("_Q", bound=Message)
_P = TypeVar("_P", bound=Message)


class GraphServicer(graph_service_pb2_grpc.GraphServiceServicer):  # ruff: ignore[too-many-public-methods]  # one method per RPC
    """Serve the 26 RPCs of ``GraphService`` from a strategy (``DefaultGraph`` in tests).

    The error contract is the server's: a ``GraphServiceError`` is an in-band ``GraphError`` (an error frame
    in a stream), ``GraphInvalidRequestError`` is ``INVALID_ARGUMENT``, any ``NotImplementedError``
    (``GraphUnsupportedError``) is ``UNIMPLEMENTED`` and ``GraphTransportError`` is its gRPC status, with
    ``google.rpc.ErrorInfo{reason, domain: "graph.digitalkin.ai"}`` when it has a reason. Any other exception is
    left to gRPC (``UNKNOWN``). Requests are validated as the real service validates them: the server built by
    ``start`` runs the SDK ``ValidationServerInterceptor`` (unary requests) and ``Import`` checks every frame.
    """

    def __init__(self, strategy: GraphStrategy) -> None:
        """Wrap a strategy.

        Args:
            strategy: Executes every request of the service.
        """
        self.strategy = strategy

    @staticmethod
    async def start(
        strategy: GraphStrategy, faults: grpc.aio.ServerInterceptor | None = None
    ) -> tuple[grpc.aio.Server, int]:
        """Start an insecure server on a free local port, with request validation in its chain.

        Args:
            strategy: Executes every request of the service.
            faults: Placed first in the chain (``GraphFaults``): it sees every call, valid or not, as a network
                fault would.

        Returns:
            The started server (``await server.stop(None)`` to end it) and its port.
        """
        chain: list[grpc.aio.ServerInterceptor] = [ValidationServerInterceptor()]
        if faults is not None:
            chain.insert(0, faults)
        server = grpc.aio.server(interceptors=chain)
        graph_service_pb2_grpc.add_GraphServiceServicer_to_server(GraphServicer(strategy), server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        return server, port

    @staticmethod
    async def abort(
        context: grpc.aio.ServicerContext,
        error: Exception,
        extra: Sequence[Message] = (),
        message: str | None = None,
    ) -> None:
        """End the call with the gRPC status of a non-in-band error.

        A status with a reason carries ``grpc-status-details-bin``: a ``google.rpc.Status`` whose details are
        ``extra`` then ``google.rpc.ErrorInfo{reason, domain: "graph.digitalkin.ai"}`` (plan §5.12). A transport
        reason (``SHARD_UNAVAILABLE``, ``GRAPH_SUSPECT``) is never sent in a ``GraphError``.

        Args:
            context: The call context.
            error: The exception raised by the strategy.
            extra: Details packed before the ``ErrorInfo``.
            message: The status details (``str(error)`` when omitted).
        """
        reason = ""
        if isinstance(error, GraphInvalidRequestError):
            code = grpc.StatusCode.INVALID_ARGUMENT
        elif isinstance(error, NotImplementedError):
            code = grpc.StatusCode.UNIMPLEMENTED
        elif isinstance(error, GraphTransportError):
            code, reason = grpc.StatusCode[error.code], error.reason
        else:
            code = grpc.StatusCode.INTERNAL
        details = str(error) if message is None else message
        infos = [*extra, error_details_pb2.ErrorInfo(reason=reason, domain="graph.digitalkin.ai")] if reason else extra
        if infos:
            status = status_pb2.Status(code=code.value[0], message=details)
            for info in infos:
                status.details.add().Pack(info)
            await context.abort(code, details, (("grpc-status-details-bin", status.SerializeToString()),))
        await context.abort(code, details)

    async def _unary(
        self,
        context: grpc.aio.ServicerContext,
        method: Callable[[_Q], Awaitable[Message]],
        request: _Q,
        response: Callable[..., _P],
    ) -> _P:
        """Run a unary call and wrap the result in its response ``outcome``.

        Args:
            context: The call context.
            method: The strategy method.
            request: The request.
            response: The response message type.

        Returns:
            The response, carrying the success branch or the in-band error.
        """
        try:
            result = await method(request)
        except GraphServiceError as e:
            return response(error=e.to_proto())
        except (GraphInvalidRequestError, NotImplementedError, GraphTransportError) as e:
            await self.abort(context, e)
        success = next(
            f.name
            for f in response().DESCRIPTOR.oneofs_by_name["outcome"].fields
            if f.name != "error"
            and f.message_type is not None
            and f.message_type.full_name == result.DESCRIPTOR.full_name
        )
        return response(**{success: result})

    async def _stream(
        self,
        context: grpc.aio.ServicerContext,
        frames: AsyncIterator[_P],
        response: Callable[..., _P],
    ) -> AsyncGenerator[_P, None]:
        """Relay the frames of a strategy; its refusal becomes the error frame, its other errors a status.

        The strategy iterator is closed in ``finally``: a client that goes away, a status and an error frame
        all release it.

        Args:
            context: The call context.
            frames: The strategy stream.
            response: The frame message type.

        Yields:
            The frames, then the error frame when the strategy raised a refusal.
        """
        try:
            async for frame in frames:
                yield frame
        except GraphServiceError as e:
            yield response(error=e.to_proto())
        except (GraphInvalidRequestError, NotImplementedError, GraphTransportError) as e:
            await self.abort(context, e)
        finally:
            if isinstance(frames, AsyncGenerator):
                await frames.aclose()

    async def Import(
        self,
        request_iterator: AsyncIterator[graph_dto_pb2.ImportRequest],
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.ImportResponse:
        """Validate every frame, check the framing (header, chunks numbered from 0, commit with the total), import.

        Args:
            request_iterator: The client frames.
            context: The call context.

        Returns:
            The write result or the in-band error.
        """
        first = await anext(request_iterator, None)
        if first is None or first.WhichOneof("frame") != "header":
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "the first Import frame must be the header")
        try:
            GraphStrategy.validate_request(first)
        except GraphInvalidRequestError as e:
            await self.abort(context, e)

        async def chunks() -> AsyncIterator[bytes]:
            expected = 0
            async for frame in request_iterator:
                GraphStrategy.validate_request(frame)
                kind = frame.WhichOneof("frame")
                if kind == "chunk" and frame.chunk.seq == expected:
                    expected += 1
                    yield frame.chunk.data
                elif kind == "commit" and frame.commit.total_chunks == expected:
                    return
                else:
                    msg = f"Import frame {kind} out of order (expected chunk {expected} or its commit)"
                    raise GraphInvalidRequestError(msg)
            msg = "Import ended without a commit frame"
            raise GraphInvalidRequestError(msg)

        return await self._unary(
            context,
            lambda header: self.strategy.import_graph(header, chunks()),
            first.header,
            graph_dto_pb2.ImportResponse,
        )

    async def CreateGraph(
        self,
        request: graph_dto_pb2.CreateGraphRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.CreateGraphResponse:
        """Serve ``CreateGraph``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.create_graph, request, graph_dto_pb2.CreateGraphResponse)

    async def GetGraph(
        self,
        request: graph_dto_pb2.GetGraphRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.GetGraphResponse:
        """Serve ``GetGraph``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.get_graph, request, graph_dto_pb2.GetGraphResponse)

    async def ListGraphs(
        self,
        request: graph_dto_pb2.ListGraphsRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.ListGraphsResponse:
        """Serve ``ListGraphs``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.list_graphs, request, graph_dto_pb2.ListGraphsResponse)

    async def DropGraph(
        self,
        request: graph_dto_pb2.DropGraphRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.DropGraphResponse:
        """Serve ``DropGraph``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.drop_graph, request, graph_dto_pb2.DropGraphResponse)

    async def ApplyPatch(
        self,
        request: graph_dto_pb2.ApplyPatchRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.ApplyPatchResponse:
        """Serve ``ApplyPatch``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.apply_patch, request, graph_dto_pb2.ApplyPatchResponse)

    async def ApplyBatch(
        self,
        request: graph_dto_pb2.ApplyBatchRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.ApplyBatchResponse:
        """Serve ``ApplyBatch``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.apply_batch, request, graph_dto_pb2.ApplyBatchResponse)

    async def Validate(
        self,
        request: graph_dto_pb2.ValidateRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.ValidateResponse:
        """Serve ``Validate``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.validate, request, graph_dto_pb2.ValidateResponse)

    async def RegisterQueries(
        self,
        request: graph_dto_pb2.RegisterQueriesRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.RegisterQueriesResponse:
        """Serve ``RegisterQueries``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(
            context, self.strategy.register_queries, request, graph_dto_pb2.RegisterQueriesResponse
        )

    async def Snapshot(
        self,
        request: graph_dto_pb2.SnapshotRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.SnapshotResponse:
        """Serve ``Snapshot``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.snapshot, request, graph_dto_pb2.SnapshotResponse)

    async def ListVersions(
        self,
        request: graph_dto_pb2.ListVersionsRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.ListVersionsResponse:
        """Serve ``ListVersions``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.list_versions, request, graph_dto_pb2.ListVersionsResponse)

    async def RestoreVersion(
        self,
        request: graph_dto_pb2.RestoreVersionRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.RestoreVersionResponse:
        """Serve ``RestoreVersion``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.restore_version, request, graph_dto_pb2.RestoreVersionResponse)

    async def PinOntology(
        self,
        request: graph_dto_pb2.PinOntologyRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.PinOntologyResponse:
        """Serve ``PinOntology``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.pin_ontology, request, graph_dto_pb2.PinOntologyResponse)

    async def GetOntology(
        self,
        request: graph_dto_pb2.GetOntologyRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.GetOntologyResponse:
        """Serve ``GetOntology``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.get_ontology, request, graph_dto_pb2.GetOntologyResponse)

    async def RegisterGates(
        self,
        request: graph_dto_pb2.RegisterGatesRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.RegisterGatesResponse:
        """Serve ``RegisterGates``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.register_gates, request, graph_dto_pb2.RegisterGatesResponse)

    async def ListGates(
        self,
        request: graph_dto_pb2.ListGatesRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.ListGatesResponse:
        """Serve ``ListGates``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.list_gates, request, graph_dto_pb2.ListGatesResponse)

    async def GetQuerySet(
        self,
        request: graph_dto_pb2.GetQuerySetRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.GetQuerySetResponse:
        """Serve ``GetQuerySet``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.get_query_set, request, graph_dto_pb2.GetQuerySetResponse)

    async def SetGraphRules(
        self,
        request: graph_dto_pb2.SetGraphRulesRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.SetGraphRulesResponse:
        """Serve ``SetGraphRules``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.set_graph_rules, request, graph_dto_pb2.SetGraphRulesResponse)

    async def GetGraphAcl(
        self,
        request: graph_dto_pb2.GetGraphAclRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.GetGraphAclResponse:
        """Serve ``GetGraphAcl``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.get_graph_acl, request, graph_dto_pb2.GetGraphAclResponse)

    async def SetGraphAcl(
        self,
        request: graph_dto_pb2.SetGraphAclRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.SetGraphAclResponse:
        """Serve ``SetGraphAcl``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.set_graph_acl, request, graph_dto_pb2.SetGraphAclResponse)

    async def SetGraphResponsible(
        self,
        request: graph_dto_pb2.SetGraphResponsibleRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.SetGraphResponsibleResponse:
        """Serve ``SetGraphResponsible``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(
            context, self.strategy.set_graph_responsible, request, graph_dto_pb2.SetGraphResponsibleResponse
        )

    async def ListAclHistory(
        self,
        request: graph_dto_pb2.ListAclHistoryRequest,
        context: grpc.aio.ServicerContext,
    ) -> graph_dto_pb2.ListAclHistoryResponse:
        """Serve ``ListAclHistory``.

        Args:
            request: The request.
            context: The call context.

        Returns:
            The response.
        """
        return await self._unary(context, self.strategy.list_acl_history, request, graph_dto_pb2.ListAclHistoryResponse)

    async def Query(
        self,
        request: graph_dto_pb2.QueryRequest,
        context: grpc.aio.ServicerContext,
    ) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
        """Serve ``Query``.

        Args:
            request: The request.
            context: The call context.

        Yields:
            The frames.
        """
        async with contextlib.aclosing(
            self._stream(context, self.strategy.query(request), graph_dto_pb2.QueryResponse)
        ) as frames:
            async for frame in frames:
                yield frame  # ruff: ignore[yield-in-context-manager-in-async-generator]

    async def RunNamedQuery(
        self,
        request: graph_dto_pb2.RunNamedQueryRequest,
        context: grpc.aio.ServicerContext,
    ) -> AsyncIterator[graph_dto_pb2.RunNamedQueryResponse]:
        """Serve ``RunNamedQuery``.

        Args:
            request: The request.
            context: The call context.

        Yields:
            The frames.
        """
        async with contextlib.aclosing(
            self._stream(context, self.strategy.run_named_query(request), graph_dto_pb2.RunNamedQueryResponse)
        ) as frames:
            async for frame in frames:
                yield frame  # ruff: ignore[yield-in-context-manager-in-async-generator]

    async def DiffVersions(
        self,
        request: graph_dto_pb2.DiffVersionsRequest,
        context: grpc.aio.ServicerContext,
    ) -> AsyncIterator[graph_dto_pb2.DiffVersionsResponse]:
        """Serve ``DiffVersions``.

        Args:
            request: The request.
            context: The call context.

        Yields:
            The frames.
        """
        async with contextlib.aclosing(
            self._stream(context, self.strategy.diff_versions(request), graph_dto_pb2.DiffVersionsResponse)
        ) as frames:
            async for frame in frames:
                yield frame  # ruff: ignore[yield-in-context-manager-in-async-generator]

    async def Export(
        self,
        request: graph_dto_pb2.ExportRequest,
        context: grpc.aio.ServicerContext,
    ) -> AsyncIterator[graph_dto_pb2.ExportResponse]:
        """Serve ``Export``.

        Args:
            request: The request.
            context: The call context.

        Yields:
            The frames.
        """
        async with contextlib.aclosing(
            self._stream(context, self.strategy.export_graph(request), graph_dto_pb2.ExportResponse)
        ) as frames:
            async for frame in frames:
                yield frame  # ruff: ignore[yield-in-context-manager-in-async-generator]
