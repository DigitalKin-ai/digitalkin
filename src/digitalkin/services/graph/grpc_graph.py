"""gRPC client implementation of the graph service."""

import asyncio
import contextlib
from collections.abc import AsyncIterable, AsyncIterator, Callable, Generator, Iterable
from typing import ClassVar, TypeVar

import grpc
import grpc.aio
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_messages_pb2, graph_service_pb2_grpc
from google.protobuf.message import DecodeError, Message
from google.rpc import error_details_pb2, status_pb2

from digitalkin.grpc_servers.exceptions import (
    CircuitOpenError,
    OperationRefusedError,
    PermissionDeniedError,
    ServerError,
)
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.services.graph.errors import (
    GraphInvalidRequestError,
    GraphServiceError,
    GraphTransportError,
    GraphUnsupportedError,
    KnowledgeGraphError,
)
from digitalkin.services.graph.graph_strategy import GraphStrategy

_Q = TypeVar("_Q", bound=Message)
_R = TypeVar("_R", bound=Message)


class GrpcGraph(GraphStrategy, GrpcClientWrapper):  # ruff: ignore[too-many-public-methods]  # one method per GraphService RPC
    """gRPC client of ``GraphService``.

    Errors: a refusal is an in-band ``GraphError`` and raises its ``GraphServiceError`` subclass, exactly as the
    local strategy does. A request that breaks the proto rules raises ``GraphInvalidRequestError`` before it is
    sent (and from the server's ``INVALID_ARGUMENT``), an ``UNIMPLEMENTED`` feature ``GraphUnsupportedError``;
    every other gRPC status, a deadline, an open circuit or a malformed response is a ``GraphTransportError``
    (``code``, ``reason`` from ``google.rpc.ErrorInfo``, ``retryable``). No ``ServerError`` or ``grpc.RpcError``
    ever leaves this client.

    Retries and deadline: ``timeout`` (unary) and ``stream_timeout`` (stream, import) are one budget per call,
    backoff included. Only ``UNAVAILABLE`` is retried (``SHARD_UNAVAILABLE`` and ``GRAPH_SUSPECT`` arrive so),
    always with the same request copy, hence the same idempotency key: a write is replayed by the server, never
    applied twice. ``DEADLINE_EXCEEDED`` is never retried (``Query`` and ``RunNamedQuery`` included), a stream is
    retried only before its first frame and an import is never replayed by the client. Only ``UNAVAILABLE``,
    ``UNKNOWN`` and ``INTERNAL`` open the circuit: an in-band refusal is the answer of a healthy service.

    Idempotency: every mutating call is sent from a copy, an empty ``idempotency_key`` gets a fresh UUIDv4 on the
    copy and the caller's object is never modified. Two calls with the same object are two writes; to ask for a
    replay, pass your own ``idempotency_key`` (same key and same request returns the stored outcome).

    Streams: close the iterator (``contextlib.aclosing``) when you stop early; it releases the call at once, as
    an error frame or a task cancellation do. An error after the first frame carries ``partial = True``.
    """

    service_name: str = "GraphService"
    caller_logs_open_circuit = True

    _SHARED_DEADLINE: ClassVar[bool] = True
    _RETRYABLE_CODES: ClassVar[set[grpc.StatusCode]] = {grpc.StatusCode.UNAVAILABLE}
    _CIRCUIT_FAILURE_CODES: ClassVar[set[grpc.StatusCode]] = {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.UNKNOWN,
        grpc.StatusCode.INTERNAL,
    }

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        client_config: ClientConfig,
        timeout: float | None = None,
        stream_timeout: float = 300.0,
        max_request_bytes: int | None = None,
    ) -> None:
        """Initialize the graph service client.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup
            setup_version_id: The ID of the setup version
            client_config: Client configuration for gRPC connection
            timeout: Deadline of a unary call in seconds, retries included (``None`` = client default).
            stream_timeout: Deadline of a whole stream, import or export in seconds, retries included.
            max_request_bytes: Request size limit, at most 3.5 MiB (``None`` = 3.5 MiB); a larger request is
                refused with ``REQUEST_TOO_LARGE`` before it is sent.
        """
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id)
        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(graph_service_pb2_grpc.GraphServiceStub)
        self.timeout = timeout
        self.stream_timeout = stream_timeout
        if max_request_bytes is not None:
            self.max_request_bytes = max_request_bytes

    @staticmethod
    def _transport_error(error: ServerError) -> KnowledgeGraphError:
        """Translate what the transport layer raised into the graph exception of the same refusal.

        Args:
            error: The ``ServerError`` of the wrapper (its cause is the ``grpc.aio.AioRpcError``).

        Returns:
            ``GraphInvalidRequestError`` (INVALID_ARGUMENT), ``GraphUnsupportedError`` (UNIMPLEMENTED) or a
            ``GraphTransportError`` carrying the status name, the ``ErrorInfo.reason`` and ``retryable``.
        """
        cause = error.__cause__
        if isinstance(error, PermissionDeniedError):
            return GraphTransportError("PERMISSION_DENIED", str(error))
        if isinstance(cause, CircuitOpenError):
            return GraphTransportError("UNAVAILABLE", str(cause), reason="CIRCUIT_OPEN", retryable=True)
        if not isinstance(cause, grpc.aio.AioRpcError):
            return GraphTransportError("INTERNAL", str(error))
        code, details = cause.code(), cause.details() or ""
        if code == grpc.StatusCode.INVALID_ARGUMENT:
            return GraphInvalidRequestError(details)
        if code == grpc.StatusCode.UNIMPLEMENTED:
            return GraphUnsupportedError(details)
        reason = ""
        for key, value in cause.trailing_metadata() or ():
            if key == "grpc-status-details-bin" and isinstance(value, bytes):
                try:
                    status = status_pb2.Status.FromString(value)
                except DecodeError:
                    break
                info = error_details_pb2.ErrorInfo()
                reason = next((info.reason for d in status.details if d.Unpack(info)), "")
                break
        retryable = code in {
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.RESOURCE_EXHAUSTED,
            grpc.StatusCode.ABORTED,
        }
        return GraphTransportError(code.name, details, reason=reason, retryable=retryable)

    @staticmethod
    def _refusal(message: Message, oneof: str) -> GraphServiceError | None:
        """Read the in-band refusal of a response or frame.

        Args:
            message: A unary response or a stream frame.
            oneof: Name of its oneof (``outcome`` or ``frame``).

        Returns:
            The exception of its ``GraphError`` branch, ``None`` when another branch (or none) is set.
        """
        if message.WhichOneof(oneof) != "error":
            return None
        for _, value in message.ListFields():
            if isinstance(value, graph_messages_pb2.GraphError):
                refusal = GraphServiceError.from_proto(value)
                # Lets a redacted traceback show the code in place of the service's words.
                refusal.__cause__ = OperationRefusedError(refusal.reason_name, value.message or str(refusal))
                return refusal
        return None

    @contextlib.contextmanager
    def _failure_logged(self, request: Message, size: Callable[[], int] | None = None) -> Generator[None, None, None]:
        """Log a call that raises, whatever it raises (see ``GraphStrategy._log_failure``).

        Args:
            request: The request sent (an ``ImportHeader`` for an import).
            size: Tells the bytes of the document sent so far, for an import.

        Yields:
            Once, for the call.
        """
        try:
            yield
        except Exception as e:
            self._log_failure(request, e, None if size is None else size())
            raise

    async def _unary(self, endpoint: str, request: _Q, result: type[_R]) -> _R:
        """Send a unary request and unwrap the success branch of its ``outcome``.

        Args:
            endpoint: RPC name.
            request: The request message; a validated copy is sent.
            result: The success message type.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The outcome is a ``GraphError``.
            GraphTransportError: The outcome is unset or of another type.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        prepared = self.prepare(request)
        with self._failure_logged(prepared):
            try:
                response: Message = await self.exec_grpc_query(endpoint, prepared, timeout=self.timeout)
            except ServerError as e:
                raise self._transport_error(e) from e
            refusal = self._refusal(response, "outcome")
            if refusal is not None:
                raise refusal
            which = response.WhichOneof("outcome")
            for field, value in response.ListFields():
                if field.name == which and isinstance(value, result):
                    return value
            msg = f"{endpoint}: response outcome is {which!r}, expected a {result.__name__}"
            code = "INTERNAL"
            raise GraphTransportError(code, msg)

    async def _frames(
        self, endpoint: str, rpc_method: Callable[..., AsyncIterator[_R]], request: _Q, frame_type: type[_R]
    ) -> AsyncIterator[_R]:
        """Send a streaming request and yield its frames, raising on an error frame.

        The call is released in ``finally``: on exhaustion, an error, ``aclose`` or a task cancellation.

        Args:
            endpoint: RPC name.
            rpc_method: The stub method.
            request: The request message; a validated copy is sent.
            frame_type: The response message type.

        Yields:
            Every frame but the error frame.

        Raises:
            GraphServiceError: A frame is a ``GraphError`` (``partial`` when frames came before it).
            GraphTransportError: A frame is of another type, the transport failed, or the stream closed before its
                trailer (``partial`` once a frame came, ``retryable`` before).
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        prepared = self.prepare(request)
        yielded = False
        trailed = False
        with self._failure_logged(prepared):
            try:  # ruff: ignore[too-many-statements-in-try-clause]
                async with contextlib.aclosing(
                    self.exec_grpc_stream(endpoint, rpc_method, prepared, timeout=self.stream_timeout)
                ) as frames:
                    async for frame in frames:
                        if not isinstance(frame, frame_type):
                            msg = f"{endpoint}: frame of type {type(frame).__name__}, expected {frame_type.__name__}"
                            code = "INTERNAL"
                            raise GraphTransportError(code, msg)
                        refusal = self._refusal(frame, "frame")
                        if refusal is not None:
                            refusal.partial = yielded
                            raise refusal
                        yielded = True
                        trailed = frame.WhichOneof("frame") == "trailer"
                        yield frame  # ruff: ignore[yield-in-context-manager-in-async-generator]
                    if not trailed:
                        msg = f"{endpoint}: the stream ended without its trailer"
                        CircuitBreaker.get_or_create(self.service_name).record_failure()
                        cut = GraphTransportError("INTERNAL", msg, retryable=not yielded)
                        cut.partial = yielded
                        raise cut
            except ServerError as e:
                mapped = self._transport_error(e)
                mapped.partial = yielded
                raise mapped from e

    async def import_graph(  # ruff: ignore[complex-structure]
        self,
        header: graph_dto_pb2.ImportHeader,
        chunks: AsyncIterable[bytes] | Iterable[bytes],
    ) -> graph_messages_pb2.WriteResult:
        """Bulk-load a document: header, numbered chunks of at most 1 MiB, commit.

        The upload is never replayed by the client; resend it with the same idempotency key (pass your own
        ``header.idempotency_key``: the one generated here lives on a copy).

        Args:
            header: The import header.
            chunks: The document bytes, in order: a sync or async iterable (a single ``bytes`` is one chunk).

        Returns:
            The write result.

        Raises:
            GraphServiceError: The import is refused.
            GraphTransportError: The transport failed or the response is malformed.
            KnowledgeGraphError: The header is invalid or the call failed (see the class docstring).
            CancelledError: The task is cancelled, or iterating ``chunks`` raised (gRPC then cancels the call).
        """
        prepared = self.prepare(header)
        sent = 0
        broken: Exception | None = None
        ended = False

        async def frames() -> AsyncIterator[graph_dto_pb2.ImportRequest]:
            nonlocal sent, broken
            yield graph_dto_pb2.ImportRequest(header=prepared)
            total = 0
            try:  # ruff: ignore[too-many-statements-in-try-clause]
                if isinstance(chunks, AsyncIterable):
                    async for data in chunks:
                        for chunk in self.split_chunks([data], first_seq=total):
                            total += 1
                            sent += len(chunk.data)
                            yield graph_dto_pb2.ImportRequest(chunk=chunk)
                else:
                    for chunk in self.split_chunks([chunks] if isinstance(chunks, bytes) else chunks):
                        total += 1
                        sent += len(chunk.data)
                        yield graph_dto_pb2.ImportRequest(chunk=chunk)
            except Exception as e:
                if not ended:  # nothing reads it later, and it would stay in a cycle with its own traceback
                    broken = e
                raise
            yield graph_dto_pb2.ImportRequest(commit=graph_dto_pb2.ImportCommit(total_chunks=total))

        with self._failure_logged(prepared, lambda: sent):
            try:
                response: graph_dto_pb2.ImportResponse = await self.exec_grpc_client_stream(
                    "Import", self.stub.Import, frames(), timeout=self.stream_timeout
                )
            except ServerError as e:
                raise self._transport_error(e) from e
            except asyncio.CancelledError:
                # gRPC cancels a call whose source raises, and only tells the cancellation.
                if broken is not None:
                    self._log_failure(prepared, broken, sent, from_source=True)
                raise
            finally:
                ended = True
                broken = None  # its traceback holds the frame of the source
            refusal = self._refusal(response, "outcome")
            if refusal is not None:
                raise refusal
            if response.WhichOneof("outcome") != "result":
                code = "INTERNAL"
                raise GraphTransportError(code, "Import: response outcome is unset")
            return response.result

    async def create_graph(self, request: graph_dto_pb2.CreateGraphRequest) -> graph_dto_pb2.CreateGraphResult:
        """Call ``CreateGraph``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("CreateGraph", request, graph_dto_pb2.CreateGraphResult)

    async def get_graph(self, request: graph_dto_pb2.GetGraphRequest) -> graph_dto_pb2.GraphDetails:
        """Call ``GetGraph``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("GetGraph", request, graph_dto_pb2.GraphDetails)

    async def list_graphs(self, request: graph_dto_pb2.ListGraphsRequest) -> graph_dto_pb2.GraphPage:
        """Call ``ListGraphs``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("ListGraphs", request, graph_dto_pb2.GraphPage)

    async def drop_graph(self, request: graph_dto_pb2.DropGraphRequest) -> graph_dto_pb2.DropResult:
        """Call ``DropGraph``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("DropGraph", request, graph_dto_pb2.DropResult)

    async def apply_patch(self, request: graph_dto_pb2.ApplyPatchRequest) -> graph_messages_pb2.WriteResult:
        """Call ``ApplyPatch``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("ApplyPatch", request, graph_messages_pb2.WriteResult)

    async def apply_batch(self, request: graph_dto_pb2.ApplyBatchRequest) -> graph_dto_pb2.BatchResult:
        """Call ``ApplyBatch``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("ApplyBatch", request, graph_dto_pb2.BatchResult)

    async def validate(self, request: graph_dto_pb2.ValidateRequest) -> graph_dto_pb2.ValidationResult:
        """Call ``Validate``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("Validate", request, graph_dto_pb2.ValidationResult)

    async def register_queries(self, request: graph_dto_pb2.RegisterQueriesRequest) -> graph_dto_pb2.QuerySet:
        """Call ``RegisterQueries``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("RegisterQueries", request, graph_dto_pb2.QuerySet)

    async def snapshot(self, request: graph_dto_pb2.SnapshotRequest) -> graph_dto_pb2.SnapshotResult:
        """Call ``Snapshot``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("Snapshot", request, graph_dto_pb2.SnapshotResult)

    async def list_versions(self, request: graph_dto_pb2.ListVersionsRequest) -> graph_dto_pb2.VersionPage:
        """Call ``ListVersions``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("ListVersions", request, graph_dto_pb2.VersionPage)

    async def restore_version(self, request: graph_dto_pb2.RestoreVersionRequest) -> graph_messages_pb2.WriteResult:
        """Call ``RestoreVersion``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("RestoreVersion", request, graph_messages_pb2.WriteResult)

    async def pin_ontology(self, request: graph_dto_pb2.PinOntologyRequest) -> graph_dto_pb2.PinOntologyResult:
        """Call ``PinOntology``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("PinOntology", request, graph_dto_pb2.PinOntologyResult)

    async def get_ontology(self, request: graph_dto_pb2.GetOntologyRequest) -> graph_dto_pb2.OntologyDocument:
        """Call ``GetOntology``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("GetOntology", request, graph_dto_pb2.OntologyDocument)

    async def register_gates(self, request: graph_dto_pb2.RegisterGatesRequest) -> graph_dto_pb2.GateSet:
        """Call ``RegisterGates``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("RegisterGates", request, graph_dto_pb2.GateSet)

    async def list_gates(self, request: graph_dto_pb2.ListGatesRequest) -> graph_dto_pb2.GateSet:
        """Call ``ListGates``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("ListGates", request, graph_dto_pb2.GateSet)

    async def get_query_set(self, request: graph_dto_pb2.GetQuerySetRequest) -> graph_dto_pb2.QuerySet:
        """Call ``GetQuerySet``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("GetQuerySet", request, graph_dto_pb2.QuerySet)

    async def set_graph_rules(self, request: graph_dto_pb2.SetGraphRulesRequest) -> graph_messages_pb2.WriteResult:
        """Call ``SetGraphRules``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("SetGraphRules", request, graph_messages_pb2.WriteResult)

    async def get_graph_acl(self, request: graph_dto_pb2.GetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Call ``GetGraphAcl``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("GetGraphAcl", request, graph_messages_pb2.GraphAcl)

    async def set_graph_acl(self, request: graph_dto_pb2.SetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Call ``SetGraphAcl``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("SetGraphAcl", request, graph_messages_pb2.GraphAcl)

    async def set_graph_responsible(
        self, request: graph_dto_pb2.SetGraphResponsibleRequest
    ) -> graph_messages_pb2.GraphAcl:
        """Call ``SetGraphResponsible``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("SetGraphResponsible", request, graph_messages_pb2.GraphAcl)

    async def list_acl_history(self, request: graph_dto_pb2.ListAclHistoryRequest) -> graph_dto_pb2.AclHistoryPage:
        """Call ``ListAclHistory``.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return await self._unary("ListAclHistory", request, graph_dto_pb2.AclHistoryPage)

    def query(self, request: graph_dto_pb2.QueryRequest) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
        """Call ``Query``.

        Args:
            request: The request.

        Returns:
            An async iterator of frames, the trailer last; close it (``contextlib.aclosing``) to stop early.

        Raises:
            GraphServiceError: A ``GraphError`` frame is received (``partial`` after the first frame).
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return self._frames("Query", self.stub.Query, request, graph_dto_pb2.QueryResponse)

    def run_named_query(
        self, request: graph_dto_pb2.RunNamedQueryRequest
    ) -> AsyncIterator[graph_dto_pb2.RunNamedQueryResponse]:
        """Call ``RunNamedQuery``.

        Args:
            request: The request.

        Returns:
            An async iterator of frames, the trailer last; close it (``contextlib.aclosing``) to stop early.

        Raises:
            GraphServiceError: A ``GraphError`` frame is received (``partial`` after the first frame).
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return self._frames("RunNamedQuery", self.stub.RunNamedQuery, request, graph_dto_pb2.RunNamedQueryResponse)

    def diff_versions(
        self, request: graph_dto_pb2.DiffVersionsRequest
    ) -> AsyncIterator[graph_dto_pb2.DiffVersionsResponse]:
        """Call ``DiffVersions``.

        Args:
            request: The request.

        Returns:
            An async iterator of frames, the trailer last; close it (``contextlib.aclosing``) to stop early.

        Raises:
            GraphServiceError: A ``GraphError`` frame is received (``partial`` after the first frame).
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return self._frames("DiffVersions", self.stub.DiffVersions, request, graph_dto_pb2.DiffVersionsResponse)

    def export_graph(self, request: graph_dto_pb2.ExportRequest) -> AsyncIterator[graph_dto_pb2.ExportResponse]:
        """Call ``Export``.

        Args:
            request: The request.

        Returns:
            An async iterator of frames, the trailer last; close it (``contextlib.aclosing``) to stop early.

        Raises:
            GraphServiceError: A ``GraphError`` frame is received (``partial`` after the first frame).
            KnowledgeGraphError: The request is invalid or the call failed (see the class docstring).
        """
        return self._frames("Export", self.stub.Export, request, graph_dto_pb2.ExportResponse)
