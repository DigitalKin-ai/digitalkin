"""Abstract base class for graph strategies.

The strategy speaks the generated ``agentic_mesh_protocol.graph.v1`` messages: a unary method takes
the request and returns the success branch of the response (``GraphDetails``, ``WriteResult``…);
a refusal (the in-band ``GraphError``) raises the matching ``GraphServiceError`` subclass. A
streaming method is an async generator of frames: a ``GraphError`` frame raises, and the trailer
is the last frame yielded.
"""

import logging
import re
import uuid
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Iterable
from typing import Any, ClassVar, TypeVar

import grpc
import protovalidate
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from google.protobuf.message import Message

from digitalkin.debug_value import DebugValue
from digitalkin.exceptions import DigitalKinError
from digitalkin.grpc_servers.exceptions import CircuitOpenError, PermissionDeniedError
from digitalkin.logger import logger
from digitalkin.services.base_strategy import BaseStrategy
from digitalkin.services.graph.errors import (
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphServiceError,
    GraphTransportError,
    GraphUnsupportedError,
    KnowledgeGraphError,
    QuotaExceededError,
)

_M = TypeVar("_M", bound=Message)

MAX_REQUEST_BYTES = 3_670_016
"""Largest serialized request accepted before it is sent (3.5 MiB)."""


class GraphStrategy(BaseStrategy, ABC):  # ruff: ignore[too-many-public-methods]  # one method per GraphService RPC
    """Abstract base class for the 26 GraphService RPCs.

    Every RPC passes its request through ``prepare`` (validated copy, idempotency key, size). Mutating requests
    carry an ``idempotency_key``: an empty one is replaced by a UUIDv4 on the copy, never on the caller's object;
    a caller that wants retries to be replayed passes its own key.

    Size: a request whose serialized size exceeds ``max_request_bytes`` is refused locally with
    ``REQUEST_TOO_LARGE`` before it is sent or executed. The limit defaults to 3.5 MiB (under the 4 MiB gRPC
    receive limit) and can only be lowered.
    """

    HARD_REQUEST_BYTES: ClassVar[int] = MAX_REQUEST_BYTES
    """Upper bound of ``max_request_bytes`` (3.5 MiB, under the 4 MiB gRPC receive limit)."""

    _max_request_bytes: int = MAX_REQUEST_BYTES

    @property
    def max_request_bytes(self) -> int:
        """Largest serialized request this strategy sends or executes."""
        return self._max_request_bytes

    @max_request_bytes.setter
    def max_request_bytes(self, value: int) -> None:
        """Set the request size limit.

        Args:
            value: Bytes, in ``1..HARD_REQUEST_BYTES``.

        Raises:
            ValueError: The value is not positive or exceeds 3.5 MiB.
        """
        if not 0 < value <= self.HARD_REQUEST_BYTES:
            msg = f"max_request_bytes must be in 1..{self.HARD_REQUEST_BYTES}, got {value}"
            raise ValueError(msg)
        self._max_request_bytes = value

    def prepare(self, request: _M) -> _M:
        """Return a validated copy of a request, checked against this strategy's ``max_request_bytes``.

        Args:
            request: The request message (or an ``ImportHeader``).

        Returns:
            The prepared copy.

        Raises:
            KnowledgeGraphError: The request is malformed or too large (see ``validate_request``).
        """
        try:
            return self.validate_request(request, max_request_bytes=self.max_request_bytes)
        except KnowledgeGraphError as e:
            self._log_failure(request, e, 0 if isinstance(request, graph_dto_pb2.ImportHeader) else None)
            raise

    @staticmethod
    def _call_of(request: Any) -> str:  # ruff: ignore[complex-structure]
        """Name a call for a log line, by its operation and the ids or the count of what it is about.

        Args:
            request: The request of the call (an ``ImportHeader`` for an import).

        Returns:
            For instance ``ApplyPatch of graph main``.
        """
        operation = request.DESCRIPTOR.name.removesuffix("Request").removesuffix("Header")
        refs = []
        kind = sha = ""
        match request:
            case graph_dto_pb2.ApplyBatchRequest():
                refs = [item.ref for item in request.items]
            case graph_dto_pb2.QueryRequest():
                refs = [graph.ref for graph in request.graphs.graphs]
            case graph_dto_pb2.RunNamedQueryRequest():
                refs = [graph.ref for graph in request.graphs.graphs]
                kind, sha = "query set", request.query_set_sha256
            case graph_dto_pb2.GetQuerySetRequest():
                kind, sha = "query set", request.query_set_sha256
            case graph_dto_pb2.PinOntologyRequest():
                kind, sha = "ontology", request.expected_sha256
            case graph_dto_pb2.GetOntologyRequest():
                kind, sha = "ontology", request.sha256
            case graph_dto_pb2.ListGatesRequest():
                refs = [request.graph]
            case graph_dto_pb2.RegisterGatesRequest():
                return f"{operation} of {len(request.gates)} gates"
            case graph_dto_pb2.RegisterQueriesRequest():
                return f"{operation} of {len(request.queries)} queries"
            case _ if "ref" in request.DESCRIPTOR.fields_by_name:
                refs = [request.ref]
        # An id or a digest that breaks the proto rule is any text: it is left out.
        about = [f"{kind} {sha}"] if re.fullmatch(r"[0-9a-f]{64}", sha) else []
        ids = [ref.graph_id for ref in refs if re.fullmatch(r"[^\x00-\x1F/]{1,255}", ref.graph_id)]
        if ids:
            more = f" and {len(ids) - 10} more" if len(ids) > 10 else ""  # ruff: ignore[magic-value-comparison]
            about.append(f"graph {', '.join(ids[:10])}{more}")
        return f"{operation} of {' on '.join(about)}" if about else operation

    def _log_failure(  # ruff: ignore[complex-structure, too-many-branches]
        self, request: Any, error: Exception, size: int | None = None, *, from_source: bool = False
    ) -> None:
        """Log, once, a call that did not succeed: its graphs, the code of the error and the size of the request.

        A graph holds what users and models wrote, and the text of an error may quote it: the line gives only the code
        of the error, and the type and position of a syntax error. The text itself is told at debug.

        The outcome is what is known of the call: ``not sent`` (open circuit), ``refused``, ``not completed`` (a read
        without an answer, a query past its deadline, an import whose source failed) or ``not confirmed`` (a write that
        may have been applied).

        A write that failed is always a warning, one kept back by an open circuit included. A read is a warning too,
        except when something visible already says why: it is told at debug when the gRPC client logged the status, when
        an open circuit already kept back a call of the same method in this run, and when nothing was found.

        Args:
            request: The request of the call (an ``ImportHeader`` for an import).
            error: What the call raises, its cause set.
            size: Bytes of the document handed over so far, for an import.
            from_source: The source of the document raised, not the import: the error says nothing of the target graph,
                and the import was never committed.
        """
        fields = request.DESCRIPTOR.fields_by_name
        write = (
            "idempotency_key" in fields
            or isinstance(
                request,
                graph_dto_pb2.PinOntologyRequest
                | graph_dto_pb2.RegisterGatesRequest
                | graph_dto_pb2.RegisterQueriesRequest,
            )
        ) and not ("dry_run" in fields and request.dry_run)
        cause = error.__cause__
        status = None if cause is None else cause.__cause__
        outcome, unknown = "refused", "not confirmed" if write else "not completed"
        match error:
            case GraphServiceError():
                code = error.reason_name
                if error.reason == graph_enums_pb2.QUERY_TIMEOUT:
                    outcome = "not completed"
                if error.batch_item_index is not None:
                    code += f" at item {error.batch_item_index}"
                if isinstance(cause, SyntaxError):
                    code += ", SyntaxError"
                    # SPARQL tells its position in its text only; an update is parsed in rewritten pieces.
                    at = re.match(r"error at (\d+):(\d+)", str(cause)) if "sparql" in fields else None
                    line, column = at.groups() if at else (cause.lineno, cause.offset)
                    if line is not None:
                        code += f" at line {line}, column {column}"
                elif cause is not None and not isinstance(cause, DigitalKinError):
                    code += f", {type(cause).__name__}"
            case GraphInvalidRequestError():
                code = "INVALID_ARGUMENT"
            case GraphUnsupportedError():
                code = "UNIMPLEMENTED"
            case GraphTransportError():
                code = f"{error.code} {error.reason}".rstrip()
                if isinstance(status, CircuitOpenError):
                    outcome = "not sent"
                elif error.code in {
                    "UNAVAILABLE",
                    "INTERNAL",
                    "DEADLINE_EXCEEDED",
                    "UNKNOWN",
                    "CANCELLED",
                    "DATA_LOSS",
                    "RESOURCE_EXHAUSTED",  # also given for an answer over the receive limit, once the write is applied
                }:
                    outcome = unknown
            case _:
                code, outcome = type(error).__name__, unknown
        if from_source:
            code, outcome = f"source failed: {code}", "not completed"
        told = not from_source and (
            isinstance(error, GraphNotFoundError)
            or isinstance(cause, PermissionDeniedError)
            or isinstance(status, grpc.RpcError)
            or (isinstance(status, CircuitOpenError) and status.repeated)
        )
        logger.log(
            logging.DEBUG if told and not write else logging.WARNING,
            "%s %s: [%s] (%d bytes)",
            self._call_of(request),
            outcome,
            code,
            request.ByteSize() if size is None else size,
            extra={
                "mission_id": self.mission_id,
                "setup_id": self.setup_id,
                "setup_version_id": self.setup_version_id,
            },
        )
        DebugValue.tell_failure(error)

    @classmethod
    def validate_request(cls, request: _M, *, max_request_bytes: int = MAX_REQUEST_BYTES) -> _M:
        """Return a validated copy of a request, ready to send or to execute.

        Every RPC of every strategy passes its request through here first, so both strategies refuse the same
        requests in the same way. The caller's object is never modified.

        - a copy is made; an empty ``idempotency_key`` (when the message has one) gets a UUIDv4 on the copy;
        - the proto validation rules (``buf.validate``) run, exactly as the server's validation interceptor;
        - the serialized size is checked.

        Args:
            request: The request message (or an ``ImportHeader``).
            max_request_bytes: The size limit (3.5 MiB by default).

        Returns:
            The prepared copy.

        Raises:
            GraphInvalidRequestError: The request breaks a validation rule (the server would answer
                ``INVALID_ARGUMENT``).
        """
        prepared = type(request)()
        prepared.CopyFrom(request)
        if "idempotency_key" in prepared.DESCRIPTOR.fields_by_name:
            cls.ensure_key(prepared)
        try:
            protovalidate.validate(prepared)
        except protovalidate.ValidationError as e:
            problems = []
            for v in e.violations[:10]:
                path = ".".join(el.field_name for el in v.proto.field.elements) if v.proto.field else ""
                problems.append(f"{path or v.proto.rule_id or 'rule'}: {v.proto.message}")
            msg = f"invalid {prepared.DESCRIPTOR.name}: {'; '.join(problems)}"
            raise GraphInvalidRequestError(msg) from e
        cls.check_size(prepared, max_request_bytes)
        return prepared

    @staticmethod
    def ensure_key(request: Any) -> None:
        """Fill an empty ``idempotency_key`` with a UUIDv4.

        Args:
            request: A mutating request (or an ``ImportHeader``).
        """
        if not request.idempotency_key:
            request.idempotency_key = str(uuid.uuid4())

    @staticmethod
    def check_size(request: Message, max_request_bytes: int = MAX_REQUEST_BYTES) -> None:
        """Refuse a request larger than the limit once serialized, before it is sent or executed.

        Args:
            request: The request message.
            max_request_bytes: The limit (3.5 MiB by default).

        Raises:
            QuotaExceededError: ``REQUEST_TOO_LARGE``, raised locally (the server refuses it the same way).
        """
        size = request.ByteSize()
        if size > max_request_bytes:
            msg = (
                f"{request.DESCRIPTOR.name} is {size} bytes, over the {max_request_bytes} byte limit; "
                "split the write or send bulk data through import_graph"
            )
            raise QuotaExceededError(
                graph_enums_pb2.REQUEST_TOO_LARGE,
                msg,
                hints=["split the patch into several writes", "load large documents through import_graph"],
            )

    @staticmethod
    def split_chunks(
        chunks: Iterable[bytes], size: int = 1_048_576, first_seq: int = 0
    ) -> Iterable[graph_messages_pb2.DataChunk]:
        """Number the chunks of an import, splitting any chunk larger than ``size``.

        Args:
            chunks: Raw document bytes, in order.
            size: Maximum bytes of one frame (1 MiB).
            first_seq: ``seq`` of the first frame.

        Yields:
            ``DataChunk`` with ``seq`` strictly increasing from 0.
        """
        seq = first_seq
        for data in chunks:
            for start in range(0, len(data), size):
                yield graph_messages_pb2.DataChunk(seq=seq, data=data[start : start + size])
                seq += 1

    @abstractmethod
    async def import_graph(
        self,
        header: graph_dto_pb2.ImportHeader,
        chunks: AsyncIterator[bytes] | Iterable[bytes],
    ) -> graph_messages_pb2.WriteResult:
        """Bulk-load a document: the SDK frames the header, numbered chunks and the commit.

        Args:
            header: The import header (graph, mode, format, CAS, idempotency key).
            chunks: The document bytes, in order (compressed as ``header.compression`` says).

        Returns:
            The write result.

        Raises:
            GraphServiceError: The import is refused.
        """

    @abstractmethod
    async def create_graph(self, request: graph_dto_pb2.CreateGraphRequest) -> graph_dto_pb2.CreateGraphResult:
        """Create an empty graph (``GRAPH_ALREADY_EXISTS`` when taken).

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def get_graph(self, request: graph_dto_pb2.GetGraphRequest) -> graph_dto_pb2.GraphDetails:
        """Describe one graph (metadata, limits, ACL, stats, head receipt).

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def list_graphs(self, request: graph_dto_pb2.ListGraphsRequest) -> graph_dto_pb2.GraphPage:
        """Return the graph map: metadata and optional stats, never triples.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def drop_graph(self, request: graph_dto_pb2.DropGraphRequest) -> graph_dto_pb2.DropResult:
        """Make a graph unreachable now (the purge is asynchronous).

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def apply_patch(self, request: graph_dto_pb2.ApplyPatchRequest) -> graph_messages_pb2.WriteResult:
        """Apply an atomic patch to one graph (CAS, gates, one version).

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def apply_batch(self, request: graph_dto_pb2.ApplyBatchRequest) -> graph_dto_pb2.BatchResult:
        """Write 2 to 16 distinct graphs of one organization, all or nothing.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def validate(self, request: graph_dto_pb2.ValidateRequest) -> graph_dto_pb2.ValidationResult:
        """Dry-run a patch or audit a whole graph (a failing verdict is a result).

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def register_queries(self, request: graph_dto_pb2.RegisterQueriesRequest) -> graph_dto_pb2.QuerySet:
        """Register a named query set in the caller's organization.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def snapshot(self, request: graph_dto_pb2.SnapshotRequest) -> graph_dto_pb2.SnapshotResult:
        """Materialize the head as a restorable snapshot.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def list_versions(self, request: graph_dto_pb2.ListVersionsRequest) -> graph_dto_pb2.VersionPage:
        """Return the version history, newest first.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def restore_version(self, request: graph_dto_pb2.RestoreVersionRequest) -> graph_messages_pb2.WriteResult:
        """Mint head + 1 equal to ``target_version`` (gated, CAS).

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def pin_ontology(self, request: graph_dto_pb2.PinOntologyRequest) -> graph_dto_pb2.PinOntologyResult:
        """Store a strict ontology, content-addressed by its canonical sha256.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def get_ontology(self, request: graph_dto_pb2.GetOntologyRequest) -> graph_dto_pb2.OntologyDocument:
        """Read a pinned ontology.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def register_gates(self, request: graph_dto_pb2.RegisterGatesRequest) -> graph_dto_pb2.GateSet:
        """Register a custom gate set in the caller's organization.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def list_gates(self, request: graph_dto_pb2.ListGatesRequest) -> graph_dto_pb2.GateSet:
        """List built-in gates and/or the gates of one registered set.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def get_query_set(self, request: graph_dto_pb2.GetQuerySetRequest) -> graph_dto_pb2.QuerySet:
        """Read a registered named query set, a page at a time.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def set_graph_rules(self, request: graph_dto_pb2.SetGraphRulesRequest) -> graph_messages_pb2.WriteResult:
        """Bind another ontology and/or gate set to a graph (audited, RULES version).

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def get_graph_acl(self, request: graph_dto_pb2.GetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Read the ACL of a graph.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def set_graph_acl(self, request: graph_dto_pb2.SetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Replace the active ACL entries (revoked entries are kept).

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def set_graph_responsible(
        self, request: graph_dto_pb2.SetGraphResponsibleRequest
    ) -> graph_messages_pb2.GraphAcl:
        """Change the single responsible user.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    async def list_acl_history(self, request: graph_dto_pb2.ListAclHistoryRequest) -> graph_dto_pb2.AclHistoryPage:
        """Page through every ACL change, newest first.

        Args:
            request: The request.

        Returns:
            The success branch of the response.

        Raises:
            GraphServiceError: The call is refused.
        """

    @abstractmethod
    def query(self, request: graph_dto_pb2.QueryRequest) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
        """Run read-only SPARQL over a closed dataset: header, data frames, trailer.

        Args:
            request: The request.

        Returns:
            An async iterator of frames; the trailer is the last one.

        Raises:
            GraphServiceError: A ``GraphError`` frame is received.
        """

    @abstractmethod
    def run_named_query(
        self, request: graph_dto_pb2.RunNamedQueryRequest
    ) -> AsyncIterator[graph_dto_pb2.RunNamedQueryResponse]:
        """Run one registered query with bound parameters (same frames as ``query``).

        Args:
            request: The request.

        Returns:
            An async iterator of frames; the trailer is the last one.

        Raises:
            GraphServiceError: A ``GraphError`` frame is received.
        """

    @abstractmethod
    def diff_versions(
        self, request: graph_dto_pb2.DiffVersionsRequest
    ) -> AsyncIterator[graph_dto_pb2.DiffVersionsResponse]:
        """Stream the triples added and removed between two versions.

        Args:
            request: The request.

        Returns:
            An async iterator of frames; the trailer is the last one.

        Raises:
            GraphServiceError: A ``GraphError`` frame is received.
        """

    @abstractmethod
    def export_graph(self, request: graph_dto_pb2.ExportRequest) -> AsyncIterator[graph_dto_pb2.ExportResponse]:
        """Dump the head (or a past version) as chunks: header, chunks, trailer.

        Args:
            request: The request.

        Returns:
            An async iterator of frames; the trailer is the last one.

        Raises:
            GraphServiceError: A ``GraphError`` frame is received.
        """
