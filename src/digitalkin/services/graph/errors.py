"""Exceptions of the graph service.

A refusal comes back in-band as a ``GraphError`` (with an OK gRPC status). The SDK owns the
mapping from ``GraphError.reason`` to the exception classes below: every class declares the
reasons it stands for, and ``GraphServiceError.from_proto`` picks the class from that registry.
Transport and infrastructure failures (including ``SHARD_UNAVAILABLE`` and ``GRAPH_SUSPECT``,
sent as gRPC ``UNAVAILABLE``) surface as ``GraphTransportError``.

Hierarchy (every graph exception derives from ``KnowledgeGraphError``):

- ``GraphServiceError``: an in-band refusal (``GraphError`` with an OK status), one subclass per reason family;
- ``GraphInvalidRequestError`` (also a ``ValueError``): a malformed request, refused before it is sent or by the
  server's request validation (``INVALID_ARGUMENT``);
- ``GraphUnsupportedError`` (also a ``NotImplementedError``): a feature the strategy does not provide
  (``UNIMPLEMENTED`` remotely, e.g. Filesystem transfers in ``DefaultGraph``);
- ``GraphTransportError``: the call did not complete (gRPC status, deadline, cancellation); ``retryable`` says
  whether the same call may succeed later.
"""

from typing import Any, ClassVar

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.exceptions import DigitalKinError
from digitalkin.logger import logger


class KnowledgeGraphError(DigitalKinError):
    """Root of every exception raised by the graph service of the SDK.

    Attributes:
        partial: True when a stream failed after it had already yielded frames (the caller holds a part of the
            result); False for a failure before the first frame and for every unary call.
    """

    partial: bool = False


class GraphServiceError(KnowledgeGraphError):
    """Base exception of a graph refusal, carrying everything ``GraphError`` carries.

    Attributes:
        reason: The ``GraphErrorReason`` value.
        message: Human-readable explanation.
        hints: Corrective suggestions.
        did_you_mean: Closest candidates per rejected term.
        ref: The graph the refusal is about, when the server named it.
        gate_report: The verdict receipt of a gate refusal.
        operation_problems: Problems attached to single operations.
        expected_version: The version the caller expected (CAS refusals).
        actual_version: The head version found (CAS refusals).
        batch_item_index: The ``ApplyBatch`` item at fault.
    """

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = ()
    _registry: ClassVar[dict[graph_enums_pb2.GraphErrorReason, type["GraphServiceError"]]] = {}

    def __init_subclass__(cls, **kwargs: object) -> None:
        """Register the reasons of a subclass so ``from_proto`` can find it."""
        super().__init_subclass__(**kwargs)
        for reason in cls.reasons:
            GraphServiceError._registry[reason] = cls

    def __init__(
        self,
        reason: graph_enums_pb2.GraphErrorReason,
        message: str = "",
        *,
        hints: list[str] | None = None,
        did_you_mean: dict[str, list[str]] | None = None,
        ref: graph_messages_pb2.GraphRef | None = None,
        gate_report: graph_messages_pb2.GateReport | None = None,
        operation_problems: list[graph_messages_pb2.OperationProblem] | None = None,
        expected_version: int | None = None,
        actual_version: int | None = None,
        batch_item_index: int | None = None,
    ) -> None:
        """Build the exception.

        Args:
            reason: The ``GraphErrorReason`` value.
            message: Human-readable explanation.
            hints: Corrective suggestions.
            did_you_mean: Closest candidates per rejected term.
            ref: The graph the refusal is about.
            gate_report: The verdict receipt of a gate refusal.
            operation_problems: Problems attached to single operations.
            expected_version: The version the caller expected.
            actual_version: The head version found.
            batch_item_index: The ``ApplyBatch`` item at fault.
        """
        self.reason = reason
        super().__init__(f"{self.reason_name}: {message}")
        self.message = message
        self.hints = hints or []
        self.did_you_mean = did_you_mean or {}
        self.ref = ref
        self.gate_report = gate_report
        self.operation_problems = operation_problems or []
        self.expected_version = expected_version
        self.actual_version = actual_version
        self.batch_item_index = batch_item_index

    @property
    def reason_name(self) -> str:
        """The ``GraphErrorReason`` name, e.g. ``VERSION_CONFLICT``; the number of a reason this SDK does not know."""
        return self.name_of(self.reason)

    @staticmethod
    def name_of(reason: int) -> str:
        """Name a ``GraphErrorReason`` number.

        Args:
            reason: The reason number, possibly from a newer server.

        Returns:
            Its name, or the number itself when this SDK does not know it.
        """
        value = graph_enums_pb2.GraphErrorReason.DESCRIPTOR.values_by_number.get(reason)
        if value is None:
            # TODO(validate): GRAPH-UNKNOWN-REASON a reason of a newer server is named by its number, never a crash
            logger.info("[VALIDATE GRAPH-UNKNOWN-REASON] GraphErrorReason %d is unknown to this SDK", reason)
            return str(reason)
        return value.name

    @classmethod
    def of(cls, reason: graph_enums_pb2.GraphErrorReason, message: str = "", **kwargs: Any) -> "GraphServiceError":
        """Build the exception class registered for ``reason``.

        Args:
            reason: The ``GraphErrorReason`` value.
            message: Human-readable explanation.
            **kwargs: Any other constructor argument.

        Returns:
            An instance of the most specific registered subclass.
        """
        return cls._registry.get(reason, GraphServiceError)(reason, message, **kwargs)

    @classmethod
    def from_proto(cls, error: graph_messages_pb2.GraphError) -> "GraphServiceError":
        """Build the exception class registered for ``error.reason``.

        Args:
            error: The in-band refusal.

        Returns:
            An instance of the most specific registered subclass (the base class for an unknown reason).
        """
        return cls._registry.get(error.reason, GraphServiceError)(
            error.reason,
            error.message,
            hints=list(error.hints),
            did_you_mean={s.term: list(s.candidates) for s in error.did_you_mean},
            ref=error.ref if error.HasField("ref") else None,
            gate_report=error.gate_report if error.HasField("gate_report") else None,
            operation_problems=list(error.operation_problems),
            expected_version=error.expected_version if error.HasField("expected_version") else None,
            actual_version=error.actual_version if error.HasField("actual_version") else None,
            batch_item_index=error.batch_item_index if error.HasField("batch_item_index") else None,
        )

    def to_proto(self) -> graph_messages_pb2.GraphError:
        """Render the exception as the ``GraphError`` the server would send.

        Returns:
            The in-band refusal.
        """
        error = graph_messages_pb2.GraphError(
            reason=self.reason,
            message=self.message,
            hints=self.hints,
            did_you_mean=[graph_messages_pb2.Suggestion(term=t, candidates=c) for t, c in self.did_you_mean.items()],
            operation_problems=self.operation_problems,
            expected_version=self.expected_version,
            actual_version=self.actual_version,
            batch_item_index=self.batch_item_index,
        )
        if self.ref is not None:
            error.ref.CopyFrom(self.ref)
        if self.gate_report is not None:
            error.gate_report.CopyFrom(self.gate_report)
        return error


class GraphNotFoundError(GraphServiceError):
    """The graph, named query set or query is absent or not readable by the caller."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.GRAPH_NOT_FOUND,
        graph_enums_pb2.GRAPH_PURGING,
        graph_enums_pb2.NAMED_QUERY_NOT_FOUND,
    )


class GraphAlreadyExistsError(GraphServiceError):
    """``(context, organization, graph_id)`` is taken."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (graph_enums_pb2.GRAPH_ALREADY_EXISTS,)


class VersionConflictError(GraphServiceError):
    """The compare-and-set token differs from the head (``expected_version`` / ``actual_version``)."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.VERSION_CONFLICT,
        graph_enums_pb2.EXPECTED_VERSION_REQUIRED,
    )


class IdempotencyKeyReusedError(GraphServiceError):
    """The same idempotency key was sent with a different request."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (graph_enums_pb2.IDEMPOTENCY_KEY_REUSED,)


class GateViolationError(GraphServiceError):
    """A blocking gate failed; ``gate_report`` holds the verdicts.

    ``SCHEMA_LOCKED`` and ``FUNCTIONAL_PROPERTY`` are reserved: neither the graph service nor the local engine sends
    them (a functional property is the ``GATE_VIOLATION`` of a built-in gate). The agno graph toolkit raises
    ``SCHEMA_LOCKED`` itself when its ``schema`` tool targets a strict graph.
    """

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.GATE_VIOLATION,
        graph_enums_pb2.FUNCTIONAL_PROPERTY,
        graph_enums_pb2.LITERAL_FORMAT,
        graph_enums_pb2.IRI_CONVENTION,
        graph_enums_pb2.SCHEMA_LOCKED,
    )


class DefinitionInvalidError(GraphServiceError):
    """A gate, query or ontology definition is refused at registration."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.GATE_DEFINITION_INVALID,
        graph_enums_pb2.ONTOLOGY_PROFILE_VIOLATION,
        graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED,
    )


class OntologyError(GraphServiceError):
    """The ontology is not pinned, does not hash to the expected sha, or does not fit the graph mode."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.ONTOLOGY_NOT_PINNED,
        graph_enums_pb2.ONTOLOGY_MISMATCH,
        graph_enums_pb2.SCHEMA_MODE_MISMATCH,
    )


class QueryRefusedError(GraphServiceError):
    """A query is refused: forbidden feature, syntax, undeclared prefix, timeout, size cap or bad parameter.

    ``UNKNOWN_PREFIX`` is a malformed SPARQL text (a query, a gate or an update), not a gate verdict: no gate ran.
    """

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.QUERY_REJECTED,
        graph_enums_pb2.QUERY_SYNTAX,
        graph_enums_pb2.UNKNOWN_PREFIX,
        graph_enums_pb2.QUERY_TIMEOUT,
        graph_enums_pb2.QUERY_RESULT_TOO_LARGE,
        graph_enums_pb2.QUERY_PARAMETER_INVALID,
    )


class DatasetTooLargeError(GraphServiceError):
    """The selected dataset exceeds ``max_dataset_graphs`` or ``max_dataset_triples``; narrow the filter."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.DATASET_TOO_LARGE,
        graph_enums_pb2.AT_VERSION_TOO_LARGE,
    )


class QuotaExceededError(GraphServiceError):
    """A quota or size cap is exceeded (triples, graphs, bytes, operations per patch, request size)."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.QUOTA_TRIPLES,
        graph_enums_pb2.QUOTA_GRAPHS,
        graph_enums_pb2.QUOTA_BYTES,
        graph_enums_pb2.PATCH_TOO_LARGE,
        graph_enums_pb2.REQUEST_TOO_LARGE,
    )


class GraphPermissionError(GraphServiceError):
    """The caller does not hold the action the call needs, or the graph is read-only for them."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.READ_ONLY_SCOPE,
        graph_enums_pb2.ROLE_DENIED,
        graph_enums_pb2.NOT_RESPONSIBLE,
        graph_enums_pb2.ACTION_DENIED,
        graph_enums_pb2.SETUP_VERSION_READ_ONLY,
        graph_enums_pb2.ACL_SUBJECT_REJECTED,
    )


class RdfDocumentError(GraphServiceError):
    """An imported or pinned document does not parse or holds no triple."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (
        graph_enums_pb2.RDF_PARSE,
        graph_enums_pb2.EMPTY_IMPORT,
    )


class BatchError(GraphServiceError):
    """An ``ApplyBatch`` item is refused (the same graph twice)."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (graph_enums_pb2.BATCH_DUPLICATE_GRAPH,)


class VersionNotRestorableError(GraphServiceError):
    """The version is not kept or does not exist (every version from 1 to the head is kept)."""

    reasons: ClassVar[tuple[graph_enums_pb2.GraphErrorReason, ...]] = (graph_enums_pb2.VERSION_NOT_RESTORABLE,)


class GraphInvalidRequestError(KnowledgeGraphError, ValueError):
    """The request is malformed (the server answers INVALID_ARGUMENT; the local strategy raises this)."""


class GraphUnsupportedError(KnowledgeGraphError, NotImplementedError):
    """The strategy does not provide this feature (the server answers UNIMPLEMENTED)."""


class GraphTransportError(KnowledgeGraphError):
    """The call did not complete: a gRPC status, a deadline or a cancellation.

    Attributes:
        code: The gRPC status code name (e.g. ``"UNAVAILABLE"``).
        reason: ``google.rpc.ErrorInfo.reason`` when the server sent one (e.g. ``"GRAPH_SUSPECT"``), else ``""``.
        retryable: Whether the same call may succeed later (UNAVAILABLE, RESOURCE_EXHAUSTED from the transport).
    """

    def __init__(self, code: str, message: str = "", *, reason: str = "", retryable: bool = False) -> None:
        """Build the error.

        Args:
            code: The gRPC status code name.
            message: The status details.
            reason: The ``ErrorInfo.reason`` of the status, if any.
            retryable: Whether a later identical call may succeed.
        """
        super().__init__(f"{code}{f' [{reason}]' if reason else ''}: {message}" if message else code)
        self.code = code
        self.reason = reason
        self.retryable = retryable
