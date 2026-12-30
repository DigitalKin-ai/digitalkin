"""Exceptions of the graph service: the reason-to-class map, the proto round trip and the messages."""

import logging
from typing import ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build

from digitalkin.services.graph import (
    BatchError,
    DatasetTooLargeError,
    DefinitionInvalidError,
    GateViolationError,
    GraphAlreadyExistsError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphPermissionError,
    GraphServiceError,
    GraphTransportError,
    GraphUnsupportedError,
    IdempotencyKeyReusedError,
    KnowledgeGraphError,
    OntologyError,
    QueryRefusedError,
    QuotaExceededError,
    RdfDocumentError,
    VersionConflictError,
    VersionNotRestorableError,
)
from digitalkin.services.graph.client import OperationProblem
from digitalkin.services.graph.client.codec import GraphCodec

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(10)]


class Families:
    """The class of every in-band reason, as ``errors.py`` documents its families."""

    TABLE: ClassVar[dict[type[GraphServiceError], tuple[str, ...]]] = {
        GraphNotFoundError: ("GRAPH_NOT_FOUND", "GRAPH_PURGING", "NAMED_QUERY_NOT_FOUND"),
        GraphAlreadyExistsError: ("GRAPH_ALREADY_EXISTS",),
        VersionConflictError: ("VERSION_CONFLICT", "EXPECTED_VERSION_REQUIRED"),
        GateViolationError: (
            "GATE_VIOLATION",
            "SCHEMA_LOCKED",
            "LITERAL_FORMAT",
            "IRI_CONVENTION",
            "FUNCTIONAL_PROPERTY",
        ),
        DefinitionInvalidError: ("GATE_DEFINITION_INVALID", "ONTOLOGY_PROFILE_VIOLATION", "QUERY_FUNCTION_UNSUPPORTED"),
        QueryRefusedError: (
            "QUERY_REJECTED",
            "QUERY_SYNTAX",
            "UNKNOWN_PREFIX",
            "QUERY_TIMEOUT",
            "QUERY_RESULT_TOO_LARGE",
            "QUERY_PARAMETER_INVALID",
        ),
        QuotaExceededError: ("QUOTA_TRIPLES", "QUOTA_GRAPHS", "QUOTA_BYTES", "PATCH_TOO_LARGE", "REQUEST_TOO_LARGE"),
        GraphPermissionError: (
            "READ_ONLY_SCOPE",
            "ROLE_DENIED",
            "NOT_RESPONSIBLE",
            "ACL_SUBJECT_REJECTED",
            "SETUP_VERSION_READ_ONLY",
            "ACTION_DENIED",
        ),
        OntologyError: ("ONTOLOGY_NOT_PINNED", "ONTOLOGY_MISMATCH", "SCHEMA_MODE_MISMATCH"),
        RdfDocumentError: ("RDF_PARSE", "EMPTY_IMPORT"),
        IdempotencyKeyReusedError: ("IDEMPOTENCY_KEY_REUSED",),
        VersionNotRestorableError: ("VERSION_NOT_RESTORABLE",),
        BatchError: ("BATCH_DUPLICATE_GRAPH",),
        DatasetTooLargeError: ("AT_VERSION_TOO_LARGE", "DATASET_TOO_LARGE"),
    }
    NEVER_IN_BAND = ("GRAPH_ERROR_REASON_UNSPECIFIED", "SHARD_UNAVAILABLE", "GRAPH_SUSPECT")

    @classmethod
    def pairs(cls) -> list[tuple[str, type[GraphServiceError]]]:
        """Every ``(reason name, class)`` of the table."""
        return [(name, family) for family, names in cls.TABLE.items() for name in names]


@pytest.mark.contract
class TestReasonMapping:
    def test_the_table_covers_every_reason_once(self) -> None:
        listed = [name for name, _ in Families.pairs()] + list(Families.NEVER_IN_BAND)
        assert sorted(listed) == sorted(v.name for v in graph_enums_pb2.GraphErrorReason.DESCRIPTOR.values)

    @pytest.mark.parametrize(("name", "family"), Families.pairs())
    def test_every_in_band_reason_has_its_class(self, name: str, family: type[GraphServiceError]) -> None:
        reason = graph_enums_pb2.GraphErrorReason.Value(name)
        exc = GraphServiceError.from_proto(graph_messages_pb2.GraphError(reason=reason, message="é détail"))
        assert (type(exc), exc.reason, exc.reason_name, exc.message, str(exc)) == (
            family,
            reason,
            name,
            "é détail",
            f"{name}: é détail",
        )
        assert type(GraphServiceError.of(reason, "m")) is family

    @pytest.mark.parametrize("name", Families.NEVER_IN_BAND)
    def test_reasons_that_are_never_in_band_keep_the_base_class(self, name: str) -> None:
        exc = GraphServiceError.from_proto(
            graph_messages_pb2.GraphError(reason=graph_enums_pb2.GraphErrorReason.Value(name))
        )
        assert (type(exc), str(exc)) == (GraphServiceError, f"{name}: ")

    def test_an_unknown_reason_number_gives_the_base_class(self, caplog: pytest.LogCaptureFixture) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        exc = GraphServiceError.from_proto(graph_messages_pb2.GraphError(reason=999, message="newer"))
        assert (type(exc), exc.reason, exc.message, exc.reason_name, str(exc)) == (
            GraphServiceError,
            999,
            "newer",
            "999",
            "999: newer",
        )
        assert type(GraphServiceError.of(999, "m")) is GraphServiceError
        assert exc.to_proto() == graph_messages_pb2.GraphError(reason=999, message="newer")
        assert Build.logged(caplog, "GRAPH-UNKNOWN-REASON")[0] == (
            "[VALIDATE GRAPH-UNKNOWN-REASON] GraphErrorReason 999 is unknown to this SDK"
        )

    def test_an_operation_problem_with_an_unknown_reason_is_named_by_its_number(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        problem = GraphCodec.problem_from_proto(
            graph_messages_pb2.OperationProblem(operation_index=2, reason=998, message="newer", hints=["h"])
        )
        assert problem == OperationProblem(operation_index=2, reason="998", message="newer", hints=("h",))
        assert Build.logged(caplog, "GRAPH-UNKNOWN-REASON") == [
            "[VALIDATE GRAPH-UNKNOWN-REASON] GraphErrorReason 998 is unknown to this SDK"
        ]


@pytest.mark.wire
class TestProtoRoundTrip:
    def test_every_field_is_kept(self) -> None:
        error = graph_messages_pb2.GraphError(
            reason=graph_enums_pb2.VERSION_CONFLICT,
            message="stale",
            hints=["retry", "reread"],
            did_you_mean=[
                graph_messages_pb2.Suggestion(term="a", candidates=["b", "c"]),
                graph_messages_pb2.Suggestion(term="é", candidates=["e"]),
            ],
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            expected_version=1,
            actual_version=2**53,
            gate_report=graph_messages_pb2.GateReport(gate_set_sha256="a" * 64),
            operation_problems=[
                graph_messages_pb2.OperationProblem(operation_index=3, reason=graph_enums_pb2.IRI_CONVENTION),
                graph_messages_pb2.OperationProblem(operation_index=0, reason=graph_enums_pb2.LITERAL_FORMAT),
            ],
            batch_item_index=0,
        )
        exc = GraphServiceError.from_proto(error)
        assert (exc.hints, exc.did_you_mean, exc.expected_version, exc.actual_version, exc.batch_item_index) == (
            ["retry", "reread"],
            {"a": ["b", "c"], "é": ["e"]},
            1,
            2**53,
            0,
        )
        assert [p.operation_index for p in exc.operation_problems] == [3, 0]
        assert exc.to_proto() == error

    def test_absent_optionals_stay_none(self) -> None:
        exc = GraphServiceError.from_proto(graph_messages_pb2.GraphError(reason=graph_enums_pb2.GRAPH_NOT_FOUND))
        assert (
            exc.message,
            exc.hints,
            exc.did_you_mean,
            exc.ref,
            exc.gate_report,
            exc.operation_problems,
            exc.expected_version,
            exc.actual_version,
            exc.batch_item_index,
        ) == ("", [], {}, None, None, [], None, None, None)
        assert exc.to_proto() == graph_messages_pb2.GraphError(reason=graph_enums_pb2.GRAPH_NOT_FOUND)

    def test_version_zero_is_kept_apart_from_absent(self) -> None:
        error = graph_messages_pb2.GraphError(
            reason=graph_enums_pb2.VERSION_CONFLICT, expected_version=0, actual_version=0, batch_item_index=0
        )
        exc = GraphServiceError.from_proto(error)
        assert (exc.expected_version, exc.actual_version, exc.batch_item_index) == (0, 0, 0)
        assert exc.to_proto() == error


@pytest.mark.unit
class TestHierarchy:
    @pytest.mark.parametrize(
        ("cls", "bases"),
        [
            (GraphServiceError, (KnowledgeGraphError,)),
            (GraphTransportError, (KnowledgeGraphError,)),
            (GraphInvalidRequestError, (KnowledgeGraphError, ValueError)),
            (GraphUnsupportedError, (KnowledgeGraphError, NotImplementedError)),
        ],
    )
    def test_every_graph_exception_derives_from_the_root(self, cls: type[Exception], bases: tuple[type, ...]) -> None:
        assert [issubclass(cls, base) for base in bases] == [True] * len(bases)

    @pytest.mark.parametrize("family", list(Families.TABLE))
    def test_every_family_is_a_service_error(self, family: type[GraphServiceError]) -> None:
        assert family.__mro__[1] is GraphServiceError

    def test_partial_defaults_to_false_and_is_per_instance(self) -> None:
        first, second = GraphTransportError("UNAVAILABLE"), GraphTransportError("UNAVAILABLE")
        first.partial = True
        assert (first.partial, second.partial, KnowledgeGraphError.partial) == (True, False, False)


@pytest.mark.contract
class TestTransportError:
    @pytest.mark.parametrize(
        ("error", "text"),
        [
            (GraphTransportError("UNAVAILABLE"), "UNAVAILABLE"),
            (GraphTransportError("UNAVAILABLE", "shard down"), "UNAVAILABLE: shard down"),
            (
                GraphTransportError("UNAVAILABLE", "shard down", reason="SHARD_UNAVAILABLE"),
                "UNAVAILABLE [SHARD_UNAVAILABLE]: shard down",
            ),
            (GraphTransportError("UNAVAILABLE", reason="GRAPH_SUSPECT"), "UNAVAILABLE"),
        ],
    )
    def test_message(self, error: GraphTransportError, text: str) -> None:
        assert str(error) == text

    def test_attributes(self) -> None:
        e = GraphTransportError("RESOURCE_EXHAUSTED", "slow down", retryable=True)
        assert (e.code, e.reason, e.retryable, e.partial) == ("RESOURCE_EXHAUSTED", "", True, False)
        assert (GraphTransportError("INTERNAL").retryable, GraphTransportError("INTERNAL").reason) == (False, "")
