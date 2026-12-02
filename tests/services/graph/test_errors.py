"""GraphErrorReason -> exception mapping owned by the SDK."""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph import (
    GraphInvalidRequestError,
    GraphServiceError,
    GraphTransportError,
    GraphUnsupportedError,
    KnowledgeGraphError,
)


class TestReasonMapping:
    @pytest.mark.parametrize(
        "reason",
        [
            v.number
            for v in graph_enums_pb2.GraphErrorReason.DESCRIPTOR.values
            if v.name
            not in {
                "GRAPH_ERROR_REASON_UNSPECIFIED",
                "SHARD_UNAVAILABLE",
                "GRAPH_SUSPECT",
            }
        ],
    )
    def test_every_in_band_reason_has_a_specific_class(self, reason: int) -> None:
        exc = GraphServiceError.from_proto(graph_messages_pb2.GraphError(reason=reason, message="m"))
        assert type(exc) is not GraphServiceError
        assert exc.reason == reason
        assert exc.reason_name in str(exc)

    @pytest.mark.parametrize("name", ["SHARD_UNAVAILABLE", "GRAPH_SUSPECT"])
    def test_transport_reasons_are_never_in_band(self, name: str) -> None:
        exc = GraphServiceError.from_proto(
            graph_messages_pb2.GraphError(reason=graph_enums_pb2.GraphErrorReason.Value(name))
        )
        assert type(exc) is GraphServiceError

    def test_proto_roundtrip_keeps_every_field(self) -> None:
        error = graph_messages_pb2.GraphError(
            reason=graph_enums_pb2.VERSION_CONFLICT,
            message="stale",
            hints=["retry"],
            did_you_mean=[graph_messages_pb2.Suggestion(term="a", candidates=["b", "c"])],
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            expected_version=1,
            actual_version=2,
            gate_report=graph_messages_pb2.GateReport(gate_set_sha256="a" * 64),
            operation_problems=[
                graph_messages_pb2.OperationProblem(operation_index=3, reason=graph_enums_pb2.IRI_CONVENTION)
            ],
            batch_item_index=0,
        )
        assert GraphServiceError.from_proto(error).to_proto() == error

    def test_absent_optionals_stay_none(self) -> None:
        exc = GraphServiceError.from_proto(graph_messages_pb2.GraphError(reason=graph_enums_pb2.GRAPH_NOT_FOUND))
        assert (exc.expected_version, exc.actual_version, exc.batch_item_index, exc.gate_report) == (
            None,
            None,
            None,
            None,
        )
        assert exc.batch_item_index is None


class TestHierarchy:
    def test_every_graph_exception_derives_from_the_root(self) -> None:
        assert issubclass(GraphServiceError, KnowledgeGraphError)
        assert issubclass(GraphTransportError, KnowledgeGraphError)
        assert issubclass(GraphInvalidRequestError, KnowledgeGraphError | ValueError)
        assert issubclass(GraphUnsupportedError, KnowledgeGraphError | NotImplementedError)

    def test_partial_defaults_to_false_and_is_per_instance(self) -> None:
        first, second = GraphTransportError("UNAVAILABLE"), GraphTransportError("UNAVAILABLE")
        first.partial = True
        assert (first.partial, second.partial, KnowledgeGraphError.partial) == (True, False, False)

    @pytest.mark.parametrize(
        ("error", "text"),
        [
            (GraphTransportError("UNAVAILABLE"), "UNAVAILABLE"),
            (GraphTransportError("UNAVAILABLE", "shard down"), "UNAVAILABLE: shard down"),
            (
                GraphTransportError("UNAVAILABLE", "shard down", reason="SHARD_UNAVAILABLE"),
                "UNAVAILABLE [SHARD_UNAVAILABLE]: shard down",
            ),
        ],
    )
    def test_transport_error_message(self, error: GraphTransportError, text: str) -> None:
        assert str(error) == text

    def test_transport_error_attributes(self) -> None:
        e = GraphTransportError("RESOURCE_EXHAUSTED", "slow down", retryable=True)
        assert (e.code, e.reason, e.retryable) == ("RESOURCE_EXHAUSTED", "", True)
