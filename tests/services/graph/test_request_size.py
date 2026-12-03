"""Request size limit: ``max_request_bytes`` (at most 3.5 MiB) refused locally with ``REQUEST_TOO_LARGE``."""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build, make

from digitalkin.services.graph import (
    DefaultGraph,
    EmbeddedGraphDb,
    GraphNotFoundError,
    GraphStrategy,
    QuotaExceededError,
)

USERS = graph_enums_pb2.USERS


class Big:
    @staticmethod
    def patch(payload_bytes: int) -> graph_dto_pb2.ApplyPatchRequest:
        # literals are capped at 64 KiB, so a large payload is spread over several operations
        sizes = [60_000] * (payload_bytes // 60_000) + ([payload_bytes % 60_000] if payload_bytes % 60_000 else [])
        ops = [
            graph_messages_pb2.PatchOperation(
                add=graph_messages_pb2.Triple(
                    subject=graph_messages_pb2.Term(iri="http://example.org/a"),
                    predicate=graph_messages_pb2.Term(iri="http://example.org/p"),
                    object=graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=f"{i}" + "x" * size)),
                )
            )
            for i, size in enumerate(sizes)
        ]
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref("g", USERS),
            patch=graph_messages_pb2.PatchBody(operations=ops),
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
        )


class TestLimitIsConfigurable:
    def test_default_is_the_transport_cap(self) -> None:
        graph = DefaultGraph(mission_id="m", setup_id="s", setup_version_id="v", db=EmbeddedGraphDb())
        assert graph.max_request_bytes == GraphStrategy.HARD_REQUEST_BYTES == 3_670_016

    @pytest.mark.parametrize("value", [0, -1, 3_670_017])
    def test_limit_outside_the_range_is_refused(self, value: int) -> None:
        graph = DefaultGraph(mission_id="m", setup_id="s", setup_version_id="v", db=EmbeddedGraphDb())
        with pytest.raises(ValueError, match="max_request_bytes"):
            graph.max_request_bytes = value

    def test_validate_request_without_an_instance_uses_the_cap(self) -> None:
        with pytest.raises(QuotaExceededError) as info:
            GraphStrategy.validate_request(Big.patch(3_700_000))
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE


class TestLocalEngineEnforcesALowerLimit:
    async def test_over_the_configured_limit_is_refused_and_nothing_is_written(self) -> None:
        graph = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_request_bytes=2048))
        assert graph.max_request_bytes == 2048
        with pytest.raises(QuotaExceededError) as info:
            await graph.apply_patch(Big.patch(4096))
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert "2048" in str(info.value)
        assert info.value.hints
        with pytest.raises(GraphNotFoundError):
            await graph.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref("g", USERS)))

    async def test_under_the_limit_is_written(self) -> None:
        graph = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_request_bytes=8192))
        result = await graph.apply_patch(Big.patch(1024))
        assert result.version.version == 1

    async def test_a_limit_above_the_cap_is_a_configuration_error(self) -> None:
        with pytest.raises(ValueError, match="max_request_bytes"):
            DefaultGraph(
                mission_id="m",
                setup_id="s",
                setup_version_id="v",
                db=EmbeddedGraphDb(),
                limits=graph_messages_pb2.GraphLimits(max_request_bytes=8_000_000),
            )
