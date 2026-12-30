"""Request size limit: ``max_request_bytes`` (at most 3.5 MiB, the proto) refused locally with ``REQUEST_TOO_LARGE``."""

import logging
from typing import ClassVar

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

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Big:
    """Requests of a chosen size and the ``[VALIDATE ...]`` lines they produce."""

    KEY = "k" * 32
    CAP = 3_670_016
    HINTS: ClassVar[list[str]] = ["split the patch into several writes", "load large documents through import_graph"]

    @classmethod
    def patch(cls, payload_bytes: int, *, keyed: bool = True) -> graph_dto_pb2.ApplyPatchRequest:
        """Build a creating patch carrying about ``payload_bytes`` of literal text (60 000 bytes per operation).

        Args:
            payload_bytes: Literal bytes to carry.
            keyed: Set an idempotency key, so the prepared copy has the size of this object.

        Returns:
            The request.
        """
        sizes = [60_000] * (payload_bytes // 60_000) + ([payload_bytes % 60_000] if payload_bytes % 60_000 else [])
        ops = [
            graph_messages_pb2.PatchOperation(
                add=graph_messages_pb2.Triple(
                    subject=graph_messages_pb2.Term(iri="http://example.org/a"),
                    predicate=graph_messages_pb2.Term(iri="http://example.org/p"),
                    object=graph_messages_pb2.Term(
                        literal=graph_messages_pb2.Literal(lexical=f"{i}" + "é" * (size // 2))
                    ),
                )
            )
            for i, size in enumerate(sizes)
        ]
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref("g", graph_enums_pb2.USERS),
            patch=graph_messages_pb2.PatchBody(operations=ops),
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            idempotency_key=cls.KEY if keyed else "",
        )

    @staticmethod
    def validate_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
        """The ``[VALIDATE ...]`` messages of the ``digitalkin`` logger.

        Args:
            caplog: The capture fixture.

        Returns:
            The messages, in order.
        """
        return [
            r.getMessage() for r in caplog.records if r.name == "digitalkin" and r.getMessage().startswith("[VALIDATE ")
        ]


@pytest.mark.validation
class TestLimitIsConfigurable:
    def test_default_is_the_proto_cap(self) -> None:
        graph = DefaultGraph(mission_id="m", setup_id="s", setup_version_id="v", db=EmbeddedGraphDb())
        assert graph.max_request_bytes == GraphStrategy.HARD_REQUEST_BYTES == Big.CAP
        assert graph.limits.max_request_bytes == Big.CAP

    def test_a_zero_field_keeps_the_default(self) -> None:
        graph = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_request_bytes=0))
        assert graph.max_request_bytes == Big.CAP

    @pytest.mark.parametrize("value", [0, -1, Big.CAP + 1])
    def test_a_limit_outside_1_to_the_cap_is_refused_and_the_old_one_kept(self, value: int) -> None:
        graph = DefaultGraph(mission_id="m", setup_id="s", setup_version_id="v", db=EmbeddedGraphDb())
        graph.max_request_bytes = 4096
        with pytest.raises(ValueError, match=rf"^max_request_bytes must be in 1\.\.{Big.CAP}, got {value}$"):
            graph.max_request_bytes = value
        assert graph.max_request_bytes == 4096

    @pytest.mark.parametrize("value", [1, Big.CAP])
    def test_the_bounds_of_the_range_are_accepted(self, value: int) -> None:
        graph = DefaultGraph(mission_id="m", setup_id="s", setup_version_id="v", db=EmbeddedGraphDb())
        graph.max_request_bytes = value
        assert graph.max_request_bytes == value

    def test_a_configured_limit_above_the_cap_is_a_configuration_error(self) -> None:
        with pytest.raises(ValueError, match=rf"^max_request_bytes must be in 1\.\.{Big.CAP}, got 8000000$"):
            DefaultGraph(
                mission_id="m",
                setup_id="s",
                setup_version_id="v",
                db=EmbeddedGraphDb(),
                limits=graph_messages_pb2.GraphLimits(max_request_bytes=8_000_000),
            )

    def test_validate_request_without_an_instance_uses_the_cap(self, logs: pytest.LogCaptureFixture) -> None:
        request = Big.patch(3_700_000)
        size = request.ByteSize()
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QuotaExceededError) as info:
            GraphStrategy.validate_request(request)
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert info.value.message == (
            f"ApplyPatchRequest is {size} bytes, over the {Big.CAP} byte limit; "
            "split the write or send bulk data through import_graph"
        )
        assert info.value.hints == Big.HINTS
        assert Big.validate_lines(logs) == [
            f"[VALIDATE GRAPH-REQUEST-SIZE] ApplyPatchRequest of {size} bytes refused (limit {Big.CAP})"
        ]


@pytest.mark.edge_case
class TestLocalEngineEnforcesTheLimit:
    async def test_a_request_of_exactly_the_limit_is_written(self) -> None:
        request = Big.patch(1024)
        size = request.ByteSize()
        graph = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_request_bytes=size))
        result = await graph.apply_patch(request)
        assert (result.version.version, result.triples_added, result.created) == (1, 1, True)

    async def test_one_byte_over_the_limit_is_refused_and_nothing_is_written(
        self, logs: pytest.LogCaptureFixture
    ) -> None:
        request = Big.patch(1024)
        size = request.ByteSize()
        graph = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_request_bytes=size - 1))
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QuotaExceededError) as info:
            await graph.apply_patch(request)
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert info.value.message == (
            f"ApplyPatchRequest is {size} bytes, over the {size - 1} byte limit; "
            "split the write or send bulk data through import_graph"
        )
        assert info.value.hints == Big.HINTS
        assert Big.validate_lines(logs) == [
            f"[VALIDATE GRAPH-REQUEST-SIZE] ApplyPatchRequest of {size} bytes refused (limit {size - 1})"
        ]
        with pytest.raises(GraphNotFoundError):
            await graph.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref("g", graph_enums_pb2.USERS)))
        assert graph.db.graphs == {}
        assert len(graph.db.store) == 0

    async def test_the_size_counted_is_the_one_sent_with_its_minted_key(self) -> None:
        """A request without a key gets a UUID on the copy: the copy is what the limit applies to."""
        request = Big.patch(1024, keyed=False)
        graph = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_request_bytes=request.ByteSize()))
        with pytest.raises(QuotaExceededError) as info:
            await graph.apply_patch(request)
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert info.value.message == (
            f"ApplyPatchRequest is {request.ByteSize() + 38} bytes, over the {request.ByteSize()} byte limit; split the "
            "write or send bulk data through import_graph"
        )
        assert not request.idempotency_key

    async def test_a_query_over_the_limit_is_refused_before_any_frame(self) -> None:
        graph = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_request_bytes=2048))
        request = graph_dto_pb2.QueryRequest(
            sparql="SELECT ?s WHERE { ?s ?p ?o } #" + "x" * 3000,
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref())]),
        )
        frames: list[graph_dto_pb2.QueryResponse] = []
        with pytest.raises(QuotaExceededError) as info:
            frames.extend([f async for f in graph.query(request)])
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert info.value.message.startswith(f"QueryRequest is {request.ByteSize()} bytes, over the 2048 byte limit")
        assert frames == []
