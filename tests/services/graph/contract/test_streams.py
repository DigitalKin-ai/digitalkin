"""Server streams on both strategies: frames, empty, errors, and release of the server on stop, error and cancel.

``Scripted`` is a DefaultGraph whose ``query`` plays a script and records when its generator is finalized, so a test
can assert that the server side of a stream is released: with GrpcGraph that proves the client call was cancelled and
the servicer closed the strategy's iterator.
"""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import DefaultGraph, GraphServiceError, GraphStrategy, GraphTransportError

pytestmark = pytest.mark.contract

BLOCK = object()


class Scripted(DefaultGraph):
    """``query`` plays ``script``: frames are yielded, exceptions raised, ``BLOCK`` waits forever."""

    def __init__(self, script: list[Any]) -> None:
        super().__init__(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id="users:alice",
            organization_id="organizations:acme-00000000",
            org_role=common_enums_pb2.ORG_MEMBER,
        )
        self.script = script
        self.started = asyncio.Event()
        self.released = asyncio.Event()

    async def query(self, request: graph_dto_pb2.QueryRequest) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
        self.started.set()
        try:
            for item in self.script:
                if item is BLOCK:
                    await asyncio.Event().wait()
                elif isinstance(item, Exception):
                    raise item
                else:
                    yield item
        finally:
            self.released.set()


class Frames:
    @staticmethod
    def header() -> graph_dto_pb2.QueryResponse:
        return graph_dto_pb2.QueryResponse(header=graph_dto_pb2.QueryHeader(variables=["s"]))

    @staticmethod
    def page(n: int) -> graph_dto_pb2.QueryResponse:
        row = graph_dto_pb2.Solution(values=[graph_messages_pb2.Term(iri=f"http://example.org/{n}")])
        return graph_dto_pb2.QueryResponse(solutions=graph_dto_pb2.SolutionPage(rows=[row]))

    @staticmethod
    def trailer() -> graph_dto_pb2.QueryResponse:
        return graph_dto_pb2.QueryResponse(trailer=graph_dto_pb2.QueryTrailer())

    @staticmethod
    def request() -> graph_dto_pb2.QueryRequest:
        return Req.select("g")

    @staticmethod
    def kinds(frames: list[Any]) -> list[str | None]:
        return [f.WhichOneof("frame") for f in frames]


async def play(harness: Harness, script: list[Any]) -> tuple[Scripted, GraphStrategy]:
    local = Scripted(script)
    return local, await harness.wrap(local)


class TestFrames:
    async def test_several_frames_in_order(self, harness: Harness) -> None:
        script = [Frames.header(), Frames.page(1), Frames.page(2), Frames.page(3), Frames.trailer()]
        local, strategy = await play(harness, script)
        got = [f async for f in strategy.query(Frames.request())]
        assert Frames.kinds(got) == ["header", "solutions", "solutions", "solutions", "trailer"]
        assert [f.solutions.rows[0].values[0].iri[-1] for f in got[1:4]] == ["1", "2", "3"]
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_empty_stream(self, harness: Harness) -> None:
        local, strategy = await play(harness, [])
        assert [f async for f in strategy.query(Frames.request())] == []
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_many_chunks_of_a_real_export(self, alice: GraphStrategy) -> None:
        lines = b"".join(f"<http://example.org/s{i}> <http://example.org/p> <http://example.org/o{i}> .\n".encode() for i in range(26_000))
        await alice.import_graph(Req.header(format=graph_enums_pb2.N_TRIPLES), [lines])
        frames = [
            f
            async for f in alice.export_graph(
                graph_dto_pb2.ExportRequest(ref=Req.get().ref, format=graph_enums_pb2.N_TRIPLES)
            )
        ]
        chunks = [f.chunk for f in frames if f.WhichOneof("frame") == "chunk"]
        assert len(chunks) >= 2
        assert [c.seq for c in chunks] == list(range(len(chunks)))
        assert frames[-1].trailer.total_chunks == len(chunks)
        assert Req.digest(b"".join(c.data for c in chunks)) == frames[-1].trailer.sha256


class TestErrors:
    async def test_error_frame_after_frames_raises_with_the_frames_delivered(self, harness: Harness) -> None:
        refusal = GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, "too slow", hints=["narrow it"])
        local, strategy = await play(harness, [Frames.header(), Frames.page(1), refusal])
        got = []

        async def drain() -> None:
            async for frame in strategy.query(Frames.request()):
                got.append(frame)  # ruff: ignore[manual-list-comprehension]  # frames before the error must stay in got

        with pytest.raises(GraphServiceError) as info:
            await drain()
        assert Frames.kinds(got) == ["header", "solutions"]
        assert (info.value.reason, info.value.hints, type(info.value).__name__) == (
            graph_enums_pb2.QUERY_TIMEOUT,
            ["narrow it"],
            "QueryRefusedError",
        )
        if harness.kind == "grpc":
            assert info.value.partial is True
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_error_before_the_first_frame_is_not_partial(self, harness: Harness) -> None:
        refusal = GraphServiceError.of(graph_enums_pb2.QUERY_SYNTAX, "bad")
        _local, strategy = await play(harness, [refusal])
        with pytest.raises(GraphServiceError) as info:
            _ = [f async for f in strategy.query(Frames.request())]
        assert info.value.partial is False
        assert info.value.reason == graph_enums_pb2.QUERY_SYNTAX

    @pytest.mark.parametrize("reason", ["SHARD_UNAVAILABLE", "GRAPH_SUSPECT"])
    async def test_transport_failure_after_frames_keeps_its_reason(self, harness: Harness, reason: str) -> None:
        failure = GraphTransportError("UNAVAILABLE", "shard down", reason=reason, retryable=True)
        local, strategy = await play(harness, [Frames.header(), failure])
        got = []

        async def drain() -> None:
            async for frame in strategy.query(Frames.request()):
                got.append(frame)  # ruff: ignore[manual-list-comprehension]  # frames before the error must stay in got

        with pytest.raises(GraphTransportError) as info:
            await drain()
        assert len(got) == 1
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", reason, True)
        if harness.kind == "grpc":
            assert info.value.partial is True
        await asyncio.wait_for(local.released.wait(), 2)


class TestRelease:
    """The server side of a stream is released when the consumer stops, however it stops."""

    async def test_aclosing_after_the_first_frame(self, harness: Harness) -> None:
        local, strategy = await play(harness, [Frames.header(), BLOCK])
        async with contextlib.aclosing(strategy.query(Frames.request())) as frames:
            first = await anext(frames)
            assert first.WhichOneof("frame") == "header"
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_break_out_of_the_loop(self, harness: Harness) -> None:
        local, strategy = await play(harness, [Frames.header(), Frames.page(1), BLOCK])
        async for _ in strategy.query(Frames.request()):
            break
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_task_cancellation_while_waiting_for_a_frame(self, harness: Harness) -> None:
        local, strategy = await play(harness, [Frames.header(), BLOCK])
        got: list[Any] = []

        first = asyncio.Event()

        async def consume() -> None:
            async for frame in strategy.query(Frames.request()):
                got.append(frame)
                first.set()

        task = asyncio.create_task(consume())
        await asyncio.wait_for(local.started.wait(), 2)
        await asyncio.wait_for(first.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_cancellation_before_any_frame(self, harness: Harness) -> None:
        local, strategy = await play(harness, [BLOCK])

        async def consume() -> None:
            async for _ in strategy.query(Frames.request()):
                pass

        task = asyncio.create_task(consume())
        await asyncio.wait_for(local.started.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(local.released.wait(), 2)
