"""Server streams: real streams on every backend, and the gRPC client against a scripted server.

``Scripted`` is a DefaultGraph whose ``query`` plays a script and records when its generator is finalized, so a test
can assert that the server side of a stream is released: through GrpcGraph that proves the client call was cancelled
and the servicer closed the strategy's iterator. The scripted tests are wire tests (``grpc`` only): on the engine
itself they would test the script.
"""

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import (
    DefaultGraph,
    GraphServiceError,
    GraphStrategy,
    GraphTransportError,
    QueryRefusedError,
)

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Scripted(DefaultGraph):
    """``query`` plays ``script``: frames are yielded, exceptions raised, ``BLOCK`` waits forever."""

    BLOCK: ClassVar[object] = object()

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
                if item is self.BLOCK:
                    await asyncio.Event().wait()
                elif isinstance(item, Exception):
                    raise item
                else:
                    yield item
        finally:
            self.released.set()

    @classmethod
    async def play(cls, harness: Harness, script: list[Any]) -> tuple["Scripted", GraphStrategy]:
        """A scripted engine and the gRPC client of a server wrapping it."""
        local = cls(script)
        return local, await harness.wrap(local)


class Frames:
    @staticmethod
    def header() -> graph_dto_pb2.QueryResponse:
        return graph_dto_pb2.QueryResponse(
            header=graph_dto_pb2.QueryHeader(form=graph_enums_pb2.SELECT, variables=["s"])
        )

    @staticmethod
    def page(n: int) -> graph_dto_pb2.QueryResponse:
        row = graph_dto_pb2.Solution(values=[graph_messages_pb2.Term(iri=f"http://example.org/{n}")])
        return graph_dto_pb2.QueryResponse(solutions=graph_dto_pb2.SolutionPage(rows=[row]))

    @staticmethod
    def trailer(rows: int = 0) -> graph_dto_pb2.QueryResponse:
        return graph_dto_pb2.QueryResponse(
            trailer=graph_dto_pb2.QueryTrailer(row_count=rows, truncated_by=graph_enums_pb2.NOT_TRUNCATED)
        )

    @staticmethod
    def request() -> graph_dto_pb2.QueryRequest:
        return Req.select("g")

    @staticmethod
    def kinds(frames: list[Any]) -> list[str | None]:
        return [f.WhichOneof("frame") for f in frames]

    @staticmethod
    async def collect(stream: AsyncIterator[Any], got: list[Any]) -> None:
        """Drain ``stream`` into ``got``, keeping what came before an error."""
        async for frame in stream:
            got.append(frame)  # ruff: ignore[manual-list-comprehension]  # frames before the error must stay in got


@pytest.mark.wire
@pytest.mark.grpc
@pytest.mark.parametrize("kind", ["grpc"])
class TestScriptedFrames:
    """What the server sends reaches the client in order, unchanged."""

    async def test_several_frames_in_order(self, harness: Harness) -> None:
        script = [Frames.header(), Frames.page(1), Frames.page(2), Frames.page(3), Frames.trailer(3)]
        local, strategy = await Scripted.play(harness, script)
        got = [f async for f in strategy.query(Frames.request())]
        assert got == script
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_a_stream_cut_before_its_trailer_is_malformed(
        self, harness: Harness, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        local, strategy = await Scripted.play(harness, [Frames.header(), Frames.page(1)])
        got: list[Any] = []
        with pytest.raises(GraphTransportError) as info:
            await Frames.collect(strategy.query(Frames.request()), got)
        assert Frames.kinds(got) == ["header", "solutions"]
        assert (info.value.code, info.value.partial, info.value.retryable) == ("INTERNAL", True, False)
        assert [m for m in caplog.messages if m.startswith("[VALIDATE GRPC-GRAPH-STREAM-NO-TRAILER]")] == [
            (
                "[VALIDATE GRPC-GRAPH-STREAM-NO-TRAILER] Query: the stream ended without its trailer "
                "(frames received before: True)"
            )
        ]
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_an_empty_stream_is_malformed(self, harness: Harness, caplog: pytest.LogCaptureFixture) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        local, strategy = await Scripted.play(harness, [])
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in strategy.query(Frames.request())]
        assert (info.value.code, info.value.partial, info.value.retryable) == ("INTERNAL", False, True)
        assert [m for m in caplog.messages if m.startswith("[VALIDATE GRPC-GRAPH-STREAM-NO-TRAILER]")] == [
            (
                "[VALIDATE GRPC-GRAPH-STREAM-NO-TRAILER] Query: the stream ended without its trailer "
                "(frames received before: False)"
            )
        ]
        await asyncio.wait_for(local.released.wait(), 2)


@pytest.mark.wire
@pytest.mark.grpc
@pytest.mark.parametrize("kind", ["grpc"])
class TestScriptedErrors:
    """An error frame or a transport failure ends the stream with the right exception, ``partial`` after frames."""

    async def test_error_frame_after_frames_raises_with_the_frames_delivered(self, harness: Harness) -> None:
        refusal = GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, "too slow", hints=["narrow it"])
        local, strategy = await Scripted.play(harness, [Frames.header(), Frames.page(1), refusal, Frames.page(2)])
        got: list[Any] = []
        with pytest.raises(QueryRefusedError) as info:
            await Frames.collect(strategy.query(Frames.request()), got)
        assert got == [Frames.header(), Frames.page(1)]
        assert (info.value.reason, info.value.message, info.value.hints, info.value.partial) == (
            graph_enums_pb2.QUERY_TIMEOUT,
            "too slow",
            ["narrow it"],
            True,
        )
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_error_before_the_first_frame_is_not_partial(self, harness: Harness) -> None:
        _local, strategy = await Scripted.play(harness, [GraphServiceError.of(graph_enums_pb2.QUERY_SYNTAX, "bad")])
        with pytest.raises(QueryRefusedError) as info:
            _ = [f async for f in strategy.query(Frames.request())]
        assert (info.value.reason, info.value.message, info.value.partial) == (
            graph_enums_pb2.QUERY_SYNTAX,
            "bad",
            False,
        )

    @pytest.mark.parametrize("reason", ["SHARD_UNAVAILABLE", "GRAPH_SUSPECT"])
    async def test_transport_failure_after_frames_keeps_its_reason(
        self, harness: Harness, reason: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        failure = GraphTransportError("UNAVAILABLE", "shard down", reason=reason, retryable=True)
        local, strategy = await Scripted.play(harness, [Frames.header(), failure])
        got: list[Any] = []
        with pytest.raises(GraphTransportError) as info:
            await Frames.collect(strategy.query(Frames.request()), got)
        assert got == [Frames.header()]
        assert (info.value.code, info.value.reason, info.value.retryable, info.value.partial) == (
            "UNAVAILABLE",
            reason,
            True,
            True,
        )
        assert [m for m in caplog.messages if m.startswith("[VALIDATE GRAPH-ERROR-MAP]")] == [
            f"[VALIDATE GRAPH-ERROR-MAP] UNAVAILABLE -> GraphTransportError reason={reason!r} retryable=True"
        ]
        await asyncio.wait_for(local.released.wait(), 2)


@pytest.mark.lifecycle
@pytest.mark.grpc
@pytest.mark.parametrize("kind", ["grpc"])
class TestRelease:
    """The server side of a stream is released when the consumer stops, however it stops."""

    async def test_aclosing_after_the_first_frame(self, harness: Harness) -> None:
        local, strategy = await Scripted.play(harness, [Frames.header(), Scripted.BLOCK])
        async with contextlib.aclosing(strategy.query(Frames.request())) as frames:
            assert await anext(frames) == Frames.header()
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_break_out_of_the_loop(self, harness: Harness) -> None:
        local, strategy = await Scripted.play(harness, [Frames.header(), Frames.page(1), Scripted.BLOCK])
        async for _ in strategy.query(Frames.request()):
            break
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_task_cancellation_while_waiting_for_a_frame(self, harness: Harness) -> None:
        local, strategy = await Scripted.play(harness, [Frames.header(), Scripted.BLOCK])
        got: list[Any] = []
        first = asyncio.Event()

        async def consume() -> None:
            async for frame in strategy.query(Frames.request()):
                got.append(frame)
                first.set()

        task = asyncio.create_task(consume())
        await asyncio.wait_for(first.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert got == [Frames.header()]
        await asyncio.wait_for(local.released.wait(), 2)

    async def test_cancellation_before_any_frame(self, harness: Harness) -> None:
        local, strategy = await Scripted.play(harness, [Scripted.BLOCK])

        async def consume() -> None:
            async for _ in strategy.query(Frames.request()):
                pytest.fail("no frame was scripted")

        task = asyncio.create_task(consume())
        await asyncio.wait_for(local.started.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(local.released.wait(), 2)


@pytest.mark.parity
class TestRealStreams:
    """Streams of the real engine and of the live shard: many chunks, pages, and frozen versions across pages."""

    async def test_many_chunks_of_a_real_export(self, alice: GraphStrategy) -> None:
        lines = b"".join(
            f"<http://example.org/s{i}> <http://example.org/p> <http://example.org/o{i}> .\n".encode()
            for i in range(26_000)
        )
        await alice.import_graph(Req.header(format=graph_enums_pb2.N_TRIPLES), [lines])
        frames = await Req.frames(
            alice.export_graph(graph_dto_pb2.ExportRequest(ref=Build.ref(), format=graph_enums_pb2.N_TRIPLES))
        )
        assert (Frames.kinds(frames)[0], Frames.kinds(frames)[-1]) == ("header", "trailer")
        chunks = [f.chunk for f in frames[1:-1]]
        assert len(chunks) >= 2
        assert [c.seq for c in chunks] == list(range(len(chunks)))
        assert max(len(c.data) for c in chunks) <= 1_048_576
        document = b"".join(c.data for c in chunks)
        assert sorted(document.splitlines()) == sorted(lines.splitlines())
        trailer = frames[-1].trailer
        assert (trailer.total_chunks, trailer.total_bytes, trailer.triple_count) == (len(chunks), len(document), 26_000)
        assert trailer.sha256 == Req.digest(document)

    async def test_pages_read_the_versions_frozen_by_the_first(self, alice: GraphStrategy) -> None:
        await alice.create_graph(Req.create())
        await alice.apply_patch(Req.patch("g", *((f"s{i}", "p", "o") for i in range(5)), expected_version=1))
        sparql = "SELECT ?s WHERE { ?s ?p ?o } ORDER BY ?s"
        pages: list[list[str]] = []
        trailers: list[graph_dto_pb2.QueryTrailer] = []
        token = ""
        while True:
            request = Req.select("g", sparql=sparql, max_rows=2, **({"page_token": token} if token else {}))
            frames = await Req.frames(alice.query(request))
            pages.append([r.values[0].iri.rsplit("/", 1)[1] for f in frames[1:-1] for r in f.solutions.rows])
            trailers.append(frames[-1].trailer)
            assert [g.version for g in frames[0].header.graphs_read] == [2]
            if len(pages) == 1:
                await alice.apply_patch(Req.patch("g", ("s2a", "p", "o"), expected_version=2))
                await alice.apply_patch(Req.remove("g", ("s4", "p", "o"), expected_version=3))
            if not trailers[-1].HasField("next_page_token"):
                break
            token = trailers[-1].next_page_token
        assert pages == [["s0", "s1"], ["s2", "s3"], ["s4"]]
        assert [(t.row_count, t.truncated, t.truncated_by) for t in trailers] == [
            (2, True, graph_enums_pb2.MAX_ROWS),
            (2, True, graph_enums_pb2.MAX_ROWS),
            (1, False, graph_enums_pb2.NOT_TRUNCATED),
        ]

    async def test_an_empty_result_is_a_header_and_a_trailer(self, alice: GraphStrategy) -> None:
        await alice.create_graph(Req.create())
        frames = await Req.frames(alice.query(Req.select("g")))
        assert Frames.kinds(frames) == ["header", "trailer"]
        assert (frames[-1].trailer.row_count, frames[-1].trailer.truncated) == (0, False)
