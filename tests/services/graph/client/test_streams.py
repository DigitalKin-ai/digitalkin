"""Streams of the client: closing their call on every exit, and reading the proto frames exactly.

They close their underlying call on end, break, error, cancellation and deadline, and read pages, totals, cursors
and caps as the proto defines them.

The lifecycle tests run on a real engine (``RecordingGraph``) that counts the streams it opens and closes and can
hold or fail one after a frame. The frame tests feed proto-valid scripted pages straight to the stream classes.
"""

import asyncio
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.client.conftest import Ex, Logs, RecordingGraph, ScriptedFrames

from digitalkin.services.graph import GraphServiceError, GraphTransportError, QueryRefusedError
from digitalkin.services.graph.client import (
    ChangeKind,
    DiffStream,
    ExportStream,
    GraphHandle,
    KnowledgeGraph,
    Literal,
    Patch,
    QueryForm,
    QueryStream,
    RdfFormat,
    SchemaMode,
    TruncationReason,
)
from digitalkin.services.graph.client.models import ServerTiming
from digitalkin.services.graph.client.streams import FrameStream

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class T:
    """Terms, queries and frame builders of this file."""

    a = Ex.iri("a")
    p = Ex.iri("p")
    SELECT = "SELECT ?o WHERE { ?s ?p ?o } ORDER BY ?o"

    @staticmethod
    def cursor(n: int) -> str:
        """The continuation token ``t<n>``."""
        return f"t{n}"

    @staticmethod
    async def drain(stream: FrameStream, into: list[Any]) -> None:
        """Read a stream inside its block, keeping each item as it arrives (the items stay when the stream fails)."""
        async with stream as items:
            async for item in items:
                into.append(item)  # ruff: ignore[manual-list-comprehension]

    @staticmethod
    def header(*variables: str, form: int = graph_enums_pb2.SELECT) -> graph_dto_pb2.QueryResponse:
        """A query header frame."""
        return graph_dto_pb2.QueryResponse(header=graph_dto_pb2.QueryHeader(form=form, variables=variables))

    @staticmethod
    def rows(*values: int | None) -> graph_dto_pb2.QueryResponse:
        """A solution page of one variable; ``None`` is an unbound value."""
        return graph_dto_pb2.QueryResponse(
            solutions=graph_dto_pb2.SolutionPage(
                rows=[
                    graph_dto_pb2.Solution(
                        values=[
                            graph_messages_pb2.Term()
                            if v is None
                            else graph_messages_pb2.Term(
                                literal=graph_messages_pb2.Literal(lexical=str(v), datatype=Ex.XSD + "integer")
                            )
                        ]
                    )
                    for v in values
                ]
            )
        )

    @staticmethod
    def trailer(**kw: object) -> graph_dto_pb2.QueryResponse:
        """A query trailer frame."""
        return graph_dto_pb2.QueryResponse(trailer=graph_dto_pb2.QueryTrailer(**kw))

    @staticmethod
    def info() -> graph_messages_pb2.GraphInfo:
        """A proto-valid graph description."""
        info = graph_messages_pb2.GraphInfo(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            graph_uid="graph:1",
            graph_iri="urn:dk:graph:1",
            status=graph_enums_pb2.ACTIVE,
            version=3,
            schema_mode=graph_enums_pb2.OPEN,
            context_id="users:alice",
            responsible_user_id="users:alice",
            organization_id="organizations:acme",
            created_by="users:alice",
        )
        info.created_at.FromSeconds(1)
        info.updated_at.FromSeconds(2)
        return info

    @staticmethod
    def triple(value: int) -> graph_messages_pb2.Triple:
        """The triple ``a p <value>``."""
        return graph_messages_pb2.Triple(
            subject=graph_messages_pb2.Term(iri=T.a.value),
            predicate=graph_messages_pb2.Term(iri=T.p.value),
            object=graph_messages_pb2.Term(
                literal=graph_messages_pb2.Literal(lexical=str(value), datatype=Ex.XSD + "integer")
            ),
        )


@pytest.fixture
async def g(kg: KnowledgeGraph) -> GraphHandle:
    """Graph ``g`` with 30 values of ``a p``."""
    handle = kg.personal("g")
    await handle.patch(Patch().add_many((T.a, T.p, i) for i in range(30)), create=SchemaMode.OPEN)
    return handle


@pytest.mark.lifecycle
class TestQueryStreamLifecycle:
    async def test_closed_when_the_block_ends(self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph) -> None:
        async with kg.query(T.SELECT, over=[g]) as rows:
            assert [r["o"].value async for r in rows] == list(range(30))
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_closed_on_break_and_then_empty(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        async with kg.query(T.SELECT, over=[g]) as rows:
            async for row in rows:
                assert row == {"o": Literal(0)}
                break
        await engine.settled(1)
        assert [r async for r in rows] == []
        assert (engine.opened, engine.closed, len(engine.sent("query"))) == (1, 1, 1)

    async def test_closed_on_an_exception_of_the_block(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        failure = ZeroDivisionError("consumer bug")

        async def consume() -> None:
            async with kg.query(T.SELECT, over=[g]) as rows:
                async for _ in rows:
                    raise failure

        with pytest.raises(ZeroDivisionError) as caught:
            await consume()
        assert caught.value is failure
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_closed_on_cancellation(self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph) -> None:
        engine.hold_after = 1
        delivered: list[Any] = []

        async def consume() -> None:
            await T.drain(kg.query(T.SELECT, over=[g]), delivered)

        task = asyncio.create_task(consume())
        await asyncio.wait_for(engine.held.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await engine.settled(1)
        assert (engine.opened, engine.closed, delivered) == (1, 1, [])

    async def test_closed_when_the_consumer_deadline_passes(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        engine.hold_after = 1
        loop = asyncio.get_running_loop()

        async def consume(deadline: asyncio.Timeout) -> None:
            async with deadline, kg.query(T.SELECT, over=[g]) as rows:
                async for _ in rows:
                    pass

        deadline = asyncio.timeout(None)
        task = asyncio.create_task(consume(deadline))
        await asyncio.wait_for(engine.held.wait(), 5)
        deadline.reschedule(loop.time())
        with pytest.raises(TimeoutError):
            await task
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_aclose_by_hand_is_idempotent(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        rows = kg.query(T.SELECT, over=[g])
        assert await anext(rows) == {"o": Literal(0)}
        await rows.aclose()
        await rows.aclose()
        await engine.settled(1)
        assert [r async for r in rows] == []
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_a_transport_cut_midway_surfaces_after_the_rows_and_closes(
        self, kind: str, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        failure = GraphTransportError("UNAVAILABLE", "connection reset", retryable=True)
        engine.fail, engine.fail_after = failure, 2
        delivered: list[Any] = []
        with pytest.raises(GraphTransportError) as caught:
            await T.drain(kg.query(T.SELECT, over=[g]), delivered)
        assert [row["o"].value for row in delivered] == list(range(30))
        assert (caught.value.code, caught.value.retryable, caught.value.partial) == ("UNAVAILABLE", True, True)
        if kind == "default":
            assert caught.value is failure
        await engine.settled(1)
        assert (engine.opened, engine.closed, len(engine.sent("query"))) == (1, 1, 1)

    async def test_a_refusal_midway_surfaces_as_its_typed_error(
        self, kind: str, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        engine.fail, engine.fail_after = GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, "too slow"), 2
        delivered: list[Any] = []
        with pytest.raises(QueryRefusedError) as caught:
            await T.drain(kg.query(T.SELECT, over=[g]), delivered)
        assert [row["o"].value for row in delivered] == list(range(30))
        assert (caught.value.reason, caught.value.message, caught.value.partial) == (
            graph_enums_pb2.QUERY_TIMEOUT,
            "too slow",
            True,
        )
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_a_refusal_on_entry_leaves_nothing_open(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        with pytest.raises(QueryRefusedError) as caught:
            async with kg.query("SELEKT", over=[g]):
                pytest.fail("the block must not run")
        assert (caught.value.reason, caught.value.partial) == (graph_enums_pb2.QUERY_SYNTAX, False)
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_each_page_of_a_followed_query_is_closed(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        async with kg.query(T.SELECT, over=[g], page_size=10) as rows:
            assert [r["o"].value async for r in rows] == list(range(30))
        await engine.settled(3)
        assert (engine.opened, engine.closed) == (3, 3)

    async def test_a_break_between_pages_closes_the_open_page(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        seen = 0
        async with kg.query(T.SELECT, over=[g], page_size=10) as rows:
            async for _ in rows:
                seen += 1
                if seen == 15:
                    break
        await engine.settled(2)
        assert (engine.opened, engine.closed, seen) == (2, 2, 15)


@pytest.mark.lifecycle
class TestExportStreamLifecycle:
    async def test_closed_on_break(self, g: GraphHandle, engine: RecordingGraph) -> None:
        async with g.export(format=RdfFormat.N_TRIPLES) as chunks:
            async for chunk in chunks:
                assert chunk.startswith(b"<")
                break
        await engine.settled(1)
        assert chunks.trailer is None
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_closed_on_cancellation(self, g: GraphHandle, engine: RecordingGraph) -> None:
        engine.hold_after = 1

        async def consume() -> None:
            async with g.export(format=RdfFormat.N_TRIPLES) as chunks:
                async for _ in chunks:
                    pass

        task = asyncio.create_task(consume())
        await asyncio.wait_for(engine.held.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_a_cut_after_a_chunk_surfaces_after_the_chunk(
        self, kind: str, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        failure = GraphTransportError("DEADLINE_EXCEEDED", "slow")
        engine.fail, engine.fail_after = failure, 2
        received: list[bytes] = []
        chunks = g.export(format=RdfFormat.N_TRIPLES)
        with pytest.raises(GraphTransportError) as caught:
            await T.drain(chunks, received)
        assert sorted(b"".join(received).decode().splitlines()) == sorted(
            f'<{T.a}> <{T.p}> "{i}"^^<{Ex.XSD}integer> .' for i in range(30)
        )
        assert (caught.value.code, caught.value.retryable, caught.value.partial) == ("DEADLINE_EXCEEDED", False, True)
        if kind == "default":
            assert caught.value is failure
        assert chunks.trailer is None
        await engine.settled(1)
        assert engine.closed == 1


@pytest.mark.lifecycle
class TestDiffStreamLifecycle:
    async def test_closed_on_cancellation(self, g: GraphHandle, engine: RecordingGraph) -> None:
        engine.hold_after = 1

        async def consume() -> None:
            async with g.versions.diff(to_version=1) as changes:
                async for _ in changes:
                    pass

        task = asyncio.create_task(consume())
        await asyncio.wait_for(engine.held.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_the_whole_diff_is_read_and_closed(self, g: GraphHandle, engine: RecordingGraph) -> None:
        async with g.versions.diff(to_version=1) as changes:
            got = [(c.kind, c.triple.object) async for c in changes]
        assert sorted(got, key=lambda c: c[1].value) == [(ChangeKind.ADDED, Literal(i)) for i in range(30)]
        assert changes.trailer is not None
        assert (changes.trailer.added_count, changes.trailer.removed_count) == (30, 0)
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_closed_on_break(self, g: GraphHandle, engine: RecordingGraph) -> None:
        async with g.versions.diff(to_version=1) as changes:
            async for _ in changes:
                break
        await engine.settled(1)
        assert [c async for c in changes] == []
        assert (engine.opened, engine.closed, changes.trailer) == (1, 1, None)


@pytest.mark.wire
class TestQueryStreamFrames:
    async def test_pages_follow_the_token_and_sum_the_totals(self) -> None:
        script = ScriptedFrames(
            [
                T.header("o"),
                T.rows(0, 1),
                T.trailer(
                    row_count=2,
                    bytes=100,
                    billed_cpu_ms=1.5,
                    truncated=True,
                    truncated_by=2,
                    next_page_token=T.cursor(1),
                ),
            ],
            [
                T.header("o"),
                T.rows(2),
                T.trailer(
                    row_count=1,
                    bytes=50,
                    billed_cpu_ms=0.25,
                    timing=graph_messages_pb2.ServerTiming(total_ms=7.0, shard_id="s2"),
                    truncated_by=1,
                ),
            ],
        )
        async with QueryStream(script.open_page, max_rows=None, page_size=2) as rows:
            assert [r["o"].value async for r in rows] == [0, 1, 2]
        assert script.calls == [(None, 2), (T.cursor(1), 2)]
        assert rows.trailer is not None
        assert rows.trailer.model_dump() == {
            "row_count": 3,
            "bytes": 150,
            "truncated": False,
            "truncated_by": TruncationReason.NOT_TRUNCATED,
            "next_page_token": None,
            "timing": ServerTiming(total_ms=7.0, shard_id="s2").model_dump(),
            "billed_cpu_ms": 1.75,
        }
        assert script.closed == 2

    async def test_the_header_of_the_first_page_is_kept(self) -> None:
        script = ScriptedFrames(
            [T.header("o"), T.rows(0), T.trailer(next_page_token=T.cursor(1), truncated=True)],
            [T.header("o", form=graph_enums_pb2.ASK), T.rows(1), T.trailer()],
        )
        async with QueryStream(script.open_page, max_rows=None, page_size=None) as rows:
            assert [r["o"].value async for r in rows] == [0, 1]
        assert rows.header is not None
        assert (rows.header.form, rows.header.variables) == (QueryForm.SELECT, ("o",))

    async def test_unbound_values_are_left_out_of_their_row(self) -> None:
        script = ScriptedFrames([T.header("o"), T.rows(None, 4, None), T.trailer()])
        async with QueryStream(script.open_page, max_rows=None, page_size=None) as rows:
            assert [r async for r in rows] == [{}, {"o": Literal(4)}, {}]

    async def test_a_start_token_and_follow_false_read_one_page(self) -> None:
        script = ScriptedFrames([
            T.header("o"),
            T.rows(5),
            T.trailer(truncated=True, truncated_by=2, next_page_token=T.cursor(9)),
        ])
        async with QueryStream(
            script.open_page, max_rows=None, page_size=1, follow=False, page_token=T.cursor(8)
        ) as rows:
            assert [r["o"].value async for r in rows] == [5]
        assert script.calls == [(T.cursor(8), 1)]
        assert rows.trailer is not None
        assert (rows.trailer.next_page_token, rows.trailer.truncated, rows.trailer.truncated_by) == (
            T.cursor(9),
            True,
            TruncationReason.MAX_ROWS,
        )

    async def test_max_rows_shrinks_the_last_request(self) -> None:
        script = ScriptedFrames(
            [T.header("o"), T.rows(0, 1), T.trailer(next_page_token=T.cursor(1), truncated=True, truncated_by=2)],
            [T.header("o"), T.rows(2), T.trailer(next_page_token=T.cursor(2), truncated=True, truncated_by=2)],
        )
        async with QueryStream(script.open_page, max_rows=3, page_size=2) as rows:
            assert [r["o"].value async for r in rows] == [0, 1, 2]
        assert script.calls == [(None, 2), (T.cursor(1), 1)]
        assert rows.trailer is not None
        assert (rows.trailer.row_count, rows.trailer.truncated, rows.trailer.next_page_token) == (3, True, T.cursor(2))

    async def test_rows_beyond_max_rows_are_dropped_and_leave_no_cursor(self) -> None:
        script = ScriptedFrames([
            T.header("o"),
            T.rows(0, 1, 2, 3),
            T.trailer(next_page_token=T.cursor(1), truncated=True),
        ])
        async with QueryStream(script.open_page, max_rows=2, page_size=None) as rows:
            assert [r["o"].value async for r in rows] == [0, 1]
        assert script.calls == [(None, 2)]
        assert rows.trailer is not None
        assert (
            rows.trailer.row_count,
            rows.trailer.truncated,
            rows.trailer.truncated_by,
            rows.trailer.next_page_token,
        ) == (
            2,
            True,
            TruncationReason.MAX_ROWS,
            None,
        )

    async def test_the_ask_answer(self) -> None:
        script = ScriptedFrames([
            T.header(form=graph_enums_pb2.ASK),
            graph_dto_pb2.QueryResponse(boolean=False),
            T.trailer(),
        ])
        async with QueryStream(script.open_page, max_rows=None, page_size=None) as rows:
            assert [r async for r in rows] == []
        assert rows.boolean is False

    async def test_a_stream_must_open_with_a_header(self) -> None:
        script = ScriptedFrames([T.rows(1), T.trailer()])
        with pytest.raises(RuntimeError) as caught:
            async with QueryStream(script.open_page, max_rows=None, page_size=None):
                pytest.fail("the block must not run")
        assert str(caught.value) == "a query stream opens with a header frame, got solutions"
        assert script.closed == 1

    async def test_a_cut_after_rows_keeps_the_rows_and_closes(self) -> None:
        failure = GraphTransportError("UNAVAILABLE", "reset", retryable=True)
        script = ScriptedFrames([T.header("o"), T.rows(0, 1), failure])
        delivered: list[Any] = []
        rows = QueryStream(script.open_page, max_rows=None, page_size=None)
        with pytest.raises(GraphTransportError) as caught:
            await T.drain(rows, delivered)
        assert (caught.value, [r["o"].value for r in delivered], script.closed, rows.trailer) == (
            failure,
            [0, 1],
            1,
            None,
        )

    @pytest.mark.parametrize(("second", "kept"), [(5, True), (6, False)])
    async def test_a_document_is_bounded_while_it_streams(self, second: int, kept: bool) -> None:
        script = ScriptedFrames([
            T.header(form=graph_enums_pb2.CONSTRUCT),
            graph_dto_pb2.QueryResponse(chunk=graph_messages_pb2.DataChunk(seq=0, data=b"x" * 10)),
            graph_dto_pb2.QueryResponse(chunk=graph_messages_pb2.DataChunk(seq=1, data=b"y" * second)),
            T.trailer(),
        ])
        stream = QueryStream(script.open_page, max_rows=None, page_size=None, follow=False, max_document_bytes=15)
        if kept:
            async with stream as rows:
                assert [r async for r in rows] == []
            assert stream.document == b"x" * 10 + b"y" * 5
        else:
            with pytest.raises(QueryRefusedError) as caught:
                await T.drain(stream, [])
            assert (caught.value.reason, caught.value.message) == (
                graph_enums_pb2.QUERY_RESULT_TOO_LARGE,
                "the document outgrows 15 bytes; narrow the query or read it as rows",
            )
        assert script.closed == 1


@pytest.mark.wire
class TestDiffAndExportFrames:
    async def test_a_diff_reads_added_then_removed_over_pages(self) -> None:
        script = ScriptedFrames([
            graph_dto_pb2.DiffVersionsResponse(
                header=graph_dto_pb2.DiffHeader(graph=T.info(), from_version=1, to_version=3)
            ),
            graph_dto_pb2.DiffVersionsResponse(
                page=graph_dto_pb2.DiffPage(added=[T.triple(1), T.triple(2)], removed=[T.triple(0)])
            ),
            graph_dto_pb2.DiffVersionsResponse(page=graph_dto_pb2.DiffPage(removed=[T.triple(9)])),
            graph_dto_pb2.DiffVersionsResponse(
                trailer=graph_dto_pb2.DiffTrailer(added_count=2, removed_count=2, versions_merged=2)
            ),
        ])
        async with DiffStream(script.open_call) as changes:
            assert changes.header is not None
            assert (changes.header.graph.graph_uid, changes.header.from_version, changes.header.to_version) == (
                "graph:1",
                1,
                3,
            )
            got = [(c.kind, c.triple.object) async for c in changes]
        assert got == [
            (ChangeKind.ADDED, Literal(1)),
            (ChangeKind.ADDED, Literal(2)),
            (ChangeKind.REMOVED, Literal(0)),
            (ChangeKind.REMOVED, Literal(9)),
        ]
        assert changes.trailer is not None
        assert changes.trailer.model_dump() == {
            "added_count": 2,
            "removed_count": 2,
            "versions_merged": 2,
            "timing": None,
        }
        assert script.closed == 1

    async def test_a_diff_must_open_with_a_header(self) -> None:
        script = ScriptedFrames([graph_dto_pb2.DiffVersionsResponse(trailer=graph_dto_pb2.DiffTrailer())])
        with pytest.raises(RuntimeError) as caught:
            async with DiffStream(script.open_call):
                pytest.fail("the block must not run")
        assert str(caught.value) == "a diff stream opens with a header frame, got trailer"
        assert script.closed == 1

    async def test_an_export_hands_out_its_chunks_in_order(self) -> None:
        script = ScriptedFrames([
            graph_dto_pb2.ExportResponse(
                header=graph_dto_pb2.ExportHeader(graph=T.info(), format=graph_enums_pb2.TURTLE, version=3)
            ),
            graph_dto_pb2.ExportResponse(chunk=graph_messages_pb2.DataChunk(seq=0, data=b"ab")),
            graph_dto_pb2.ExportResponse(chunk=graph_messages_pb2.DataChunk(seq=1, data=b"")),
            graph_dto_pb2.ExportResponse(chunk=graph_messages_pb2.DataChunk(seq=2, data="é".encode())),
            graph_dto_pb2.ExportResponse(
                trailer=graph_dto_pb2.ExportTrailer(
                    total_chunks=3,
                    total_bytes=4,
                    sha256=Ex.digest("abé".encode()),
                    triple_count=1,
                    file_id="files:f1",
                    timing=graph_messages_pb2.ServerTiming(exec_ms=2.0),
                )
            ),
        ])
        async with ExportStream(script.open_call) as chunks:
            assert chunks.header is not None
            assert (chunks.header.format, chunks.header.version) == (RdfFormat.TURTLE, 3)
            assert [c async for c in chunks] == [b"ab", b"", "é".encode()]
        assert chunks.trailer is not None
        assert chunks.trailer.model_dump() == {
            "total_chunks": 3,
            "total_bytes": 4,
            "sha256": Ex.digest("abé".encode()),
            "triple_count": 1,
            "file_id": "files:f1",
            "timing": ServerTiming(exec_ms=2.0).model_dump(),
        }
        assert script.closed == 1

    async def test_an_export_must_open_with_a_header(self) -> None:
        script = ScriptedFrames([graph_dto_pb2.ExportResponse(chunk=graph_messages_pb2.DataChunk(data=b"x"))])
        with pytest.raises(RuntimeError) as caught:
            async with ExportStream(script.open_call):
                pytest.fail("the block must not run")
        assert str(caught.value) == "an export stream opens with a header frame, got chunk"
        assert script.closed == 1


@pytest.mark.wire
class TestAStreamEndsWithItsTrailer:
    """The trailer is the last frame of every call (proto): a call that ends without it is never a complete result."""

    EXPORT_HEADER = graph_dto_pb2.ExportResponse(
        header=graph_dto_pb2.ExportHeader(graph=T.info(), format=graph_enums_pb2.TURTLE, version=3)
    )
    DIFF_HEADER = graph_dto_pb2.DiffVersionsResponse(
        header=graph_dto_pb2.DiffHeader(graph=T.info(), from_version=1, to_version=3)
    )

    @pytest.mark.parametrize(
        ("make", "pages", "delivered", "partial"),
        [
            (lambda s: QueryStream(s.open_page, max_rows=None, page_size=None), [[]], 0, False),
            (lambda s: QueryStream(s.open_page, max_rows=None, page_size=None), [[T.header("o")]], 0, True),
            (
                lambda s: QueryStream(s.open_page, max_rows=None, page_size=None),
                [[T.header("o"), T.rows(0, 1)]],
                2,
                True,
            ),
            (
                lambda s: QueryStream(s.open_page, max_rows=None, page_size=None),
                [[T.header("o"), T.rows(0), T.trailer(next_page_token=T.cursor(1), truncated=True)], []],
                1,
                True,
            ),
            (lambda s: ExportStream(s.open_call), [[]], 0, False),
            (
                lambda s: ExportStream(s.open_call),
                [[EXPORT_HEADER, graph_dto_pb2.ExportResponse(chunk=graph_messages_pb2.DataChunk(seq=0, data=b"ab"))]],
                1,
                True,
            ),
            (lambda s: DiffStream(s.open_call), [[]], 0, False),
            (
                lambda s: DiffStream(s.open_call),
                [[DIFF_HEADER, graph_dto_pb2.DiffVersionsResponse(page=graph_dto_pb2.DiffPage(added=[T.triple(1)]))]],
                1,
                True,
            ),
        ],
        ids=[
            "query-empty",
            "query-header-only",
            "query-cut-after-rows",
            "query-next-page-empty",
            "export-empty",
            "export-cut-after-a-chunk",
            "diff-empty",
            "diff-cut-after-a-page",
        ],
    )
    async def test_a_call_ending_without_it_is_a_transport_error(
        self,
        make: Any,
        pages: list[list[Any]],
        delivered: int,
        partial: bool,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        script = ScriptedFrames(*pages)
        stream = make(script)
        got: list[Any] = []
        with Logs.capture(caplog), pytest.raises(GraphTransportError) as caught:
            await T.drain(stream, got)
        msg = f"{type(stream).__name__}: the stream ended without its trailer"
        assert (str(caught.value), caught.value.retryable, caught.value.partial) == (
            f"INTERNAL: {msg}",
            not partial,
            partial,
        )
        assert (len(got), stream.trailer, script.closed) == (delivered, None, len(pages))
        assert Logs.validated(caplog, "GRAPH-STREAM-NO-TRAILER") == [
            f"[VALIDATE GRAPH-STREAM-NO-TRAILER] {msg} (frames received before: {partial})"
        ]
