"""Streams close their underlying call on exit, break, error and cancellation."""

import asyncio

import pytest
from tests.services.graph.client.conftest import Iri

from digitalkin.services.graph import GraphTransportError
from digitalkin.services.graph.client import KnowledgeGraph, Patch, RdfFormat, SchemaMode

a, p = Iri.of("a"), Iri.of("p")
SELECT = "SELECT ?o WHERE { ?s ?p ?o } ORDER BY ?o"


class Probe:
    """Wrap a streaming RPC of a strategy: count opens and closes, optionally stall or fail after the header."""

    def __init__(self, port, name: str, monkeypatch, *, stall: bool = False, fail: Exception | None = None) -> None:
        self.opened = 0
        self.closed = 0
        self.stalled = asyncio.Event()
        original = getattr(port, name)

        def wrapper(request):
            async def gen():
                self.opened += 1
                try:
                    count = 0
                    async for frame in original(request):
                        yield frame
                        count += 1
                        if count == 1 and stall:
                            self.stalled.set()
                            await asyncio.Event().wait()
                        if count == 1 and fail is not None:
                            raise fail
                finally:
                    self.closed += 1

            return gen()

        monkeypatch.setattr(port, name, wrapper)


@pytest.fixture
async def g(kg: KnowledgeGraph):
    handle = kg.personal("g")
    await handle.patch(Patch().add_many((a, p, i) for i in range(30)), create=SchemaMode.OPEN)
    return handle


class TestQueryStream:
    async def test_closed_when_the_block_ends(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch)
        async with kg.query(SELECT, over=[g]) as rows:
            assert [r async for r in rows]
        assert (probe.opened, probe.closed) == (1, 1)

    async def test_closed_on_break(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch)
        async with kg.query(SELECT, over=[g]) as rows:
            async for _ in rows:
                break
        assert (probe.opened, probe.closed) == (1, 1)
        assert [r async for r in rows] == []

    async def test_closed_on_an_exception_of_the_block(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch)
        with pytest.raises(ZeroDivisionError):
            async with kg.query(SELECT, over=[g]) as rows:
                async for _ in rows:
                    1 / 0  # noqa: B018
        assert probe.closed == 1

    async def test_closed_on_cancellation(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch, stall=True)

        async def consume() -> None:
            async with kg.query(SELECT, over=[g]) as rows:
                async for _ in rows:
                    pass

        task = asyncio.create_task(consume())
        await asyncio.wait_for(probe.stalled.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert (probe.opened, probe.closed) == (1, 1)

    async def test_closed_when_the_consumer_times_out(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch, stall=True)

        async def consume() -> None:
            async with kg.query(SELECT, over=[g]) as rows:
                async for _ in rows:
                    pass

        with pytest.raises(TimeoutError):
            await asyncio.wait_for(consume(), 0.3)
        assert probe.closed == 1

    async def test_aclose_by_hand(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch)
        rows = kg.query(SELECT, over=[g])
        await rows.__aenter__()
        await rows.aclose()
        await rows.aclose()
        assert probe.closed == 1
        assert [r async for r in rows] == []

    async def test_a_mid_stream_failure_surfaces_unchanged_and_closes(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        failure = GraphTransportError("UNAVAILABLE", "connection reset", retryable=True)
        probe = Probe(kg.port, "query", monkeypatch, fail=failure)
        with pytest.raises(GraphTransportError) as caught:
            async with kg.query(SELECT, over=[g]) as rows:
                async for _ in rows:
                    pass
        assert caught.value is failure
        assert (caught.value.code, caught.value.retryable) == ("UNAVAILABLE", True)
        assert probe.closed == 1

    async def test_a_refusal_on_entry_leaves_nothing_open(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch)
        with pytest.raises(Exception, match="QUERY_SYNTAX"):
            async with kg.query("SELEKT", over=[g]):
                pass
        assert probe.opened == probe.closed

    async def test_each_page_of_a_followed_query_is_closed(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch)
        async with kg.query(SELECT, over=[g], page_size=10) as rows:
            assert len([r async for r in rows]) == 30
        assert (probe.opened, probe.closed) == (3, 3)

    async def test_a_break_between_pages_closes_the_open_page(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "query", monkeypatch)
        seen = 0
        async with kg.query(SELECT, over=[g], page_size=10) as rows:
            async for _ in rows:
                seen += 1
                if seen == 15:
                    break
        assert (probe.opened, probe.closed) == (2, 2)


class TestExportStream:
    async def test_closed_on_break(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "export_graph", monkeypatch)
        async with g.export(format=RdfFormat.N_TRIPLES) as chunks:
            async for _ in chunks:
                break
        assert (probe.opened, probe.closed) == (1, 1)

    async def test_closed_on_cancellation(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "export_graph", monkeypatch, stall=True)

        async def consume() -> None:
            async with g.export(format=RdfFormat.N_TRIPLES) as chunks:
                async for _ in chunks:
                    pass

        task = asyncio.create_task(consume())
        await asyncio.wait_for(probe.stalled.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert probe.closed == 1

    async def test_a_failure_surfaces_unchanged(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        failure = GraphTransportError("DEADLINE_EXCEEDED", "slow")
        probe = Probe(kg.port, "export_graph", monkeypatch, fail=failure)
        with pytest.raises(GraphTransportError) as caught:
            async with g.export(format=RdfFormat.N_TRIPLES) as chunks:
                async for _ in chunks:
                    pass
        assert caught.value is failure
        assert probe.closed == 1


class TestDiffStream:
    async def test_closed_on_cancellation(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "diff_versions", monkeypatch, stall=True)

        async def consume() -> None:
            async with g.versions.diff(to_version=1) as changes:
                async for _ in changes:
                    pass

        task = asyncio.create_task(consume())
        await asyncio.wait_for(probe.stalled.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert probe.closed == 1

    async def test_the_whole_diff_is_read_and_closed(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        probe = Probe(kg.port, "diff_versions", monkeypatch)
        async with g.versions.diff(to_version=1) as changes:
            assert len([c async for c in changes]) == 30
        assert (probe.opened, probe.closed) == (1, 1)
