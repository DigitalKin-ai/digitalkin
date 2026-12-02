"""``KnowledgeGraph.query``, ``ask``, ``construct``: datasets, bindings, pagination, truncation, errors."""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.client.conftest import Iri

from digitalkin.services.graph import (
    DatasetTooLargeError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    QueryRefusedError,
)
from digitalkin.services.graph.client import (
    IRI,
    AclEntry,
    BlankNode,
    GraphAction,
    GraphSelection,
    KnowledgeGraph,
    Literal,
    OrgRole,
    Patch,
    QueryForm,
    QueryStream,
    RdfFormat,
    SchemaMode,
    Scope,
    TruncationReason,
)

a, b, p, q = Iri.of("a"), Iri.of("b"), Iri.of("p"), Iri.of("q")
XSD_INT = "http://www.w3.org/2001/XMLSchema#integer"


@pytest.fixture
async def g(kg: KnowledgeGraph):
    """Graph ``g``: ``a p 1``, ``a p 2``, ``b p 3`` and ``b q "x"``."""
    handle = kg.personal("g")
    patch = Patch().add(a, p, 1).add(a, p, 2).add(b, p, 3).add(b, q, "x")
    await handle.patch(patch, create=SchemaMode.OPEN)
    return handle


@pytest.fixture
async def many(kg: KnowledgeGraph):
    """Graph ``m`` with 7 values of ``a p`` (0 to 6)."""
    handle = kg.personal("m")
    await handle.patch(Patch().add_many((a, p, i) for i in range(7)), create=SchemaMode.OPEN)
    return handle


class Spy:
    """Count the pages (requests) a query sends."""

    def __init__(self, port, monkeypatch) -> None:
        self.requests: list = []
        original = port.query

        def wrapper(request):
            self.requests.append(request)
            return original(request)

        monkeypatch.setattr(port, "query", wrapper)


async def collect(stream) -> list[dict]:
    async with stream as rows:
        return [row async for row in rows]


class TestSelect:
    async def test_rows_are_dicts_of_terms(self, kg: KnowledgeGraph, g) -> None:
        got = await collect(kg.query(f"SELECT ?s ?o WHERE {{ ?s <{p}> ?o }} ORDER BY ?o", over=[g]))
        assert got == [
            {"s": a, "o": Literal(1)},
            {"s": a, "o": Literal(2)},
            {"s": b, "o": Literal(3)},
        ]
        assert got[0]["o"].datatype == XSD_INT  # type: ignore[union-attr]
        assert got[0]["o"].value == 1  # type: ignore[union-attr]

    async def test_unbound_variables_are_left_out(self, kg: KnowledgeGraph, g) -> None:
        got = await collect(
            kg.query(f"SELECT ?s ?x WHERE {{ ?s <{p}> 3 OPTIONAL {{ ?s <{q}> ?x }} }}", over=[g])
        )
        assert got == [{"s": b, "x": Literal("x")}]
        got = await collect(
            kg.query(f"SELECT ?s ?x WHERE {{ ?s <{p}> 1 OPTIONAL {{ ?s <{q}> ?x }} }}", over=[g])
        )
        assert got == [{"s": a}]

    async def test_blank_nodes(self, kg: KnowledgeGraph, g) -> None:
        await g.patch(Patch().add(BlankNode("n"), q, "blank"))
        got = await collect(kg.query(f'SELECT ?s WHERE {{ ?s <{q}> "blank" }}', over=[g]))
        assert isinstance(got[0]["s"], BlankNode)

    async def test_header_and_trailer(self, kg: KnowledgeGraph, g) -> None:
        async with kg.query(f"SELECT ?s ?o WHERE {{ ?s <{p}> ?o }}", over=[g]) as rows:
            assert rows.header is not None
            assert rows.header.form == QueryForm.SELECT
            assert rows.header.variables == ("s", "o")
            assert [(r.ref.graph_id, r.version) for r in rows.header.graphs_read] == [("g", 1)]
            assert rows.trailer is None
            got = [r async for r in rows]
        assert rows.trailer is not None
        assert rows.trailer.row_count == len(got) == 3
        assert rows.trailer.truncated is False
        assert rows.truncated is False
        assert rows.trailer.truncated_by == TruncationReason.NOT_TRUNCATED

    async def test_empty_result(self, kg: KnowledgeGraph, g) -> None:
        async with kg.query(f"SELECT ?s WHERE {{ ?s <{p}> 99 }}", over=[g]) as rows:
            assert [r async for r in rows] == []
        assert rows.trailer is not None
        assert rows.trailer.row_count == 0

    async def test_iterating_without_async_with_works_and_closes(self, kg: KnowledgeGraph, g) -> None:
        rows = kg.query(f"SELECT ?s WHERE {{ ?s <{p}> ?o }}", over=[g])
        assert len([r async for r in rows]) == 3
        assert rows.trailer is not None
        assert [r async for r in rows] == []

    async def test_union_of_several_graphs(self, kg: KnowledgeGraph, g) -> None:
        other = kg.personal("other")
        await other.patch(Patch().add(a, q, "elsewhere"), create=SchemaMode.OPEN)
        got = await collect(kg.query(f"SELECT ?o WHERE {{ <{a}> <{q}> ?o }}", over=[g, other]))
        assert got == [{"o": Literal("elsewhere")}]
        assert len(await collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[g, other]))) == 5

    async def test_past_version(self, kg: KnowledgeGraph, g) -> None:
        await g.patch(Patch().add(a, p, 99))
        sparql = f"SELECT ?o WHERE {{ <{a}> <{p}> ?o }}"
        assert len(await collect(kg.query(sparql, over=[g]))) == 3
        async with kg.query(sparql, over=[g.at(1)]) as rows:
            assert len([r async for r in rows]) == 2
            assert rows.header is not None
            assert rows.header.graphs_read[0].past_version


class TestBindings:
    async def test_python_values_are_bound_as_typed_literals(self, kg: KnowledgeGraph, g) -> None:
        got = await collect(kg.query(f"SELECT ?s ?n WHERE {{ ?s <{p}> ?n }}", over=[g], bindings={"n": 3}))
        assert got == [{"s": b, "n": Literal(3)}]
        got = await collect(kg.query(f"SELECT ?s ?n WHERE {{ ?s <{q}> ?n }}", over=[g], bindings={"n": "x"}))
        assert got == [{"s": b, "n": Literal("x")}]

    async def test_a_str_is_a_literal_not_an_iri(self, kg: KnowledgeGraph, g) -> None:
        sparql = f"SELECT ?s ?v WHERE {{ ?s <{p}> ?o }} ORDER BY ?s"
        got = await collect(kg.query(sparql, over=[g], bindings={"v": str(a)}))
        assert [r["v"] for r in got] == [Literal(str(a))] * 3

    async def test_iri_binding(self, kg: KnowledgeGraph, g) -> None:
        got = await collect(kg.query(f"SELECT ?s ?o WHERE {{ ?s <{p}> ?o }} ORDER BY ?o", over=[g], bindings={"s": b}))
        assert got == [{"s": b, "o": Literal(3)}]

    async def test_a_bound_value_is_never_interpolated(self, kg: KnowledgeGraph, g) -> None:
        hostile = '" } UNION { ?s ?p ?o } #'
        got = await collect(kg.query(f"SELECT ?s ?v WHERE {{ ?s <{q}> ?v }}", over=[g], bindings={"v": hostile}))
        assert got == []


class TestDatasets:
    async def test_selection_by_scope_and_prefix(self, kg: KnowledgeGraph, g) -> None:
        await kg.personal("g2").patch(Patch().add(a, q, "two"), create=SchemaMode.OPEN)
        await kg.organization("org").patch(Patch().add(a, q, "org"), create=SchemaMode.OPEN)
        sparql = f"SELECT ?o WHERE {{ <{a}> <{q}> ?o }} ORDER BY ?o"
        mine = GraphSelection(scopes=(Scope.USERS,))
        assert [r["o"].lexical for r in await collect(kg.query(sparql, over=mine))] == ["two"]  # type: ignore[union-attr]
        both = GraphSelection(scopes=(Scope.USERS, Scope.ORGANIZATIONS))
        assert [r["o"].lexical for r in await collect(kg.query(sparql, over=both))] == ["org", "two"]  # type: ignore[union-attr]
        prefixed = GraphSelection(scopes=(Scope.USERS,), prefix="g2")
        assert len(await collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=prefixed))) == 1

    async def test_selection_by_graph_uid(self, kg: KnowledgeGraph, g) -> None:
        info = [i async for i in kg.graphs()][0]
        await kg.personal("g2").patch(Patch().add(a, q, "two"), create=SchemaMode.OPEN)
        only = GraphSelection(scopes=(Scope.USERS,), graph_uids=(info.graph_uid,))
        assert len(await collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=only))) == 4

    async def test_selection_reads_graphs_shared_with_the_caller(self, kg: KnowledgeGraph, kg_bob: KnowledgeGraph) -> None:
        shared = kg.organization("shared")
        await shared.patch(Patch().add(a, q, "hello"), create=SchemaMode.OPEN)
        await shared.acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)])
        got = await collect(kg_bob.query("SELECT ?o WHERE { ?s ?p ?o }", over=GraphSelection(scopes=(Scope.ORGANIZATIONS,))))
        assert got == [{"o": Literal("hello")}]

    def test_a_selection_needs_a_scope(self) -> None:
        with pytest.raises(ValueError, match="at least one scope"):
            GraphSelection(scopes=())

    async def test_a_dataset_over_the_cap_is_refused(self, harness, kind) -> None:
        from agentic_mesh_protocol.graph.v1 import graph_messages_pb2  # noqa: PLC0415

        from digitalkin.services.graph import DefaultGraph  # noqa: PLC0415

        port = await harness.caller("carol", limits=graph_messages_pb2.GraphLimits(max_dataset_graphs=2))
        kg = KnowledgeGraph(port)
        for name in ("x1", "x2", "x3"):
            await kg.personal(name).create()
        with pytest.raises(DatasetTooLargeError):
            await collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=GraphSelection(scopes=(Scope.USERS,))))
        assert DefaultGraph


class TestPagination:
    sparql = f"SELECT ?o WHERE {{ <{a}> <{p}> ?o }} ORDER BY ?o"

    async def test_pages_are_followed_with_an_order_by(self, kg: KnowledgeGraph, many, monkeypatch) -> None:
        spy = Spy(kg.port, monkeypatch)
        got = await collect(kg.query(self.sparql, over=[many], page_size=3))
        assert [r["o"].value for r in got] == list(range(7))  # type: ignore[union-attr]
        assert len(spy.requests) == 3
        assert [r.max_rows for r in spy.requests] == [3, 3, 3]
        assert [r.HasField("page_token") for r in spy.requests] == [False, True, True]

    async def test_totals_are_summed_over_pages(self, kg: KnowledgeGraph, many) -> None:
        async with kg.query(self.sparql, over=[many], page_size=3) as rows:
            assert [r async for r in rows]
        assert rows.trailer is not None
        assert rows.trailer.row_count == 7
        assert rows.trailer.truncated is False
        assert rows.header is not None
        assert rows.header.variables == ("o",)

    async def test_max_rows_caps_the_total_across_pages(self, kg: KnowledgeGraph, many, monkeypatch) -> None:
        spy = Spy(kg.port, monkeypatch)
        async with kg.query(self.sparql, over=[many], page_size=2, max_rows=5) as rows:
            got = [r async for r in rows]
        assert [r["o"].value for r in got] == [0, 1, 2, 3, 4]  # type: ignore[union-attr]
        assert [r.max_rows for r in spy.requests] == [2, 2, 1]
        assert rows.truncated
        assert rows.trailer is not None
        assert (rows.trailer.row_count, rows.trailer.truncated_by) == (5, TruncationReason.MAX_ROWS)

    async def test_max_rows_equal_to_the_result_is_not_truncated(self, kg: KnowledgeGraph, many) -> None:
        async with kg.query(self.sparql, over=[many], max_rows=7) as rows:
            assert len([r async for r in rows]) == 7
        assert not rows.truncated

    async def test_without_an_order_by_the_server_cannot_continue(self, kg: KnowledgeGraph, many, monkeypatch) -> None:
        spy = Spy(kg.port, monkeypatch)
        async with kg.query(f"SELECT ?o WHERE {{ <{a}> <{p}> ?o }}", over=[many], page_size=3) as rows:
            got = [r async for r in rows]
        assert len(got) == 3
        assert rows.truncated
        assert len(spy.requests) == 1

    async def test_pages_see_one_version_of_the_data(self, kg: KnowledgeGraph, many) -> None:
        got = []
        async with kg.query(self.sparql, over=[many], page_size=2) as rows:
            async for row in rows:
                got.append(row["o"].value)  # type: ignore[union-attr]
                if len(got) == 1:
                    await many.patch(Patch().add(a, p, 100))
        assert got == list(range(7))

    async def test_each_page_call_is_closed(self, kg: KnowledgeGraph, many, monkeypatch) -> None:
        opened, closed = [], []
        original = kg.port.query

        def wrapper(request):
            async def gen():
                opened.append(1)
                try:
                    async for frame in original(request):
                        yield frame
                finally:
                    closed.append(1)

            return gen()

        monkeypatch.setattr(kg.port, "query", wrapper)
        await collect(kg.query(self.sparql, over=[many], page_size=3))
        assert len(opened) == len(closed) == 3


class TestSinglePage:
    sparql = f"SELECT ?o WHERE {{ <{a}> <{p}> ?o }} ORDER BY ?o"

    async def test_follow_false_reads_one_page_and_hands_back_the_cursor(self, kg: KnowledgeGraph, many) -> None:
        async with kg.query(self.sparql, over=[many], max_rows=3, page_size=3, follow=False) as rows:
            first = [r["o"].value async for r in rows]  # type: ignore[union-attr]
        assert first == [0, 1, 2]
        assert rows.trailer is not None
        token = rows.trailer.next_page_token
        assert token
        async with kg.query(
            self.sparql, over=[many], max_rows=3, page_size=3, follow=False, page_token=token
        ) as rows:
            second = [r["o"].value async for r in rows]  # type: ignore[union-attr]
        assert second == [3, 4, 5]

    async def test_the_last_page_has_no_cursor(self, kg: KnowledgeGraph, many) -> None:
        async with kg.query(self.sparql, over=[many], max_rows=10, follow=False) as rows:
            assert len([r async for r in rows]) == 7
        assert rows.trailer is not None
        assert rows.trailer.next_page_token is None

    async def test_check_only_gives_the_header_and_no_row(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        spy = Spy(kg.port, monkeypatch)
        async with kg.query(f"SELECT ?s ?o WHERE {{ ?s <{p}> ?o }}", over=[g], check_only=True) as rows:
            assert [r async for r in rows] == []
        assert rows.header is not None
        assert (rows.header.form, rows.header.variables) == (QueryForm.SELECT, ("s", "o"))
        assert spy.requests[0].check_only

    async def test_check_only_refuses_a_bad_query(self, kg: KnowledgeGraph, g) -> None:
        with pytest.raises(QueryRefusedError):
            async with kg.query("SELEKT nonsense", over=[g], check_only=True):
                pytest.fail("the block must not run")

    async def test_the_construct_format_is_chosen(self, kg: KnowledgeGraph, g) -> None:
        async with kg.query(
            "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }", over=[g], construct_format=RdfFormat.N_TRIPLES, follow=False
        ) as rows:
            async for _ in rows:
                pass
        assert len(rows.document.decode().strip().splitlines()) == 4


class TestDocumentIsBounded:
    @staticmethod
    def frames(chunks: list[bytes]):
        async def gen():
            yield graph_dto_pb2.QueryResponse(header=graph_dto_pb2.QueryHeader(form=graph_enums_pb2.CONSTRUCT))
            for chunk in chunks:
                yield graph_dto_pb2.QueryResponse(chunk=graph_messages_pb2.DataChunk(data=chunk))
            yield graph_dto_pb2.QueryResponse(trailer=graph_dto_pb2.QueryTrailer())

        return gen()

    async def test_a_document_over_the_cap_is_refused_while_it_streams(self) -> None:
        stream = QueryStream(
            lambda _token, _limit: self.frames([b"x" * 10, b"y" * 10]),
            max_rows=None,
            page_size=None,
            follow=False,
            max_document_bytes=15,
        )
        with pytest.raises(QueryRefusedError, match="QUERY_RESULT_TOO_LARGE"):
            async with stream as rows:
                async for _ in rows:
                    pass

    async def test_a_document_under_the_cap_is_kept(self) -> None:
        stream = QueryStream(
            lambda _token, _limit: self.frames([b"x" * 10, b"y" * 5]),
            max_rows=None,
            page_size=None,
            follow=False,
            max_document_bytes=15,
        )
        async with stream as rows:
            async for _ in rows:
                pass
        assert stream.document == b"x" * 10 + b"y" * 5

    async def test_construct_defaults_to_a_cap(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        spy = Spy(kg.port, monkeypatch)
        await kg.construct("CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }", over=[g])
        assert spy.requests[0].max_bytes == 4_194_304


class TestAskAndConstruct:
    async def test_ask(self, kg: KnowledgeGraph, g) -> None:
        assert await kg.ask(f"ASK {{ <{a}> <{p}> 1 }}", over=[g]) is True
        assert await kg.ask(f"ASK {{ <{a}> <{p}> 42 }}", over=[g]) is False
        assert await kg.ask(f"ASK {{ <{a}> <{p}> ?n }}", over=[g], bindings={"n": 2}) is True

    async def test_ask_needs_an_ask(self, kg: KnowledgeGraph, g) -> None:
        with pytest.raises(GraphInvalidRequestError, match="ASK"):
            await kg.ask("SELECT ?s WHERE { ?s ?p ?o }", over=[g])

    async def test_construct(self, kg: KnowledgeGraph, g) -> None:
        document = await kg.construct(
            f"CONSTRUCT {{ ?s <{p}> ?o }} WHERE {{ ?s <{p}> ?o }}", over=[g], format=RdfFormat.N_TRIPLES
        )
        lines = sorted(document.decode().strip().splitlines())
        assert len(lines) == 3
        assert lines[0].startswith(f"<{a}> <{p}> ")

    async def test_construct_round_trips_into_a_graph(self, kg: KnowledgeGraph, g) -> None:
        document = await kg.construct("CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }", over=[g], format=RdfFormat.TURTLE)
        copy = kg.personal("copy")
        await copy.load(document, format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        assert (await copy.get()).graph.triple_count == 4  # type: ignore[union-attr]

    async def test_a_result_over_max_bytes_is_refused(self, kg: KnowledgeGraph, g) -> None:
        with pytest.raises(QueryRefusedError, match="QUERY_RESULT_TOO_LARGE"):
            await kg.construct("CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }", over=[g], max_bytes=1)


class TestRefusals:
    async def test_syntax_error_raises_on_entry(self, kg: KnowledgeGraph, g) -> None:
        with pytest.raises(QueryRefusedError, match="QUERY_SYNTAX"):
            async with kg.query("SELEKT nonsense", over=[g]):
                pytest.fail("the block must not run")

    async def test_from_is_refused(self, kg: KnowledgeGraph, g) -> None:
        with pytest.raises(QueryRefusedError):
            await collect(kg.query("SELECT ?s FROM <urn:x> WHERE { ?s ?p ?o }", over=[g]))

    async def test_an_absent_graph(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError):
            await collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[kg.personal("nope")]))

    async def test_another_users_graph_looks_absent(self, g, kg_bob: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError):
            await collect(kg_bob.query("SELECT ?s WHERE { ?s ?p ?o }", over=[kg_bob.personal("g")]))

    async def test_an_empty_dataset_is_refused(self, kg: KnowledgeGraph, kind: str) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[]))

    async def test_a_timeout_reaches_the_server_in_milliseconds(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        spy = Spy(kg.port, monkeypatch)
        await collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[g], timeout=2.5, max_bytes=2048))
        assert (spy.requests[0].timeout_ms, spy.requests[0].max_bytes) == (2500, 2048)
