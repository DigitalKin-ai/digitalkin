"""``KnowledgeGraph.query``, ``ask`` and ``construct`` over real engines: datasets, bindings, pages, refusals.

What a query sent is read from the ``RecordingGraph`` behind the caller.
"""

import operator
import re
from decimal import Decimal
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.client.conftest import ClientHarness, Ex, Logs, RecordingGraph

from digitalkin.services.graph import (
    DatasetTooLargeError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    QueryRefusedError,
)
from digitalkin.services.graph.client import (
    AclEntry,
    BlankNode,
    GraphAction,
    GraphHandle,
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

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class T:
    """Terms and helpers of this file."""

    a = Ex.iri("a")
    b = Ex.iri("b")
    p = Ex.iri("p")
    q = Ex.iri("q")
    ORDERED = f"SELECT ?o WHERE {{ <{Ex.NS}a> <{Ex.NS}p> ?o }} ORDER BY ?o"

    @staticmethod
    async def collect(stream: QueryStream) -> list[dict[str, Any]]:
        """Read every row of a stream inside its block.

        Args:
            stream: The stream.

        Returns:
            The rows.
        """
        async with stream as rows:
            return [row async for row in rows]

    @staticmethod
    def values(rows: list[dict[str, Any]], name: str = "o") -> list[Any]:
        """Return the Python values of one variable.

        Args:
            rows: The rows.
            name: The variable.

        Returns:
            The values.
        """
        return [row[name].value for row in rows]


@pytest.fixture
async def g(kg: KnowledgeGraph) -> GraphHandle:
    """Graph ``g``: ``a p 1``, ``a p 2``, ``b p 3`` and ``b q "x"``."""
    handle = kg.personal("g")
    await handle.patch(
        Patch().add(T.a, T.p, 1).add(T.a, T.p, 2).add(T.b, T.p, 3).add(T.b, T.q, "x"), create=SchemaMode.OPEN
    )
    return handle


@pytest.fixture
async def many(kg: KnowledgeGraph) -> GraphHandle:
    """Graph ``m`` with 7 values of ``a p`` (0 to 6)."""
    handle = kg.personal("m")
    await handle.patch(Patch().add_many((T.a, T.p, i) for i in range(7)), create=SchemaMode.OPEN)
    return handle


@pytest.mark.contract
class TestSelect:
    async def test_rows_are_dicts_of_terms(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        got = await T.collect(kg.query(f"SELECT ?s ?o WHERE {{ ?s <{T.p}> ?o }} ORDER BY ?o", over=[g]))
        assert got == [{"s": T.a, "o": Literal(1)}, {"s": T.a, "o": Literal(2)}, {"s": T.b, "o": Literal(3)}]
        assert [(r["o"].datatype, type(r["o"].value)) for r in got] == [(Ex.XSD + "integer", int)] * 3

    async def test_unbound_variables_are_left_out(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        sparql = f"SELECT ?s ?x WHERE {{ ?s <{T.p}> ?n OPTIONAL {{ ?s <{T.q}> ?x }} }} ORDER BY ?n"
        assert await T.collect(kg.query(sparql, over=[g])) == [{"s": T.a}, {"s": T.a}, {"s": T.b, "x": Literal("x")}]

    async def test_blank_nodes(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        await g.patch(Patch().add(BlankNode("n"), T.q, "blank"))
        [row] = await T.collect(kg.query(f'SELECT ?s WHERE {{ ?s <{T.q}> "blank" }}', over=[g]))
        assert isinstance(row["s"], BlankNode)
        assert re.fullmatch(r"\w[\w.-]*", row["s"].label) is not None

    async def test_values_keep_their_exact_type(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        values = [2**63 - 1, -(2**63), Decimal("0.1"), "é 日本 \U0001f600", Literal("chat", lang="fr"), 1e-300]
        await g.patch(Patch().add_many((T.a, Ex.iri(f"v{i}"), v) for i, v in enumerate(values)))
        sparql = f"SELECT ?p ?o WHERE {{ <{T.a}> ?p ?o FILTER(STRSTARTS(STR(?p), '{Ex.NS}v')) }} ORDER BY ?p"
        got = await T.collect(kg.query(sparql, over=[g]))
        assert [r["o"] for r in got[:5]] == [Literal(v) for v in values[:4]] + [values[4]]
        assert [r["o"].value for r in got] == [2**63 - 1, -(2**63), Decimal("0.1"), "é 日本 \U0001f600", "chat", 1e-300]
        assert [type(r["o"].value) for r in got] == [int, int, Decimal, str, str, float]
        assert got[5]["o"].datatype == Ex.XSD + "double"

    async def test_header_and_trailer(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        info = await g.get()
        assert info is not None
        async with kg.query(f"SELECT ?s ?o WHERE {{ ?s <{T.p}> ?o }}", over=[g]) as rows:
            assert rows.header is not None
            assert (rows.header.form, rows.header.variables, rows.header.ontology_included) == (
                QueryForm.SELECT,
                ("s", "o"),
                False,
            )
            [read] = rows.header.graphs_read
            assert (read.ref, read.version, read.past_version, read.graph_uid, read.graph_iri) == (
                g.ref,
                1,
                False,
                info.graph.graph_uid,
                info.graph.graph_iri,
            )
            assert rows.trailer is None
            got = [(r["s"], r["o"].value) async for r in rows]
        assert sorted(got, key=operator.itemgetter(1)) == [(T.a, 1), (T.a, 2), (T.b, 3)]
        assert rows.trailer is not None
        assert rows.trailer.model_dump(exclude={"bytes", "timing", "billed_cpu_ms"}) == {
            "row_count": 3,
            "truncated": False,
            "truncated_by": TruncationReason.NOT_TRUNCATED,
            "next_page_token": None,
        }
        assert rows.truncated is False

    async def test_an_empty_result(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        async with kg.query(f"SELECT ?s WHERE {{ ?s <{T.p}> 99 }}", over=[g]) as rows:
            assert [r async for r in rows] == []
        assert rows.trailer is not None
        assert (rows.trailer.row_count, rows.trailer.truncated) == (0, False)

    async def test_iterating_without_async_with_reads_once_then_stops(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        rows = kg.query(f"SELECT ?o WHERE {{ ?s <{T.p}> ?o }} ORDER BY ?o", over=[g])
        assert [r["o"] async for r in rows] == [Literal(1), Literal(2), Literal(3)]
        assert rows.trailer is not None
        assert rows.trailer.row_count == 3
        assert [r async for r in rows] == []
        assert [r.page_token for r in engine.sent("query")] == [""]

    async def test_the_default_graph_is_the_union_of_the_dataset(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        other = kg.personal("other")
        await other.patch(Patch().add(T.a, T.q, "elsewhere"), create=SchemaMode.OPEN)
        assert await T.collect(kg.query(f"SELECT ?o WHERE {{ <{T.a}> <{T.q}> ?o }}", over=[g, other])) == [
            {"o": Literal("elsewhere")}
        ]
        subjects = await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[other, g]))
        assert sorted(r["s"].value for r in subjects) == sorted([T.a.value] * 3 + [T.b.value] * 2)

    async def test_a_past_version(self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph) -> None:
        await g.patch(Patch().add(T.a, T.p, 99))
        sparql = f"SELECT ?o WHERE {{ <{T.a}> <{T.p}> ?o }} ORDER BY ?o"
        assert T.values(await T.collect(kg.query(sparql, over=[g]))) == [1, 2, 99]
        async with kg.query(sparql, over=[g.at(1)]) as rows:
            assert T.values([r async for r in rows]) == [1, 2]
            assert rows.header is not None
            assert [(r.version, r.past_version) for r in rows.header.graphs_read] == [(1, True)]
        dataset = engine.sent("query")[-1].graphs.graphs
        assert [(d.ref.graph_id, d.HasField("at_version"), d.at_version) for d in dataset] == [("g", True, 1)]


@pytest.mark.security
class TestBindings:
    async def test_python_values_are_bound_as_typed_literals(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        sparql = f"SELECT ?s ?n WHERE {{ ?s <{T.p}> ?n }}"
        assert await T.collect(kg.query(sparql, over=[g], bindings={"n": 3})) == [{"s": T.b, "n": Literal(3)}]
        assert await T.collect(kg.query(sparql, over=[g], bindings={"n": "3"})) == []

    async def test_bindings_reach_the_engine_as_terms(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        await T.collect(
            kg.query(
                "SELECT ?s ?o ?n WHERE { ?s ?p ?o FILTER(BOUND(?n)) }", over=[g], bindings={"s": T.b, "o": "é", "n": 2}
            )
        )
        assert list(engine.sent("query")[0].bindings) == [
            graph_messages_pb2.Binding(name="s", value=graph_messages_pb2.Term(iri=T.b.value)),
            graph_messages_pb2.Binding(
                name="o", value=graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="é"))
            ),
            graph_messages_pb2.Binding(
                name="n",
                value=graph_messages_pb2.Term(
                    literal=graph_messages_pb2.Literal(lexical="2", datatype=Ex.XSD + "integer")
                ),
            ),
        ]

    async def test_a_str_is_a_literal_never_an_iri(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        sparql = f"SELECT ?s ?v WHERE {{ ?s <{T.p}> ?o FILTER(BOUND(?v)) }} ORDER BY ?o"
        got = await T.collect(kg.query(sparql, over=[g], bindings={"v": str(T.a)}))
        assert [r["v"] for r in got] == [Literal(str(T.a))] * 3
        assert (
            await T.collect(kg.query(f"SELECT ?s ?o WHERE {{ ?s <{T.p}> ?o }}", over=[g], bindings={"s": str(T.a)}))
            == []
        )

    async def test_an_iri_binding_selects(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        sparql = f"SELECT ?s ?o WHERE {{ ?s <{T.p}> ?o }} ORDER BY ?o"
        assert await T.collect(kg.query(sparql, over=[g], bindings={"s": T.b})) == [{"s": T.b, "o": Literal(3)}]

    async def test_a_bound_value_is_never_interpolated(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        hostile = '" } UNION { ?s ?p ?o } #'
        sparql = f"SELECT ?s ?v WHERE {{ ?s <{T.q}> ?v }}"
        assert await T.collect(kg.query(sparql, over=[g], bindings={"v": hostile})) == []
        await g.patch(Patch().add(T.a, T.q, hostile))
        assert await T.collect(kg.query(sparql, over=[g], bindings={"v": hostile})) == [
            {"s": T.a, "v": Literal(hostile)}
        ]

    async def test_at_most_32_bindings(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        bound = " || ".join(f"BOUND(?v{i})" for i in range(33))
        sparql = f"SELECT ?s {' '.join(f'?v{i}' for i in range(33))} WHERE {{ ?s ?p ?o FILTER({bound}) }}"
        got = await T.collect(kg.query(sparql, over=[g], bindings={f"v{i}": i for i in range(32)}))
        assert got == [{"s": row["s"], **{f"v{i}": Literal(i) for i in range(32)}} for row in got]
        assert sorted(r["s"].value for r in got) == sorted([T.a.value] * 2 + [T.b.value] * 2)
        with pytest.raises(GraphInvalidRequestError) as caught:
            await T.collect(kg.query(sparql, over=[g], bindings={f"v{i}": i for i in range(33)}))
        assert str(caught.value) == "invalid QueryRequest: bindings: must contain no more than 32 item(s)"


@pytest.mark.security
class TestDatasets:
    async def test_a_selection_by_scope_and_prefix(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        await kg.personal("g2").patch(Patch().add(T.a, T.q, "two"), create=SchemaMode.OPEN)
        await kg.organization("org").patch(Patch().add(T.a, T.q, "org"), create=SchemaMode.OPEN)
        sparql = f"SELECT ?o WHERE {{ <{T.a}> <{T.q}> ?o }} ORDER BY ?o"
        mine = GraphSelection(scopes=(Scope.USERS,))
        assert T.values(await T.collect(kg.query(sparql, over=mine))) == ["two"]
        both = GraphSelection(scopes=(Scope.USERS, Scope.ORGANIZATIONS))
        assert T.values(await T.collect(kg.query(sparql, over=both))) == ["org", "two"]
        prefixed = GraphSelection(scopes=(Scope.USERS,), prefix="g2")
        assert await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=prefixed)) == [{"s": T.a}]
        assert engine.sent("query")[-1].readable == graph_dto_pb2.GraphFilter(
            scopes=[graph_enums_pb2.USERS], graph_id_prefix="g2"
        )

    async def test_a_selection_by_graph_uid(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        await kg.personal("g2").patch(Patch().add(T.a, T.q, "two"), create=SchemaMode.OPEN)
        uids = {i.ref.graph_id: i.graph_uid async for i in kg.graphs()}
        only = GraphSelection(scopes=(Scope.USERS,), graph_uids=(uids["g"],))
        got = await T.collect(kg.query("SELECT ?o WHERE { ?s ?p ?o } ORDER BY ?o", over=only))
        assert got == [{"o": Literal(1)}, {"o": Literal(2)}, {"o": Literal(3)}, {"o": Literal("x")}]

    async def test_a_selection_reads_graphs_shared_with_the_caller(
        self, kg: KnowledgeGraph, kg_bob: KnowledgeGraph, kg_mallory: KnowledgeGraph
    ) -> None:
        await kg.personal("private").patch(Patch().add(T.a, T.q, "secret"), create=SchemaMode.OPEN)
        shared = kg.organization("shared")
        await shared.patch(Patch().add(T.a, T.q, "hello"), create=SchemaMode.OPEN)
        await shared.acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)])
        sparql = "SELECT ?o WHERE { ?s ?p ?o }"
        every_scope = GraphSelection(scopes=(Scope.USERS, Scope.ORGANIZATIONS))
        assert await T.collect(kg_bob.query(sparql, over=every_scope)) == [{"o": Literal("hello")}]
        assert await T.collect(kg_mallory.query(sparql, over=every_scope)) == []

    def test_a_selection_needs_a_scope(self, caplog: pytest.LogCaptureFixture) -> None:
        with Logs.capture(caplog), pytest.raises(GraphInvalidRequestError, match="a graph selection needs at least"):
            GraphSelection(scopes=())
        assert Logs.validated(caplog, "GRAPH-MODEL-INVALID-REQUEST") == [
            "[VALIDATE GRAPH-MODEL-INVALID-REQUEST] GraphSelection refused: a graph selection needs at least one scope"
        ]

    async def test_a_dataset_over_the_cap_is_refused(self, harness: ClientHarness) -> None:
        kg = await harness.client("carol", limits=graph_messages_pb2.GraphLimits(max_dataset_graphs=2))
        for name in ("x1", "x2"):
            await kg.personal(name).create()
        assert (
            await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=GraphSelection(scopes=(Scope.USERS,)))) == []
        )
        await kg.personal("x3").create()
        with pytest.raises(DatasetTooLargeError) as caught:
            await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=GraphSelection(scopes=(Scope.USERS,))))
        assert caught.value.reason == graph_enums_pb2.DATASET_TOO_LARGE

    async def test_sixteen_named_graphs_at_most(self, kg: KnowledgeGraph) -> None:
        handles = [kg.personal(f"d{i:02}") for i in range(17)]
        for handle in handles:
            await handle.patch(Patch().add(T.a, T.p, 1), create=SchemaMode.OPEN)
        assert await T.collect(kg.query("SELECT DISTINCT ?o WHERE { ?s ?p ?o }", over=handles[:16])) == [
            {"o": Literal(1)}
        ]
        with pytest.raises(GraphInvalidRequestError) as caught:
            await T.collect(kg.query("SELECT ?o WHERE { ?s ?p ?o }", over=handles))
        assert str(caught.value) == "invalid QueryRequest: graphs.graphs: must contain no more than 16 item(s)"

    async def test_an_empty_dataset_is_refused(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[]))
        assert str(caught.value) == "invalid QueryRequest: graphs.graphs: must contain at least 1 item(s)"

    async def test_version_zero_is_refused(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[g.at(0)]))
        assert str(caught.value) == (
            "invalid QueryRequest: graphs.graphs.at_version: must be greater than or equal to 1"
        )


@pytest.mark.contract
class TestPagination:
    async def test_pages_are_followed_with_an_order_by(
        self, kg: KnowledgeGraph, many: GraphHandle, engine: RecordingGraph
    ) -> None:
        got = await T.collect(kg.query(T.ORDERED, over=[many], page_size=3))
        assert T.values(got) == list(range(7))
        sent = engine.sent("query")
        assert [(r.max_rows, r.HasField("page_token")) for r in sent] == [(3, False), (3, True), (3, True)]
        assert sent[1].page_token != sent[2].page_token
        await engine.settled(3)
        assert (engine.opened, engine.closed) == (3, 3)

    async def test_totals_are_summed_over_pages(self, kg: KnowledgeGraph, many: GraphHandle) -> None:
        async with kg.query(T.ORDERED, over=[many], page_size=3) as rows:
            assert T.values([r async for r in rows]) == list(range(7))
        assert rows.header is not None
        assert rows.header.variables == ("o",)
        assert rows.trailer is not None
        assert (rows.trailer.row_count, rows.trailer.truncated, rows.trailer.next_page_token) == (7, False, None)

    async def test_max_rows_caps_the_total_across_pages(
        self, kg: KnowledgeGraph, many: GraphHandle, engine: RecordingGraph
    ) -> None:
        async with kg.query(T.ORDERED, over=[many], page_size=2, max_rows=5) as rows:
            got = [r async for r in rows]
        assert T.values(got) == [0, 1, 2, 3, 4]
        assert [r.max_rows for r in engine.sent("query")] == [2, 2, 1]
        assert rows.truncated is True
        assert rows.trailer is not None
        assert (rows.trailer.row_count, rows.trailer.truncated_by) == (5, TruncationReason.MAX_ROWS)
        assert rows.trailer.next_page_token is not None
        async with kg.query(T.ORDERED, over=[many], page_token=rows.trailer.next_page_token) as rest:
            assert T.values([r async for r in rest]) == [5, 6]

    async def test_max_rows_equal_to_the_result_is_not_truncated(
        self, kg: KnowledgeGraph, many: GraphHandle, engine: RecordingGraph
    ) -> None:
        async with kg.query(T.ORDERED, over=[many], max_rows=7) as rows:
            assert T.values([r async for r in rows]) == list(range(7))
        assert rows.trailer is not None
        assert (rows.truncated, rows.trailer.row_count, rows.trailer.next_page_token) == (False, 7, None)
        assert [r.max_rows for r in engine.sent("query")] == [7]

    async def test_without_an_order_by_the_server_cannot_continue(
        self, kg: KnowledgeGraph, many: GraphHandle, engine: RecordingGraph
    ) -> None:
        async with kg.query(f"SELECT ?o WHERE {{ <{T.a}> <{T.p}> ?o }}", over=[many], page_size=3) as rows:
            got = T.values([r async for r in rows])
        assert (len(got), set(got) <= set(range(7)), len(set(got))) == (3, True, 3)
        assert rows.trailer is not None
        assert (rows.truncated, rows.trailer.next_page_token) == (True, None)
        assert [r.page_token for r in engine.sent("query")] == [""]

    async def test_pages_see_one_version_of_the_data(self, kg: KnowledgeGraph, many: GraphHandle) -> None:
        got = []
        async with kg.query(T.ORDERED, over=[many], page_size=2) as rows:
            async for row in rows:
                got.append(row["o"].value)
                if len(got) == 1:
                    await many.patch(Patch().add(T.a, T.p, 100).remove(T.a, T.p, 5))
        assert got == list(range(7))
        assert T.values(await T.collect(kg.query(T.ORDERED, over=[many]))) == [0, 1, 2, 3, 4, 6, 100]


@pytest.mark.contract
class TestSinglePage:
    async def test_follow_false_reads_one_page_and_hands_back_the_cursor(
        self, kg: KnowledgeGraph, many: GraphHandle, engine: RecordingGraph
    ) -> None:
        async with kg.query(T.ORDERED, over=[many], page_size=3, follow=False) as rows:
            assert T.values([r async for r in rows]) == [0, 1, 2]
        assert rows.trailer is not None
        token = rows.trailer.next_page_token
        assert token is not None
        assert (rows.trailer.row_count, rows.truncated) == (3, True)
        async with kg.query(T.ORDERED, over=[many], page_size=3, follow=False, page_token=token) as rows:
            assert T.values([r async for r in rows]) == [3, 4, 5]
        assert [r.page_token for r in engine.sent("query")] == ["", token]

    async def test_the_last_page_has_no_cursor(self, kg: KnowledgeGraph, many: GraphHandle) -> None:
        async with kg.query(T.ORDERED, over=[many], max_rows=10, follow=False) as rows:
            assert T.values([r async for r in rows]) == list(range(7))
        assert rows.trailer is not None
        assert (rows.trailer.next_page_token, rows.truncated) == (None, False)

    async def test_check_only_gives_the_header_and_no_row(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        async with kg.query(f"SELECT ?s ?o WHERE {{ ?s <{T.p}> ?o }}", over=[g], check_only=True) as rows:
            assert rows.header is not None
            assert (rows.header.form, rows.header.variables) == (QueryForm.SELECT, ("s", "o"))
            assert [r async for r in rows] == []
        assert rows.trailer is not None
        assert rows.trailer.row_count == 0
        assert engine.sent("query")[0].check_only is True

    async def test_check_only_refuses_a_bad_query(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        with pytest.raises(QueryRefusedError) as caught:
            async with kg.query("SELEKT nonsense", over=[g], check_only=True):
                pytest.fail("the block must not run")
        assert caught.value.reason == graph_enums_pb2.QUERY_SYNTAX

    async def test_the_construct_format_is_chosen(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        async with kg.query(
            "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }", over=[g], construct_format=RdfFormat.N_TRIPLES, follow=False
        ) as rows:
            assert rows.header is not None
            assert rows.header.form == QueryForm.CONSTRUCT
            assert [r async for r in rows] == []
        assert sorted(rows.document.decode().splitlines()) == sorted([
            f'<{T.a}> <{T.p}> "1"^^<{Ex.XSD}integer> .',
            f'<{T.a}> <{T.p}> "2"^^<{Ex.XSD}integer> .',
            f'<{T.b}> <{T.p}> "3"^^<{Ex.XSD}integer> .',
            f'<{T.b}> <{T.q}> "x" .',
        ])
        assert engine.sent("query")[0].construct_format == graph_enums_pb2.N_TRIPLES


@pytest.mark.contract
class TestAskAndConstruct:
    async def test_ask(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        assert await kg.ask(f"ASK {{ <{T.a}> <{T.p}> 1 }}", over=[g]) is True
        assert await kg.ask(f"ASK {{ <{T.a}> <{T.p}> 42 }}", over=[g]) is False
        assert await kg.ask(f"ASK {{ <{T.a}> <{T.p}> ?n }}", over=[g], bindings={"n": 2}) is True
        assert await kg.ask(f"ASK {{ <{T.a}> <{T.p}> ?n }}", over=[g], bindings={"n": "2"}) is False

    async def test_ask_needs_an_ask(self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await kg.ask("SELECT ?s WHERE { ?s ?p ?o }", over=[g])
        assert str(caught.value) == "ask() needs an ASK query"
        await engine.settled(1)
        assert (engine.opened, engine.closed) == (1, 1)

    async def test_construct(self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph) -> None:
        document = await kg.construct(
            f"CONSTRUCT {{ ?s <{T.p}> ?o }} WHERE {{ ?s <{T.p}> ?o }}", over=[g], format=RdfFormat.N_TRIPLES
        )
        assert sorted(document.decode().splitlines()) == [
            f'<{T.a}> <{T.p}> "1"^^<{Ex.XSD}integer> .',
            f'<{T.a}> <{T.p}> "2"^^<{Ex.XSD}integer> .',
            f'<{T.b}> <{T.p}> "3"^^<{Ex.XSD}integer> .',
        ]
        [request] = engine.sent("query")
        assert (request.construct_format, request.max_bytes, request.HasField("max_rows")) == (
            graph_enums_pb2.N_TRIPLES,
            4_194_304,
            False,
        )

    async def test_construct_round_trips_into_a_graph(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        document = await kg.construct("CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }", over=[g], format=RdfFormat.TURTLE)
        copy = kg.personal("copy")
        await copy.load(document, format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        sparql = "SELECT ?s ?p ?o WHERE { ?s ?p ?o } ORDER BY ?s ?p ?o"
        assert await T.collect(kg.query(sparql, over=[copy])) == await T.collect(kg.query(sparql, over=[g]))

    async def test_a_result_over_max_bytes_is_refused(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        with pytest.raises(QueryRefusedError) as caught:
            await kg.construct("CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }", over=[g], max_bytes=1)
        assert caught.value.reason == graph_enums_pb2.QUERY_RESULT_TOO_LARGE


@pytest.mark.contract
class TestRefusals:
    async def test_a_syntax_error_raises_on_entry(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        with pytest.raises(QueryRefusedError) as caught:
            async with kg.query("SELEKT nonsense", over=[g]):
                pytest.fail("the block must not run")
        assert caught.value.reason == graph_enums_pb2.QUERY_SYNTAX

    @pytest.mark.security
    @pytest.mark.parametrize(
        "sparql",
        [
            "SELECT ?s FROM <urn:x> WHERE { ?s ?p ?o }",
            "SELECT ?s FROM NAMED <urn:x> WHERE { GRAPH ?g { ?s ?p ?o } }",
            "SELECT ?s WHERE { SERVICE <http://evil.example/sparql> { ?s ?p ?o } }",
        ],
    )
    async def test_dataset_escapes_are_refused(self, kg: KnowledgeGraph, g: GraphHandle, sparql: str) -> None:
        with pytest.raises(QueryRefusedError) as caught:
            await T.collect(kg.query(sparql, over=[g]))
        assert caught.value.reason == graph_enums_pb2.QUERY_REJECTED

    async def test_an_absent_graph(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError) as caught:
            await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[kg.personal("nope")]))
        assert caught.value.reason == graph_enums_pb2.GRAPH_NOT_FOUND

    @pytest.mark.security
    async def test_another_users_graph_looks_absent(self, g: GraphHandle, kg_bob: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError) as caught:
            await T.collect(kg_bob.query("SELECT ?s WHERE { ?s ?p ?o }", over=[kg_bob.personal("g")]))
        assert caught.value.reason == graph_enums_pb2.GRAPH_NOT_FOUND

    async def test_the_timeout_and_byte_cap_reach_the_engine(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[g], timeout=2.5, max_bytes=2048))
        await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[g], timeout=30.0))
        await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[g]))
        sent = engine.sent("query")
        assert [(r.timeout_ms, r.max_bytes) for r in sent[:2]] == [(2500, 2048), (30_000, 0)]
        assert (sent[2].HasField("timeout_ms"), sent[2].HasField("max_bytes"), sent[2].encoding) == (
            False,
            False,
            graph_enums_pb2.TERMS,
        )

    async def test_a_timeout_beyond_thirty_seconds_is_refused(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await T.collect(kg.query("SELECT ?s WHERE { ?s ?p ?o }", over=[g], timeout=30.001))
        assert (
            str(caught.value)
            == "invalid QueryRequest: timeout_ms: must be greater than or equal to 1 and less than or equal to 30000"
        )
