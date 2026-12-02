"""Ontologies, gate sets and named queries: pin, register, list across pages, run."""

import pytest
from tests.services.graph.client.conftest import EX, Iri
from tests.services.graph.contract.builders import ONTOLOGY, Req

from digitalkin.services.graph import DefinitionInvalidError, GraphInvalidRequestError, GraphServiceError, OntologyError
from digitalkin.services.graph.client import (
    GateDefinition,
    GatePassRule,
    GateSeverity,
    GateStage,
    GraphSelection,
    KnowledgeGraph,
    Literal,
    NamedQuery,
    Patch,
    QueryParameter,
    QueryParameterKind,
    RdfFormat,
    SchemaMode,
    Scope,
)

a, p = Iri.of("a"), Iri.of("p")


class Counting:
    """Record the (offset, limit) of every call of one paged RPC."""

    def __init__(self, port, name: str, monkeypatch) -> None:
        self.calls: list[tuple[int, int]] = []
        original = getattr(port, name)

        async def spy(request):
            self.calls.append((request.pagination.offset, request.pagination.limit))
            return await original(request)

        monkeypatch.setattr(port, name, spy)


class TestOntologies:
    async def test_pin_then_get(self, kg: KnowledgeGraph) -> None:
        sha = Req.sha()
        pinned = await kg.ontologies.pin(ONTOLOGY, format=RdfFormat.N_TRIPLES, expected_sha256=sha)
        assert pinned.already_pinned is False
        assert pinned.ontology.sha256 == sha
        assert pinned.ontology.triple_count == 1
        assert pinned.ontology.pinned_at is not None
        again = await kg.ontologies.pin(ONTOLOGY.decode(), format=RdfFormat.N_TRIPLES, expected_sha256=sha)
        assert again.already_pinned is True
        got = await kg.ontologies.get(sha)
        assert (got.ref, got.content) == (pinned.ontology, b"")
        with_content = await kg.ontologies.get(sha, content=True, format=RdfFormat.N_TRIPLES)
        assert b"owl#Class" in with_content.content

    async def test_the_hash_is_computed_when_omitted(self, kg: KnowledgeGraph) -> None:
        pinned = await kg.ontologies.pin(ONTOLOGY, format=RdfFormat.N_TRIPLES)
        assert pinned.ontology.sha256 == Req.sha()
        turtle = f"<{EX}Thing> a <http://www.w3.org/2002/07/owl#Class> ."
        assert (await kg.ontologies.pin(turtle, format=RdfFormat.TURTLE)).already_pinned is True

    async def test_an_unhashable_format_needs_the_hash(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphInvalidRequestError, match="expected_sha256"):
            await kg.ontologies.pin(b"{}", format=RdfFormat.JSON_LD)

    async def test_a_document_that_does_not_parse_is_an_invalid_request(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphInvalidRequestError, match="does not parse"):
            await kg.ontologies.pin(b"<a> <b>", format=RdfFormat.N_TRIPLES)

    async def test_a_wrong_hash_is_refused(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(OntologyError, match="ONTOLOGY_MISMATCH"):
            await kg.ontologies.pin(ONTOLOGY, format=RdfFormat.N_TRIPLES, expected_sha256="0" * 64)

    async def test_an_unpinned_ontology(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(OntologyError, match="ONTOLOGY_NOT_PINNED"):
            await kg.ontologies.get("1" * 64)

    async def test_a_broken_document_is_refused(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphServiceError, match="RDF_PARSE"):
            await kg.ontologies.pin(b"nonsense", format=RdfFormat.TURTLE, expected_sha256="2" * 64)


class TestGates:
    @staticmethod
    def gate(name: str, **kw) -> GateDefinition:
        return GateDefinition(
            gate_id=name.upper(),
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}{name}> ?o }} }}",
            pass_when=GatePassRule.EMPTY,
            severity=GateSeverity.BLOCKING,
            stages=(GateStage.STAGE_EDIT,),
            **kw,
        )

    async def test_register_and_list_across_pages(self, kg: KnowledgeGraph, monkeypatch) -> None:
        registered = await kg.gates.register([self.gate(f"g{i}", description=f"gate {i}") for i in range(5)])
        assert registered.gate_set_sha256
        counting = Counting(kg.port, "list_gates", monkeypatch)
        gates = [g async for g in kg.gates.list(builtins=False, gate_set_sha256=registered.gate_set_sha256, page_size=2)]
        assert [g.gate_id for g in gates] == [f"G{i}" for i in range(5)]
        assert counting.calls == [(0, 2), (2, 2), (4, 2)]
        assert gates[0].pass_when == GatePassRule.EMPTY
        assert gates[0].stages == (GateStage.STAGE_EDIT,)
        assert gates[0].description == "gate 0"
        assert not gates[0].builtin

    async def test_the_gates_a_graph_enforces(self, kg: KnowledgeGraph) -> None:
        registered = await kg.gates.register([self.gate("g1")])
        handle = kg.personal("bound")
        await handle.create(gate_set_sha256=registered.gate_set_sha256)
        enforced = [g.gate_id async for g in kg.gates.list(builtins=False, graph=handle)]
        assert enforced == ["G1"]

    async def test_the_same_gates_give_the_same_set(self, kg: KnowledgeGraph) -> None:
        one = await kg.gates.register([self.gate("g1")])
        two = await kg.gates.register([self.gate("g1")])
        assert one.gate_set_sha256 == two.gate_set_sha256

    async def test_an_invalid_gate_is_refused(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(DefinitionInvalidError):
            await kg.gates.register([GateDefinition(gate_id="BAD", sparql="not sparql", pass_when=GatePassRule.EMPTY)])

    async def test_list_filters_reach_the_server(self, kg: KnowledgeGraph, monkeypatch) -> None:
        seen = []
        original = kg.port.list_gates

        async def spy(request):
            seen.append(request)
            return await original(request)

        monkeypatch.setattr(kg.port, "list_gates", spy)
        [g async for g in kg.gates.list(builtins=False, stage=GateStage.STAGE_AUDIT, schema_mode=SchemaMode.OPEN)]
        assert (seen[0].include_builtins, seen[0].stage, seen[0].schema_mode) == (False, 4, 2)


class TestNamedQueries:
    @staticmethod
    def query(name: str) -> NamedQuery:
        return NamedQuery(
            query_id=name,
            sparql=f"SELECT ?s ?o WHERE {{ ?s <{p}> ?o }} ORDER BY ?o",
            parameters=(QueryParameter(name="o", kind=QueryParameterKind.PARAMETER_TERM),),
            description=f"query {name}",
        )

    @pytest.fixture
    async def data(self, kg: KnowledgeGraph):
        handle = kg.personal("g")
        await handle.patch(Patch().add(a, p, 1).add(a, p, 2).add(Iri.of("b"), p, 2), create=SchemaMode.OPEN)
        return handle

    async def test_register_list_get(self, kg: KnowledgeGraph, monkeypatch) -> None:
        registered = await kg.queries.register([self.query(f"q{i}") for i in range(5)])
        assert len(registered.queries) == 5
        counting = Counting(kg.port, "get_query_set", monkeypatch)
        listed = [q async for q in kg.queries.list(registered.query_set_sha256, page_size=2)]
        assert [q.query_id for q in listed] == [f"q{i}" for i in range(5)]
        assert counting.calls == [(0, 2), (2, 2), (4, 2)]
        assert listed[0].parameters[0].kind == QueryParameterKind.PARAMETER_TERM
        got = await kg.queries.get(registered.query_set_sha256, "q3")
        assert got is not None
        assert got.description == "query q3"
        assert await kg.queries.get(registered.query_set_sha256, "absent") is None

    async def test_an_unknown_set_has_no_query(self, kg: KnowledgeGraph) -> None:
        assert await kg.queries.get("a" * 64, "q") is None

    async def test_run_binds_parameters(self, kg: KnowledgeGraph, data) -> None:
        registered = await kg.queries.register([self.query("by_o")])
        async with kg.queries.run(registered.query_set_sha256, "by_o", over=[data], parameters={"o": 2}) as rows:
            got = [r async for r in rows]
        assert sorted(str(r["s"]) for r in got) == [str(a), str(Iri.of("b"))]
        assert {r["o"] for r in got} == {Literal(2)}
        assert rows.header is not None
        assert rows.trailer is not None
        assert rows.trailer.row_count == 2

    async def test_run_follows_pages_and_caps(self, kg: KnowledgeGraph, data, monkeypatch) -> None:
        registered = await kg.queries.register([self.query("all")])
        sent = []
        original = kg.port.run_named_query

        def spy(request):
            sent.append(request)
            return original(request)

        monkeypatch.setattr(kg.port, "run_named_query", spy)
        async with kg.queries.run(registered.query_set_sha256, "all", over=[data], page_size=2) as rows:
            assert len([r async for r in rows]) == 3
        assert [r.HasField("page_token") for r in sent] == [False, True]
        async with kg.queries.run(registered.query_set_sha256, "all", over=[data], max_rows=1) as rows:
            assert len([r async for r in rows]) == 1
        assert rows.truncated

    async def test_run_over_a_selection(self, kg: KnowledgeGraph, data) -> None:
        registered = await kg.queries.register([self.query("all")])
        over = GraphSelection(scopes=(Scope.USERS,))
        async with kg.queries.run(registered.query_set_sha256, "all", over=over) as rows:
            assert len([r async for r in rows]) == 3

    async def test_an_unknown_query(self, kg: KnowledgeGraph, data) -> None:
        registered = await kg.queries.register([self.query("all")])
        with pytest.raises(GraphServiceError, match="NAMED_QUERY_NOT_FOUND"):
            async with kg.queries.run(registered.query_set_sha256, "nope", over=[data]):
                pass
