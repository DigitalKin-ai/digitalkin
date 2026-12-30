"""Ontologies, gate sets and named queries over real engines: pin, register, list across pages, run.

What a call sent is read from the ``RecordingGraph`` behind the caller.
"""

import logging
import re

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.client.conftest import Ex, RecordingGraph

from digitalkin.services.graph import (
    DefinitionInvalidError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    OntologyError,
    QueryRefusedError,
    RdfDocumentError,
)
from digitalkin.services.graph.client import (
    GateDefinition,
    GatePassRule,
    GateScopeClass,
    GateSeverity,
    GateStage,
    GraphHandle,
    GraphSelection,
    KnowledgeGraph,
    Literal,
    NamedQuery,
    Patch,
    QueryForm,
    QueryParameter,
    QueryParameterKind,
    RdfFormat,
    SchemaMode,
    Scope,
    TruncationReason,
)

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class T:
    """Terms and definitions of this file."""

    a = Ex.iri("a")
    b = Ex.iri("b")
    c = Ex.iri("c")
    p = Ex.iri("p")
    BUILTINS = (
        "CARDINALITY",
        "CLOSED-VOCAB",
        "FUNCTIONAL",
        "IRI-NO-SLASH",
        "NON-EMPTY",
        "RANGE",
        "SCHEMA-DOMAIN",
        "SCHEMA-FROZEN",
    )

    @staticmethod
    def gate(name: str, **kw: object) -> GateDefinition:
        """A blocking edit gate that fails on any ``?s <name> ?o``."""
        return GateDefinition(
            gate_id=name.upper(),
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{Ex.NS}{name}> ?o }} }}",
            pass_when=GatePassRule.EMPTY,
            severity=GateSeverity.BLOCKING,
            stages=(GateStage.STAGE_EDIT,),
            **kw,
        )

    @staticmethod
    def query(name: str) -> NamedQuery:
        """A query over ``?s p ?o`` with ``o`` as a parameter."""
        return NamedQuery(
            query_id=name,
            sparql=f"SELECT ?s ?o WHERE {{ ?s <{T.p}> ?o }} ORDER BY ?s ?o",
            parameters=(QueryParameter(name="o", kind=QueryParameterKind.PARAMETER_TERM),),
            description=f"query {name} é",
        )


@pytest.mark.contract
class TestOntologies:
    async def test_pin_then_get(
        self, kg: KnowledgeGraph, engine: RecordingGraph, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        sha = Ex.sha(Ex.ONTOLOGY)
        pinned = await kg.ontologies.pin(Ex.ONTOLOGY, format=RdfFormat.N_TRIPLES, expected_sha256=sha)
        assert pinned.model_dump(exclude={"ontology": {"pinned_at"}}) == {
            "ontology": {
                "sha256": sha,
                "ontology_iri": f"urn:dk:onto:{sha}",
                "triple_count": 2,
                "organization_id": "organizations:acme-00000000",
            },
            "already_pinned": False,
        }
        assert pinned.ontology.pinned_at is not None
        assert [m for m in caplog.messages if m.startswith("[VALIDATE GRAPH-ONTO-IRI]")] == [
            f"[VALIDATE GRAPH-ONTO-IRI] ontology pinned as urn:dk:onto:{sha}"
        ]
        assert engine.sent("pin_ontology") == [
            graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=Ex.ONTOLOGY)
        ]
        got = await kg.ontologies.get(sha)
        assert (got.ref, got.content) == (pinned.ontology, b"")
        as_ntriples = await kg.ontologies.get(sha, content=True, format=RdfFormat.N_TRIPLES)
        assert as_ntriples.content == Ex.ONTOLOGY
        assert [(r.include_content, r.format) for r in engine.sent("get_ontology")] == [
            (False, graph_enums_pb2.RDF_FORMAT_UNSPECIFIED),
            (True, graph_enums_pb2.N_TRIPLES),
        ]

    async def test_a_second_pin_is_already_pinned(self, kg: KnowledgeGraph) -> None:
        first = await kg.ontologies.pin(Ex.ONTOLOGY, format=RdfFormat.N_TRIPLES)
        again = await kg.ontologies.pin(Ex.ONTOLOGY, format=RdfFormat.N_TRIPLES)
        assert (again.already_pinned, again.ontology) == (True, first.ontology)

    async def test_the_hash_is_computed_when_omitted(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        pinned = await kg.ontologies.pin(Ex.ONTOLOGY, format=RdfFormat.N_TRIPLES)
        assert pinned.ontology.sha256 == Ex.sha(Ex.ONTOLOGY)
        turtle = f"<{Ex.NS}Thing> a <http://www.w3.org/2002/07/owl#Class> .\n<{Ex.NS}knows> a <http://www.w3.org/2002/07/owl#ObjectProperty> ."
        again = await kg.ontologies.pin(turtle, format=RdfFormat.TURTLE)
        assert (again.already_pinned, again.ontology.sha256) == (True, pinned.ontology.sha256)
        assert [r.expected_sha256 for r in engine.sent("pin_ontology")] == [pinned.ontology.sha256] * 2

    async def test_an_unhashable_format_needs_the_hash(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await kg.ontologies.pin(b"{}", format=RdfFormat.JSON_LD)
        assert (
            str(caught.value) == "give expected_sha256: only Turtle and N-Triples ontologies are hashed by the client"
        )
        assert engine.sent("pin_ontology") == []

    async def test_a_document_that_does_not_parse_is_refused_before_sending(
        self, kg: KnowledgeGraph, engine: RecordingGraph
    ) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await kg.ontologies.pin(b"<a> <b>", format=RdfFormat.N_TRIPLES)
        assert str(caught.value).startswith("the ontology does not parse: ")
        assert isinstance(caught.value.__cause__, SyntaxError)
        assert engine.sent("pin_ontology") == []

    async def test_a_wrong_hash_is_refused(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(OntologyError) as caught:
            await kg.ontologies.pin(Ex.ONTOLOGY, format=RdfFormat.N_TRIPLES, expected_sha256="0" * 64)
        assert (caught.value.reason, caught.value.message) == (
            graph_enums_pb2.ONTOLOGY_MISMATCH,
            f"the content hashes to {Ex.sha(Ex.ONTOLOGY)}",
        )

    async def test_a_broken_document_with_a_hash_is_refused_by_the_server(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(RdfDocumentError) as caught:
            await kg.ontologies.pin(b"nonsense", format=RdfFormat.TURTLE, expected_sha256="2" * 64)
        assert caught.value.reason == graph_enums_pb2.RDF_PARSE

    async def test_an_unpinned_ontology(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(OntologyError) as caught:
            await kg.ontologies.get("1" * 64)
        assert (caught.value.reason, caught.value.message) == (
            graph_enums_pb2.ONTOLOGY_NOT_PINNED,
            "the ontology is not pinned in the organization",
        )

    @pytest.mark.security
    async def test_an_ontology_of_another_organization_is_not_pinned(
        self, kg: KnowledgeGraph, kg_mallory: KnowledgeGraph
    ) -> None:
        pinned = await kg.ontologies.pin(Ex.ONTOLOGY, format=RdfFormat.N_TRIPLES)
        with pytest.raises(OntologyError) as caught:
            await kg_mallory.ontologies.get(pinned.ontology.sha256)
        assert caught.value.reason == graph_enums_pb2.ONTOLOGY_NOT_PINNED


@pytest.mark.contract
class TestGates:
    async def test_register(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        registered = await kg.gates.register([T.gate("g1", description="gate é")])
        assert re.fullmatch(r"[0-9a-f]{64}", registered.gate_set_sha256 or "") is not None
        [gate] = registered.gates
        assert gate.model_dump(exclude={"sparql_sha256"}) == {
            "gate_id": "G1",
            "sparql": f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{Ex.NS}g1> ?o }} }}",
            "version": "1",
            "pass_when": GatePassRule.EMPTY,
            "stages": (GateStage.STAGE_EDIT,),
            "graph_patterns": (),
            "max_rows": None,
            "severity": GateSeverity.BLOCKING,
            "description": "gate é",
            "builtin": False,
            "scope_class": GateScopeClass.GLOBAL,
            "budget_ms": None,
        }
        assert gate.sparql_sha256 == Ex.digest(gate.sparql.encode())
        [request] = engine.sent("register_gates")
        assert ([g.gate_id for g in request.gates], request.HasField("ontology_sha256")) == (["G1"], False)

    async def test_list_across_pages(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        registered = await kg.gates.register([T.gate(f"g{i}") for i in (3, 0, 4, 1, 2)])
        gates = [
            g async for g in kg.gates.list(builtins=False, gate_set_sha256=registered.gate_set_sha256, page_size=2)
        ]
        assert [g.gate_id for g in gates] == ["G0", "G1", "G2", "G3", "G4"]
        assert [(r.pagination.offset, r.pagination.limit) for r in engine.sent("list_gates")] == [
            (0, 2),
            (2, 2),
            (4, 2),
        ]

    async def test_the_built_in_gates(self, kg: KnowledgeGraph) -> None:
        gates = [g async for g in kg.gates.list()]
        assert tuple(g.gate_id for g in gates) == T.BUILTINS
        assert {(g.builtin, g.severity) for g in gates} == {(True, GateSeverity.BLOCKING)}

    async def test_built_ins_then_a_set(self, kg: KnowledgeGraph) -> None:
        registered = await kg.gates.register([T.gate("a0")])
        gates = [g.gate_id async for g in kg.gates.list(gate_set_sha256=registered.gate_set_sha256)]
        assert sorted(gates) == sorted([*T.BUILTINS, "A0"])

    async def test_the_gates_a_graph_enforces(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        registered = await kg.gates.register([T.gate("g1")])
        handle = kg.personal("bound")
        await handle.create(gate_set_sha256=registered.gate_set_sha256)
        assert [g.gate_id async for g in kg.gates.list(builtins=False, graph=handle)] == ["G1"]
        assert engine.sent("list_gates")[0].graph == graph_messages_pb2.GraphRef(
            scope=graph_enums_pb2.USERS, graph_id="bound"
        )

    async def test_the_same_gates_give_the_same_set(self, kg: KnowledgeGraph) -> None:
        one = await kg.gates.register([T.gate("g1"), T.gate("g2")])
        two = await kg.gates.register([T.gate("g1"), T.gate("g2")])
        other = await kg.gates.register([T.gate("g1")])
        assert (one.gate_set_sha256 == two.gate_set_sha256, one.gate_set_sha256 == other.gate_set_sha256) == (
            True,
            False,
        )

    async def test_an_invalid_gate_is_refused(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(DefinitionInvalidError) as caught:
            await kg.gates.register([
                T.gate("ok"),
                GateDefinition(gate_id="BAD", sparql="not sparql", pass_when=GatePassRule.EMPTY),
            ])
        assert caught.value.reason == graph_enums_pb2.GATE_DEFINITION_INVALID
        assert caught.value.message.startswith("gate BAD: ")

    async def test_list_filters_reach_the_server(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        registered = await kg.gates.register([T.gate("g1")])
        assert [
            g
            async for g in kg.gates.list(
                builtins=False,
                stage=GateStage.STAGE_AUDIT,
                schema_mode=SchemaMode.OPEN,
                gate_set_sha256=registered.gate_set_sha256,
                sparql_sha256s=["f" * 64],
            )
        ] == []
        [request] = engine.sent("list_gates")
        assert (
            request.include_builtins,
            request.stage,
            request.schema_mode,
            request.gate_set_sha256,
            list(request.sparql_sha256s),
            request.HasField("graph"),
        ) == (
            False,
            graph_enums_pb2.STAGE_AUDIT,
            graph_enums_pb2.OPEN,
            registered.gate_set_sha256,
            ["f" * 64],
            False,
        )

    async def test_a_gate_is_fetched_by_its_query_hash(self, kg: KnowledgeGraph) -> None:
        registered = await kg.gates.register([T.gate("g1"), T.gate("g2")])
        sha = registered.gates[1].sparql_sha256
        assert sha is not None
        assert [g.gate_id async for g in kg.gates.list(builtins=False, sparql_sha256s=["e" * 64, sha])] == ["G2"]

    async def test_a_built_in_gate_is_fetched_by_its_query_hash(
        self, kg: KnowledgeGraph, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        builtin = [g async for g in kg.gates.list()][2]
        assert builtin.sparql_sha256 is not None
        assert [g.gate_id async for g in kg.gates.list(builtins=False, sparql_sha256s=[builtin.sparql_sha256])] == [
            builtin.gate_id
        ]
        assert [m for m in caplog.messages if m.startswith("[VALIDATE GRAPH-LIST-GATES-BUILTIN-SHA]")] == [
            "[VALIDATE GRAPH-LIST-GATES-BUILTIN-SHA] 1 sha(s) looked up in the built-ins and the gate sets"
        ]


@pytest.mark.contract
class TestNamedQueries:
    @pytest.fixture
    async def data(self, kg: KnowledgeGraph) -> GraphHandle:
        handle = kg.personal("g")
        await handle.patch(
            Patch().add(T.a, T.p, 1).add(T.a, T.p, 2).add(T.b, T.p, 2).add(T.c, T.p, 3), create=SchemaMode.OPEN
        )
        return handle

    async def test_register(self, kg: KnowledgeGraph) -> None:
        registered = await kg.queries.register([T.query("q1")])
        [query] = registered.queries
        assert query.model_dump(exclude={"sparql_sha256"}) == {
            "query_id": "q1",
            "sparql": f"SELECT ?s ?o WHERE {{ ?s <{T.p}> ?o }} ORDER BY ?s ?o",
            "version": "",
            "parameters": (
                {
                    "name": "o",
                    "kind": QueryParameterKind.PARAMETER_TERM,
                    "datatype": None,
                    "required": False,
                    "description": "",
                },
            ),
            "description": "query q1 é",
            "budget_ms": None,
            "form": QueryForm.SELECT,
        }
        assert re.fullmatch(r"[0-9a-f]{64}", registered.query_set_sha256) is not None

    async def test_list_across_pages_then_get(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        registered = await kg.queries.register([T.query(f"q{i}") for i in (4, 0, 3, 1, 2)])
        listed = [q.query_id async for q in kg.queries.list(registered.query_set_sha256, page_size=2)]
        assert listed == ["q0", "q1", "q2", "q3", "q4"]
        assert [(r.pagination.offset, r.pagination.limit) for r in engine.sent("get_query_set")] == [
            (0, 2),
            (2, 2),
            (4, 2),
        ]
        got = await kg.queries.get(registered.query_set_sha256, "q3")
        assert got == T.query("q3").model_copy(
            update={"form": QueryForm.SELECT, "sparql_sha256": registered.queries[3].sparql_sha256}
        )
        assert await kg.queries.get(registered.query_set_sha256, "absent") is None

    async def test_an_unknown_set_lists_as_not_found(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError) as caught:
            [q async for q in kg.queries.list("a" * 64)]
        assert caught.value.reason == graph_enums_pb2.NAMED_QUERY_NOT_FOUND
        assert await kg.queries.get("a" * 64, "q") is None

    @pytest.mark.security
    async def test_a_set_of_another_organization_is_unknown(
        self, kg: KnowledgeGraph, kg_mallory: KnowledgeGraph
    ) -> None:
        registered = await kg.queries.register([T.query("q")])
        assert await kg_mallory.queries.get(registered.query_set_sha256, "q") is None

    async def test_run_binds_parameters(self, kg: KnowledgeGraph, data: GraphHandle, engine: RecordingGraph) -> None:
        registered = await kg.queries.register([T.query("by_o")])
        async with kg.queries.run(registered.query_set_sha256, "by_o", over=[data], parameters={"o": 2}) as rows:
            got = [r async for r in rows]
        assert got == [{"s": T.a, "o": Literal(2)}, {"s": T.b, "o": Literal(2)}]
        assert rows.header is not None
        assert (rows.header.form, rows.header.variables) == (QueryForm.SELECT, ("s", "o"))
        assert rows.trailer is not None
        assert (rows.trailer.row_count, rows.truncated) == (2, False)
        [request] = engine.sent("run_named_query")
        assert (request.query_set_sha256, request.query_id, list(request.parameters)) == (
            registered.query_set_sha256,
            "by_o",
            [
                graph_messages_pb2.Binding(
                    name="o",
                    value=graph_messages_pb2.Term(
                        literal=graph_messages_pb2.Literal(lexical="2", datatype=Ex.XSD + "integer")
                    ),
                )
            ],
        )
        assert [d.ref.graph_id for d in request.graphs.graphs] == ["g"]

    async def test_a_hostile_parameter_is_a_value(self, kg: KnowledgeGraph, data: GraphHandle) -> None:
        registered = await kg.queries.register([T.query("by_o")])
        async with kg.queries.run(
            registered.query_set_sha256, "by_o", over=[data], parameters={"o": "2 } UNION { ?s ?p ?o"}
        ) as rows:
            assert [r async for r in rows] == []

    async def test_run_follows_pages(self, kg: KnowledgeGraph, data: GraphHandle, engine: RecordingGraph) -> None:
        registered = await kg.queries.register([T.query("all")])
        async with kg.queries.run(registered.query_set_sha256, "all", over=[data], page_size=3) as rows:
            got = [(r["s"], r["o"].value) async for r in rows]
        assert got == [(T.a, 1), (T.a, 2), (T.b, 2), (T.c, 3)]
        sent = engine.sent("run_named_query")
        assert [(r.max_rows, r.HasField("page_token")) for r in sent] == [(3, False), (3, True)]
        assert rows.trailer is not None
        assert rows.trailer.row_count == 4

    async def test_run_caps_the_total(self, kg: KnowledgeGraph, data: GraphHandle) -> None:
        registered = await kg.queries.register([T.query("all")])
        async with kg.queries.run(registered.query_set_sha256, "all", over=[data], max_rows=3) as rows:
            assert [(r["s"], r["o"].value) async for r in rows] == [(T.a, 1), (T.a, 2), (T.b, 2)]
        assert rows.trailer is not None
        assert (rows.truncated, rows.trailer.truncated_by, rows.trailer.row_count) == (
            True,
            TruncationReason.MAX_ROWS,
            3,
        )

    async def test_run_over_a_selection(self, kg: KnowledgeGraph, data: GraphHandle) -> None:
        await kg.organization("org").patch(Patch().add(T.c, T.p, 9), create=SchemaMode.OPEN)
        registered = await kg.queries.register([T.query("all")])
        over = GraphSelection(scopes=(Scope.USERS,))
        async with kg.queries.run(registered.query_set_sha256, "all", over=over) as rows:
            assert [r["o"].value async for r in rows] == [1, 2, 2, 3]

    async def test_an_unknown_query(self, kg: KnowledgeGraph, data: GraphHandle) -> None:
        registered = await kg.queries.register([T.query("all")])
        with pytest.raises(GraphNotFoundError) as caught:
            async with kg.queries.run(registered.query_set_sha256, "nope", over=[data]):
                pytest.fail("the block must not run")
        assert caught.value.reason == graph_enums_pb2.NAMED_QUERY_NOT_FOUND

    async def test_run_keeps_a_construct_document_up_to_max_bytes(self, kg: KnowledgeGraph, data: GraphHandle) -> None:
        sparql = f"CONSTRUCT {{ ?s <{T.p}> ?o }} WHERE {{ ?s <{T.p}> ?o }}"
        registered = await kg.queries.register([NamedQuery(query_id="doc", sparql=sparql)])
        async with kg.queries.run(registered.query_set_sha256, "doc", over=[data], max_bytes=10_000_000) as rows:
            _ = [row async for row in rows]
        assert rows.document.count(b" .\n") == 3
        async with kg.queries.run(
            registered.query_set_sha256, "doc", over=[data], construct_format=RdfFormat.N_TRIPLES
        ) as rows:
            _ = [row async for row in rows]
        line = rows.document.index(b"\n") + 1
        async with kg.queries.run(
            registered.query_set_sha256, "doc", over=[data], max_bytes=line, construct_format=RdfFormat.N_TRIPLES
        ) as rows:
            _ = [row async for row in rows]
        assert (rows.document.count(b" .\n"), rows.trailer.truncated_by) == (1, TruncationReason.MAX_BYTES)
        async with kg.queries.run(registered.query_set_sha256, "doc", over=[data], max_bytes=1) as rows:
            _ = [row async for row in rows]
        assert (rows.document, rows.trailer.truncated_by) == (b"", TruncationReason.MAX_BYTES)

    async def test_an_undeclared_parameter_is_refused(self, kg: KnowledgeGraph, data: GraphHandle) -> None:
        registered = await kg.queries.register([T.query("all")])
        with pytest.raises(QueryRefusedError) as caught:
            async with kg.queries.run(registered.query_set_sha256, "all", over=[data], parameters={"x": 1}):
                pytest.fail("the block must not run")
        assert caught.value.reason == graph_enums_pb2.QUERY_PARAMETER_INVALID
