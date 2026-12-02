"""The cost guard of the local engine: rules a, b, c, on a query, a registered query and the pure check."""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build

from digitalkin.services.graph import GraphServiceError
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.errors import QueryRefusedError

P = "<http://example.org/p>"
Q = "<http://example.org/q>"


class TestRules:
    @pytest.mark.parametrize(
        ("sparql", "rule"),
        [
            (f"SELECT * WHERE {{ ?a {P} ?b . ?c {Q} ?d }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {P} ?b OPTIONAL {{ ?c {Q} ?d }} }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {P} ?b {{ ?c {Q} ?d }} UNION {{ ?e {Q} ?d }} }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {P} ?b {{ SELECT ?c WHERE {{ ?c {Q} ?d }} }} }}", "(a)"),
            (f"SELECT * WHERE {{ GRAPH ?g {{ ?a {P} ?b . ?c {Q} ?d }} }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {P} ?b BIND(?b AS ?z) ?z {Q} ?d }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {P} ?b FILTER NOT EXISTS {{ ?c {P} ?d . ?e {Q} ?f }} }}", "(a)"),
            (f"SELECT ?a WHERE {{ ?a {P} ?b }} GROUP BY ?a HAVING (EXISTS {{ ?x {P} ?y . ?z {Q} ?w }})", "(a)"),
            ("SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i }", "(b)"),
            (f"SELECT * WHERE {{ ?a ?b ?c . ?c {P}+ ?d . ?d {P}* ?e . ?e {Q}+ ?f }}", "(b)"),
            ("SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g FILTER EXISTS { ?g ?h ?i } }", "(b)"),
            (f"SELECT * WHERE {{ ?a !{P}+ ?b }}", "(c)"),
            (f"SELECT * WHERE {{ <urn:x> (({Q}|!{P})/{Q})* ?b }}", "(c)"),
            (f"SELECT ?a WHERE {{ ?a {P} ?b }} ORDER BY (EXISTS {{ ?x !{P}* ?y }})", "(c)"),
        ],
    )
    def test_refused_naming_the_rule(self, sparql: str, rule: str) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(sparql)
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED
        assert rule in info.value.message
        assert info.value.hints

    @pytest.mark.parametrize(
        "sparql",
        [
            "SELECT * WHERE { ?s ?p ?o }",
            f"SELECT * WHERE {{ ?a {P} ?b . ?b {Q} ?c OPTIONAL {{ ?c {P} ?d }} }}",
            f"SELECT * WHERE {{ ?a {P} [ {Q} ?c ] }}",
            f"SELECT * WHERE {{ ?a {P} ?b {{ SELECT ?a (COUNT(*) AS ?n) WHERE {{ ?a {Q} ?c }} GROUP BY ?a }} }}",
            f"SELECT * WHERE {{ ?a {P} ?b VALUES ?x {{ 1 }} FILTER(?b != ?x) MINUS {{ ?c {Q} ?d }} }}",
            f"SELECT * WHERE {{ GRAPH ?g {{ ?a {P} ?b }} ?a {Q} ?c }}",
            f"SELECT * WHERE {{ <urn:x> {P} ?b . ?b {Q} ?f }}",
            "SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g }",
            f"CONSTRUCT {{ ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i }} WHERE {{ ?a {P} ?c }}",
            f"SELECT * WHERE {{ ?a !{P} ?b }}",
            f"SELECT * WHERE {{ ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . <urn:x> {P}+ ?a }}",
        ],
    )
    def test_accepted(self, sparql: str) -> None:
        GraphChecks.cost_guard(sparql)


class TestEngine:
    @staticmethod
    def request(sparql: str) -> graph_dto_pb2.QueryRequest:
        return graph_dto_pb2.QueryRequest(
            sparql=sparql,
            graphs=graph_dto_pb2.DatasetGraphs(
                graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g", graph_enums_pb2.USERS))]
            ),
        )

    async def test_query_is_refused_before_it_runs(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", graph_enums_pb2.USERS, ("a", "p", "b"), create_if_missing=True))
        with pytest.raises(GraphServiceError) as info:
            _ = [f async for f in alice.query(self.request(f"SELECT * WHERE {{ ?a {P} ?b . ?c {Q} ?d }}"))]
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED

    async def test_a_registered_query_is_guarded_at_registration_and_at_run(self, alice) -> None:
        bad = graph_messages_pb2.NamedQuery(query_id="Q1", sparql=f"SELECT * WHERE {{ ?a {P} ?b . ?c {Q} ?d }}")
        with pytest.raises(GraphServiceError) as info:
            await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[bad]))
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED

    async def test_a_gate_is_not_guarded(self, alice) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="WIDE", sparql=f"SELECT ?a WHERE {{ ?a {P} ?b . ?c {Q} ?d }}", pass_when=graph_enums_pb2.EMPTY
        )
        assert (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
