"""The cost guard of the local engine: rules a, b, c on a query, a registered query and the pure check.

Rule (b) and (c) are the plan's (§5.11: at most 3 all-variable patterns, no ``*`` / ``+`` closure over a negated
property set); rule (a), the cartesian product, is the service's (``GraphChecks`` docstring), not written in the spec.
"""

from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GateViolationError, QueryRefusedError
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.digests import GraphDigests

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(30)]


class Iri:
    """The two predicates the queries use."""

    P: ClassVar[str] = "<http://example.org/p>"
    Q: ClassVar[str] = "<http://example.org/q>"


class Guarded:
    """The hints each rule gives, and a ``DefaultGraph`` that records every query the engine starts."""

    HINTS: ClassVar[dict[str, list[str]]] = {
        "(a)": ["join the groups through a shared variable"],
        "(b)": ["bind the predicate or one end of each pattern"],
        "(c)": ["name the properties instead of negating them"],
    }
    CARTESIAN = f"SELECT * WHERE {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }}"
    CARTESIAN_MESSAGE = "cost guard (a): cartesian product, the patterns on {?a, ?b} and {?c, ?d} share no variable"

    @staticmethod
    def request(sparql: str, **kw: Any) -> graph_dto_pb2.QueryRequest:
        """A query over the graph ``g``.

        Args:
            sparql: The query.
            **kw: Other request fields.

        Returns:
            The request.
        """
        return graph_dto_pb2.QueryRequest(
            sparql=sparql,
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
            **kw,
        )


class RecordingGraph(DefaultGraph):
    """The real local engine, noting the text of every query it starts."""

    def __init__(self, db: EmbeddedGraphDb) -> None:
        """Build alice's strategy on ``db``.

        Args:
            db: The shared state.
        """
        super().__init__(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id="users:alice",
            organization_id="organizations:acme-00000000",
            org_role=common_enums_pb2.ORG_MEMBER,
            db=db,
        )
        self.started: list[str] = []

    def _execute(self, store: ox.Store, ds: Any, sparql: str, substitutions: dict[ox.Variable, Any]) -> Any:  # type: ignore[override]
        self.started.append(sparql)
        return DefaultGraph._execute(store, ds, sparql, substitutions)


@pytest.fixture
async def recorded() -> RecordingGraph:
    """A recording strategy whose graph ``g`` holds one triple."""
    graph = RecordingGraph(EmbeddedGraphDb())
    await graph.apply_patch(Build.patch("g", graph_enums_pb2.USERS, ("a", "p", "b"), create_if_missing=True))
    return graph


@pytest.mark.validation
class TestRules:
    @pytest.mark.parametrize(
        ("sparql", "rule"),
        [
            (Guarded.CARTESIAN, "(a)"),
            (f"SELECT * WHERE {{ ?a {Iri.P} ?b OPTIONAL {{ ?c {Iri.Q} ?d }} }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {Iri.P} ?b {{ ?c {Iri.Q} ?d }} UNION {{ ?e {Iri.Q} ?d }} }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {Iri.P} ?b {{ SELECT ?c WHERE {{ ?c {Iri.Q} ?d }} }} }}", "(a)"),
            (f"SELECT * WHERE {{ GRAPH ?g {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }} }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {Iri.P} ?b BIND(?b AS ?z) ?z {Iri.Q} ?d }}", "(a)"),
            (f"SELECT * WHERE {{ ?a {Iri.P} ?b FILTER NOT EXISTS {{ ?c {Iri.P} ?d . ?e {Iri.Q} ?f }} }}", "(a)"),
            (
                f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }} GROUP BY ?a HAVING (EXISTS {{ ?x {Iri.P} ?y . ?z {Iri.Q} ?w }})",
                "(a)",
            ),
            (f"select * where {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }}", "(a)"),
            ("SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i }", "(b)"),
            (f"SELECT * WHERE {{ ?a ?b ?c . ?c {Iri.P}+ ?d . ?d {Iri.P}* ?e . ?e {Iri.Q}+ ?f }}", "(b)"),
            ("SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g FILTER EXISTS { ?g ?h ?i } }", "(b)"),
            (f"SELECT * WHERE {{ ?a !{Iri.P}+ ?b }}", "(c)"),
            (f"SELECT * WHERE {{ <urn:x> (({Iri.Q}|!{Iri.P})/{Iri.Q})* ?b }}", "(c)"),
            (f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }} ORDER BY (EXISTS {{ ?x !{Iri.P}* ?y }})", "(c)"),
        ],
    )
    def test_refused_naming_the_rule_with_its_hint(self, sparql: str, rule: str) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(sparql)
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED
        assert info.value.message.startswith(f"cost guard {rule}: ")
        assert info.value.hints == Guarded.HINTS[rule]

    @pytest.mark.parametrize(
        ("sparql", "message"),
        [
            (Guarded.CARTESIAN, Guarded.CARTESIAN_MESSAGE),
            (
                "SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i }",
                "cost guard (b): 4 all-variable patterns (?a ?b ?c, ?c ?d ?e, ?e ?f ?g, ?g ?h ?i), at most 3",
            ),
            (
                f"SELECT * WHERE {{ ?a ?b ?c . ?c {Iri.P}+ ?d . ?d {Iri.P}* ?e . ?e {Iri.Q}+ ?f }}",
                (
                    "cost guard (b): 4 all-variable patterns (?a ?b ?c, ?c <closure> ?d, ?d <closure> ?e, ?e <closure> "
                    "?f), at most 3"
                ),
            ),
            (f"SELECT * WHERE {{ ?a !{Iri.P}+ ?b }}", "cost guard (c): a '+' closure over a negated property set"),
        ],
    )
    def test_the_message_names_the_offending_part(self, sparql: str, message: str) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(sparql)
        assert info.value.message == message

    @pytest.mark.parametrize(
        "sparql",
        [
            f"SELECT * WHERE {{ <urn:x> {Iri.P} ?o }}",
            "SELECT * WHERE { ?s ?p ?o }",
            f"SELECT * WHERE {{ ?a {Iri.P} ?b . ?b {Iri.Q} ?c OPTIONAL {{ ?c {Iri.P} ?d }} }}",
            f"SELECT * WHERE {{ ?a {Iri.P} [ {Iri.Q} ?c ] }}",
            f"SELECT * WHERE {{ ?a {Iri.P} ?b {{ SELECT ?a (COUNT(*) AS ?n) WHERE {{ ?a {Iri.Q} ?c }} GROUP BY ?a }} }}",
            f"SELECT * WHERE {{ ?a {Iri.P} ?b VALUES ?x {{ 1 }} FILTER(?b != ?x) MINUS {{ ?c {Iri.Q} ?d }} }}",
            f"SELECT * WHERE {{ GRAPH ?g {{ ?a {Iri.P} ?b }} ?a {Iri.Q} ?c }}",
            f"SELECT * WHERE {{ <urn:x> {Iri.P} ?b . ?b {Iri.Q} ?f }}",
            "SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g }",
            f"CONSTRUCT {{ ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i }} WHERE {{ ?a {Iri.P} ?c }}",
            f"SELECT * WHERE {{ ?a !{Iri.P} ?b }}",
            f"SELECT * WHERE {{ ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . <urn:x> {Iri.P}+ ?a }}",
        ],
    )
    def test_accepted(self, sparql: str) -> None:
        assert GraphChecks.cost_guard(sparql) is None


@pytest.mark.contract
class TestEngine:
    async def test_a_query_is_refused_before_the_engine_starts_it(self, recorded: RecordingGraph) -> None:
        frames: list[graph_dto_pb2.QueryResponse] = []
        with pytest.raises(QueryRefusedError) as info:
            frames.extend([f async for f in recorded.query(Guarded.request(Guarded.CARTESIAN))])
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.QUERY_REJECTED, Guarded.CARTESIAN_MESSAGE)
        assert frames == []
        assert recorded.started == []
        assert (recorded.db.running, recorded.db.places) == (0, {})

    async def test_check_only_applies_the_guard_without_running(self, recorded: RecordingGraph) -> None:
        with pytest.raises(QueryRefusedError) as info:
            _ = [f async for f in recorded.query(Guarded.request(Guarded.CARTESIAN, check_only=True))]
        assert info.value.message == Guarded.CARTESIAN_MESSAGE
        frames = [
            f async for f in recorded.query(Guarded.request(f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }}", check_only=True))
        ]
        assert [f.WhichOneof("frame") for f in frames] == ["header", "trailer"]
        assert list(frames[0].header.variables) == ["a"]
        assert recorded.started == []

    async def test_an_accepted_query_reaches_the_engine_once(self, recorded: RecordingGraph) -> None:
        frames = [f async for f in recorded.query(Guarded.request(f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }}"))]
        assert [r.values[0].iri for r in frames[1].solutions.rows] == ["http://example.org/a"]
        assert recorded.started == [f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }}"]

    async def test_a_named_query_is_guarded_at_registration(self, recorded: RecordingGraph) -> None:
        bad = graph_messages_pb2.NamedQuery(query_id="Q1", sparql=Guarded.CARTESIAN)
        good = graph_messages_pb2.NamedQuery(query_id="Q0", sparql=f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }}")
        with pytest.raises(QueryRefusedError) as info:
            await recorded.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[good, bad]))
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.QUERY_REJECTED, Guarded.CARTESIAN_MESSAGE)
        assert recorded.db.query_sets == {}

    async def test_a_stored_named_query_that_skipped_registration_is_guarded_at_run(
        self, recorded: RecordingGraph
    ) -> None:
        """Defense in depth: a query set that reached the store unchecked still never reaches the engine."""
        stored = [graph_messages_pb2.NamedQuery(query_id="Q1", sparql=Guarded.CARTESIAN)]
        sha = GraphDigests.query_set(stored)
        recorded.db.query_sets[recorded.organization_id, sha] = stored
        run = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha,
            query_id="Q1",
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
        )
        with pytest.raises(QueryRefusedError) as info:
            _ = [f async for f in recorded.run_named_query(run)]
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.QUERY_REJECTED, Guarded.CARTESIAN_MESSAGE)
        assert recorded.started == []

    async def test_a_gate_is_not_guarded_and_runs(self, recorded: RecordingGraph) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="WIDE",
            sparql=f"SELECT ?a WHERE {{ GRAPH {{{{data}}}} {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        registered = await recorded.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert [g.gate_id for g in registered.gates] == ["WIDE"]
        write = Build.patch("g", graph_enums_pb2.USERS, ("c", "q", "d"))
        write.call_gates.append(gate)
        with pytest.raises(GateViolationError) as info:
            await recorded.apply_patch(write)
        assert info.value.reason == graph_enums_pb2.GATE_VIOLATION
        verdict = info.value.gate_report.verdicts[0]
        assert (verdict.gate_id, verdict.status, verdict.row_count) == ("WIDE", graph_enums_pb2.FAIL, 1)
