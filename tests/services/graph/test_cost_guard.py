"""The cost guard of the local engine, as the graph service applies it: rules a, b, c on every entry point.

The service refuses SPARQL that is too costly in a query (``QUERY_REJECTED``), in a gate at registration and as a call
gate (``GATE_DEFINITION_INVALID``) and in the ``WHERE`` of a SPARQL Update (``QUERY_REJECTED``). The rules are the
service's: (a) a block's patterns, OPTIONAL, UNION, GRAPH ?g and sub-queries form one group connected by their
variables, a nested block touches what surrounds it, VALUES / BIND / FILTER / MINUS connect nothing; (b) at most 3
patterns on three distinct variables; (c) no ``*`` / ``+`` closure over a negated property set. Every case below
was also sent to the live shard: the two agree.
"""

import json
import logging
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build
from tests.services.graph.testing.schemas import Schemas

from digitalkin.services.graph import (
    DefaultGraph,
    DefinitionInvalidError,
    EmbeddedGraphDb,
    GateViolationError,
    QueryRefusedError,
)
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.builtins import EmbeddedBuiltins
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql
from digitalkin.services.graph.rules.gate_factory import SparqlText
from digitalkin.services.graph.testing import DefaultSchema

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Iri:
    """The predicates the queries use."""

    P: ClassVar[str] = "<http://example.org/p>"
    Q: ClassVar[str] = "<http://example.org/q>"
    R: ClassVar[str] = "<http://example.org/r>"
    C: ClassVar[str] = "<http://example.org/C>"


class Cost:
    """The messages and hints of the service, one per rule, and the queries that break each rule."""

    CARTESIAN = "The query joins patterns that share no variable (a cartesian product)"
    CARTESIAN_HINTS: ClassVar[list[str]] = [
        "Every pattern of a block must be linked to the others by a shared variable.",
        "A FILTER does not link two patterns: join them on a shared variable instead.",
    ]
    OPEN_HINTS: ClassVar[list[str]] = ["Bind the predicate or one end of each pattern to an IRI."]
    CLOSURE = "A * or + closure over a negated property set is not allowed"
    CLOSURE_HINTS: ClassVar[list[str]] = ["Name the properties the closure may follow instead of excluding some."]
    A = f"SELECT * WHERE {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }}"
    B = "SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i }"
    C = f"SELECT * WHERE {{ ?a !{Iri.P}+ ?b }}"

    @staticmethod
    def open_patterns(count: int) -> str:
        """The message of rule (b).

        Args:
            count: The all-variable patterns of the query.

        Returns:
            The service's message.
        """
        return f"At most 3 all-variable patterns (?s ?p ?o) are allowed, the query has {count}"


class Guarded:
    """A ``DefaultGraph`` that records every query the engine starts, and the requests of the entry points."""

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

    @staticmethod
    def update(sparql: str) -> graph_dto_pb2.ApplyPatchRequest:
        """A patch of ``g`` carrying a SPARQL update.

        Args:
            sparql: The update.

        Returns:
            The request.
        """
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref("g"), patch=graph_messages_pb2.PatchBody(sparql_update=sparql)
        )

    @staticmethod
    def gate(gate_id: str, sparql: str, pass_when: int = graph_enums_pb2.EMPTY) -> graph_messages_pb2.GateDefinition:
        """A gate.

        Args:
            gate_id: Its id.
            sparql: Its query.
            pass_when: Its pass rule.

        Returns:
            The definition.
        """
        return graph_messages_pb2.GateDefinition(gate_id=gate_id, sparql=sparql, pass_when=pass_when)

    @staticmethod
    def too_costly(gate_id: str, message: str) -> str:
        """The message of a gate refused for its cost.

        Args:
            gate_id: The gate.
            message: The message of the rule.

        Returns:
            The service's message.
        """
        return f"{gate_id}: the query is too costly to run on every write: {message}"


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

    def _execute(self, store: ox.Store, ds: Any, sparql: str) -> Any:  # type: ignore[override]
        self.started.append(sparql)
        return DefaultGraph._execute(store, ds, sparql)

    async def snapshot(self) -> tuple[int, int]:
        """The version and the triple count of ``g``.

        Returns:
            ``(version, triple_count)``.
        """
        graph = (await self.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref("g")))).graph
        return graph.version, graph.triple_count


@pytest.fixture
async def recorded() -> RecordingGraph:
    """A recording strategy whose graph ``g`` holds one triple."""
    graph = RecordingGraph(EmbeddedGraphDb())
    await graph.apply_patch(Build.patch("g", graph_enums_pb2.USERS, ("a", "p", "b"), create_if_missing=True))
    return graph


class Shapes:
    """Queries by rule and construct, refused or accepted by the service (and the live shard)."""

    REFUSED_A: ClassVar[dict[str, str]] = {
        "two-patterns": Cost.A,
        "optional-apart": f"SELECT * WHERE {{ ?a {Iri.P} ?b OPTIONAL {{ ?c {Iri.Q} ?d }} }}",
        "optional-inside-apart": (f"SELECT * WHERE {{ ?s {Iri.P} ?o OPTIONAL {{ ?s {Iri.Q} ?x . ?c {Iri.R} ?d }} }}"),
        "two-optionals-apart": f"SELECT * WHERE {{ OPTIONAL {{ ?a {Iri.P} ?b }} OPTIONAL {{ ?c {Iri.Q} ?d }} }}",
        "optional-before-apart": f"SELECT * WHERE {{ OPTIONAL {{ ?a {Iri.P} ?b }} ?c {Iri.Q} ?d }}",
        "union-branch-apart": (f"SELECT * WHERE {{ ?s {Iri.P} ?o {{ ?s {Iri.Q} ?x }} UNION {{ ?a {Iri.R} ?b }} }}"),
        "union-apart": f"SELECT * WHERE {{ ?a {Iri.P} ?b {{ ?c {Iri.Q} ?d }} UNION {{ ?e {Iri.Q} ?f }} }}",
        "union-branch-product": (f"SELECT * WHERE {{ {{ ?a {Iri.P} ?x . ?b {Iri.Q} ?y }} UNION {{ ?c {Iri.R} ?z }} }}"),
        "graph-var-inside": f"SELECT * WHERE {{ GRAPH ?g {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }} }}",
        "graph-iri-inside": f"SELECT * WHERE {{ GRAPH <urn:g> {{ ?a {Iri.P} ?x . ?b {Iri.Q} ?y }} }}",
        "graph-iri-flat": f"SELECT * WHERE {{ ?a {Iri.P} ?x GRAPH <urn:g> {{ ?b {Iri.Q} ?y }} }}",
        "graph-var-in-optional": (
            f"SELECT * WHERE {{ ?s {Iri.P} ?o OPTIONAL {{ GRAPH ?g {{ ?s {Iri.Q} ?x . ?c {Iri.R} ?d }} }} }}"
        ),
        "subquery-apart": f"SELECT * WHERE {{ ?a {Iri.P} ?b {{ SELECT ?c WHERE {{ ?c {Iri.Q} ?d }} }} }}",
        "subquery-star-apart": f"SELECT * WHERE {{ ?a {Iri.P} ?b {{ SELECT * WHERE {{ ?x {Iri.Q} ?y }} }} }}",
        "subquery-unread-projection": (
            f"SELECT * WHERE {{ {{ SELECT ?k WHERE {{ ?a {Iri.P} ?b }} }} {{ SELECT ?k WHERE {{ ?c {Iri.P} ?d }} }} }}"
        ),
        "subquery-alias-only": (
            f"SELECT * WHERE {{ {{ SELECT (COALESCE(1, ?a) AS ?k) WHERE {{ ?a {Iri.P} ?b }} }} "
            f"{{ SELECT (COALESCE(1, ?c) AS ?k) WHERE {{ ?c {Iri.Q} ?d }} }} }}"
        ),
        "subquery-nested-aggregate": (
            f"SELECT * WHERE {{ ?s {Iri.P} ?o {{ SELECT (COUNT(*) + 1 AS ?n) WHERE {{ ?a {Iri.Q} ?b }} }} }}"
        ),
        "empty-graph-blocks": "SELECT (COUNT(*) AS ?n) WHERE { GRAPH ?a {} GRAPH ?b {} GRAPH ?c {} }",
        "nested-group-apart": f"SELECT * WHERE {{ ?a {Iri.P} ?b {{ ?c {Iri.Q} ?d }} }}",
        "bind-connects-nothing": f"SELECT * WHERE {{ ?a {Iri.P} ?b BIND(?b AS ?z) ?z {Iri.Q} ?d }}",
        "filter-connects-nothing": f"SELECT * WHERE {{ ?a {Iri.P} ?x . ?b {Iri.P} ?y FILTER(?x != ?y) }}",
        "values-connects-nothing": "SELECT * WHERE { VALUES (?p ?q) { (<urn:t> <urn:t>) } ?a ?p ?b . ?c ?q ?d }",
        "trailing-values-connects-nothing": (
            f"SELECT * WHERE {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }} VALUES (?a ?c) {{ (UNDEF UNDEF) }}"
        ),
        "minus-connects-nothing": f"SELECT * WHERE {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d MINUS {{ ?a {Iri.R} ?c }} }}",
        "minus-apart": f"SELECT * WHERE {{ ?a {Iri.P} ?b MINUS {{ ?c {Iri.Q} ?d }} }}",
        "values-filter-minus-apart": (
            f"SELECT * WHERE {{ ?a {Iri.P} ?b VALUES ?x {{ 1 }} FILTER(?b = ?x) MINUS {{ ?c {Iri.Q} ?d }} }}"
        ),
        "exists-apart": f"SELECT * WHERE {{ ?a {Iri.P} ?b FILTER EXISTS {{ ?x {Iri.Q} ?y }} }}",
        "not-exists-apart": f"SELECT * WHERE {{ ?a {Iri.P} ?b FILTER NOT EXISTS {{ ?x {Iri.Q} ?y }} }}",
        "exists-product": (f"SELECT * WHERE {{ ?a {Iri.P} ?b FILTER NOT EXISTS {{ ?c {Iri.P} ?d . ?e {Iri.Q} ?f }} }}"),
        "exists-in-bind": f"SELECT * WHERE {{ ?s {Iri.P} ?o BIND(EXISTS {{ ?a {Iri.P} ?x . ?b {Iri.Q} ?y }} AS ?e) }}",
        "exists-in-exists": (
            f"ASK {{ ?s {Iri.P} ?o FILTER EXISTS {{ ?s {Iri.Q} ?z FILTER EXISTS {{ ?a {Iri.P} ?x . ?b {Iri.Q} ?y }} }} }}"
        ),
        "exists-in-projection": f"SELECT (EXISTS {{ ?a {Iri.P} ?x . ?b {Iri.Q} ?y }} AS ?e) WHERE {{}}",
        "exists-in-having": (
            f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }} GROUP BY ?a HAVING (EXISTS {{ ?x {Iri.P} ?y . ?z {Iri.Q} ?w }})"
        ),
        "exists-in-order-by": (
            f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }} ORDER BY (EXISTS {{ ?x {Iri.Q} ?y . ?z {Iri.R} ?w }})"
        ),
        "exists-in-subquery-projection": (
            f"SELECT * WHERE {{ ?s {Iri.P} ?o {{ SELECT ?s (EXISTS {{ ?a {Iri.P} ?x . ?b {Iri.Q} ?y }} AS ?e) "
            f"WHERE {{ ?s {Iri.P} ?w }} }} }}"
        ),
        "blank-node-apart": f"SELECT * WHERE {{ ?a {Iri.P} [ {Iri.Q} ?c ] }}",
        "blank-label-apart": f"SELECT * WHERE {{ ?a {Iri.P} _:x . ?c {Iri.Q} _:x }}",
        "lowercase": f"select * where {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }}",
    }
    ACCEPTED_A: ClassVar[dict[str, str]] = {
        "chain": f"SELECT * WHERE {{ ?a {Iri.P} ?b . ?b {Iri.Q} ?d }}",
        "star": f"SELECT ?n WHERE {{ ?p a {Iri.C} ; {Iri.P} ?n ; {Iri.Q} ?age }}",
        "ground-then-pattern": f"ASK {{ <urn:a> {Iri.P} <urn:b> . ?x {Iri.P} ?y }}",
        "optional-joined": f"SELECT * WHERE {{ ?a {Iri.P} ?b OPTIONAL {{ ?a {Iri.Q} ?c }} }}",
        "optional-alone": f"SELECT * WHERE {{ OPTIONAL {{ ?a {Iri.P} ?b }} }}",
        "two-optionals-joined": (
            f"SELECT * WHERE {{ ?a {Iri.P} ?b OPTIONAL {{ ?a {Iri.Q} ?c }} OPTIONAL {{ ?b {Iri.R} ?d }} }}"
        ),
        "union-alone": f"SELECT * WHERE {{ {{ ?a {Iri.P} ?b }} UNION {{ ?c {Iri.Q} ?d }} }}",
        "union-branches-joined": (f"SELECT * WHERE {{ ?s {Iri.P} ?o {{ ?s {Iri.Q} ?x }} UNION {{ ?o {Iri.R} ?y }} }}"),
        "graph-var-alone": f"SELECT ?g ?s WHERE {{ GRAPH ?g {{ ?s {Iri.P} ?o }} }}",
        "graph-var-joined": f"SELECT * WHERE {{ GRAPH ?g {{ ?a {Iri.P} ?b }} ?a {Iri.Q} ?c }}",
        "graph-var-name-joined": f"SELECT * WHERE {{ ?g {Iri.P} ?v GRAPH ?g {{ ?s {Iri.Q} ?o }} }}",
        "graph-iri-joined": f"SELECT * WHERE {{ ?a {Iri.P} ?x GRAPH <urn:g> {{ ?a {Iri.Q} ?y }} }}",
        "subquery-joined": f"SELECT * WHERE {{ ?s {Iri.P} ?o {{ SELECT ?s WHERE {{ ?s {Iri.Q} ?x }} }} }}",
        "subquery-star-joined": f"SELECT * WHERE {{ ?a {Iri.P} ?b {{ SELECT * WHERE {{ ?a {Iri.Q} ?y }} }} }}",
        "subquery-grouped": (
            f"SELECT * WHERE {{ ?s {Iri.P} ?o {{ SELECT ?s (COUNT(?x) AS ?n) WHERE {{ ?s {Iri.Q} ?x }} GROUP BY ?s }} }}"
        ),
        "subquery-aggregate-one-row": (
            f"SELECT * WHERE {{ ?s {Iri.P} ?o {{ SELECT (COUNT(*) AS ?n) WHERE {{ ?a {Iri.Q} ?b }} }} }}"
        ),
        "nested-group-bridged": f"SELECT * WHERE {{ {{ ?a {Iri.P} ?x . ?b {Iri.Q} ?y }} ?x {Iri.R} ?b }}",
        "sequence-path": f"SELECT * WHERE {{ ?a {Iri.P}/{Iri.Q} ?c }}",
        "values-binds": f"SELECT * WHERE {{ VALUES ?s {{ <urn:a> <urn:b> }} ?s {Iri.P} ?o }}",
        "trailing-values": f"SELECT ?s WHERE {{ ?s {Iri.P} ?o }} VALUES ?s {{ <urn:a> <urn:b> }}",
        "values-only": "SELECT (COUNT(*) AS ?n) WHERE { VALUES ?x { UNDEF UNDEF } VALUES ?y { UNDEF UNDEF } }",
        "filter-and-bind": f"SELECT * WHERE {{ ?a {Iri.P} ?b FILTER(?b != 1) BIND(1 AS ?z) }}",
        "minus-joined": f"SELECT * WHERE {{ ?a {Iri.P} ?b MINUS {{ ?a {Iri.Q} ?d }} }}",
        "values-filter-minus-joined": (
            f"SELECT * WHERE {{ ?a {Iri.P} ?b VALUES ?x {{ 1 }} FILTER(?b = ?x) MINUS {{ ?a {Iri.Q} ?d }} }}"
        ),
        "exists-joined": f"SELECT * WHERE {{ ?s {Iri.P} ?o FILTER NOT EXISTS {{ ?s {Iri.Q} ?x }} }}",
        "exists-in-projection-joined": f"SELECT ?s (EXISTS {{ ?s {Iri.Q} ?x }} AS ?e) WHERE {{ ?s {Iri.P} ?o }}",
        "construct": f"CONSTRUCT {{ ?s {Iri.Q} ?o }} WHERE {{ ?s {Iri.P} ?o }}",
    }
    ACCEPTED_BC: ClassVar[dict[str, str]] = {
        "open-patterns-at-the-limit": "SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g }",
        "open-pattern-alone": "SELECT * WHERE { ?s ?p ?o }",
        "repeated-variable-is-not-open": "SELECT * WHERE { ?a ?a ?b . ?b ?b ?c . ?c ?c ?d . ?d ?d ?e }",
        "closure-from-a-constant": (f"SELECT * WHERE {{ ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . <urn:x> {Iri.P}+ ?a }}"),
        "construct-template-not-counted": (
            f"CONSTRUCT {{ ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i }} WHERE {{ ?a {Iri.P} ?c }}"
        ),
        "negated-set-without-closure": f"SELECT * WHERE {{ ?a !{Iri.P} ?b }}",
        "closure-over-a-named-property": f"SELECT * WHERE {{ ?a ({Iri.P})* ?b }}",
    }
    REFUSED_B: ClassVar[dict[str, tuple[str, int]]] = {
        "four-open-patterns": (Cost.B, 4),
        "closures-count": (f"SELECT * WHERE {{ ?a ?b ?c . ?c {Iri.P}+ ?d . ?d {Iri.P}* ?e . ?e {Iri.Q}+ ?f }}", 4),
        "closure-inside-a-path": (
            (
                f"SELECT * WHERE {{ ?a {Iri.P}/{Iri.P}* ?b . ?b {Iri.P}/{Iri.P}* ?c . ?c {Iri.P}/{Iri.P}* ?d . "
                f"?d {Iri.P}/{Iri.P}* ?e }}"
            ),
            4,
        ),
        "closure-on-the-same-variable": (
            f"SELECT * WHERE {{ ?x {Iri.P}* ?x . ?x {Iri.Q}* ?x . ?x {Iri.R}* ?x . ?x {Iri.P}* ?x }}",
            4,
        ),
        "open-patterns-in-exists": (
            "SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g FILTER EXISTS { ?g ?h ?i } }",
            4,
        ),
        "open-patterns-in-exists-of-projection": (
            "SELECT (EXISTS { ?a ?p ?b . ?b ?q ?c . ?c ?r ?d . ?d ?s ?e } AS ?x) WHERE {}",
            4,
        ),
        "five-open-patterns": ("SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i . ?i ?j ?k }", 5),
    }
    REFUSED_C: ClassVar[dict[str, str]] = {
        "star": f"SELECT * WHERE {{ ?a !{Iri.P}* ?b }}",
        "plus": Cost.C,
        "nested": f"SELECT * WHERE {{ <urn:x> (({Iri.Q}|!{Iri.P})/{Iri.Q})* ?b }}",
        "under-an-alternative": f"SELECT * WHERE {{ ?a ({Iri.R}|!{Iri.P})* ?b }}",
        "in-order-by": f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }} ORDER BY (EXISTS {{ ?x !{Iri.P}* ?y }})",
        "in-minus": f"SELECT * WHERE {{ ?a {Iri.P} ?b MINUS {{ ?a !{Iri.P}+ ?x }} }}",
    }


@pytest.mark.validation
class TestRules:
    @pytest.mark.parametrize("sparql", Shapes.REFUSED_A.values(), ids=Shapes.REFUSED_A.keys())
    def test_rule_a_refuses_a_cartesian_product_with_the_service_message_and_hints(self, sparql: str) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(sparql)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            Cost.CARTESIAN,
            Cost.CARTESIAN_HINTS,
        )

    @pytest.mark.parametrize(("sparql", "count"), Shapes.REFUSED_B.values(), ids=Shapes.REFUSED_B.keys())
    def test_rule_b_counts_the_all_variable_patterns(self, sparql: str, count: int) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(sparql)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            Cost.open_patterns(count),
            Cost.OPEN_HINTS,
        )

    @pytest.mark.parametrize("sparql", Shapes.REFUSED_C.values(), ids=Shapes.REFUSED_C.keys())
    def test_rule_c_refuses_a_closure_over_a_negated_set(self, sparql: str) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(sparql)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            Cost.CLOSURE,
            Cost.CLOSURE_HINTS,
        )

    @pytest.mark.parametrize(
        "sparql",
        [*Shapes.ACCEPTED_A.values(), *Shapes.ACCEPTED_BC.values()],
        ids=[*Shapes.ACCEPTED_A.keys(), *Shapes.ACCEPTED_BC.keys()],
    )
    def test_accepted(self, sparql: str) -> None:
        assert GraphChecks.cost_guard(sparql) is None

    def test_a_closure_over_a_negated_set_is_refused_before_the_cartesian_product_of_its_block(self) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(f"SELECT * WHERE {{ ?a !{Iri.P}+ ?b . ?c {Iri.Q} ?d }}")
        assert info.value.message == Cost.CLOSURE

    def test_a_cartesian_product_is_refused_before_the_open_patterns_are_counted(self) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard("SELECT * WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i . ?x ?y ?z }")
        assert info.value.message == Cost.CARTESIAN

    def test_the_service_example_of_a_focus_gate(self) -> None:
        refused = f"ASK {{ $focus a {Iri.C} . ?x {Iri.P} ?y FILTER(ISBLANK(?y)) }}"
        accepted = f"ASK {{ $focus a {Iri.C} ; {Iri.P} ?y FILTER(ISBLANK(?y)) }}"
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(refused)
        assert info.value.message == Cost.CARTESIAN
        assert GraphChecks.cost_guard(accepted) is None

    def test_a_query_the_parser_cannot_analyze_is_refused(self) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard("SELECT * WHERE {")
        assert (info.value.reason, info.value.message.split(":")[0]) == (
            graph_enums_pb2.QUERY_REJECTED,
            "the cost guard cannot analyze this query",
        )

    @pytest.mark.parametrize(
        ("sparql", "message", "hints"),
        [
            (Cost.A, Cost.CARTESIAN, Cost.CARTESIAN_HINTS),
            (Cost.B, Cost.open_patterns(4), Cost.OPEN_HINTS),
            (Cost.C, Cost.CLOSURE, Cost.CLOSURE_HINTS),
        ],
        ids=["a", "b", "c"],
    )
    def test_a_query_is_refused_with_the_message_leading_its_hints(
        self, sparql: str, message: str, hints: list[str]
    ) -> None:
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.query_cost(sparql)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            f"The query is refused: {message}",
            [message, *hints],
        )


@pytest.mark.contract
class TestQueryEntryPoints:
    @pytest.mark.parametrize(
        ("sparql", "message", "hints"),
        [
            (Cost.A, Cost.CARTESIAN, Cost.CARTESIAN_HINTS),
            (Cost.B, Cost.open_patterns(4), Cost.OPEN_HINTS),
            (Cost.C, Cost.CLOSURE, Cost.CLOSURE_HINTS),
        ],
        ids=["a", "b", "c"],
    )
    async def test_a_query_is_refused_before_the_engine_starts_it(
        self,
        recorded: RecordingGraph,
        logs: pytest.LogCaptureFixture,
        sparql: str,
        message: str,
        hints: list[str],
    ) -> None:
        logs.set_level(logging.INFO, logger="digitalkin")
        frames: list[graph_dto_pb2.QueryResponse] = []
        with pytest.raises(QueryRefusedError) as info:
            frames.extend([f async for f in recorded.query(Guarded.request(sparql))])
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            f"The query is refused: {message}",
            [message, *hints],
        )
        assert frames == []
        assert recorded.started == []
        assert (recorded.db.running, recorded.db.places) == (0, {})
        assert Build.logged(logs, "GRAPH-COST-GUARD-QUERY") == [
            f"[VALIDATE GRAPH-COST-GUARD-QUERY] query refused: {message}"
        ]

    async def test_check_only_applies_the_guard_without_running(self, recorded: RecordingGraph) -> None:
        with pytest.raises(QueryRefusedError) as info:
            _ = [f async for f in recorded.query(Guarded.request(Cost.A, check_only=True))]
        assert info.value.message == f"The query is refused: {Cost.CARTESIAN}"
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
        bad = graph_messages_pb2.NamedQuery(query_id="Q1", sparql=Cost.A)
        good = graph_messages_pb2.NamedQuery(query_id="Q0", sparql=f"SELECT ?a WHERE {{ ?a {Iri.P} ?b }}")
        with pytest.raises(QueryRefusedError) as info:
            await recorded.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[good, bad]))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_REJECTED,
            f"The query is refused: {Cost.CARTESIAN}",
        )
        assert recorded.db.query_sets == {}

    async def test_a_stored_named_query_that_skipped_registration_is_guarded_at_run(
        self, recorded: RecordingGraph
    ) -> None:
        """Defense in depth: a query set that reached the store unchecked still never reaches the engine."""
        stored = [graph_messages_pb2.NamedQuery(query_id="Q1", sparql=Cost.A)]
        sha = GraphDigests.query_set(stored)
        recorded.db.query_sets[recorded.organization_id, sha] = stored
        run = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha,
            query_id="Q1",
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
        )
        with pytest.raises(QueryRefusedError) as info:
            _ = [f async for f in recorded.run_named_query(run)]
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_REJECTED,
            f"The query is refused: {Cost.CARTESIAN}",
        )
        assert recorded.started == []


@pytest.mark.contract
class TestGateEntryPoints:
    GATES: ClassVar[dict[str, tuple[str, str]]] = {
        "a": (f"SELECT ?a WHERE {{ GRAPH {{{{data}}}} {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }} }}", Cost.CARTESIAN),
        "b": (
            "SELECT ?focus WHERE { GRAPH {{data}} { ?focus ?p ?o . ?o ?q ?r . ?r ?s ?t . ?t ?u ?v } }",
            Cost.open_patterns(4),
        ),
        "c": (f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus !{Iri.P}+ ?b }} }}", Cost.CLOSURE),
        "exists": (
            f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus {Iri.P} ?b FILTER EXISTS {{ ?x {Iri.Q} ?y }} }} }}",
            Cost.CARTESIAN,
        ),
    }

    @pytest.mark.parametrize("rule", GATES.keys())
    async def test_register_gates_refuses_a_costly_gate_and_registers_nothing(
        self, recorded: RecordingGraph, logs: pytest.LogCaptureFixture, rule: str
    ) -> None:
        logs.set_level(logging.INFO, logger="digitalkin")
        sparql, message = self.GATES[rule]
        fine = Guarded.gate("FINE", f"SELECT ?a WHERE {{ GRAPH {{{{data}}}} {{ ?a {Iri.P} ?b }} }}")
        with pytest.raises(DefinitionInvalidError) as info:
            await recorded.register_gates(
                graph_dto_pb2.RegisterGatesRequest(gates=[fine, Guarded.gate("WIDE", sparql)])
            )
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.GATE_DEFINITION_INVALID,
            Guarded.too_costly("WIDE", message),
            [],
        )
        assert recorded.db.gate_sets == {}
        assert Build.logged(logs, "GRAPH-COST-GUARD-GATE") == [
            f"[VALIDATE GRAPH-COST-GUARD-GATE] gate WIDE refused: {message}"
        ]

    @pytest.mark.parametrize("rule", GATES.keys())
    async def test_a_costly_call_gate_refuses_the_write_and_writes_nothing(
        self, recorded: RecordingGraph, logs: pytest.LogCaptureFixture, rule: str
    ) -> None:
        logs.set_level(logging.INFO, logger="digitalkin")
        sparql, message = self.GATES[rule]
        before = await recorded.snapshot()
        write = Build.patch("g", graph_enums_pb2.USERS, ("c", "q", "d"))
        write.call_gates.append(Guarded.gate("WIDE", sparql))
        with pytest.raises(DefinitionInvalidError) as info:
            await recorded.apply_patch(write)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.GATE_DEFINITION_INVALID,
            Guarded.too_costly("WIDE", message),
            [],
        )
        assert await recorded.snapshot() == before
        assert Build.logged(logs, "GRAPH-COST-GUARD-GATE") == [
            f"[VALIDATE GRAPH-COST-GUARD-GATE] gate WIDE refused: {message}"
        ]

    async def test_the_focus_gate_of_the_service_example(self, recorded: RecordingGraph) -> None:
        refused = Guarded.gate(
            "FOCUS-APART",
            f"ASK {{ $focus a {Iri.C} . ?x {Iri.P} ?y FILTER(ISBLANK(?y)) }}",
            graph_enums_pb2.ASK_FALSE,
        )
        accepted = Guarded.gate(
            "FOCUS-JOINED", f"ASK {{ $focus a {Iri.C} ; {Iri.P} ?y FILTER(ISBLANK(?y)) }}", graph_enums_pb2.ASK_FALSE
        )
        with pytest.raises(DefinitionInvalidError) as info:
            await recorded.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[refused]))
        assert info.value.message == Guarded.too_costly("FOCUS-APART", Cost.CARTESIAN)
        registered = await recorded.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[accepted]))
        assert [g.gate_id for g in registered.gates] == ["FOCUS-JOINED"]

    async def test_a_gate_connected_through_its_focus_is_registered_and_runs(self, recorded: RecordingGraph) -> None:
        gate = Guarded.gate(
            "JOINED", f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus {Iri.P} ?b . ?c {Iri.Q} ?focus }} }}"
        )
        registered = await recorded.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert [g.gate_id for g in registered.gates] == ["JOINED"]
        write = Build.patch("g", graph_enums_pb2.USERS, ("c", "q", "a"))
        write.call_gates.append(gate)
        with pytest.raises(GateViolationError) as info:
            await recorded.apply_patch(write)
        verdict = info.value.gate_report.verdicts[0]
        assert (info.value.reason, verdict.gate_id, verdict.status, verdict.row_count) == (
            graph_enums_pb2.GATE_VIOLATION,
            "JOINED",
            graph_enums_pb2.FAIL,
            1,
        )


@pytest.mark.contract
class TestUpdateEntryPoint:
    UPDATES: ClassVar[dict[str, tuple[str, str, list[str]]]] = {
        "a-delete-insert": (
            f"DELETE {{ ?a {Iri.P} ?b }} WHERE {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }}",
            Cost.CARTESIAN,
            Cost.CARTESIAN_HINTS,
        ),
        "a-insert": (
            f"INSERT {{ ?a {Iri.R} ?b }} WHERE {{ ?a {Iri.P} ?b OPTIONAL {{ ?c {Iri.Q} ?d }} }}",
            Cost.CARTESIAN,
            Cost.CARTESIAN_HINTS,
        ),
        "a-delete-where": (
            f"DELETE WHERE {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }}",
            Cost.CARTESIAN,
            Cost.CARTESIAN_HINTS,
        ),
        "a-exists": (
            f"DELETE {{ ?a {Iri.P} ?b }} WHERE {{ ?a {Iri.P} ?b FILTER EXISTS {{ ?x {Iri.Q} ?y }} }}",
            Cost.CARTESIAN,
            Cost.CARTESIAN_HINTS,
        ),
        "b": (
            "DELETE WHERE { ?a ?b ?c . ?c ?d ?e . ?e ?f ?g . ?g ?h ?i }",
            Cost.open_patterns(4),
            Cost.OPEN_HINTS,
        ),
        "c": (
            f"DELETE {{ ?a {Iri.P} ?b }} WHERE {{ ?a !{Iri.P}* ?b }}",
            Cost.CLOSURE,
            Cost.CLOSURE_HINTS,
        ),
    }

    @pytest.mark.parametrize("name", UPDATES.keys())
    async def test_a_costly_where_is_refused_and_nothing_is_written(
        self, recorded: RecordingGraph, logs: pytest.LogCaptureFixture, name: str
    ) -> None:
        logs.set_level(logging.INFO, logger="digitalkin")
        update, message, hints = self.UPDATES[name]
        before = await recorded.snapshot()
        with pytest.raises(QueryRefusedError) as info:
            await recorded.apply_patch(Guarded.update(update))
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            message,
            hints,
        )
        assert await recorded.snapshot() == before
        assert Build.logged(logs, "GRAPH-COST-GUARD-UPDATE") == [
            f"[VALIDATE GRAPH-COST-GUARD-UPDATE] update refused: {message}"
        ]

    async def test_a_where_after_another_operation_is_refused_before_its_cost_is_weighed(
        self, recorded: RecordingGraph
    ) -> None:
        before = await recorded.snapshot()
        update = f"DELETE WHERE {{ ?a {Iri.P} ?b }} ; DELETE WHERE {{ ?a {Iri.P} ?b . ?c {Iri.Q} ?d }}"
        with pytest.raises(QueryRefusedError) as info:
            await recorded.apply_patch(Guarded.update(update))
        assert info.value.message == "A WHERE operation must come first in its update"
        assert await recorded.snapshot() == before

    async def test_a_connected_where_is_applied(self, recorded: RecordingGraph) -> None:
        update = f"DELETE {{ ?a {Iri.P} ?b }} WHERE {{ ?a {Iri.P} ?b FILTER EXISTS {{ ?a {Iri.P} ?x }} }}"
        await recorded.apply_patch(Guarded.update(update))
        assert (await recorded.snapshot())[1] == 0

    async def test_data_blocks_have_no_where_to_guard(self, recorded: RecordingGraph) -> None:
        await recorded.apply_patch(
            Guarded.update(f"INSERT DATA {{ <urn:c> {Iri.Q} <urn:d> . <urn:e> {Iri.R} <urn:f> }}")
        )
        assert (await recorded.snapshot())[1] == 3

    async def test_a_where_that_does_not_parse_is_a_syntax_error_not_a_cost(self, recorded: RecordingGraph) -> None:
        with pytest.raises(QueryRefusedError) as info:
            await recorded.apply_patch(Guarded.update(f"DELETE WHERE {{ ?a {Iri.P} }}"))
        assert info.value.reason == graph_enums_pb2.QUERY_SYNTAX


@pytest.mark.contract
class TestGeneratedGates:
    """Every gate the SDK builds itself passes the guard the service applies to a gate."""

    @staticmethod
    def refused(gates: Any) -> list[str]:
        """The ids of the gates the guard refuses.

        Args:
            gates: ``GateDefinition`` messages.

        Returns:
            The refused ids.
        """
        out = []
        for gate in gates:
            try:
                GraphChecks.cost_guard(EmbeddedSparql.PLACEHOLDER.sub("<urn:dk:placeholder>", gate.sparql))
            except QueryRefusedError:
                out.append(gate.gate_id)
        return out

    @pytest.mark.parametrize(
        ("schema", "count"),
        [("default", 34), ("telos", 29), ("advanced", 5), ("rules_tests", 24), ("matrix", 93)],
    )
    def test_the_compiled_gates_of_every_schema_are_accepted(self, schema: str, count: int) -> None:
        rules = {
            "default": DefaultSchema.rules,
            "telos": Schemas.telos,
            "advanced": Schemas.advanced,
            "rules_tests": Schemas.rules_tests,
            "matrix": lambda: Schemas.matrix_rules()[0],
        }[schema]()
        assert (len(rules.gates), self.refused(rules.gates)) == (count, [])

    @pytest.mark.parametrize(
        ("name", "ontology", "count"),
        [
            ("default", DefaultSchema.ONTOLOGY, 8),
            ("telos", Schemas.TELOS_ONTOLOGY, 9),
            ("advanced", Schemas.ADVANCED_ONTOLOGY, 8),
        ],
    )
    def test_the_strict_builtins_and_acyclic_gates_of_an_ontology_are_accepted(
        self, name: str, ontology: str, count: int
    ) -> None:
        triples = [q.triple for q in ox.parse(ontology, format=ox.RdfFormat.TURTLE)]
        gates = EmbeddedBuiltins(triples).gates
        assert (name, len(gates), self.refused(gates)) == (name, count, [])

    def test_a_node_level_gate_tests_the_focus_which_a_bind_does_not_connect(
        self, logs: pytest.LogCaptureFixture
    ) -> None:
        logs.set_level(logging.INFO, logger="digitalkin")
        expr = f'(!isLiteral(?value) && EXISTS {{ VALUES ?c {{ {Iri.C} }} ?value a ?c }} && ?value != "?value")'
        sparql = SparqlText.value_gate(f"{{ ?tx {Iri.P} ?focus }}", None, expr)
        assert sparql == (
            "SELECT DISTINCT ?focus ?value WHERE { GRAPH {{data}} { { ?tx <http://example.org/p> ?focus } "
            "BIND(?focus AS ?value) FILTER(!((!isLiteral(?focus) && EXISTS { VALUES ?c { <http://example.org/C> } "
            '?focus a ?c } && ?focus != "?value"))) } }'
        )
        assert GraphChecks.cost_guard(EmbeddedSparql.PLACEHOLDER.sub("<urn:dk:placeholder>", sparql)) is None
        assert Build.logged(logs, "GRAPH-COST-GUARD-GENERATED") == [
            f"[VALIDATE GRAPH-COST-GUARD-GENERATED] node-level gate reads ?focus, not a BIND of it: {expr}"
        ]

    def test_a_gate_over_a_path_keeps_its_value_variable(self) -> None:
        sparql = SparqlText.value_gate(f"{{ ?focus a {Iri.C} }}", Iri.P, "isLiteral(?value)")
        assert sparql == (
            "SELECT DISTINCT ?focus ?value WHERE { GRAPH {{data}} { { ?focus a <http://example.org/C> } "
            "?focus <http://example.org/p> ?value FILTER(!(isLiteral(?value))) } }"
        )


@pytest.mark.unit
class TestOnePass:
    """A LOCAL gate over many touched nodes is rewritten to run once, as the service's ``onePassQuery`` does."""

    @pytest.mark.parametrize(
        ("gate", "once"),
        [
            ("ASK { $focus <urn:p> ?o }", "SELECT DISTINCT ?focus { $focus <urn:p> ?o }"),
            (
                "ASK { GRAPH <urn:g> { { $focus <urn:p> ?o } } } LIMIT 1",
                "SELECT DISTINCT ?focus { GRAPH <urn:g> { { $focus <urn:p> ?o } } } ",
            ),
            (
                'SELECT ?focus WHERE { ?focus <urn:p> "LIMIT 3" } LIMIT 5',
                'SELECT ?focus WHERE { ?focus <urn:p> "LIMIT 3" } ',
            ),
            (
                "SELECT ?focus WHERE { { SELECT ?focus WHERE { ?focus <urn:p> ?o } LIMIT 3 } }",
                "SELECT ?focus WHERE { { SELECT ?focus WHERE { ?focus <urn:p> ?o } LIMIT 3 } }",
            ),
            ("SELECT * WHERE { ?s ?focus ?o }", "SELECT * WHERE { ?s ?focus ?o }"),
            ("ask { $focus <urn:p>/<urn:q> ?o } limit 2", "SELECT DISTINCT ?focus { $focus <urn:p>/<urn:q> ?o } "),
        ],
        ids=["ask", "graph and group, outer limit", "limit in a string", "sub-query limit", "star", "lowercase path"],
    )
    def test_a_gate_bound_by_a_triple_every_solution_crosses_runs_once(self, gate: str, once: str) -> None:
        assert GraphChecks.one_pass(gate) == once

    @pytest.mark.parametrize(
        "gate",
        [
            "SELECT ?focus WHERE { ?focus <urn:p> ?o } OFFSET 1",
            "ASK { $focus <urn:p> $this }",
            "ASK { ?s <urn:p> ?o FILTER(?s = $focus) }",
            "ASK { ?s <urn:p> ?o BIND(?s AS ?focus) }",
            "ASK { ?s <urn:p> ?o OPTIONAL { $focus <urn:q> ?s } }",
            "ASK { { $focus <urn:p> ?o } UNION { $focus <urn:q> ?o } }",
            "ASK { ?s <urn:p> ?o MINUS { $focus <urn:q> ?s } }",
            "ASK { VALUES ?focus { <urn:a> } ?s <urn:p> ?o }",
            "SELECT ?focus WHERE { ?focus <urn:p> ?o { SELECT ?o WHERE { ?focus <urn:q> ?o } } }",
            "SELECT ?x WHERE { ?focus <urn:p> ?x }",
        ],
        ids=[
            "offset",
            "focus and this",
            "filter",
            "bind",
            "optional",
            "union",
            "minus",
            "values",
            "sub-query not projecting it",
            "select not projecting it",
        ],
    )
    def test_a_gate_one_pass_would_change_runs_node_by_node(self, gate: str) -> None:
        assert GraphChecks.one_pass(gate) is None


@pytest.mark.unit
class TestRegexRules:
    """The service's regex rules (regex-rules.ts), checked before any query, gate or update WHERE runs."""

    @staticmethod
    def problem(call: str) -> str | None:
        """The refusal of a gate or update WHERE filtering on a call.

        Args:
            call: A ``REGEX`` / ``REPLACE`` call over ``?o``.

        Returns:
            The refusal message, or ``None`` when the WHERE is accepted.
        """
        try:
            GraphChecks.cost_guard(f"SELECT ?s WHERE {{ ?s ?p ?o FILTER(STR({call}) != '') }}")
        except QueryRefusedError as e:
            refused = e
        else:
            return None
        assert (refused.reason, list(refused.hints)) == (graph_enums_pb2.QUERY_REJECTED, [])
        return refused.message

    @pytest.mark.parametrize("pattern", ["^task_[0-9]+$", "ab|cd", "(foo|bar)+", "[a-z]{2,5}", "(?i)^Ship", "a\\+b"])
    def test_a_portable_pattern_is_accepted(self, pattern: str) -> None:
        assert self.problem(f"REGEX(?o, {json.dumps(pattern)})") is None

    @pytest.mark.parametrize(
        ("pattern", "problem"),
        [
            ("(a+)+$", "nested quantifiers (like (a+)+) backtrack without end"),
            ("(a*)*", "nested quantifiers (like (a+)+) backtrack without end"),
            ("((ab)+c)*", "nested quantifiers (like (a+)+) backtrack without end"),
            ("(a+)+$" + "x" * 200, "nested quantifiers (like (a+)+) backtrack without end"),
            ("(a|a)+", "a repeated group whose alternatives overlap (like (a|a)+) backtracks without end"),
            ("(a|ab)*", "a repeated group whose alternatives overlap (like (a|a)+) backtracks without end"),
            ("a(?=b)", "a lookaround ((?=, (?!, (?<=, (?<!) is not portable to Oxigraph (Rust regex)"),
            ("(?<!x)y", "a lookaround ((?=, (?!, (?<=, (?<!) is not portable to Oxigraph (Rust regex)"),
            ("(a)\\1", "a backreference is not portable to Oxigraph (Rust regex)"),
            ("(", "syntax error (unbalanced parenthesis)"),
        ],
    )
    def test_a_pattern_that_backtracks_or_does_not_port_is_refused(self, pattern: str, problem: str) -> None:
        assert self.problem(f"REGEX(?o, {json.dumps(pattern)})") == f"regex {json.dumps(pattern)}: {problem}"

    def test_length_counts_utf16_code_units_and_flags_are_i_s_m_x_q(self) -> None:
        assert self.problem(f'REGEX(?o, "{"a" * 257}")') == "regex pattern of 257 characters: at most 256 are allowed"
        assert (
            self.problem(f'REGEX(?o, "{chr(0x1D4B3) * 129}")')
            == "regex pattern of 258 characters: at most 256 are allowed"
        )
        assert self.problem(f'REGEX(?o, "{chr(0x1D4B3) * 128}")') is None
        assert self.problem('REGEX(?o, "a", "g")') == 'regex flags "g": only the flags i, s, m, x and q are allowed'
        assert self.problem('REGEX(?o, "a", "imsxq")') is None
        assert self.problem('REGEX(?o, "(a+)+(", "q")') is None

    @pytest.mark.parametrize(
        ("call", "name"),
        [
            ("REGEX(?o, ?p)", "REGEX"),
            ('REGEX(?o, "a", ?p)', "REGEX"),
            ('REPLACE(?o, STR(?p), "b")', "REPLACE"),
            ('REPLACE(?o, "a", "b", CONCAT("i", ""))', "REPLACE"),
        ],
    )
    def test_a_pattern_or_flags_not_a_string_literal_is_refused(self, call: str, name: str) -> None:
        assert self.problem(call) == (
            f"the pattern and flags of {name}() must be string literals, checked before the query runs"
        )

    def test_a_query_reports_every_problem_and_a_gate_the_first(self) -> None:
        sparql = 'SELECT ?s WHERE { ?s ?p ?o FILTER(REGEX(?o, ?p) || REGEX(?o, "(a|a)+")) }'
        overlap = 'regex "(a|a)+": a repeated group whose alternatives overlap (like (a|a)+) backtracks without end'
        literal = "the pattern and flags of REGEX() must be string literals, checked before the query runs"
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.query_cost(sparql)
        assert (info.value.message, list(info.value.hints)) == (f"The query is refused: {literal}", [literal, overlap])
        with pytest.raises(QueryRefusedError) as info:
            GraphChecks.cost_guard(sparql)
        assert (info.value.message, list(info.value.hints)) == (literal, [])
