"""DefaultGraph hooks of the rule compiler: the function matrix at registration, ``NOW()`` replaced by ``evaluated_at``."""

import datetime as dt
import re
from typing import ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.rules.helpers import Rules, Wire

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb
from digitalkin.services.graph.errors import DefinitionInvalidError

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Gates:
    """One GLOBAL warning gate, and the graph it is bound to."""

    FIXED: ClassVar[dt.datetime] = dt.datetime(2026, 11, 30, 9, 43, 34, 41080, tzinfo=dt.UTC)
    NOW: ClassVar[str] = '"2026-11-30T09:43:34.04108Z"^^<http://www.w3.org/2001/XMLSchema#dateTime>'
    OLD: ClassVar[str] = "'2000-01-01T00:00:00Z'^^<http://www.w3.org/2001/XMLSchema#dateTime>"

    @staticmethod
    def one(gate_id: str, sparql: str) -> graph_messages_pb2.GateDefinition:
        """A GLOBAL warning gate, pass when empty."""
        return graph_messages_pb2.GateDefinition(
            gate_id=gate_id,
            version="1",
            sparql=sparql,
            pass_when=graph_enums_pb2.EMPTY,
            scope_class=graph_enums_pb2.GLOBAL,
            severity=graph_enums_pb2.WARNING,
        )

    @classmethod
    async def audit(
        cls, alice: DefaultGraph, db: EmbeddedGraphDb, gate_id: str, sparql: str
    ) -> graph_dto_pb2.ValidationResult:
        """Bind the gate, write one person and audit the graph with the wall clock fixed at ``FIXED``."""
        db.now = lambda: cls.FIXED
        request = graph_dto_pb2.RegisterGatesRequest(gates=[cls.one(gate_id, sparql)])
        sha = (await alice.register_gates(request)).gate_set_sha256
        await alice.create_graph(Wire.create("g", sha))
        await alice.apply_patch(Wire.patch(Rules.P + 'ex:a a ex:Person ; ex:name "Ann" .'))
        return await alice.validate(Wire.audit())


@pytest.mark.validation
class TestFunctionMatrixAtRegistration:
    @pytest.mark.parametrize(
        ("sparql", "problem"),
        [
            ("SELECT ?x WHERE { BIND(UUID() AS ?x) }", "UUID: not reproducible (its value differs between runs)"),
            ("SELECT ?x WHERE { BIND(RAND() AS ?x) }", "RAND: not reproducible (its value differs between runs)"),
            (
                "SELECT ?x WHERE { BIND(<http://example.org/fn>(1) AS ?x) }",
                "http://example.org/fn: not a SPARQL 1.1 function (unknown function)",
            ),
        ],
    )
    async def test_a_function_outside_the_matrix_is_refused_and_nothing_is_registered(
        self, alice: DefaultGraph, db: EmbeddedGraphDb, sparql: str, problem: str
    ) -> None:
        good = Gates.one("GOOD", "SELECT ?x WHERE { ?x a ?c FILTER(false) }")
        with pytest.raises(DefinitionInvalidError) as info:
            await alice.register_gates(
                graph_dto_pb2.RegisterGatesRequest(gates=[good, Gates.one("NOT-REPRODUCIBLE", sparql)])
            )
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED,
            f"gate uses functions outside the function matrix: {problem}",
        )
        assert db.gate_sets == {}

    async def test_now_is_accepted_and_the_gate_is_listed_by_its_set(self, alice: DefaultGraph) -> None:
        sparql = f"SELECT ?now WHERE {{ BIND(NOW() AS ?now) FILTER(?now < {Gates.OLD}) }}"
        registered = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Gates.one("FRESH", sparql)]))
        assert re.fullmatch(r"[0-9a-f]{64}", registered.gate_set_sha256)
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=registered.gate_set_sha256))
        assert [(g.gate_id, g.sparql) for g in listed.gates] == [("FRESH", sparql)]


@pytest.mark.contract
class TestNowReplacedByEvaluatedAt:
    @pytest.mark.parametrize(
        ("sparql", "status", "rows"),
        [
            (f"SELECT ?now WHERE {{ BIND(NOW() AS ?now) FILTER(?now < {Gates.OLD}) }}", graph_enums_pb2.PASS, []),
            (
                f"SELECT ?now WHERE {{ BIND(NOW() AS ?now) FILTER(?now > {Gates.OLD}) }}",
                graph_enums_pb2.FAIL,
                [{"now": Gates.NOW}],
            ),
            (
                f"SELECT ?now WHERE {{ {{ SELECT ?now WHERE {{ BIND(now() AS ?now) }} }} FILTER(?now > {Gates.OLD}) }}",
                graph_enums_pb2.FAIL,
                [{"now": Gates.NOW}],
            ),
            (
                (
                    f"SELECT ?now WHERE {{ BIND(1 AS ?x) FILTER EXISTS {{ {{ SELECT ?now WHERE {{ BIND(NOW() AS ?now) }} }} "
                    f"FILTER(?now > {Gates.OLD}) }} }}"
                ),
                graph_enums_pb2.FAIL,
                [{}],
            ),
        ],
    )
    async def test_the_gate_reads_the_receipt_time_at_any_depth(
        self, alice: DefaultGraph, db: EmbeddedGraphDb, sparql: str, status: int, rows: list[dict[str, str]]
    ) -> None:
        result = await Gates.audit(alice, db, "CLOCK", sparql)
        assert result.report.evaluated_at.ToDatetime(tzinfo=dt.UTC) == Gates.FIXED
        (verdict,) = result.report.verdicts
        assert (verdict.gate_id, verdict.status, [dict(r) for r in verdict.rows]) == ("CLOCK", status, rows)

    async def test_the_same_receipt_time_replays_the_same_verdict(
        self, alice: DefaultGraph, db: EmbeddedGraphDb
    ) -> None:
        sparql = f"SELECT ?now WHERE {{ {{ SELECT ?now WHERE {{ BIND(NOW() AS ?now) }} }} FILTER(?now > {Gates.OLD}) }}"
        first = await Gates.audit(alice, db, "CLOCK", sparql)
        second = await alice.validate(Wire.audit())
        assert second.report.evaluated_at == first.report.evaluated_at
        assert [dict(r) for r in second.report.verdicts[0].rows] == [dict(r) for r in first.report.verdicts[0].rows]

    async def test_now_in_a_string_or_a_comment_is_left_alone(self, alice: DefaultGraph, db: EmbeddedGraphDb) -> None:
        result = await Gates.audit(alice, db, "TXT", "SELECT ?x WHERE { BIND('NOW()' AS ?x) } # NOW()")
        (verdict,) = result.report.verdicts
        assert [dict(r) for r in verdict.rows] == [{"x": '"NOW()"'}]


@pytest.mark.validation
class TestCallGates:
    async def test_a_call_gate_with_an_unknown_function_is_refused_and_nothing_is_written(
        self, alice: DefaultGraph
    ) -> None:
        await alice.create_graph(Wire.create())
        gate = Gates.one("CALL-FN", "SELECT ?x WHERE { BIND(<http://example.org/fn>(1) AS ?x) }")
        with pytest.raises(DefinitionInvalidError) as info:
            await alice.apply_patch(Wire.patch(Rules.P + 'ex:a ex:name "Ann" .', call_gates=[gate]))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED,
            "gate uses functions outside the function matrix: http://example.org/fn: not a SPARQL 1.1 function (unknown function)",
        )
        graph = (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Wire.ref()))).graph
        assert (graph.version, graph.triple_count) == (1, 0)
