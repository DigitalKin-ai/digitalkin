"""DefaultGraph hooks of the rule compiler: the function matrix at registration, ``NOW()`` replaced by ``evaluated_at``."""

import datetime as dt

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build
from tests.services.graph.rules.helpers import P
from tests.services.graph.rules.test_default_graph_gates import Wire

from digitalkin.services.graph.errors import GraphServiceError

USERS = graph_enums_pb2.USERS


class Gates:
    @staticmethod
    def one(gate_id: str, sparql: str) -> graph_dto_pb2.RegisterGatesRequest:
        return graph_dto_pb2.RegisterGatesRequest(
            gates=[
                graph_messages_pb2.GateDefinition(
                    gate_id=gate_id,
                    version="1",
                    sparql=sparql,
                    pass_when=graph_enums_pb2.EMPTY,
                    scope_class=graph_enums_pb2.GLOBAL,
                    severity=graph_enums_pb2.WARNING,
                )
            ]
        )


class TestFunctionMatrixAtRegistration:
    @pytest.mark.parametrize(
        "sparql",
        [
            "SELECT ?x WHERE { BIND(UUID() AS ?x) }",
            "SELECT ?x WHERE { BIND(RAND() AS ?x) }",
            "SELECT ?x WHERE { BIND(<http://example.org/fn>(1) AS ?x) }",
        ],
    )
    async def test_function_outside_the_matrix_is_refused(self, alice, sparql: str) -> None:
        with pytest.raises(GraphServiceError) as info:
            await alice.register_gates(Gates.one("NOT-REPRODUCIBLE", sparql))
        assert info.value.reason == graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED

    async def test_now_is_accepted(self, alice) -> None:
        sparql = "SELECT ?now WHERE { BIND(NOW() AS ?now) FILTER(?now < '2000-01-01T00:00:00Z'^^<http://www.w3.org/2001/XMLSchema#dateTime>) }"
        assert (await alice.register_gates(Gates.one("FRESH", sparql))).gate_set_sha256


class TestNowReplacedByEvaluatedAt:
    OLD = "'2000-01-01T00:00:00Z'^^<http://www.w3.org/2001/XMLSchema#dateTime>"

    @pytest.mark.parametrize(
        ("sparql", "passes"),
        [
            (f"SELECT ?now WHERE {{ BIND(NOW() AS ?now) FILTER(?now < {OLD}) }}", True),
            (f"SELECT ?now WHERE {{ BIND(NOW() AS ?now) FILTER(?now > {OLD}) }}", False),
            (f"SELECT ?now WHERE {{ {{ SELECT ?now WHERE {{ BIND(now() AS ?now) }} }} FILTER(?now > {OLD}) }}", False),
            (f"SELECT ?now WHERE {{ BIND(1 AS ?x) FILTER EXISTS {{ {{ SELECT ?now WHERE {{ BIND(NOW() AS ?now) }} }} FILTER(?now > {OLD}) }} }}", False),
        ],
    )
    async def test_gate_reads_the_receipt_time(self, alice, sparql: str, passes: bool) -> None:
        sha = (await alice.register_gates(Gates.one("CLOCK", sparql))).gate_set_sha256
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("g", USERS), gate_set_sha256=sha, schema_mode=graph_enums_pb2.OPEN))
        await alice.apply_patch(Wire.patch(P + 'ex:a a ex:Person ; ex:name "Ann" .'))
        result = await alice.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref("g", USERS), whole_graph=True))
        verdict = next(v for v in result.report.verdicts if v.gate_id == "CLOCK")
        assert (verdict.status == graph_enums_pb2.PASS) is passes
        if not passes and "?now" in sparql and "EXISTS" not in sparql:
            # pyoxigraph writes the canonical xsd:dateTime (no trailing zeros): compare instants, not text
            lexical = verdict.rows[0]["now"].split('"')[1]
            seen = dt.datetime.fromisoformat(lexical)
            assert seen == result.report.evaluated_at.ToDatetime(tzinfo=dt.UTC)

    async def test_a_fixed_clock_with_trailing_zeros_is_read_back(self, alice) -> None:
        fixed = dt.datetime(2026, 11, 30, 9, 43, 34, 41080, tzinfo=dt.UTC)
        alice.db.now = lambda: fixed
        sparql = f"SELECT ?now WHERE {{ {{ SELECT ?now WHERE {{ BIND(NOW() AS ?now) }} }} FILTER(?now > {self.OLD}) }}"
        sha = (await alice.register_gates(Gates.one("CLOCK", sparql))).gate_set_sha256
        await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref("g", USERS), gate_set_sha256=sha, schema_mode=graph_enums_pb2.OPEN)
        )
        await alice.apply_patch(Wire.patch(P + 'ex:a a ex:Person ; ex:name "Ann" .'))
        result = await alice.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref("g", USERS), whole_graph=True))
        verdict = next(v for v in result.report.verdicts if v.gate_id == "CLOCK")
        assert result.report.evaluated_at.ToDatetime(tzinfo=dt.UTC) == fixed
        assert verdict.rows[0]["now"].split('"')[1] == "2026-11-30T09:43:34.04108Z"

    async def test_now_in_a_string_or_a_comment_is_left_alone(self, alice) -> None:
        sparql = "SELECT ?x WHERE { BIND('NOW()' AS ?x) } # NOW()"
        sha = (await alice.register_gates(Gates.one("TXT", sparql))).gate_set_sha256
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("g", USERS), gate_set_sha256=sha, schema_mode=graph_enums_pb2.OPEN))
        await alice.apply_patch(Wire.patch(P + 'ex:a a ex:Person ; ex:name "Ann" .'))
        result = await alice.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref("g", USERS), whole_graph=True))
        verdict = next(v for v in result.report.verdicts if v.gate_id == "TXT")
        assert verdict.rows[0]["x"] == '"NOW()"'


class TestCallGatesAndQueries:
    async def test_call_gate_with_unknown_function_is_refused_in_band(self, alice) -> None:
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("g", USERS), schema_mode=graph_enums_pb2.OPEN))
        gate = Gates.one("CALL-FN", "SELECT ?x WHERE { BIND(<http://example.org/fn>(1) AS ?x) }").gates[0]
        with pytest.raises(GraphServiceError) as info:
            await alice.apply_patch(Wire.patch(P + 'ex:a ex:name "Ann" .', call_gates=[gate]))
        assert info.value.reason == graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED
