"""Compiled gates registered and enforced through DefaultGraph (RegisterGates, ListGates, CreateGraph, ApplyPatch, Validate)."""

import hashlib
import itertools

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from google.protobuf.json_format import MessageToDict
from tests.services.graph.rules.helpers import Logs, Rules, Wire

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GateViolationError
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.rules import RuleCompiler, RuleOptions
from digitalkin.services.graph.rules.compiler import CompiledRules

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Bound:
    """Alice with the SHACL gates of the rules tests registered and bound to her graph ``g``."""

    def __init__(self, alice: DefaultGraph, rules: CompiledRules, sha: str) -> None:
        self.alice = alice
        self.rules = rules
        self.sha = sha

    @classmethod
    async def make(cls, alice: DefaultGraph, db: EmbeddedGraphDb, options: RuleOptions | None = None) -> "Bound":
        """Freeze the clock, compile, register and create ``g`` bound to the set."""
        db.clock = lambda: 0.0
        rules = RuleCompiler.compile(
            ontology=Rules.ONTOLOGY, shapes=Rules.SHAPES, strict_builtins=False, options=options
        )
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=rules.gates))).gate_set_sha256
        await alice.create_graph(Wire.create("g", sha))
        return cls(alice, rules, sha)

    async def head(self) -> tuple[int, int]:
        """(version, triple count) of ``g``."""
        graph = (await self.alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Wire.ref()))).graph
        return graph.version, graph.triple_count

    def gate(self, family: str) -> graph_messages_pb2.GateDefinition:
        """The only compiled gate of a family."""
        (gate,) = (g for g in self.rules.gates if g.gate_id.split(":")[0] == family)
        return gate


@pytest.fixture
async def bound(alice: DefaultGraph, db: EmbeddedGraphDb) -> Bound:
    return await Bound.make(alice, db)


@pytest.mark.contract
class TestRegistration:
    async def test_the_set_is_content_addressed_whatever_the_order(self, bound: Bound) -> None:
        again = await bound.alice.register_gates(
            graph_dto_pb2.RegisterGatesRequest(gates=list(reversed(bound.rules.gates)))
        )
        assert again.gate_set_sha256 == bound.sha

    async def test_the_graph_lists_its_bound_gates_described_by_id_and_no_builtin_on_an_open_graph(
        self, bound: Bound
    ) -> None:
        listed = await bound.alice.list_gates(graph_dto_pb2.ListGatesRequest(graph=Wire.ref()))
        assert listed.gate_set_sha256 == bound.sha
        assert [g.gate_id for g in listed.gates] == sorted(g.gate_id for g in bound.rules.gates)
        assert (listed.pagination.total_count, listed.pagination.total_pages) == (14, 1)
        compiled = {g.gate_id: g for g in bound.rules.gates}
        for g in listed.gates:
            assert g.sparql_sha256 == hashlib.sha256(" ".join(g.sparql.split()).encode()).hexdigest()
            assert (g.builtin, g.version, g.scope_class, g.severity, g.sparql) == (
                False,
                "1",
                graph_enums_pb2.LOCAL,
                compiled[g.gate_id].severity,
                compiled[g.gate_id].sparql,
            )


@pytest.mark.contract
class TestEnforcement:
    async def test_a_valid_patch_commits_with_every_gate_passed_in_order_on_the_touched_nodes(
        self, bound: Bound
    ) -> None:
        result = await bound.alice.apply_patch(Wire.patch(Rules.P + 'ex:a a ex:Person ; ex:name "Ann" ; ex:age 3 .'))
        report = result.gate_report
        evaluated = EmbeddedGates.set_sha([EmbeddedGates.describe(g) for g in bound.rules.gates])
        assert (report.passed, report.gate_set_sha256) == (True, evaluated)
        assert Wire.outcome(report) == [(g.gate_id, "PASS") for g in bound.rules.gates]
        assert {(v.delta_only, v.row_count, len(v.rows)) for v in report.verdicts} == {(True, 0, 0)}
        assert await bound.head() == (2, 3)

    async def test_a_violation_on_the_second_subject_blocks_with_its_gate_and_row(self, bound: Bound) -> None:
        with pytest.raises(GateViolationError) as info:
            await bound.alice.apply_patch(Wire.patch(Rules.P + 'ex:b a ex:Person ; ex:name "Bob" . ex:c a ex:Person .'))
        assert (info.value.reason_name, info.value.message) == ("GATE_VIOLATION", "a blocking gate failed")
        gate = bound.gate("SHACL-MINCOUNT")
        failed = [v for v in info.value.gate_report.verdicts if v.status != graph_enums_pb2.PASS]
        assert [MessageToDict(v) for v in failed] == [
            {
                "gateId": gate.gate_id,
                "version": "1",
                "status": "FAIL",
                "severity": "BLOCKING",
                "rowCount": "1",
                "rows": [{"focus": "<http://example.org/c>", "count": f'"0"^^<{Rules.XSD}integer>'}],
                "hints": [f"{gate.gate_id}: {gate.description}"],
                "deltaOnly": True,
                "sparqlSha256": hashlib.sha256(" ".join(gate.sparql.split()).encode()).hexdigest(),
                "scopeClass": "LOCAL",
            }
        ]
        assert info.value.gate_report.passed is False
        assert await bound.head() == (1, 0)

    async def test_a_warning_commits_and_the_audit_reports_it_on_the_whole_graph(self, bound: Bound) -> None:
        data = Rules.P + 'ex:a a ex:Person ; ex:name "Ann" ; ex:knows ex:r . ex:r a ex:Thing .'
        committed = await bound.alice.apply_patch(Wire.patch(data))
        warning = bound.gate("SHACL-CLASS")
        assert committed.gate_report.passed is True
        assert [
            (v.gate_id, v.status, v.severity)
            for v in committed.gate_report.verdicts
            if v.status != graph_enums_pb2.PASS
        ] == [(warning.gate_id, graph_enums_pb2.FAIL, graph_enums_pb2.WARNING)]
        result = await bound.alice.validate(Wire.audit())
        assert (result.verdict, result.graph_version, result.report.passed) == (graph_enums_pb2.AUDIT_PASS, 2, True)
        failed = [v for v in result.report.verdicts if v.status != graph_enums_pb2.PASS]
        assert [(v.gate_id, v.status, v.delta_only, [dict(r) for r in v.rows]) for v in failed] == [
            (
                warning.gate_id,
                graph_enums_pb2.FAIL,
                False,
                [{"focus": "<http://example.org/a>", "value": "<http://example.org/r>"}],
            )
        ]

    async def test_rows_are_capped_at_twenty_by_default_and_counted_in_full(self, bound: Bound) -> None:
        data = Rules.P + " ".join(f"ex:p{i} a ex:Person ." for i in range(25))
        with pytest.raises(GateViolationError) as info:
            await bound.alice.apply_patch(Wire.patch(data))
        (verdict,) = (v for v in info.value.gate_report.verdicts if v.status == graph_enums_pb2.FAIL)
        assert (verdict.row_count, len(verdict.rows)) == (25, 20)

    async def test_max_rows_of_the_options_caps_the_rows(self, alice: DefaultGraph, db: EmbeddedGraphDb) -> None:
        bound = await Bound.make(alice, db, RuleOptions(max_rows=2))
        assert {g.max_rows for g in bound.rules.gates} == {2}
        with pytest.raises(GateViolationError) as info:
            await bound.alice.apply_patch(
                Wire.patch(Rules.P + "ex:x a ex:Person . ex:y a ex:Person . ex:z a ex:Person .")
            )
        (verdict,) = (v for v in info.value.gate_report.verdicts if v.status == graph_enums_pb2.FAIL)
        assert (verdict.row_count, len(verdict.rows)) == (3, 2)


@pytest.mark.edge_case
class TestBudgets:
    async def test_a_gate_over_its_budget_fails_closed_and_the_write_is_refused(
        self, bound: Bound, db: EmbeddedGraphDb, caplog: pytest.LogCaptureFixture
    ) -> None:
        ticks = itertools.count()
        db.clock = lambda: float(next(ticks))
        with Logs.attached(caplog), pytest.raises(GateViolationError) as info:
            await bound.alice.apply_patch(Wire.patch(Rules.P + 'ex:a a ex:Person ; ex:name "Ann" .'))
        verdicts = info.value.gate_report.verdicts
        assert [v.gate_id for v in verdicts] == [g.gate_id for g in bound.rules.gates]
        assert {(v.status, v.over_budget, v.elapsed_ms) for v in verdicts} == {
            (graph_enums_pb2.GATE_ERROR, True, 1000.0)
        }
        assert [m for m in caplog.messages if m.startswith("Gate with")] == [
            f"Gate with sparql_sha256 {v.sparql_sha256} failed closed: it took 1000 ms, over its budget of 250 ms"
            for v in verdicts
        ]
        assert await bound.head() == (1, 0)
