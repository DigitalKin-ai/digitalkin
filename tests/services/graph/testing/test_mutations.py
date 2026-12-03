"""Mutation runner: each gate fails on its breaking edit and passes on the neighbour; a gate that never fires breaks the suite."""

import dataclasses

import pytest
from tests.services.graph.testing.schemas import Schemas

from digitalkin.services.graph.testing import (
    DefaultSchema,
    GateNeverFiresError,
    InstanceGenerator,
    MutationRunner,
)

pytestmark = pytest.mark.unit


class TestEveryGateFires:
    def run(self, rules, extra=()):
        return MutationRunner(rules, InstanceGenerator(rules).instances()).run(extra)

    @pytest.mark.parametrize("schema", [Schemas.rules_tests, DefaultSchema.rules])
    def test_grid_and_synthesized_rows(self, schema) -> None:
        rules = schema()
        report = self.run(rules)
        report.assert_all_fire()
        assert report.fired() == {g.gate_id for g in rules.gates}
        assert all(p.ok and p.broken and p.broken_rows >= 1 for p in report.proofs)
        assert len(report.proofs) >= len(rules.gates)

    def test_every_grid_row_is_replayed(self) -> None:
        rules = Schemas.rules_tests()
        report = self.run(rules)
        replayed = {(p.gate_id, p.component) for p in report.proofs if p.label != "synthesized"}
        assert {(m.gate_id, m.component) for m in rules.mutations} <= replayed

    def test_gates_without_a_grid_row_are_covered_by_search(self) -> None:
        rules = Schemas.rules_tests()
        report = self.run(rules)
        searched = {p.gate_id for p in report.proofs if p.label == "synthesized"}
        no_row = {g.gate_id for g in rules.gates} - {m.gate_id for m in rules.mutations}
        assert searched == no_row
        assert any(g.startswith("ONT-DOMAIN") for g in searched)
        assert any(g.startswith("SHACL-SPARQL") for g in searched)

    def test_acyclic_gate_fails_on_a_self_loop_a_2_cycle_and_a_long_cycle(self) -> None:
        rules = DefaultSchema.rules()
        report = self.run(rules)
        acyclic = [p for p in report.proofs if p.gate_id.startswith("ONT-ACYCLIC")]
        assert [p.label for p in acyclic] == ["self-loop", "2-cycle", "long-cycle"]
        assert all(p.ok for p in acyclic)
        assert len(acyclic[2].broken) >= len(acyclic[0].broken) + 4  # a chain of five edges closed on the focus
        assert acyclic[2].broken != acyclic[2].neighbour

    def test_advanced_sparql_gates_paths_aggregates_and_functions(self) -> None:
        rules = Schemas.advanced()
        sparql = [g for g in rules.gates if g.gate_id.startswith("SHACL-SPARQL")]
        assert len(sparql) == 4
        extra = Schemas.advanced_mutations(rules)
        assert {m.gate_id for m in extra} == {g.gate_id for g in sparql}
        report = self.run(rules, extra)
        report.assert_all_fire()
        assert {p.component for p in report.proofs} >= {
            "sh:sparql (path)",
            "sh:sparql (aggregate)",
            "sh:sparql (functions)",
            "sh:sparql (aggregate over a join)",
        }


class TestAGateThatNeverFiresBreaksTheSuite:
    def test_unreachable_gate_is_reported(self) -> None:
        rules = Schemas.rules_tests()
        rules = dataclasses.replace(rules, gates=(*rules.gates, Schemas.never_firing_gate()))
        report = MutationRunner(rules, InstanceGenerator(rules).instances()).run()
        assert report.unproven == ("TEST-NEVER",)
        with pytest.raises(GateNeverFiresError, match="TEST-NEVER"):
            report.assert_all_fire()

    def test_advanced_gates_without_hand_written_rows_are_reported(self) -> None:
        rules = Schemas.advanced()
        report = MutationRunner(rules, InstanceGenerator(rules).instances()).run()
        assert len(report.unproven) >= 3
        with pytest.raises(GateNeverFiresError, match="SHACL-SPARQL"):
            report.assert_all_fire()

    def test_a_grid_row_that_does_not_break_its_gate_is_reported(self) -> None:
        rules = Schemas.rules_tests()
        row = next(m for m in rules.mutations if m.component == "sh:minCount")
        wrong = dataclasses.replace(row, break_values=row.pass_values, break_context=row.pass_context)
        report = MutationRunner(rules, InstanceGenerator(rules).instances()).run([wrong])
        assert report.unproven == (row.gate_id,)
        with pytest.raises(GateNeverFiresError, match="broken PASS"):
            report.assert_all_fire()

    def test_a_row_for_an_unknown_gate_is_refused(self) -> None:
        rules = Schemas.rules_tests()
        stray = dataclasses.replace(rules.mutations[0], gate_id="NO-SUCH-GATE")
        with pytest.raises(ValueError, match="NO-SUCH-GATE"):
            MutationRunner(rules, InstanceGenerator(rules).instances()).run([stray])
