"""Mutation runner: each gate fails on its breaking edit and passes on the neighbour; a gate that never fires breaks the suite."""

import collections
import dataclasses
from collections.abc import Callable

import pytest
from tests.services.graph.testing.schemas import Schemas

from digitalkin.services.graph.rules.compiler import CompiledRules
from digitalkin.services.graph.rules.mutation import Mutation
from digitalkin.services.graph.testing import (
    DefaultSchema,
    GateEvaluator,
    GateNeverFiresError,
    InstanceGenerator,
    MutationReport,
    MutationRunner,
)

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(120)]


class Runs:
    """One mutation run on the generated instances."""

    @staticmethod
    def run(rules: CompiledRules, extra: tuple[Mutation, ...] | list[Mutation] = ()) -> MutationReport:
        """Run the grid plus ``extra``."""
        return MutationRunner(rules, InstanceGenerator(rules).instances()).run(extra)


@pytest.mark.contract
class TestEveryGateFires:
    @pytest.mark.parametrize(
        ("schema", "labels", "synthesized"),
        [
            (
                Schemas.rules_tests,
                {"grid": 19, "synthesized": 4, "self-loop": 1, "2-cycle": 1, "long-cycle": 1},
                {"ONT-DOMAIN": 3, "SHACL-SPARQL": 1},
            ),
            (
                DefaultSchema.rules,
                {"grid": 25, "synthesized": 8, "self-loop": 1, "2-cycle": 1, "long-cycle": 1},
                {"ONT-DOMAIN": 7, "SHACL-SPARQL": 1},
            ),
        ],
        ids=["rules-tests", "default"],
    )
    def test_every_gate_is_proven_by_the_grid_or_by_search(
        self, schema: Callable[[], CompiledRules], labels: dict[str, int], synthesized: dict[str, int]
    ) -> None:
        rules = schema()
        report = Runs.run(rules)
        report.assert_all_fire()
        assert (report.unproven, report.fired()) == ((), {g.gate_id for g in rules.gates})
        assert collections.Counter(p.label for p in report.proofs) == labels
        assert (
            collections.Counter(p.gate_id.split(":")[0] for p in report.proofs if p.label == "synthesized")
            == synthesized
        )
        assert [
            (p.gate_id, p.ok, p.broken_rows, p.detail)
            for p in report.proofs
            if not p.ok or p.broken_rows < 1 or p.detail
        ] == []

    def test_every_grid_row_is_replayed_and_search_covers_exactly_the_rest(self) -> None:
        rules = Schemas.rules_tests()
        report = Runs.run(rules)
        grid = {(p.gate_id, p.component) for p in report.proofs if p.label != "synthesized"}
        assert grid == {(m.gate_id, m.component) for m in rules.mutations}
        searched = {p.gate_id for p in report.proofs if p.label == "synthesized"}
        assert searched == {g.gate_id for g in rules.gates} - {m.gate_id for m in rules.mutations}

    def test_acyclic_gate_fails_on_a_self_loop_a_2_cycle_and_a_long_cycle(self) -> None:
        report = Runs.run(DefaultSchema.rules())
        acyclic = [p for p in report.proofs if p.gate_id.startswith("ONT-ACYCLIC")]
        assert [(p.label, p.ok, p.broken_rows, len(p.broken), len(p.neighbour)) for p in acyclic] == [
            ("self-loop", True, 1, 3, 3),
            ("2-cycle", True, 2, 4, 4),
            ("long-cycle", True, 6, 8, 8),
        ]
        assert acyclic[2].broken != acyclic[2].neighbour

    def test_advanced_sparql_gates_with_hand_written_rows(self) -> None:
        rules = Schemas.advanced()
        sparql = {g.gate_id for g in rules.gates if g.gate_id.startswith("SHACL-SPARQL")}
        extra = Schemas.advanced_mutations(rules)
        assert ({m.gate_id for m in extra}, len(sparql)) == (sparql, 4)
        report = Runs.run(rules, extra)
        report.assert_all_fire()
        assert sorted((p.component, p.label, p.broken_rows) for p in report.proofs if p.gate_id in sparql) == [
            ("sh:sparql (aggregate over a join)", "grid", 1),
            ("sh:sparql (aggregate)", "grid", 1),
            ("sh:sparql (functions)", "grid", 1),
            ("sh:sparql (path)", "grid", 1),
        ]


@pytest.mark.contract
class TestTelosSchema:
    def test_every_gate_of_the_telos_ontology_fires(self) -> None:
        rules = Schemas.telos()
        report = Runs.run(rules)
        report.assert_all_fire()
        assert (report.unproven, report.fired()) == ((), {g.gate_id for g in rules.gates})
        assert collections.Counter(p.label for p in report.proofs) == {
            "grid": 17,
            "synthesized": 11,
            "self-loop": 1,
            "2-cycle": 1,
            "long-cycle": 1,
        }
        assert collections.Counter(p.gate_id.split(":")[0] for p in report.proofs) == {
            "ONT-DOMAIN": 11,
            "ONT-RANGE": 11,
            "ONT-ACYCLIC": 3,
            "ONT-FUNCTIONAL": 3,
            "ONT-CARD-MAX": 1,
            "ONT-CARD-MIN": 1,
            "ONT-CLOSED-VOCAB": 1,
        }

    def test_one_valid_instance_per_telos_class(self) -> None:
        rules = Schemas.telos()
        instances = InstanceGenerator(rules).instances()
        assert {k.value: len(v) for k, v in instances.items()} == {
            "kin://kg/Capability": 1,
            "kin://kg/Characteristic": 2,
            "kin://kg/Clause": 1,
            "kin://kg/Cut": 1,
            "kin://kg/Plan": 1,
            "kin://kg/Step": 1,
        }
        gates = GateEvaluator.unbudgeted(rules.gates)
        assert {k: GateEvaluator.failing(gates, v) for k, v in instances.items()} == {k: {} for k in instances}


@pytest.mark.contract
class TestFunctionMatrixGates:
    def test_a_gate_per_matrix_function_fails_armed_and_passes_unarmed(self) -> None:
        rules, rows = Schemas.matrix_rules()
        report = Runs.run(rules, rows)
        report.assert_all_fire()
        assert collections.Counter(g.description.split()[0] for g in rules.gates) == {
            "function": 48,
            "construct": 18,
            "operator": 13,
            "aggregate": 7,
            "cast": 7,
        }
        assert (report.unproven, collections.Counter(p.label for p in report.proofs)) == ((), {"grid": 93})
        assert [(p.gate_id, p.broken_rows) for p in report.proofs if not p.ok or p.broken_rows != 1] == []


@pytest.mark.validation
class TestAGateThatNeverFiresBreaksTheSuite:
    def test_unreachable_gate_is_reported(self) -> None:
        rules = Schemas.rules_tests()
        rules = dataclasses.replace(rules, gates=(*rules.gates, Schemas.never_firing_gate()))
        report = Runs.run(rules)
        assert report.unproven == ("TEST-NEVER",)
        with pytest.raises(GateNeverFiresError) as e:
            report.assert_all_fire()
        assert str(e.value) == "gates that never fire:\nTEST-NEVER (never fires): no witness found by search"

    def test_advanced_gates_without_hand_written_rows_are_reported(self) -> None:
        report = Runs.run(Schemas.advanced())
        assert [g.split(":")[0] for g in report.unproven] == ["SHACL-SPARQL"] * 3
        with pytest.raises(GateNeverFiresError) as e:
            report.assert_all_fire()
        assert str(e.value) == "gates that never fire:\n" + "\n".join(
            f"{g} (SHACL-SPARQL constraint of <http://example.org/AccountShape>): no witness found by search"
            for g in report.unproven
        )

    def test_a_grid_row_that_does_not_break_its_gate_is_reported(self) -> None:
        rules = Schemas.rules_tests()
        row = next(m for m in rules.mutations if m.component == "sh:minCount")
        wrong = dataclasses.replace(row, break_values=row.pass_values, break_context=row.pass_context)
        report = Runs.run(rules, [wrong])
        assert report.unproven == (row.gate_id,)
        with pytest.raises(GateNeverFiresError) as e:
            report.assert_all_fire()
        assert str(e.value) == (
            f'gates that never fire:\n{row.gate_id} (sh:minCount "1"^^<http://www.w3.org/2001/XMLSchema#integer> on '
            "<http://example.org/name>): ok; grid on bare: broken PASS, neighbour PASS"
        )

    def test_a_row_for_an_unknown_gate_is_refused(self) -> None:
        rules = Schemas.rules_tests()
        stray = dataclasses.replace(rules.mutations[0], gate_id="NO-SUCH-GATE")
        with pytest.raises(ValueError, match=r"^mutations for unknown gates: \['NO-SUCH-GATE'\]$"):
            Runs.run(rules, [stray])
