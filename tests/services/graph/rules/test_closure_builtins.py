"""Ontology closure, strict profile, strict built-ins and the mutation grid."""

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from tests.services.graph.rules.helpers import DATA, ONTOLOGY, SHAPES, Harness, P

from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules import OntologyClosure, RuleCompiler
from digitalkin.services.graph.rules.triple_index import TripleIndex, Vocab

EX = "http://example.org/"
SUB = ox.NamedNode(Vocab.SUBCLASS)


class TestClosure:
    def test_subclass_closure_is_transitive_and_reflexive(self) -> None:
        closed = OntologyClosure.close(Harness.triples(ONTOLOGY))
        for below, above in (("Employee", "Person"), ("Employee", "Agent"), ("Person", "Agent"), ("Thing", "Thing")):
            assert ox.Triple(ox.NamedNode(EX + below), SUB, ox.NamedNode(EX + above)) in closed
        assert ox.Triple(ox.NamedNode(EX + "Agent"), SUB, ox.NamedNode(EX + "Person")) not in closed

    def test_closure_keeps_the_ontology_and_is_idempotent(self) -> None:
        base = frozenset(Harness.triples(ONTOLOGY))
        closed = OntologyClosure.close(base)
        assert base <= closed
        assert OntologyClosure.close(closed) == closed

    def test_without_reflexive_and_with_properties(self) -> None:
        onto = P + "ex:A a owl:Class . ex:B rdfs:subClassOf ex:A . ex:q rdfs:subPropertyOf ex:p . ex:r rdfs:subPropertyOf ex:q ."
        closed = OntologyClosure.close(Harness.triples(onto), reflexive=False, properties=True)
        assert ox.Triple(ox.NamedNode(EX + "A"), SUB, ox.NamedNode(EX + "A")) not in closed
        assert ox.Triple(ox.NamedNode(EX + "r"), ox.NamedNode(Vocab.SUBPROPERTY), ox.NamedNode(EX + "p")) in closed

    def test_cycle_terminates(self) -> None:
        onto = P + "ex:A rdfs:subClassOf ex:B . ex:B rdfs:subClassOf ex:A ."
        closed = OntologyClosure.close(Harness.triples(onto))
        assert ox.Triple(ox.NamedNode(EX + "A"), SUB, ox.NamedNode(EX + "B")) in closed

    def test_descendants(self) -> None:
        names = [c.value for c in OntologyClosure.descendants(TripleIndex(Harness.triples(ONTOLOGY)), ox.NamedNode(EX + "Agent"))]
        assert names == [EX + "Agent", EX + "Employee", EX + "Person"]

    def test_compiler_returns_closed_ontology(self) -> None:
        rules = RuleCompiler.compile(ontology=ONTOLOGY)
        assert ox.Triple(ox.NamedNode(EX + "Employee"), SUB, ox.NamedNode(EX + "Agent")) in rules.closed_ontology


class TestStrictProfile:
    @pytest.mark.parametrize(
        "extra",
        [
            "ex:A owl:disjointWith ex:B .",
            "ex:p a owl:TransitiveProperty .",
            "ex:A owl:equivalentClass ex:B .",
            "ex:A rdfs:subClassOf [ a owl:Restriction ; owl:onProperty ex:name ; owl:someValuesFrom ex:B ] .",
            "ex:A rdfs:subClassOf [ owl:unionOf ( ex:B ex:C ) ] .",
            'ex:A rdfs:subClassOf [ a owl:Restriction ; owl:onProperty ex:name ; owl:minCardinality "x" ] .',
        ],
    )
    def test_outside_profile_is_refused(self, extra: str) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(ontology=ONTOLOGY + extra)
        assert info.value.reason == graph_enums_pb2.ONTOLOGY_PROFILE_VIOLATION

    def test_fixture_ontology_is_in_profile(self) -> None:
        RuleCompiler.compile(ontology=ONTOLOGY)

    def test_unparsable_document(self) -> None:
        with pytest.raises(DefinitionInvalidError, match="does not parse"):
            RuleCompiler.compile(ontology="ex:a ex:b")


class TestBuiltins:
    @pytest.fixture
    def rules(self):
        return RuleCompiler.compile(ontology=ONTOLOGY)

    def test_families(self, rules) -> None:
        assert {g.gate_id.split(":")[0] for g in rules.gates} == {
            "ONT-CLOSED-VOCAB", "ONT-DOMAIN", "ONT-RANGE", "ONT-CARD-MIN", "ONT-FUNCTIONAL", "ONT-ACYCLIC",
        }  # fmt: skip

    def test_acyclic_is_the_documented_query_and_path_class(self, rules) -> None:
        gate = next(g for g in rules.gates if g.gate_id.startswith("ONT-ACYCLIC"))
        assert gate.scope_class == graph_enums_pb2.PATH
        assert gate.pass_when == graph_enums_pb2.EMPTY
        assert f"?focus <{EX}dependsOn>+ ?focus" in gate.sparql  # a PATH gate is bound to each added edge's subject
        assert gate.sparql.startswith("SELECT DISTINCT ?focus")

    def test_clean_data_passes(self, rules) -> None:
        ok = P + 'ex:a a ex:Employee ; ex:name "A" ; ex:age 3 ; ex:knows ex:b ; ex:email "e" . ex:b a ex:Person ; ex:name "B" .'
        assert Harness.report(rules.gates, ok).passed

    @pytest.mark.parametrize(
        ("data", "family", "who"),
        [
            ("ex:a ex:undeclared 1 .", "ONT-CLOSED-VOCAB", "a"),
            ("ex:a a ex:Alien .", "ONT-CLOSED-VOCAB", "a"),
            ("ex:a ex:age 3 .", "ONT-DOMAIN", "a"),
            ('ex:a a ex:Person ; ex:age "old" .', "ONT-RANGE", "a"),
            ("ex:a a ex:Person ; ex:knows ex:rock . ex:rock a ex:Thing .", "ONT-RANGE", "a"),
            ('ex:a a ex:Person ; ex:name 5 .', "ONT-RANGE", "a"),
            ("ex:a a ex:Employee .", "ONT-CARD-MIN", "a"),
            ('ex:a a ex:Person ; ex:email "x" , "y" .', "ONT-FUNCTIONAL", "a"),
            ("ex:a ex:dependsOn ex:b . ex:b ex:dependsOn ex:a .", "ONT-ACYCLIC", None),
            ("ex:a ex:dependsOn ex:a .", "ONT-ACYCLIC", None),
        ],
    )
    def test_violations(self, rules, data: str, family: str, who: str | None) -> None:
        report = Harness.report(rules.gates, P + data)
        failing = {g.split(":")[0] for g in Harness.failing(report)}
        assert family in failing
        assert not report.passed

    def test_acyclic_follows_sub_properties(self) -> None:
        onto = ONTOLOGY + "ex:needs rdfs:subPropertyOf ex:dependsOn ; a owl:ObjectProperty ."
        rules = RuleCompiler.compile(ontology=onto)
        report = Harness.report(rules.gates, P + "ex:a ex:dependsOn ex:b . ex:b ex:needs ex:a .")
        assert any(g.startswith("ONT-ACYCLIC") for g in Harness.failing(report))

    def test_ontology_larger_than_a_gate_is_refused_clearly(self) -> None:
        classes = "".join(f"ex:C{i}xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx a owl:Class .\n" for i in range(400))
        with pytest.raises(DefinitionInvalidError, match="16 KiB"):
            RuleCompiler.compile(ontology=P + classes + "ex:p a owl:DatatypeProperty .")


class TestMutationGrid:
    @pytest.fixture
    def rules(self):
        return RuleCompiler.compile(ontology=ONTOLOGY, shapes=SHAPES)

    @staticmethod
    def apply(mutation, values, context) -> str:
        focus = ox.NamedNode(Vocab.FOCUS_MUTATION)
        classes = [ox.NamedNode(t.strip("<>")) for t in mutation.targets if t.startswith("<")]
        triples = [ox.Triple(focus, ox.NamedNode(Vocab.TYPE), c) for c in classes[:1]]
        for v in values:
            if mutation.inverse:
                triples.append(ox.Triple(v, ox.NamedNode(mutation.path), focus))
            else:
                triples.append(ox.Triple(focus, ox.NamedNode(mutation.path), v))
        triples += context
        return "".join(f"{t.subject} {t.predicate} {t.object} .\n" for t in triples)

    @staticmethod
    def fails(rules, mutation, nt: str) -> bool:
        report = Harness.report(rules.gates, nt)
        return mutation.gate_id in Harness.failing(report)

    def test_grid_covers_the_constraints(self, rules) -> None:
        gate_ids = {g.gate_id for g in rules.gates}
        assert {m.gate_id for m in rules.mutations} <= gate_ids
        covered = {m.gate_id.split(":")[0] for m in rules.mutations}
        assert {"SHACL-MINCOUNT", "SHACL-MAXCOUNT", "SHACL-IN", "SHACL-CLASS", "SHACL-OR", "SHACL-MININCLUSIVE",
                "SHACL-PATTERN", "ONT-RANGE", "ONT-FUNCTIONAL", "ONT-ACYCLIC", "ONT-CARD-MIN", "ONT-CLOSED-VOCAB"} <= covered  # fmt: skip
        assert not any(m.gate_id.startswith("SHACL-SPARQL") for m in rules.mutations)

    def test_every_break_fails_and_every_neighbour_passes(self, rules) -> None:
        checked = 0
        for m in rules.mutations:
            if m.path is None:
                continue
            for values, ctx, should_fail in ((m.break_values, m.break_context, True), (m.pass_values, m.pass_context, False)):
                if values is None or (m.inverse and any(isinstance(v, ox.Literal) for v in values)):
                    continue
                nt = self.apply(m, values, ctx)
                assert self.fails(rules, m, nt) is should_fail, (m.gate_id, m.component, should_fail, nt)
                checked += 1
        assert checked > 30

    def test_witnesses_exist_for_value_constraints(self, rules) -> None:
        missing = [m.component for m in rules.mutations if m.break_values is None or m.pass_values is None]
        assert missing == ["sh:pattern"] or not missing or set(missing) <= {"sh:pattern"}

    def test_cardinality_values(self, rules) -> None:
        by = {m.component: m for m in rules.mutations if m.component == "sh:minCount"}
        m = by["sh:minCount"]
        assert (len(m.break_values), len(m.pass_values)) == (0, 1)

    def test_data_valid_for_oracle_still_compiles_deterministically(self, rules) -> None:
        again = RuleCompiler.compile(ontology=ONTOLOGY, shapes=SHAPES)
        assert [m.gate_id for m in again.mutations] == [m.gate_id for m in rules.mutations]
        assert DATA
