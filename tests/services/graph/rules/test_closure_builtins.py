"""Ontology closure, strict profile, strict built-ins compiled from an ontology and the mutation grid."""

import collections
import re

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2
from tests.services.graph.rules.helpers import Harness, Rules

from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules import Mutation, OntologyClosure, RuleCompiler
from digitalkin.services.graph.rules.compiler import CompiledRules
from digitalkin.services.graph.rules.triple_index import TripleIndex, Vocab

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Pairs:
    """Reads the ``rdfs:subClassOf`` / ``rdfs:subPropertyOf`` pairs of a closure as local names."""

    @staticmethod
    def of(closed: frozenset[ox.Triple], predicate: str) -> set[tuple[str, str]]:
        """The (below, above) local names linked by ``predicate`` between named nodes."""
        return {
            (t.subject.value.removeprefix(Rules.EX), t.object.value.removeprefix(Rules.EX))
            for t in closed
            if t.predicate.value == predicate
            and isinstance(t.subject, ox.NamedNode)
            and isinstance(t.object, ox.NamedNode)
        }


class Statuses:
    """Reads a report as (gate id, status) pairs."""

    @staticmethod
    def of(report: graph_messages_pb2.GateReport) -> set[tuple[str, int]]:
        """The (gate id, status) of every verdict."""
        return {(v.gate_id, v.status) for v in report.verdicts}


@pytest.mark.unit
class TestClosure:
    def test_subclass_closure_is_transitive_and_reflexive_and_nothing_more(self) -> None:
        closed = OntologyClosure.close(Harness.triples(Rules.ONTOLOGY))
        assert Pairs.of(closed, Vocab.SUBCLASS) == {
            ("AcyclicProperty", "AcyclicProperty"),
            ("Agent", "Agent"),
            ("Employee", "Agent"),
            ("Employee", "Employee"),
            ("Employee", "Person"),
            ("Person", "Agent"),
            ("Person", "Person"),
            ("Thing", "Thing"),
        }

    def test_closure_keeps_the_ontology_and_is_idempotent(self) -> None:
        base = frozenset(Harness.triples(Rules.ONTOLOGY))
        closed = OntologyClosure.close(base)
        assert base <= closed
        assert OntologyClosure.close(closed) == closed

    @pytest.mark.parametrize(
        ("reflexive", "properties", "classes", "props"),
        [
            (False, True, {("B", "A")}, {("q", "p"), ("r", "q"), ("r", "p")}),
            (True, False, {("A", "A"), ("B", "A"), ("B", "B")}, {("q", "p"), ("r", "q")}),
            (
                True,
                True,
                {("A", "A"), ("B", "A"), ("B", "B")},
                {("p", "p"), ("q", "q"), ("r", "r"), ("q", "p"), ("r", "q"), ("r", "p")},
            ),
        ],
    )
    def test_options_close_classes_and_properties(
        self, reflexive: bool, properties: bool, classes: set[tuple[str, str]], props: set[tuple[str, str]]
    ) -> None:
        onto = Rules.P + "ex:A a owl:Class . ex:B rdfs:subClassOf ex:A . ex:q rdfs:subPropertyOf ex:p . "
        onto += "ex:r rdfs:subPropertyOf ex:q ."
        closed = OntologyClosure.close(Harness.triples(onto), reflexive=reflexive, properties=properties)
        assert Pairs.of(closed, Vocab.SUBCLASS) == classes
        assert Pairs.of(closed, Vocab.SUBPROPERTY) == props

    def test_cycle_terminates_with_every_pair(self) -> None:
        closed = OntologyClosure.close(
            Harness.triples(Rules.P + "ex:A rdfs:subClassOf ex:B . ex:B rdfs:subClassOf ex:A .")
        )
        assert Pairs.of(closed, Vocab.SUBCLASS) == {("A", "A"), ("A", "B"), ("B", "A"), ("B", "B")}

    def test_descendants_are_the_class_and_every_subclass_sorted(self) -> None:
        index = TripleIndex(Harness.triples(Rules.ONTOLOGY))
        names = [c.value for c in OntologyClosure.descendants(index, ox.NamedNode(Rules.EX + "Agent"))]
        assert names == [Rules.EX + "Agent", Rules.EX + "Employee", Rules.EX + "Person"]

    def test_compiler_returns_the_closed_ontology(self) -> None:
        rules = RuleCompiler.compile(ontology=Rules.ONTOLOGY)
        closed = OntologyClosure.close(Harness.triples(Rules.ONTOLOGY))
        assert GraphCanonicalizer.digest(rules.closed_ontology) == GraphCanonicalizer.digest(closed)


@pytest.mark.validation
class TestStrictProfile:
    @pytest.mark.parametrize(
        ("extra", "message"),
        [
            (
                "ex:A owl:disjointWith ex:B .",
                "predicate <http://www.w3.org/2002/07/owl#disjointWith> is outside the strict profile",
            ),
            (
                "ex:p a owl:TransitiveProperty .",
                "type <http://www.w3.org/2002/07/owl#TransitiveProperty> is outside the strict profile",
            ),
            (
                "ex:A owl:equivalentClass ex:B .",
                "predicate <http://www.w3.org/2002/07/owl#equivalentClass> is outside the strict profile",
            ),
            (
                "ex:A rdfs:subClassOf [ a owl:Restriction ; owl:onProperty ex:name ; owl:someValuesFrom ex:B ] .",
                "predicate <http://www.w3.org/2002/07/owl#someValuesFrom> is outside the strict profile",
            ),
            (
                "ex:Z rdfs:subClassOf ex:Agent .",
                "<http://example.org/Z> has rdfs:subClassOf but is not a declared class",
            ),
            (
                "ex:X a owl:Restriction . ex:A a owl:Class ; rdfs:subClassOf ex:X .",
                "an owl:Restriction has no owl:onProperty",
            ),
        ],
    )
    def test_outside_profile_is_refused_naming_the_term(self, extra: str, message: str) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(ontology=Rules.ONTOLOGY + extra)
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.ONTOLOGY_PROFILE_VIOLATION, message)

    @pytest.mark.parametrize("count", ['"x"', "-1", '"1.5"'])
    def test_a_cardinality_that_is_not_a_non_negative_integer_is_refused(self, count: str) -> None:
        extra = f"ex:A a owl:Class ; rdfs:subClassOf [ a owl:Restriction ; owl:onProperty ex:name ; owl:maxCardinality {count} ] ."
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(ontology=Rules.ONTOLOGY + extra)
        assert info.value.reason == graph_enums_pb2.ONTOLOGY_PROFILE_VIOLATION
        assert re.fullmatch(
            r"<http://www\.w3\.org/2002/07/owl#maxCardinality> of _:\w+ is not a non-negative integer",
            info.value.message,
        )

    def test_every_problem_is_listed_sorted_in_one_refusal(self) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(ontology=Rules.ONTOLOGY + "ex:A rdfs:subClassOf [ owl:unionOf ( ex:B ex:C ) ] .")
        assert info.value.message.split("; ") == [
            "<http://example.org/A> rdfs:subClassOf a class expression (only owl:Restriction is enforced)",
            "predicate <http://www.w3.org/1999/02/22-rdf-syntax-ns#first> is outside the strict profile",
            "predicate <http://www.w3.org/1999/02/22-rdf-syntax-ns#rest> is outside the strict profile",
            "predicate <http://www.w3.org/2002/07/owl#unionOf> is outside the strict profile",
        ]

    def test_a_document_that_does_not_parse_is_an_invalid_definition(self) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(ontology="ex:a ex:b")
        assert info.value.reason == graph_enums_pb2.GATE_DEFINITION_INVALID
        assert info.value.message.startswith("ontology does not parse: ")
        assert "The prefix ex: has not been declared" in info.value.message

    def test_an_ontology_used_for_subclasses_only_skips_the_profile(self) -> None:
        rules = RuleCompiler.compile(ontology=Rules.ONTOLOGY + "ex:A owl:disjointWith ex:B .", strict_builtins=False)
        assert (rules.gates, rules.mutations) == ((), ())


@pytest.mark.contract
class TestBuiltins:
    @pytest.fixture
    def rules(self) -> CompiledRules:
        return RuleCompiler.compile(ontology=Rules.ONTOLOGY)

    def test_one_gate_per_constraint_of_the_ontology(self, rules: CompiledRules) -> None:
        assert collections.Counter(g.gate_id.split(":")[0] for g in rules.gates) == {
            "ONT-CLOSED-VOCAB": 1,
            "ONT-DOMAIN": 3,
            "ONT-RANGE": 3,
            "ONT-CARD-MIN": 1,
            "ONT-FUNCTIONAL": 1,
            "ONT-ACYCLIC": 1,
        }
        assert [g.gate_id for g in rules.gates] == sorted(g.gate_id for g in rules.gates)
        assert {g.description for g in rules.gates if g.gate_id.startswith(("ONT-DOMAIN", "ONT-RANGE"))} == {
            "subjects of <http://example.org/name> are <http://example.org/Agent>",
            "subjects of <http://example.org/age> are <http://example.org/Person>",
            "subjects of <http://example.org/knows> are <http://example.org/Person>",
            "values of <http://example.org/name> are <http://www.w3.org/2001/XMLSchema#string>",
            "values of <http://example.org/age> are <http://www.w3.org/2001/XMLSchema#integer>",
            "values of <http://example.org/knows> are <http://example.org/Person>",
        }

    def test_gates_carry_the_options_and_satisfy_the_proto_rules(self, rules: CompiledRules) -> None:
        for g in rules.gates:
            assert re.fullmatch(r"ONT-[A-Z-]+:[0-9a-f]{12}", g.gate_id), g.gate_id
            assert (g.version, g.pass_when, g.severity, g.HasField("max_rows")) == (
                "1",
                graph_enums_pb2.EMPTY,
                graph_enums_pb2.BLOCKING,
                False,
            )
            assert (g.scope_class, g.budget_ms) == (
                (graph_enums_pb2.PATH, 1000) if g.gate_id.startswith("ONT-ACYCLIC") else (graph_enums_pb2.LOCAL, 250)
            )
            assert 0 < len(g.sparql.encode()) <= 16384

    def test_acyclic_is_a_path_gate_bound_to_the_subject_of_each_edge(self, rules: CompiledRules) -> None:
        gate = next(g for g in rules.gates if g.gate_id.startswith("ONT-ACYCLIC"))
        assert gate.scope_class == graph_enums_pb2.PATH
        assert gate.sparql.startswith("SELECT DISTINCT ?focus")
        assert f"?focus <{Rules.EX}dependsOn>+ ?focus" in gate.sparql
        assert gate.description == "dependsOn has no cycle"

    def test_clean_data_passes_every_gate(self, rules: CompiledRules) -> None:
        ok = (
            Rules.P
            + 'ex:a a ex:Employee ; ex:name "A" ; ex:age 3 ; ex:knows ex:b ; ex:email "e" . ex:b a ex:Person ; ex:name "B" .'
        )
        report = Harness.report(rules.gates, ok)
        assert report.passed is True
        assert Statuses.of(report) == {(g.gate_id, graph_enums_pb2.PASS) for g in rules.gates}

    @pytest.mark.parametrize(
        ("data", "failing"),
        [
            ("ex:a ex:undeclared 1 .", {"ONT-CLOSED-VOCAB": {"a"}}),
            ("ex:a a ex:Alien .", {"ONT-CLOSED-VOCAB": {"a"}}),
            ("ex:a ex:age 3 .", {"ONT-DOMAIN": {"a"}}),
            ('ex:a a ex:Person ; ex:age "old" .', {"ONT-RANGE": {"a"}}),
            ('ex:a a ex:Person ; ex:age "12"^^xsd:integer , "1e3"^^xsd:integer .', {"ONT-RANGE": {"a"}}),
            ("ex:a a ex:Person ; ex:knows ex:rock . ex:rock a ex:Thing .", {"ONT-RANGE": {"a"}}),
            ("ex:a a ex:Person ; ex:name 5 .", {"ONT-RANGE": {"a"}}),
            ("ex:a a ex:Employee .", {"ONT-CARD-MIN": {"a"}}),
            ('ex:a a ex:Person ; ex:email "x" . ex:b a ex:Person ; ex:email "x" , "y" .', {"ONT-FUNCTIONAL": {"b"}}),
            ("ex:a ex:dependsOn ex:b . ex:b ex:dependsOn ex:a .", {"ONT-ACYCLIC": {"a", "b"}}),
            ("ex:a ex:dependsOn ex:a .", {"ONT-ACYCLIC": {"a"}}),
            (
                "ex:a ex:dependsOn ex:b . ex:b ex:dependsOn ex:c . ex:c ex:dependsOn ex:d . ex:d ex:dependsOn ex:b .",
                {"ONT-ACYCLIC": {"b", "c", "d"}},
            ),
            ("ex:a ex:dependsOn ex:b . ex:b ex:dependsOn ex:c .", {}),
            ('ex:a a ex:Employee ; ex:name "A" . ex:b a ex:Person ; ex:knows ex:a .', {}),
        ],
    )
    def test_exactly_the_violated_gate_fails_on_exactly_the_offending_nodes(
        self, rules: CompiledRules, data: str, failing: dict[str, set[str]]
    ) -> None:
        report = Harness.report(rules.gates, Rules.P + data)
        assert Harness.families(report) == failing
        assert report.passed is (not failing)

    def test_acyclic_follows_sub_properties(self) -> None:
        rules = RuleCompiler.compile(
            ontology=Rules.ONTOLOGY + "ex:needs rdfs:subPropertyOf ex:dependsOn ; a owl:ObjectProperty ."
        )
        report = Harness.report(rules.gates, Rules.P + "ex:a ex:dependsOn ex:b . ex:b ex:needs ex:a .")
        assert Harness.families(report) == {"ONT-ACYCLIC": {"a", "b"}}

    def test_an_ontology_too_large_for_one_gate_is_refused_naming_the_gate_and_its_size(self) -> None:
        classes = "".join(f"ex:C{i}xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx a owl:Class .\n" for i in range(400))
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(ontology=Rules.P + classes + "ex:p a owl:DatatypeProperty .")
        assert info.value.reason == graph_enums_pb2.GATE_DEFINITION_INVALID
        assert re.fullmatch(
            r"gate ONT-CLOSED-VOCAB:[0-9a-f]{12} is \d+ bytes, over the 16 KiB limit", info.value.message
        )


@pytest.mark.contract
class TestMutationGrid:
    @pytest.fixture
    def rules(self) -> CompiledRules:
        return RuleCompiler.compile(ontology=Rules.ONTOLOGY, shapes=Rules.SHAPES)

    @staticmethod
    def apply(mutation: Mutation, values: tuple, context: tuple[ox.Triple, ...]) -> str:
        """N-Triples of the mutated focus node: its first target class, the path values and the context."""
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

    def test_grid_rows_name_compiled_gates_and_cover_every_family_but_opaque_ones(self, rules: CompiledRules) -> None:
        assert {m.gate_id for m in rules.mutations} <= {g.gate_id for g in rules.gates}
        assert {m.gate_id.split(":")[0] for m in rules.mutations} == {
            "ONT-ACYCLIC", "ONT-CARD-MIN", "ONT-CLOSED-VOCAB", "ONT-FUNCTIONAL", "ONT-RANGE", "SHACL-CLASS",
            "SHACL-DATATYPE", "SHACL-IN", "SHACL-MAXCOUNT", "SHACL-MAXEXCLUSIVE", "SHACL-MAXLENGTH", "SHACL-MINCOUNT",
            "SHACL-MININCLUSIVE", "SHACL-MINLENGTH", "SHACL-OR", "SHACL-PATTERN",
        }  # fmt: skip
        assert {g.gate_id.split(":")[0] for g in rules.gates} - {m.gate_id.split(":")[0] for m in rules.mutations} == {
            "ONT-DOMAIN",
            "SHACL-SPARQL",
        }

    def test_every_break_fails_its_gate_and_every_neighbour_passes_it(self, rules: CompiledRules) -> None:
        checked: set[tuple[str, bool]] = set()
        for m in rules.mutations:
            for values, ctx, should_fail in (
                (m.break_values, m.break_context, True),
                (m.pass_values, m.pass_context, False),
            ):
                if m.inverse and any(isinstance(v, ox.Literal) for v in values):
                    continue
                nt = self.apply(m, values, ctx)
                assert (m.gate_id in Harness.failing(Harness.report(rules.gates, nt))) is should_fail, (m.gate_id, nt)
                checked.add((m.gate_id, should_fail))
        assert checked == {(m.gate_id, side) for m in rules.mutations for side in (True, False)}

    def test_every_row_has_both_witnesses(self, rules: CompiledRules) -> None:
        assert [m.component for m in rules.mutations if m.break_values is None or m.pass_values is None] == []

    def test_cardinality_rows_hold_the_boundary_counts(self, rules: CompiledRules) -> None:
        counts = {
            (m.component, m.path.removeprefix(Rules.EX), m.inverse): (len(m.break_values), len(m.pass_values))
            for m in rules.mutations
            if m.component in {"sh:minCount", "sh:maxCount", "owl:minCardinality", "owl:FunctionalProperty"}
        }
        assert counts == {
            ("sh:minCount", "name", False): (0, 1),
            ("sh:maxCount", "name", False): (2, 1),
            ("sh:maxCount", "knows", True): (3, 2),
            ("owl:minCardinality", "name", False): (0, 1),
            ("owl:FunctionalProperty", "email", False): (2, 1),
        }

    def test_ids_queries_and_grid_are_the_same_on_every_compilation(self, rules: CompiledRules) -> None:
        again = RuleCompiler.compile(ontology=Rules.ONTOLOGY, shapes=Rules.SHAPES)
        assert [(g.gate_id, g.sparql) for g in again.gates] == [(g.gate_id, g.sparql) for g in rules.gates]
        assert again.mutations == rules.mutations

    def test_descriptions_are_the_same_on_every_compilation_and_name_no_blank_node(self, rules: CompiledRules) -> None:
        again = RuleCompiler.compile(ontology=Rules.ONTOLOGY, shapes=Rules.SHAPES)
        assert [g.description for g in again.gates] == [g.description for g in rules.gates]
        assert [g.gate_id for g in rules.gates if "_:" in g.description] == []

    def test_list_descriptions_name_the_members_in_list_order(self) -> None:
        shapes = Rules.P + (
            "ex:S a sh:NodeShape ; sh:targetClass ex:Person ;\n"
            '  sh:property [ sh:path ex:status ; sh:in ( "z" "a" ) ] ;\n'
            "  sh:property [ sh:path ex:contact ; sh:or ( [ sh:nodeKind sh:IRI ] [ sh:in ( 2 1 ) ] ) ] ."
        )
        rules = RuleCompiler.compile(ontology=Rules.ONTOLOGY, shapes=shapes)
        assert {g.description for g in rules.gates if g.gate_id.startswith(("SHACL-IN", "SHACL-OR"))} == {
            f'sh:in ("z" "a") on <{Rules.EX}status>',
            (
                f'sh:or ([sh:nodeKind <{Vocab.SH}IRI>] [sh:in ("2"^^<{Rules.XSD}integer> "1"^^<{Rules.XSD}integer>)]) '
                f"on <{Rules.EX}contact>"
            ),
        }
