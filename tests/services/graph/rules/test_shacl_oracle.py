"""SHACL gates agree with pySHACL, an implementation that shares no code with them, on the fixtures."""

import itertools
import re
from typing import ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from tests.services.graph.rules.helpers import Harness, Logs, Rules

from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules import RuleCompiler, RuleOptions
from digitalkin.services.graph.rules.compiler import CompiledRules

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Oracle:
    """The expected verdict of the fixture data, read off the data by hand."""

    DATA_VIOLATIONS: ClassVar[set[tuple[str, str]]] = {
        (Rules.EX + "badcontact", "Violation"),
        (Rules.EX + "celeb", "Violation"),
        (Rules.EX + "emp", "Violation"),
        (Rules.EX + "friend", "Warning"),
        (Rules.EX + "longnick", "Violation"),
        (Rules.EX + "lower", "Violation"),
        (Rules.EX + "noname", "Violation"),
        (Rules.EX + "old", "Violation"),
        (Rules.EX + "shortnick", "Violation"),
        (Rules.EX + "twonames", "Violation"),
        (Rules.EX + "young", "Violation"),
        (Rules.EX + "zombie", "Violation"),
    }

    @staticmethod
    def shape(component: str) -> str:
        """One property shape on the instances of ``ex:C``."""
        return Rules.P + f"ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:property [ {component} ] ."

    @staticmethod
    def violations(*names: str) -> set[tuple[str, str]]:
        """``Violation`` pairs of the given local names."""
        return {(Rules.EX + n, "Violation") for n in names}


@pytest.fixture
def rules() -> CompiledRules:
    return RuleCompiler.compile(ontology=Rules.ONTOLOGY, shapes=Rules.SHAPES, strict_builtins=False)


@pytest.mark.parity
class TestOracleParity:
    def test_same_verdict_as_pyshacl_on_the_fixture_data(self, rules: CompiledRules) -> None:
        assert Harness.oracle(Rules.ONTOLOGY, Rules.SHAPES, Rules.DATA) == Oracle.DATA_VIOLATIONS
        assert Harness.gate_violations(rules.gates, Harness.report(rules.gates, Rules.DATA)) == Oracle.DATA_VIOLATIONS

    def test_every_constraint_family_fires_on_exactly_its_offender(self, rules: CompiledRules) -> None:
        assert Harness.families(Harness.report(rules.gates, Rules.DATA)) == {
            "SHACL-CLASS": {"friend"},
            "SHACL-IN": {"zombie"},
            "SHACL-MAXCOUNT": {"twonames", "celeb"},
            "SHACL-MAXEXCLUSIVE": {"old"},
            "SHACL-MAXLENGTH": {"longnick"},
            "SHACL-MINCOUNT": {"noname"},
            "SHACL-MININCLUSIVE": {"young"},
            "SHACL-MINLENGTH": {"shortnick"},
            "SHACL-OR": {"badcontact"},
            "SHACL-PATTERN": {"lower"},
            "SHACL-SPARQL": {"emp"},
        }

    def test_valid_data_passes_everywhere(self, rules: CompiledRules) -> None:
        ok = Rules.P + 'ex:a a ex:Employee ; ex:name "Ann" ; ex:age 3 ; ex:status "active" ; ex:salary 1 .'
        report = Harness.report(rules.gates, ok)
        assert (report.passed, {v.status for v in report.verdicts}) == (True, {graph_enums_pb2.PASS})
        assert Harness.oracle(Rules.ONTOLOGY, Rules.SHAPES, ok) == set()

    def test_a_warning_is_reported_and_does_not_block(self, rules: CompiledRules) -> None:
        data = Rules.P + 'ex:f a ex:Person ; ex:name "F" ; ex:knows ex:rock . ex:rock a ex:Thing .'
        report = Harness.report(rules.gates, data)
        assert report.passed is True
        assert Harness.gate_violations(rules.gates, report) == {(Rules.EX + "f", "Warning")}
        assert Harness.oracle(Rules.ONTOLOGY, Rules.SHAPES, data) == {(Rules.EX + "f", "Warning")}

    @pytest.mark.parametrize(
        ("component", "data", "offenders"),
        [
            (
                "sh:path ex:p ; sh:hasValue ex:v",
                "ex:a a ex:C ; ex:p ex:v . ex:b a ex:C ; ex:p ex:w . ex:c a ex:C .",
                ("b", "c"),
            ),
            (
                "sh:path ex:p ; sh:uniqueLang true",
                'ex:a a ex:C ; ex:p "x"@en , "y"@en . ex:b a ex:C ; ex:p "x"@en , "y"@fr .',
                ("a",),
            ),
            (
                'sh:path ex:p ; sh:languageIn ( "en" )',
                'ex:a a ex:C ; ex:p "x"@fr . ex:b a ex:C ; ex:p "x"@en . ex:c a ex:C ; ex:p "x" .',
                ("a", "c"),
            ),
            ("sh:path ex:p ; sh:nodeKind sh:Literal", 'ex:a a ex:C ; ex:p ex:o . ex:b a ex:C ; ex:p "o" .', ("a",)),
            (
                "sh:path ex:p ; sh:not [ sh:datatype xsd:string ]",
                'ex:a a ex:C ; ex:p "s" . ex:b a ex:C ; ex:p 1 .',
                ("a",),
            ),
            (
                "sh:path ex:p ; sh:xone ( [ sh:datatype xsd:integer ] [ sh:minInclusive 5 ] )",
                "ex:a a ex:C ; ex:p 7 . ex:b a ex:C ; ex:p 3 . ex:c a ex:C ; ex:p 1 .",
                ("a",),
            ),
            (
                "sh:path ex:p ; sh:and ( [ sh:datatype xsd:integer ] [ sh:minInclusive 5 ] )",
                "ex:a a ex:C ; ex:p 7 . ex:b a ex:C ; ex:p 3 .",
                ("b",),
            ),
            (
                "sh:path ( ex:p ex:q ) ; sh:minCount 1",
                "ex:a a ex:C ; ex:p ex:m . ex:m ex:q 1 . ex:b a ex:C ; ex:p ex:m2 .",
                ("b",),
            ),
            (
                "sh:path [ sh:zeroOrMorePath ex:p ] ; sh:maxCount 2",
                "ex:a a ex:C ; ex:p ex:b . ex:b ex:p ex:c . ex:c ex:p ex:d .",
                ("a",),
            ),
            (
                "sh:path ex:p ; sh:minExclusive 1 ; sh:maxInclusive 3",
                "ex:a a ex:C ; ex:p 1 . ex:b a ex:C ; ex:p 3 . ex:c a ex:C ; ex:p 4 .",
                ("a", "c"),
            ),
            (
                'sh:path ex:p ; sh:pattern "^A" ; sh:flags "i"',
                'ex:a a ex:C ; ex:p "abc" . ex:b a ex:C ; ex:p "xbc" .',
                ("b",),
            ),
            (
                "sh:path ex:p ; sh:datatype xsd:date",
                'ex:a a ex:C ; ex:p "2020-01-01"^^xsd:date . ex:b a ex:C ; ex:p "2020-01-01" .',
                ("b",),
            ),
            (
                "sh:path ex:p ; sh:datatype rdf:langString",
                'ex:a a ex:C ; ex:p "x"@en . ex:b a ex:C ; ex:p "x" .',
                ("b",),
            ),
        ],
    )
    def test_component_matches_pyshacl(self, component: str, data: str, offenders: tuple[str, ...]) -> None:
        shapes = Oracle.shape(component)
        rules = RuleCompiler.compile(shapes=shapes)
        text = Rules.P + data
        assert Harness.oracle(None, shapes, text) == Oracle.violations(*offenders)
        assert Harness.gate_violations(rules.gates, Harness.report(rules.gates, text)) == Oracle.violations(*offenders)

    def test_node_level_constraints_and_every_target_kind(self) -> None:
        shapes = (
            Rules.P
            + """
ex:N a sh:NodeShape ; sh:targetNode ex:n1 , ex:n2 ; sh:nodeKind sh:IRI ; sh:class ex:C .
ex:S a sh:NodeShape ; sh:targetSubjectsOf ex:p ; sh:property [ sh:path ex:q ; sh:minCount 1 ] .
ex:O a sh:NodeShape ; sh:targetObjectsOf ex:p ; sh:class ex:C .
ex:Imp a sh:NodeShape , rdfs:Class ; sh:property [ sh:path ex:r ; sh:minCount 1 ] .
"""
        )
        data = (
            Rules.P
            + "ex:n1 a ex:C . ex:n2 a ex:D . ex:s ex:p ex:o1 . ex:t ex:p ex:o2 ; ex:q 1 . ex:o1 a ex:C . ex:i a ex:Imp ."
        )
        rules = RuleCompiler.compile(shapes=shapes)
        expected = Oracle.violations("n2", "s", "o2", "i")
        assert Harness.oracle(None, shapes, data) == expected
        assert Harness.gate_violations(rules.gates, Harness.report(rules.gates, data)) == expected

    def test_shacl_sparql_on_a_property_shape_binds_its_path(self) -> None:
        shapes = (
            Rules.P
            + """
ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:property [ sh:path ex:p ; sh:prefixes ex:pre ;
  sh:sparql [ sh:prefixes ex:pre ; sh:select "SELECT $this ?value WHERE { $this $PATH ?value . FILTER(?value > 10) }" ] ] .
ex:pre sh:declare [ sh:prefix "ex" ; sh:namespace "http://example.org/"^^xsd:anyURI ] .
"""
        )
        data = Rules.P + "ex:a a ex:C ; ex:p 20 . ex:b a ex:C ; ex:p 5 ."
        rules = RuleCompiler.compile(shapes=shapes)
        assert Harness.oracle(None, shapes, data) == Oracle.violations("a")
        assert Harness.gate_violations(rules.gates, Harness.report(rules.gates, data)) == Oracle.violations("a")

    def test_client_sparql_with_paths_negation_and_aggregates(self) -> None:
        shapes = (
            Rules.P
            + """
ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:sparql [ sh:select '''
 PREFIX ex: <http://example.org/>
 SELECT $this (COUNT(DISTINCT ?m) AS ?n) WHERE { $this ex:p+ ?m . FILTER NOT EXISTS { ?m ex:ok true } }
 GROUP BY $this HAVING (COUNT(DISTINCT ?m) > 1)''' ] .
"""
        )
        data = Rules.P + "ex:x a ex:C ; ex:p ex:y . ex:y ex:ok true . ex:a a ex:C ; ex:p ex:b . ex:b ex:p ex:c ."
        rules = RuleCompiler.compile(shapes=shapes)
        assert Harness.oracle(None, shapes, data) == Oracle.violations("a")
        assert Harness.gate_violations(rules.gates, Harness.report(rules.gates, data)) == Oracle.violations("a")


@pytest.mark.contract
class TestGateShape:
    def test_local_evaluation_reads_only_the_touched_subjects(self, rules: CompiledRules) -> None:
        touched: set[ox.NamedNode | ox.BlankNode] = {
            ox.NamedNode(Rules.EX + "alice"),
            ox.NamedNode(Rules.EX + "noname"),
        }
        report = Harness.report(rules.gates, Rules.DATA, touched)
        assert Harness.families(report) == {"SHACL-MINCOUNT": {"noname"}}
        assert {v.delta_only for v in report.verdicts} == {True}

    def test_ids_are_stable_unique_and_match_the_proto_pattern(self, rules: CompiledRules) -> None:
        again = RuleCompiler.compile(ontology=Rules.ONTOLOGY, shapes=Rules.SHAPES, strict_builtins=False)
        assert [g.gate_id for g in again.gates] == [g.gate_id for g in rules.gates]
        assert len({g.gate_id for g in rules.gates}) == len(rules.gates) == 14
        assert [
            g.gate_id for g in rules.gates if not re.fullmatch(r"[A-Z0-9][A-Z0-9_-]*(:[A-Za-z0-9_.-]+)?", g.gate_id)
        ] == []

    def test_every_gate_is_local_with_the_local_budget_and_passes_when_empty(self, rules: CompiledRules) -> None:
        assert {(g.scope_class, g.budget_ms, g.pass_when) for g in rules.gates} == {
            (graph_enums_pb2.LOCAL, 250, graph_enums_pb2.EMPTY)
        }

    def test_a_budget_asked_above_the_class_default_is_capped_at_it(self, caplog: pytest.LogCaptureFixture) -> None:
        options = RuleOptions(local_budget_ms=900, path_budget_ms=100)
        with Logs.attached(caplog):
            gates = RuleCompiler.compile(
                shapes=Oracle.shape("sh:path ( ex:p ex:q ) ; sh:minCount 1")
                + Oracle.shape("sh:path ex:p ; sh:minCount 1").replace("ex:S", "ex:T"),
                options=options,
            ).gates
        assert sorted((g.scope_class, g.budget_ms) for g in gates) == [
            (graph_enums_pb2.LOCAL, 250),
            (graph_enums_pb2.PATH, 100),
        ]
        assert Logs.validate(caplog, "GRAPH-SHACL-BUDGETS") == [
            (
                "[VALIDATE GRAPH-SHACL-BUDGETS] compiled gate budgets LOCAL 250, PATH 100, GLOBAL 10000 ms "
                "(asked 900, 100, 10000)"
            )
        ]

    def test_the_default_budgets_are_the_class_defaults(self, caplog: pytest.LogCaptureFixture) -> None:
        with Logs.attached(caplog):
            RuleCompiler.compile(shapes=Oracle.shape("sh:path ex:p ; sh:minCount 1"))
        assert Logs.validate(caplog, "GRAPH-SHACL-BUDGETS") == [
            (
                "[VALIDATE GRAPH-SHACL-BUDGETS] compiled gate budgets LOCAL 250, PATH 1000, GLOBAL 10000 ms "
                "(asked 250, 1000, 10000)"
            )
        ]

    def test_a_gate_over_its_budget_is_a_gate_error_never_a_pass(self, rules: CompiledRules) -> None:
        ticks = itertools.count(step=0.501)
        report = Harness.report(rules.gates, Rules.DATA, clock=lambda: next(ticks))
        assert report.passed is False
        assert {(v.status, v.over_budget, round(v.elapsed_ms)) for v in report.verdicts} == {
            (graph_enums_pb2.GATE_ERROR, True, 501)
        }

    @pytest.mark.parametrize(
        ("path", "scope"),
        [
            ("( ex:p ex:q )", graph_enums_pb2.PATH),
            ("[ sh:zeroOrMorePath ex:p ]", graph_enums_pb2.PATH),
            ("[ sh:inversePath ex:knows ]", graph_enums_pb2.LOCAL),
            ("ex:p", graph_enums_pb2.LOCAL),
        ],
    )
    def test_a_path_longer_than_one_step_is_a_path_gate(self, path: str, scope: int) -> None:
        (gate,) = RuleCompiler.compile(shapes=Oracle.shape(f"sh:path {path} ; sh:minCount 1")).gates
        assert (gate.gate_id.split(":")[0], gate.scope_class) == ("SHACL-MINCOUNT", scope)


@pytest.mark.validation
class TestRefusals:
    def test_deactivated_and_untargeted_shapes_compile_to_nothing_and_untargeted_is_reported(self) -> None:
        shapes = (
            Rules.P
            + """
ex:A a sh:NodeShape ; sh:targetClass ex:C ; sh:property [ sh:path ex:p ; sh:minCount 1 ; sh:deactivated true ] .
ex:B a sh:NodeShape ; sh:property [ sh:path ex:p ; sh:minCount 1 ] .
"""
        )
        rules = RuleCompiler.compile(shapes=shapes)
        assert (rules.gates, rules.skipped) == (
            (),
            ("shape <http://example.org/B> has no target and is not referenced: nothing to validate",),
        )

    def test_an_unsupported_component_is_refused_unless_skipping_is_asked(self) -> None:
        shapes = Rules.P + "ex:A a sh:NodeShape ; sh:targetClass ex:C ; sh:closed true ."
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(shapes=shapes)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.GATE_DEFINITION_INVALID,
            "shape <http://example.org/A>: sh:closed is not supported",
        )
        skipped = RuleCompiler.compile(shapes=shapes, options=RuleOptions(strict_unsupported=False))
        assert (skipped.gates, skipped.skipped) == ((), ("shape <http://example.org/A>: sh:closed is not supported",))

    def test_a_sparql_function_outside_the_matrix_is_refused(self) -> None:
        shapes = (
            Rules.P
            + """
ex:S a sh:NodeShape ; sh:targetClass ex:C ;
  sh:sparql [ sh:select "SELECT $this WHERE { $this ?p ?o FILTER(RAND() > ?o) }" ] .
"""
        )
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(shapes=shapes)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED,
            "gate uses functions outside the function matrix: RAND: not reproducible (its value differs between runs)",
        )
