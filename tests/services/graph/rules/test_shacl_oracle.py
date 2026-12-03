"""SHACL gates agree with pySHACL on the fixtures."""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from tests.services.graph.rules.helpers import DATA, ONTOLOGY, SHAPES, Harness, P

from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules import RuleCompiler, RuleOptions


class TestOracle:
    @pytest.fixture
    def rules(self):
        return RuleCompiler.compile(ontology=ONTOLOGY, shapes=SHAPES, strict_builtins=False)

    def test_same_verdict_as_pyshacl(self, rules) -> None:
        mine = Harness.gate_violations(rules, Harness.report(rules.gates, DATA))
        assert mine == Harness.oracle(ONTOLOGY, SHAPES, DATA)
        assert len(mine) >= 10

    def test_every_constraint_family_fires(self, rules) -> None:
        fired = {g.split(":")[0] for g in Harness.failing(Harness.report(rules.gates, DATA))}
        assert fired >= {
            "SHACL-MINCOUNT", "SHACL-MAXCOUNT", "SHACL-PATTERN", "SHACL-MININCLUSIVE", "SHACL-MAXEXCLUSIVE",
            "SHACL-IN", "SHACL-CLASS", "SHACL-OR", "SHACL-MINLENGTH", "SHACL-MAXLENGTH", "SHACL-SPARQL",
        }  # fmt: skip

    def test_valid_data_passes_everywhere(self, rules) -> None:
        ok = P + 'ex:a a ex:Employee ; ex:name "Ann" ; ex:age 3 ; ex:status "active" ; ex:salary 1 .'
        assert Harness.report(rules.gates, ok).passed
        assert Harness.oracle(ONTOLOGY, SHAPES, ok) == set()

    def test_warning_does_not_block(self, rules) -> None:
        data = P + 'ex:f a ex:Person ; ex:name "F" ; ex:knows ex:rock . ex:rock a ex:Thing .'
        report = Harness.report(rules.gates, data)
        assert report.passed
        assert Harness.gate_violations(rules, report) == {("http://example.org/f", "Warning")}

    def test_local_evaluation_on_touched_subject(self, rules) -> None:
        import pyoxigraph as ox

        touched = {ox.NamedNode("http://example.org/noname")}
        report = Harness.report(rules.gates, DATA, touched)
        assert {f for fs in Harness.failing(report).values() for f in fs} == {"http://example.org/noname"}

    def test_ids_are_stable_and_valid(self, rules) -> None:
        again = RuleCompiler.compile(ontology=ONTOLOGY, shapes=SHAPES, strict_builtins=False)
        assert [g.gate_id for g in again.gates] == [g.gate_id for g in rules.gates]
        assert len({g.gate_id for g in rules.gates}) == len(rules.gates)
        import re

        assert all(re.fullmatch(r"[A-Z0-9][A-Z0-9_-]*(:[A-Za-z0-9_.-]+)?", g.gate_id) for g in rules.gates)

    def test_classes_budget_and_severity(self, rules) -> None:
        assert {g.scope_class for g in rules.gates} == {graph_enums_pb2.LOCAL}
        assert all(g.budget_ms >= 1 and g.pass_when == graph_enums_pb2.EMPTY for g in rules.gates)
        report = Harness.report(rules.gates, DATA)
        assert all(v.elapsed_ms <= next(g.budget_ms for g in rules.gates if g.gate_id == v.gate_id) for v in report.verdicts)
        assert not any(v.over_budget for v in report.verdicts)

    def test_complex_path_is_path_class(self) -> None:
        rules = RuleCompiler.compile(
            shapes=P + "ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:property [ sh:path ( ex:p ex:q ) ; sh:minCount 1 ] ."
        )
        assert rules.gates[0].scope_class == graph_enums_pb2.PATH

    def test_inverse_path_is_local(self) -> None:
        rules = RuleCompiler.compile(
            shapes=P + "ex:S a sh:NodeShape ; sh:targetClass ex:Person ; sh:property [ sh:path [ sh:inversePath ex:knows ] ; sh:minCount 1 ] ."
        )
        assert rules.gates[0].scope_class == graph_enums_pb2.LOCAL

    @pytest.mark.parametrize(
        ("shape", "data"),
        [
            ("sh:path ex:p ; sh:hasValue ex:v", "ex:a a ex:C ; ex:p ex:v . ex:b a ex:C ; ex:p ex:w . ex:c a ex:C ."),
            ("sh:path ex:p ; sh:uniqueLang true", 'ex:a a ex:C ; ex:p "x"@en , "y"@en . ex:b a ex:C ; ex:p "x"@en , "y"@fr .'),
            ("sh:path ex:p ; sh:languageIn ( \"en\" )", 'ex:a a ex:C ; ex:p "x"@fr . ex:b a ex:C ; ex:p "x"@en . ex:c a ex:C ; ex:p "x" .'),
            ("sh:path ex:p ; sh:nodeKind sh:Literal", 'ex:a a ex:C ; ex:p ex:o . ex:b a ex:C ; ex:p "o" .'),
            ("sh:path ex:p ; sh:not [ sh:datatype xsd:string ]", 'ex:a a ex:C ; ex:p "s" . ex:b a ex:C ; ex:p 1 .'),
            ("sh:path ex:p ; sh:xone ( [ sh:datatype xsd:integer ] [ sh:minInclusive 5 ] )", "ex:a a ex:C ; ex:p 7 . ex:b a ex:C ; ex:p 3 . ex:c a ex:C ; ex:p 1 ."),
            ("sh:path ex:p ; sh:and ( [ sh:datatype xsd:integer ] [ sh:minInclusive 5 ] )", "ex:a a ex:C ; ex:p 7 . ex:b a ex:C ; ex:p 3 ."),
            ("sh:path ( ex:p ex:q ) ; sh:minCount 1", "ex:a a ex:C ; ex:p ex:m . ex:m ex:q 1 . ex:b a ex:C ; ex:p ex:m2 ."),
            ("sh:path [ sh:zeroOrMorePath ex:p ] ; sh:maxCount 2", "ex:a a ex:C ; ex:p ex:b . ex:b ex:p ex:c . ex:c ex:p ex:d ."),
            ("sh:path ex:p ; sh:minExclusive 1 ; sh:maxInclusive 3", "ex:a a ex:C ; ex:p 1 . ex:b a ex:C ; ex:p 3 . ex:c a ex:C ; ex:p 4 ."),
            ("sh:path ex:p ; sh:pattern \"^A\" ; sh:flags \"i\"", 'ex:a a ex:C ; ex:p "abc" . ex:b a ex:C ; ex:p "xbc" .'),
            ("sh:path ex:p ; sh:datatype xsd:date", 'ex:a a ex:C ; ex:p "2020-01-01"^^xsd:date . ex:b a ex:C ; ex:p "2020-01-01" .'),
            ("sh:path ex:p ; sh:datatype rdf:langString", 'ex:a a ex:C ; ex:p "x"@en . ex:b a ex:C ; ex:p "x" .'),
        ],
    )
    def test_component_matches_pyshacl(self, shape: str, data: str) -> None:
        shapes = P + f"ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:property [ {shape} ] ."
        rules = RuleCompiler.compile(shapes=shapes)
        text = P + data
        assert Harness.gate_violations(rules, Harness.report(rules.gates, text)) == Harness.oracle(None, shapes, text)

    def test_node_level_and_targets(self) -> None:
        shapes = P + """
ex:N a sh:NodeShape ; sh:targetNode ex:n1 , ex:n2 ; sh:nodeKind sh:IRI ; sh:class ex:C .
ex:S a sh:NodeShape ; sh:targetSubjectsOf ex:p ; sh:property [ sh:path ex:q ; sh:minCount 1 ] .
ex:O a sh:NodeShape ; sh:targetObjectsOf ex:p ; sh:class ex:C .
ex:Imp a sh:NodeShape , rdfs:Class ; sh:property [ sh:path ex:r ; sh:minCount 1 ] .
"""
        data = P + "ex:n1 a ex:C . ex:n2 a ex:D . ex:s ex:p ex:o1 . ex:t ex:p ex:o2 ; ex:q 1 . ex:o1 a ex:C . ex:i a ex:Imp ."
        rules = RuleCompiler.compile(shapes=shapes)
        assert Harness.gate_violations(rules, Harness.report(rules.gates, data)) == Harness.oracle(None, shapes, data)

    def test_deactivated_and_untargeted(self) -> None:
        shapes = P + """
ex:A a sh:NodeShape ; sh:targetClass ex:C ; sh:property [ sh:path ex:p ; sh:minCount 1 ; sh:deactivated true ] .
ex:B a sh:NodeShape ; sh:property [ sh:path ex:p ; sh:minCount 1 ] .
"""
        rules = RuleCompiler.compile(shapes=shapes)
        assert rules.gates == ()
        assert any("ex:B" in s or "/B" in s for s in rules.skipped)

    def test_unsupported_component_refused_or_skipped(self) -> None:
        shapes = P + "ex:A a sh:NodeShape ; sh:targetClass ex:C ; sh:closed true ."
        with pytest.raises(DefinitionInvalidError, match="sh:closed"):
            RuleCompiler.compile(shapes=shapes)
        skipped = RuleCompiler.compile(shapes=shapes, options=RuleOptions(strict_unsupported=False))
        assert skipped.gates == () and skipped.skipped

    def test_shacl_sparql_property_shape_and_path(self) -> None:
        shapes = P + """
ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:property [ sh:path ex:p ; sh:prefixes ex:pre ;
  sh:sparql [ sh:prefixes ex:pre ; sh:select "SELECT $this ?value WHERE { $this $PATH ?value . FILTER(?value > 10) }" ] ] .
ex:pre sh:declare [ sh:prefix "ex" ; sh:namespace "http://example.org/"^^xsd:anyURI ] .
"""
        data = P + "ex:a a ex:C ; ex:p 20 . ex:b a ex:C ; ex:p 5 ."
        rules = RuleCompiler.compile(shapes=shapes)
        assert Harness.gate_violations(rules, Harness.report(rules.gates, data)) == Harness.oracle(None, shapes, data)

    def test_sparql_function_outside_matrix_is_refused(self) -> None:
        shapes = P + """
ex:S a sh:NodeShape ; sh:targetClass ex:C ;
  sh:sparql [ sh:select "SELECT $this WHERE { $this ?p ?o FILTER(RAND() > ?o) }" ] .
"""
        with pytest.raises(DefinitionInvalidError) as info:
            RuleCompiler.compile(shapes=shapes)
        assert info.value.reason == graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED

    def test_client_sparql_uses_advanced_features(self) -> None:
        shapes = P + """
ex:S a sh:NodeShape ; sh:targetClass ex:C ; sh:sparql [ sh:select '''
 PREFIX ex: <http://example.org/>
 SELECT $this (COUNT(DISTINCT ?m) AS ?n) WHERE { $this ex:p+ ?m . FILTER NOT EXISTS { ?m ex:ok true } }
 GROUP BY $this HAVING (COUNT(DISTINCT ?m) > 1)''' ] .
"""
        data = P + "ex:a a ex:C ; ex:p ex:b . ex:b ex:p ex:c . ex:x a ex:C ; ex:p ex:y . ex:y ex:ok true ."
        rules = RuleCompiler.compile(shapes=shapes)
        assert Harness.gate_violations(rules, Harness.report(rules.gates, data)) == Harness.oracle(None, shapes, data)
        assert Harness.gate_violations(rules, Harness.report(rules.gates, data)) == {("http://example.org/a", "Violation")}
