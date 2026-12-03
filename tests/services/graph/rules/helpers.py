"""Fixtures and harness of the rules compiler tests (pySHACL and rdflib are test-only)."""

import pyoxigraph as ox
import pyshacl
import rdflib
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.services.graph.embedded.gates import EmbeddedGates

P = """@prefix ex: <http://example.org/> . @prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> . @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix sh: <http://www.w3.org/ns/shacl#> . @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
"""

ONTOLOGY = (
    P
    + """
ex:Agent a owl:Class . ex:Thing a owl:Class . ex:AcyclicProperty a owl:Class .
ex:Person a owl:Class ; rdfs:subClassOf ex:Agent .
ex:Employee a owl:Class ; rdfs:subClassOf ex:Person , [ a owl:Restriction ; owl:onProperty ex:name ; owl:minCardinality 1 ] .
ex:name a owl:DatatypeProperty ; rdfs:domain ex:Agent ; rdfs:range xsd:string .
ex:age a owl:DatatypeProperty ; rdfs:domain ex:Person ; rdfs:range xsd:integer .
ex:status a owl:DatatypeProperty . ex:contact a owl:DatatypeProperty . ex:nick a owl:DatatypeProperty .
ex:salary a owl:DatatypeProperty .
ex:knows a owl:ObjectProperty ; rdfs:domain ex:Person ; rdfs:range ex:Person .
ex:email a owl:DatatypeProperty , owl:FunctionalProperty .
ex:dependsOn a owl:ObjectProperty , ex:AcyclicProperty .
"""
)

SHAPES = (
    P
    + """
ex:prefixes a owl:Ontology ; sh:declare [ sh:prefix "ex" ; sh:namespace "http://example.org/"^^xsd:anyURI ] .
ex:PersonShape a sh:NodeShape ; sh:targetClass ex:Person ;
  sh:property [ sh:path ex:name ; sh:minCount 1 ; sh:maxCount 1 ; sh:datatype xsd:string ; sh:pattern "^[A-Z]" ] ;
  sh:property [ sh:path ex:age ; sh:datatype xsd:integer ; sh:minInclusive 0 ; sh:maxExclusive 150 ] ;
  sh:property [ sh:path ex:status ; sh:in ( "active" "inactive" ) ] ;
  sh:property [ sh:path ex:knows ; sh:class ex:Person ; sh:severity sh:Warning ] ;
  sh:property [ sh:path ex:contact ; sh:or ( [ sh:datatype xsd:string ] [ sh:nodeKind sh:IRI ] ) ] ;
  sh:property [ sh:path ex:nick ; sh:minLength 2 ; sh:maxLength 5 ] ;
  sh:property [ sh:path [ sh:inversePath ex:knows ] ; sh:maxCount 2 ] .
ex:EmployeeShape a sh:NodeShape ; sh:targetClass ex:Employee ;
  sh:sparql [ a sh:SPARQLConstraint ; sh:prefixes ex:prefixes ;
    sh:select "SELECT $this ?value WHERE { $this ex:salary ?value . FILTER(?value < 0) }" ] .
"""
)

DATA = (
    P
    + """
ex:alice a ex:Person ; ex:name "Alice" ; ex:age 30 ; ex:status "active" ; ex:knows ex:bob ; ex:contact "x" ; ex:nick "ali" .
ex:bob a ex:Person ; ex:name "Bob" ; ex:email "b@x" .
ex:noname a ex:Person .
ex:twonames a ex:Person ; ex:name "Tom" , "Tim" .
ex:lower a ex:Person ; ex:name "lower" .
ex:young a ex:Person ; ex:name "Y" ; ex:age -1 .
ex:old a ex:Person ; ex:name "O" ; ex:age 150 .
ex:zombie a ex:Person ; ex:name "Z" ; ex:status "zombie" .
ex:friend a ex:Person ; ex:name "F" ; ex:knows ex:rock .
ex:rock a ex:Thing .
ex:badcontact a ex:Person ; ex:name "C" ; ex:contact 5 .
ex:shortnick a ex:Person ; ex:name "N" ; ex:nick "a" .
ex:longnick a ex:Person ; ex:name "M" ; ex:nick "abcdef" .
ex:celeb a ex:Person ; ex:name "Celeb" .
ex:f1 ex:knows ex:celeb . ex:f2 ex:knows ex:celeb . ex:f3 ex:knows ex:celeb .
ex:f1 a ex:Person ; ex:name "F1" . ex:f2 a ex:Person ; ex:name "F2" . ex:f3 a ex:Person ; ex:name "F3" .
ex:emp a ex:Employee ; ex:name "Emp" ; ex:salary -5 .
ex:emp2 a ex:Employee ; ex:name "Emp2" ; ex:salary 5 ; ex:knows ex:bob .
"""
)


class Harness:
    """Evaluates gates through ``EmbeddedGates`` and the same rules through pySHACL."""

    @staticmethod
    def triples(ttl: str) -> list[ox.Triple]:
        return [q.triple for q in ox.parse(ttl.encode(), format=ox.RdfFormat.TURTLE)]

    @classmethod
    def report(cls, gates, ttl: str, touched=None):
        return EmbeddedGates.evaluate(
            gates, graph_enums_pb2.STAGE_AUDIT, "g", "urn:dk:graph:g", cls.triples(ttl), touched, None
        )

    @staticmethod
    def failing(report) -> dict[str, set[str]]:
        """Gate id -> offending focus nodes (IRIs)."""
        out: dict[str, set[str]] = {}
        for v in report.verdicts:
            assert v.status != graph_enums_pb2.GATE_ERROR, v.hints
            if v.status == graph_enums_pb2.FAIL:
                out[v.gate_id] = {r["focus"].strip("<>") for r in v.rows if "focus" in r}
        return out

    @classmethod
    def gate_violations(cls, rules, report) -> set[tuple[str, str]]:
        sev = {g.gate_id: g.severity for g in rules.gates}
        return {
            (f, "Warning" if sev[g] == graph_enums_pb2.WARNING else "Violation")
            for g, focuses in cls.failing(report).items()
            for f in focuses
        }

    @staticmethod
    def oracle(ontology: str | None, shapes: str, data: str) -> set[tuple[str, str]]:
        """(focus, severity) pairs pySHACL reports."""
        g = lambda t: rdflib.Graph().parse(data=t, format="turtle")  # noqa: E731
        _, results, _ = pyshacl.validate(
            g(data), shacl_graph=g(shapes), ont_graph=g(ontology) if ontology else None, inference="none", allow_warnings=True
        )
        sh = rdflib.Namespace("http://www.w3.org/ns/shacl#")
        return {
            (str(results.value(r, sh.focusNode)), str(results.value(r, sh.resultSeverity)).rsplit("#", 1)[1])
            for r in results.subjects(rdflib.RDF.type, sh.ValidationResult)
        }
