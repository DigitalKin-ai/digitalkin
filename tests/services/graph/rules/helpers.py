"""Data, harness and request builders of the rules compiler tests (pySHACL and rdflib are test-only)."""

import contextlib
import datetime as dt
import logging
from collections.abc import Callable, Generator, Iterable, Iterator
from typing import ClassVar

import pyoxigraph as ox
import pyshacl
import pytest
import rdflib
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.rdf import GraphTerms


class Rules:
    """The ontology, shapes and data the rules tests compile and evaluate."""

    EX: ClassVar[str] = "http://example.org/"
    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    P: ClassVar[str] = """@prefix ex: <http://example.org/> . @prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> . @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
@prefix sh: <http://www.w3.org/ns/shacl#> . @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
"""
    ONTOLOGY: ClassVar[str] = (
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
    SHAPES: ClassVar[str] = (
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
    DATA: ClassVar[str] = (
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

    WALL: ClassVar[dt.datetime] = dt.datetime(2026, 11, 30, 9, 0, tzinfo=dt.UTC)

    @staticmethod
    def triples(ttl: str) -> list[ox.Triple]:
        """Parse Turtle into triples."""
        return [q.triple for q in ox.parse(ttl.encode(), format=ox.RdfFormat.TURTLE)]

    @classmethod
    def report(
        cls,
        gates: Iterable[graph_messages_pb2.GateDefinition],
        ttl: str,
        touched: set[ox.NamedNode | ox.BlankNode] | None = None,
        clock: Callable[[], float] = lambda: 0.0,
    ) -> graph_messages_pb2.GateReport:
        """Audit (or delta-evaluate on ``touched``) Turtle data with a frozen clock unless one is given."""
        return EmbeddedGates.evaluate(
            gates,
            graph_enums_pb2.STAGE_AUDIT,
            "g",
            "urn:dk:graph:g",
            cls.triples(ttl),
            touched,
            None,
            clock=clock,
            wall=lambda: cls.WALL,
        )

    @staticmethod
    def failing(report: graph_messages_pb2.GateReport) -> dict[str, set[str]]:
        """Gate id to the offending focus IRIs; a ``GATE_ERROR`` fails the test with its hints."""
        out: dict[str, set[str]] = {}
        for v in report.verdicts:
            assert v.status != graph_enums_pb2.GATE_ERROR, (v.gate_id, list(v.hints))
            if v.status == graph_enums_pb2.FAIL:
                out[v.gate_id] = {r["focus"].strip("<>") for r in v.rows if "focus" in r}
        return out

    @classmethod
    def families(cls, report: graph_messages_pb2.GateReport) -> dict[str, set[str]]:
        """Gate family (id before ``:``) to the offending focus local names."""
        out: dict[str, set[str]] = {}
        for gate_id, focuses in cls.failing(report).items():
            out.setdefault(gate_id.split(":")[0], set()).update(f.removeprefix(Rules.EX) for f in focuses)
        return out

    @classmethod
    def gate_violations(
        cls, gates: Iterable[graph_messages_pb2.GateDefinition], report: graph_messages_pb2.GateReport
    ) -> set[tuple[str, str]]:
        """(focus, ``Violation`` | ``Warning``) pairs of the failed gates, as pySHACL names severities."""
        severity = {g.gate_id: g.severity for g in gates}
        return {
            (f, "Warning" if severity[g] == graph_enums_pb2.WARNING else "Violation")
            for g, focuses in cls.failing(report).items()
            for f in focuses
        }

    @staticmethod
    def graph(ttl: str) -> rdflib.Graph:
        """Parse Turtle with rdflib."""
        return rdflib.Graph().parse(data=ttl, format="turtle")

    @classmethod
    def oracle(cls, ontology: str | None, shapes: str, data: str) -> set[tuple[str, str]]:
        """(focus, severity) pairs pySHACL reports, ontology given as ``ont_graph`` and no inference."""
        _, results, _ = pyshacl.validate(
            cls.graph(data),
            shacl_graph=cls.graph(shapes),
            ont_graph=cls.graph(ontology) if ontology else None,
            inference="none",
            allow_warnings=True,
        )
        sh = rdflib.Namespace("http://www.w3.org/ns/shacl#")
        return {
            (str(results.value(r, sh.focusNode)), str(results.value(r, sh.resultSeverity)).rsplit("#", 1)[1])
            for r in results.subjects(rdflib.RDF.type, sh.ValidationResult)
        }


class Wire:
    """Requests of the graph service built from Turtle."""

    @staticmethod
    def ref(graph_id: str = "g") -> graph_messages_pb2.GraphRef:
        """A personal graph of the caller."""
        return graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id=graph_id)

    @staticmethod
    def operations(ttl: str) -> list[graph_messages_pb2.PatchOperation]:
        """One ``add`` per triple of the Turtle text."""
        return [graph_messages_pb2.PatchOperation(add=GraphTerms.triple_from_ox(t)) for t in Harness.triples(ttl)]

    @classmethod
    def patch(cls, ttl: str, graph_id: str = "g", **kw: object) -> graph_dto_pb2.ApplyPatchRequest:
        """``ApplyPatch`` adding the Turtle triples to ``graph_id``."""
        return graph_dto_pb2.ApplyPatchRequest(
            ref=cls.ref(graph_id), patch=graph_messages_pb2.PatchBody(operations=cls.operations(ttl)), **kw
        )

    @classmethod
    def create(cls, graph_id: str = "g", gate_set_sha256: str = "") -> graph_dto_pb2.CreateGraphRequest:
        """``CreateGraph`` of an OPEN graph, bound to a gate set when given."""
        request = graph_dto_pb2.CreateGraphRequest(ref=cls.ref(graph_id), schema_mode=graph_enums_pb2.OPEN)
        if gate_set_sha256:
            request.gate_set_sha256 = gate_set_sha256
        return request

    @classmethod
    def audit(cls, graph_id: str = "g") -> graph_dto_pb2.ValidateRequest:
        """``Validate`` of the whole graph."""
        return graph_dto_pb2.ValidateRequest(ref=cls.ref(graph_id), whole_graph=True)

    @staticmethod
    def outcome(report: graph_messages_pb2.GateReport) -> list[tuple[str, str]]:
        """(gate id, status name) per verdict, in report order."""
        return [(v.gate_id, graph_enums_pb2.GateStatus.Name(v.status)) for v in report.verdicts]


class Logs:
    """The ``digitalkin`` logger does not propagate: the capture handler of the running phase is attached to it."""

    @staticmethod
    @contextlib.contextmanager
    def attached(caplog: pytest.LogCaptureFixture) -> Generator[None, None, None]:
        """Capture ``digitalkin`` records at INFO into ``caplog`` while the block runs."""
        log = logging.getLogger("digitalkin")
        log.addHandler(caplog.handler)
        try:
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                yield
        finally:
            log.removeHandler(caplog.handler)

    @staticmethod
    def validate(caplog: pytest.LogCaptureFixture, marker: str) -> list[str]:
        """The messages carrying ``[VALIDATE <marker>]``."""
        return [r.getMessage() for r in caplog.records if r.getMessage().startswith(f"[VALIDATE {marker}]")]
