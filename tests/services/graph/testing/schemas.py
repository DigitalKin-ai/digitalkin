"""Schemas the generator tests run on: the rules tests' own, the default one, and one with advanced SPARQL gates."""

import dataclasses
from typing import ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2
from tests.services.graph.rules.helpers import Rules

from digitalkin.services.graph.rules import RuleCompiler
from digitalkin.services.graph.rules.compiler import CompiledRules
from digitalkin.services.graph.rules.mutation import Mutation, MutationGrid
from digitalkin.services.graph.testing import DefaultSchema


class Schemas:
    """The compiled schemas and the hand-written mutations of the advanced one."""

    EX: ClassVar[str] = "http://example.org/"
    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"

    ADVANCED_ONTOLOGY: ClassVar[str] = (
        DefaultSchema.P
        + """
ex:Account a owl:Class . ex:Ledger a owl:Class .
ex:parent a owl:ObjectProperty . ex:frozen a owl:DatatypeProperty . ex:tag a owl:DatatypeProperty .
ex:code a owl:DatatypeProperty . ex:entry a owl:ObjectProperty . ex:amount a owl:DatatypeProperty .
"""
    )

    ADVANCED_SHAPES: ClassVar[str] = (
        DefaultSchema.P
        + """
ex:prefixes a owl:Ontology ; sh:declare [ sh:prefix "ex" ; sh:namespace "http://example.org/"^^xsd:anyURI ] .
ex:AccountShape a sh:NodeShape ; sh:targetClass ex:Account ;
  sh:sparql [ a sh:SPARQLConstraint ; sh:prefixes ex:prefixes ; sh:select
    "SELECT $this ?value WHERE { $this ex:parent+ ?value . ?value ex:frozen true }" ] ;
  sh:sparql [ a sh:SPARQLConstraint ; sh:prefixes ex:prefixes ; sh:select
    "SELECT $this (COUNT(?o) AS ?n) WHERE { $this ex:tag ?o } GROUP BY $this HAVING (COUNT(?o) > 3)" ] ;
  sh:sparql [ a sh:SPARQLConstraint ; sh:prefixes ex:prefixes ; sh:select
    "SELECT $this ?value WHERE { $this ex:code ?value . FILTER(STRLEN(?value) != 4 || LCASE(?value) = ?value || !STRSTARTS(?value, \\"AC\\")) }" ] ;
  sh:sparql [ a sh:SPARQLConstraint ; sh:prefixes ex:prefixes ; sh:select
    "SELECT $this (SUM(?a) AS ?total) WHERE { $this ex:entry ?e . ?e ex:amount ?a } GROUP BY $this HAVING (SUM(?a) < 0)" ] .
"""
    )

    @classmethod
    def rules_tests(cls) -> CompiledRules:
        """The ontology and shapes of the rules compiler tests."""
        return RuleCompiler.compile(ontology=Rules.ONTOLOGY, shapes=Rules.SHAPES)

    @classmethod
    def advanced(cls) -> CompiledRules:
        """Gates with a property path, aggregates and functions of the matrix."""
        return RuleCompiler.compile(ontology=cls.ADVANCED_ONTOLOGY, shapes=cls.ADVANCED_SHAPES)

    @classmethod
    def advanced_mutations(cls, rules: CompiledRules) -> list[Mutation]:
        """The rows the grid cannot give for the advanced gates (SHACL-SPARQL is opaque), by the shape of each query.

        Args:
            rules: ``advanced()``.

        Returns:
            One row per SHACL-SPARQL gate.
        """
        node = MutationGrid.fresh
        t = ox.NamedNode
        parent, frozen, _entry, amount = (
            t(cls.EX + "parent"),
            t(cls.EX + "frozen"),
            t(cls.EX + "entry"),
            t(cls.EX + "amount"),
        )
        boolean = t(cls.XSD + "boolean")
        integer = t(cls.XSD + "integer")
        targets = (f"<{cls.EX}Account>",)
        by_text = {
            "ex:parent+": Mutation(
                "",
                "sh:sparql (path)",
                targets,
                cls.EX + "parent",
                False,  # ruff: ignore[boolean-positional-value-in-call]
                (node(0),),
                (ox.Triple(node(0), parent, node(1)), ox.Triple(node(1), frozen, ox.Literal("true", datatype=boolean))),
                (node(0),),
                (
                    ox.Triple(node(0), parent, node(1)),
                    ox.Triple(node(1), frozen, ox.Literal("false", datatype=boolean)),
                ),
            ),
            "COUNT(?o)": Mutation(
                "",
                "sh:sparql (aggregate)",
                targets,
                cls.EX + "tag",
                False,  # ruff: ignore[boolean-positional-value-in-call]
                tuple(ox.Literal(f"t{i}") for i in range(4)),
                (),
                tuple(ox.Literal(f"t{i}") for i in range(3)),
                (),
            ),
            "STRLEN": Mutation(
                "",
                "sh:sparql (functions)",
                targets,
                cls.EX + "code",
                False,  # ruff: ignore[boolean-positional-value-in-call]
                (ox.Literal("abcd"),),
                (),
                (ox.Literal("ACXY"),),
                (),
            ),
            "SUM(?a)": Mutation(
                "",
                "sh:sparql (aggregate over a join)",
                targets,
                cls.EX + "entry",
                False,  # ruff: ignore[boolean-positional-value-in-call]
                (node(0),),
                (ox.Triple(node(0), amount, ox.Literal("-5", datatype=integer)),),
                (node(0),),
                (ox.Triple(node(0), amount, ox.Literal("5", datatype=integer)),),
            ),
        }
        out = []
        for gate in rules.gates:
            for text, m in by_text.items():
                if gate.gate_id.startswith("SHACL-SPARQL") and text in gate.sparql:
                    out.append(dataclasses.replace(m, gate_id=gate.gate_id))
        return out

    @staticmethod
    def never_firing_gate() -> graph_messages_pb2.GateDefinition:
        """A gate no data can fail."""
        return graph_messages_pb2.GateDefinition(
            gate_id="TEST-NEVER",
            sparql="SELECT ?focus WHERE { GRAPH {{data}} { ?focus a ?c FILTER(false) } }",
            pass_when=graph_enums_pb2.EMPTY,
            scope_class=graph_enums_pb2.LOCAL,
            description="never fires",
        )
