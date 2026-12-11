"""Schemas the generator tests run on: the rules tests' own, the default one, and one with advanced SPARQL gates."""

import dataclasses
from typing import ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2
from tests.services.graph.rules.helpers import Rules

from digitalkin.services.graph.rules import RuleCompiler
from digitalkin.services.graph.rules.compiler import CompiledRules
from digitalkin.services.graph.rules.function_matrix import FunctionMatrix
from digitalkin.services.graph.rules.mutation import Mutation, MutationGrid
from digitalkin.services.graph.rules.triple_index import Vocab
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

    TELOS_ONTOLOGY: ClassVar[str] = """@prefix kg: <kin://kg/> . @prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> . @prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
kg:dependsOn a owl:ObjectProperty , kg:AcyclicProperty ; rdfs:domain kg:Step ; rdfs:range kg:Step .
kg:hasCapability a owl:ObjectProperty ; rdfs:domain kg:Step ; rdfs:range kg:Capability .
kg:hasCharacteristic a owl:ObjectProperty ; rdfs:domain kg:Clause ; rdfs:range kg:Characteristic .
kg:hasClause a owl:ObjectProperty ; rdfs:domain kg:Step ; rdfs:range kg:Clause .
kg:hasPlan a owl:ObjectProperty ; rdfs:domain kg:Step ; rdfs:range kg:Plan .
kg:hasStep a owl:ObjectProperty ; rdfs:domain kg:Cut ; rdfs:range kg:Step .
kg:healthStatus a owl:DatatypeProperty , owl:FunctionalProperty ; rdfs:domain kg:Capability ; rdfs:range xsd:string .
kg:measurableBy a owl:DatatypeProperty ; rdfs:domain kg:Characteristic ; rdfs:range xsd:string .
kg:registrySetupId a owl:DatatypeProperty , owl:FunctionalProperty ; rdfs:domain kg:Capability ; rdfs:range xsd:string .
kg:stopCondition a owl:DatatypeProperty ; rdfs:domain kg:Plan ; rdfs:range xsd:string .
kg:Cut a owl:Class . kg:Clause a owl:Class . kg:Plan a owl:Class . kg:Capability a owl:Class . kg:Step a owl:Class .
kg:targetValue a owl:DatatypeProperty , owl:FunctionalProperty ; rdfs:domain kg:Characteristic ; rdfs:range xsd:double .
kg:Characteristic a owl:Class ;
  rdfs:subClassOf [ a owl:Restriction ; owl:cardinality "1"^^xsd:nonNegativeInteger ; owl:onProperty kg:targetValue ] .
"""

    PROBE: ClassVar[str] = "urn:dk:probe:"

    LINKED: ClassVar[dict[str, tuple[str, str]]] = {
        "ISBLANK": ("?focus <urn:p> ?b FILTER(isBLANK(?b) && !isBLANK(?focus))", "urn:a"),
        "OPTIONAL": ("?focus <urn:p> ?b OPTIONAL { ?b <urn:nope> ?c } FILTER(!BOUND(?c))", "urn:a"),
        "UNION": ("{ ?focus <urn:p> ?x } UNION { ?focus <urn:nope> ?x }", "urn:a"),
        "MINUS": ("?focus <urn:p> ?x MINUS { ?x <urn:q> ?y }", "urn:a"),
        "EXISTS": ("?focus <urn:p> ?x FILTER EXISTS { ?x <urn:p> ?y }", "urn:a"),
        "NOT EXISTS": ("?focus <urn:p> ?x FILTER NOT EXISTS { ?x <urn:p> ?y }", "urn:b"),
        "VALUES": ("VALUES ?x { <urn:a> } ?x <urn:p> ?focus", "urn:b"),
        "SUBQUERY": ("?focus <urn:p> ?b { SELECT ?b WHERE { ?b <urn:p> <urn:c> } LIMIT 1 }", "urn:a"),
        "GROUP BY HAVING": (
            (
                "?focus ?p ?t { SELECT ?p (COUNT(?s) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?p HAVING (COUNT(?s) > 1) } "
                "FILTER(?p = <urn:p>)"
            ),
            "urn:a",
        ),
    }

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

    @classmethod
    def telos(cls) -> CompiledRules:
        """The TELOS Lite ontology of the sandbox kits (no shapes: the strict built-in gates only).

        The kit's ``kg:AcyclicProperty rdfs:subClassOf owl:ObjectProperty`` line is left out: the strict profile
        refuses a subclass axiom on a marker that is not a declared class.
        """
        return RuleCompiler.compile(ontology=cls.TELOS_ONTOLOGY, shapes=None, acyclic_marker="kin://kg/AcyclicProperty")

    @classmethod
    def matrix_rules(cls) -> tuple[CompiledRules, list[Mutation]]:
        """One gate per function of the DEV-1005 matrix both engines run, and the row that arms it.

        The gate selects a probe node flagged ``armed`` for which the matrix's own ``ASK`` body holds, so it fails
        exactly when the engine evaluates the function as the matrix says; unarmed, it passes. The service's cost
        guard refuses a pattern that shares no variable with ``?focus``: the nine rows that read a variable (``LINKED``)
        take the probe node as the node the body starts from. A sub-query never projects ``?focus`` (the shard binds it as a
        constant, ``SELECT <iri>`` is an error) and never counts ``*`` (``COUNT(*)`` is a ``GATE_ERROR`` on the shard).

        Returns:
            The rules (a ``Probe`` class and the gates) and one mutation per gate.
        """
        base = RuleCompiler.compile(
            ontology=f"{DefaultSchema.P}ex:Probe a owl:Class . ex:armed a owl:DatatypeProperty .", shapes=None
        )
        boolean = ox.NamedNode(cls.XSD + "boolean")
        by_call = FunctionMatrix.by_call()
        rows = [
            f
            for f in FunctionMatrix.entries()
            if f.pyoxigraph
            and f.server
            and f.deterministic
            and all(by_call[c].deterministic for c in FunctionMatrix.calls(f.ask) if c in by_call)
        ]
        gates, mutations = [], []
        for i, f in enumerate(rows):
            head, _, body = f.ask.partition("ASK {")
            linked = cls.LINKED.get(f.name)
            text = linked[0] if linked else body.rstrip()[:-1]
            data = f.data.replace(f"<{linked[1]}>", f"<{Vocab.FOCUS_MUTATION}>") if linked else f.data
            gate_id = f"MATRIX-{i:03d}"
            gates.append(
                graph_messages_pb2.GateDefinition(
                    gate_id=gate_id,
                    sparql=f"{head}SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{cls.EX}armed> true . {text} }} }}",
                    pass_when=graph_enums_pb2.EMPTY,
                    scope_class=graph_enums_pb2.LOCAL,
                    description=f"{f.kind} {f.name}",
                )
            )
            context = tuple(q.triple for q in ox.parse(data, format=ox.RdfFormat.N_TRIPLES) if data)
            mutations.append(
                Mutation(
                    gate_id,
                    f.name,
                    (f"<{cls.EX}Probe>",),
                    cls.EX + "armed",
                    False,  # ruff: ignore[boolean-positional-value-in-call]
                    (ox.Literal("true", datatype=boolean),),
                    context,
                    (ox.Literal("false", datatype=boolean),),
                    context,
                )
            )
        return dataclasses.replace(base, gates=tuple(gates), mutations=()), mutations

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
