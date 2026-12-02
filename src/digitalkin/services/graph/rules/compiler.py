"""Compile client rules written as standard data (strict ontology, SHACL Core, SHACL-SPARQL) into graph gates.

``RuleCompiler.compile`` is the entry point: no client-specific rule is coded, the gates are derived from the data.
Every gate has a class (LOCAL with ``$focus``, PATH, GLOBAL), a stable id, a budget and passes the function matrix.
"""

from dataclasses import dataclass

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules.closure import OntologyClosure
from digitalkin.services.graph.rules.gate_factory import GateFactory, RuleOptions
from digitalkin.services.graph.rules.mutation import Mutation
from digitalkin.services.graph.rules.shacl import ShaclCompiler
from digitalkin.services.graph.rules.strict_builtins import StrictBuiltins
from digitalkin.services.graph.rules.triple_index import TripleIndex


@dataclass(frozen=True, slots=True)
class CompiledRules:
    """The result of a compilation.

    Attributes:
        gates: The gates, ordered by id, ready for ``RegisterGates``.
        mutations: The mutation grid (see ``Mutation``), for the instance generator.
        closed_ontology: The ontology with its ``rdfs:subClassOf*`` closure materialized.
        skipped: Shapes or components left out, with the reason.
    """

    gates: tuple[graph_messages_pb2.GateDefinition, ...]
    mutations: tuple[Mutation, ...]
    closed_ontology: frozenset[ox.Triple]
    skipped: tuple[str, ...]


class RuleCompiler:
    """Turns an ontology and a SHACL file into gates."""

    @staticmethod
    def parse(data: str | bytes, fmt: ox.RdfFormat, what: str) -> list[ox.Triple]:
        """Parse a document into triples.

        Args:
            data: The document.
            fmt: Its RDF format.
            what: Its role, for the error message.

        Returns:
            The triples.

        Raises:
            DefinitionInvalidError: ``GATE_DEFINITION_INVALID`` when it does not parse.
        """
        try:
            raw = data.encode() if isinstance(data, str) else data
            return [q.triple for q in ox.parse(raw, format=fmt)]
        except (SyntaxError, ValueError) as e:
            raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, f"{what} does not parse: {e}") from e

    @classmethod
    def compile(
        cls,
        *,
        ontology: str | bytes | None = None,
        shapes: str | bytes | None = None,
        options: RuleOptions | None = None,
        strict_builtins: bool = True,
        acyclic_marker: str | None = None,
        fmt: ox.RdfFormat = ox.RdfFormat.TURTLE,
    ) -> CompiledRules:
        """Compile the rules.

        Args:
            ontology: A strict-profile ontology (checked, then compiled to closed vocabulary, domain, range,
                cardinality, functional and acyclic gates when ``strict_builtins``).
            shapes: A SHACL Core / SHACL-SPARQL file.
            options: Gate description (version, stages, budgets, ``strict_unsupported``).
            strict_builtins: Compile the ontology into gates (an ontology only used for subclasses: False).
            acyclic_marker: Class IRI marking acyclic properties (default: any ``AcyclicProperty``).
            fmt: Format of both documents.

        Returns:
            The gates, the mutation grid, the closed ontology and what was skipped.

        Raises:
            DefinitionInvalidError: A document does not parse, the ontology leaves the strict profile, a gate
                uses a function outside the matrix, or a SHACL component is not supported.
        """
        factory = GateFactory(options or RuleOptions())
        onto = cls.parse(ontology, fmt, "ontology") if ontology is not None else []
        shacl = cls.parse(shapes, fmt, "shapes") if shapes is not None else []
        mutations: list[Mutation] = []
        skipped: list[str] = []
        if onto and strict_builtins:
            OntologyClosure.check_strict(onto, acyclic_marker=acyclic_marker)
            builtins = StrictBuiltins(TripleIndex(onto), factory)
            builtins.compile(acyclic_marker)
            mutations += builtins.mutations
        if shacl:
            compiler = ShaclCompiler(TripleIndex(shacl), TripleIndex([*onto, *shacl]), factory)
            compiler.compile()
            mutations += compiler.mutations
            skipped += compiler.skipped
        return CompiledRules(
            tuple(factory.gates[k] for k in sorted(factory.gates)),
            tuple(sorted(mutations, key=lambda m: (m.gate_id, m.component))),
            OntologyClosure.close(onto),
            tuple(skipped),
        )
