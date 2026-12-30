# ruff: file-ignore[complex-structure, too-many-branches]
"""Ontology handling: the strict profile check and the ``rdfs:subClassOf*`` closure of a pinned ontology."""

from collections.abc import Iterable
from typing import ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules.triple_index import TripleIndex, Vocab


class OntologyClosure:
    """Strict-profile validation and subclass / sub-property closure of an ontology."""

    CLASS_TYPES: ClassVar[frozenset[str]] = frozenset({Vocab.OWL + "Class", Vocab.RDFS + "Class"})
    PROPERTY_TYPES: ClassVar[frozenset[str]] = frozenset({
        Vocab.OWL + "ObjectProperty",
        Vocab.OWL + "DatatypeProperty",
        Vocab.OWL + "AnnotationProperty",
        Vocab.OWL + "FunctionalProperty",
        Vocab.RDF + "Property",
    })
    STRICT_PREDICATES: ClassVar[frozenset[str]] = frozenset({
        Vocab.TYPE,
        Vocab.SUBCLASS,
        Vocab.SUBPROPERTY,
        Vocab.DOMAIN,
        Vocab.RANGE,
        Vocab.RDFS + "label",
        Vocab.RDFS + "comment",
        Vocab.RDFS + "seeAlso",
        Vocab.RDFS + "isDefinedBy",
        Vocab.OWL + "inverseOf",
        Vocab.OWL + "onProperty",
        Vocab.OWL + "cardinality",
        Vocab.OWL + "minCardinality",
        Vocab.OWL + "maxCardinality",
        Vocab.OWL + "versionInfo",
        Vocab.OWL + "versionIRI",
        Vocab.OWL + "priorVersion",
        Vocab.OWL + "imports",
        Vocab.OWL + "deprecated",
    })
    STRICT_TYPES: ClassVar[frozenset[str]] = frozenset({
        *CLASS_TYPES,
        *PROPERTY_TYPES,
        Vocab.OWL + "Restriction",
        Vocab.OWL + "Ontology",
        Vocab.OWL + "NamedIndividual",
        Vocab.RDFS + "Datatype",
    })
    VOCABULARIES: ClassVar[tuple[str, ...]] = (Vocab.OWL, Vocab.RDFS, Vocab.RDF)

    @classmethod
    def check_strict(cls, triples: Iterable[ox.Triple], *, acyclic_marker: str | None = None) -> None:
        """Refuse an ontology that leaves the strict profile.

        The strict profile only holds what the compiled gates enforce: classes, properties, ``rdfs:subClassOf``,
        ``rdfs:subPropertyOf``, ``rdfs:domain``, ``rdfs:range``, ``owl:inverseOf``, plain cardinality restrictions,
        functional properties and the acyclic marker. Any other ``owl:`` / ``rdfs:`` / ``rdf:`` term would be a
        promise nothing checks.

        Args:
            triples: The ontology.
            acyclic_marker: The IRI of the class marking acyclic properties, allowed as a type.

        Raises:
            DefinitionInvalidError: ``ONTOLOGY_PROFILE_VIOLATION`` listing every problem.
        """
        index = TripleIndex(triples)
        problems: set[str] = set()
        allowed_types = cls.STRICT_TYPES | ({acyclic_marker} if acyclic_marker else set())
        for t in index.triples:
            p = t.predicate.value
            if p.startswith(cls.VOCABULARIES) and p not in cls.STRICT_PREDICATES:
                problems.add(f"predicate <{p}> is outside the strict profile")
            if p == Vocab.TYPE and isinstance(t.object, ox.NamedNode):
                o = t.object.value
                if o.startswith(cls.VOCABULARIES) and o not in allowed_types:
                    problems.add(f"type <{o}> is outside the strict profile")
        classes = {s for c in cls.CLASS_TYPES for s in index.subjects(Vocab.TYPE, ox.NamedNode(c))}
        for s, parent in ((t.subject, t.object) for t in index.triples if t.predicate.value == Vocab.SUBCLASS):
            if isinstance(parent, ox.BlankNode):
                if ox.NamedNode(Vocab.OWL + "Restriction") not in index.objects(parent, Vocab.TYPE):
                    problems.add(f"{s} rdfs:subClassOf a class expression (only owl:Restriction is enforced)")
            elif s not in classes:
                problems.add(f"{s} has rdfs:subClassOf but is not a declared class")
        for r in index.subjects(Vocab.TYPE, ox.NamedNode(Vocab.OWL + "Restriction")):
            if index.value(r, Vocab.OWL + "onProperty") is None:
                problems.add("an owl:Restriction has no owl:onProperty")
        for t in index.triples:
            counted = t.predicate.value.endswith("ardinality") and t.predicate.value.startswith(Vocab.OWL)
            if counted and not (isinstance(t.object, ox.Literal) and t.object.value.isdigit()):
                problems.add(f"{t.predicate} of {t.subject} is not a non-negative integer")
        if problems:
            raise DefinitionInvalidError(graph_enums_pb2.ONTOLOGY_PROFILE_VIOLATION, "; ".join(sorted(problems)))

    @classmethod
    def descendants(cls, index: TripleIndex, root: ox.NamedNode, predicate: str = Vocab.SUBCLASS) -> list[ox.NamedNode]:
        """Return ``root`` and every term below it by ``predicate`` (``rdfs:subClassOf*`` read downwards).

        Args:
            index: The ontology.
            root: The class (or property) to start from.
            predicate: ``rdfs:subClassOf`` or ``rdfs:subPropertyOf``.

        Returns:
            ``root`` first, then the descendants, sorted.
        """
        seen = {root}
        todo = [root]
        while todo:
            for child in index.subjects(predicate, todo.pop()):
                if isinstance(child, ox.NamedNode) and child not in seen:
                    seen.add(child)
                    todo.append(child)
        return [root, *sorted(seen - {root}, key=str)]

    @classmethod
    def close(
        cls, triples: Iterable[ox.Triple], *, reflexive: bool = True, properties: bool = False
    ) -> frozenset[ox.Triple]:
        """Materialize the ``rdfs:subClassOf*`` closure of an ontology.

        Args:
            triples: The pinned ontology.
            reflexive: Add ``C rdfs:subClassOf C`` for every class (the zero-length step of ``*``).
            properties: Close ``rdfs:subPropertyOf`` the same way.

        Returns:
            The ontology plus every inferred subclass (and sub-property) triple.
        """
        index = TripleIndex(triples)
        out = set(index.triples)
        for predicate, kinds in ((Vocab.SUBCLASS, cls.CLASS_TYPES), (Vocab.SUBPROPERTY, cls.PROPERTY_TYPES)):
            if predicate == Vocab.SUBPROPERTY and not properties:
                continue
            terms = {n for n in index.nodes() if predicate in index.predicates(n)}
            terms |= {o for n in index.nodes() for o in index.objects(n, predicate)}
            terms |= {s for k in kinds for s in index.subjects(Vocab.TYPE, ox.NamedNode(k))}
            for term in terms:
                if not isinstance(term, ox.NamedNode):
                    continue
                for below in cls.descendants(index, term, predicate):
                    if below != term or reflexive:
                        out.add(ox.Triple(below, ox.NamedNode(predicate), term))
        return frozenset(out)
