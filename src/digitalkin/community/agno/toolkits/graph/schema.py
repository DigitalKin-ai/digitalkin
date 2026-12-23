"""Schema declarations of an open graph, written as ordinary triples."""

from __future__ import annotations

from typing import TYPE_CHECKING

from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
from digitalkin.community.agno.toolkits.graph.text import InvalidInputError, InvalidReason, Problems
from digitalkin.services.graph.client import IRI, BlankNode, Literal, Patch, Term

if TYPE_CHECKING:
    from digitalkin.community.agno.toolkits.graph.terms import ClassDef, ConstraintDef, PropertyDef, TermMaker


class SchemaWriter:
    """Builds the patch that declares classes, properties and constraints (OWL/RDFS vocabulary)."""

    def __init__(self, maker: TermMaker) -> None:
        """Start an empty declaration.

        Args:
            maker: The term maker resolving names.
        """
        self.maker = maker
        self.triples: list[tuple[IRI | BlankNode, IRI, Term]] = []

    def add(self, subject: IRI | BlankNode, predicate: str, obj: Term) -> None:
        """Append one triple.

        Args:
            subject: The subject.
            predicate: Predicate IRI.
            obj: The object.
        """
        self.triples.append((subject, IRI(predicate), obj))

    def annotate(self, node: IRI, label: str | None, comment: str | None) -> None:
        """Add ``rdfs:label`` and ``rdfs:comment`` when given.

        Args:
            node: The described node.
            label: The label.
            comment: The comment.
        """
        if label:
            self.add(node, OntologyIndex.RDFS + "label", Literal(label))
        if comment:
            self.add(node, OntologyIndex.RDFS + "comment", Literal(comment))

    def declare_class(self, c: ClassDef) -> None:
        """Declare a class.

        Args:
            c: The class.
        """
        node = self.maker.term(c.uri, "uri")
        self.add(node, OntologyIndex.RDF + "type", IRI(OntologyIndex.OWL + "Class"))
        for parent in c.subclass_of:
            self.add(node, OntologyIndex.RDFS + "subClassOf", self.maker.term(parent, "subclass_of"))
        self.annotate(node, c.label, c.comment)

    def declare_property(self, p: PropertyDef) -> None:
        """Declare a property.

        Args:
            p: The property.
        """
        node = self.maker.term(p.uri, "uri")
        kind = "ObjectProperty" if p.property_type == "object" else "DatatypeProperty"
        self.add(node, OntologyIndex.RDF + "type", IRI(OntologyIndex.OWL + kind))
        if p.domain:
            self.add(node, OntologyIndex.RDFS + "domain", self.maker.term(p.domain, "domain"))
        if p.range:
            self.add(node, OntologyIndex.RDFS + "range", self.maker.term(p.range, "range"))
        self.annotate(node, p.label, p.comment)

    def declare_constraint(self, number: int, k: ConstraintDef) -> None:
        """Declare a functional property or a cardinality restriction.

        Args:
            number: Position of the constraint (names its restriction node).
            k: The constraint.

        Raises:
            InvalidInputError: ``CONSTRAINT_INCOMPLETE`` for a cardinality without ``on_class`` or ``value``.
        """
        prop = self.maker.term(k.property_uri, "property_uri")
        if k.constraint_type == "functional":
            self.add(prop, OntologyIndex.RDF + "type", IRI(OntologyIndex.OWL + "FunctionalProperty"))
            return
        if k.on_class is None or k.value is None:
            raise InvalidInputError(
                InvalidReason.CONSTRAINT_INCOMPLETE,
                "on_class" if k.on_class is None else "value",
                "a cardinality needs on_class and value",
            )
        node = BlankNode(f"r{number}")
        word = {"min_cardinality": "minCardinality", "max_cardinality": "maxCardinality"}.get(
            k.constraint_type, "cardinality"
        )
        self.add(self.maker.term(k.on_class, "on_class"), OntologyIndex.RDFS + "subClassOf", node)
        self.add(node, OntologyIndex.RDF + "type", IRI(OntologyIndex.OWL + "Restriction"))
        self.add(node, OntologyIndex.OWL + "onProperty", prop)
        self.add(
            node,
            OntologyIndex.OWL + word,
            Literal(str(k.value), datatype=OntologyIndex.XSD + "nonNegativeInteger"),
        )

    @classmethod
    def operations(
        cls,
        maker: TermMaker,
        classes: list[ClassDef] | None,
        properties: list[PropertyDef] | None,
        constraints: list[ConstraintDef] | None,
    ) -> Patch:
        """Patch declaring everything asked.

        Args:
            maker: The term maker.
            classes: Classes to declare.
            properties: Properties to declare.
            constraints: Constraints to declare.

        Returns:
            The patch.

        Raises:
            InvalidInputError: ``NO_CHANGE`` when nothing is declared; the first refused declaration, its ``problems``
                listing every one.
        """
        writer = cls(maker)
        problems = Problems()
        for n, c in enumerate(classes or []):
            try:
                writer.declare_class(c)
            except InvalidInputError as error:
                problems.add(error, None, f"classes[{n}].{error.field}")
        for n, p in enumerate(properties or []):
            try:
                writer.declare_property(p)
            except InvalidInputError as error:
                problems.add(error, None, f"properties[{n}].{error.field}")
        for n, k in enumerate(constraints or []):
            try:
                writer.declare_constraint(n, k)
            except InvalidInputError as error:
                problems.add(error, None, f"constraints[{n}].{error.field}", k.property_uri)
        problems.raise_any()
        if not writer.triples:
            raise InvalidInputError(
                InvalidReason.NO_CHANGE, "classes", "nothing to declare", ["send classes, properties or constraints"]
            )
        return Patch().add_many(writer.triples)
