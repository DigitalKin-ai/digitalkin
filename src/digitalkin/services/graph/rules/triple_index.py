"""Read-only index over a set of triples, and the vocabulary IRIs the rules compiler reads."""

from collections.abc import Iterable
from typing import ClassVar, cast

import pyoxigraph as ox

Node = ox.NamedNode | ox.BlankNode
Term = ox.NamedNode | ox.BlankNode | ox.Literal


class Vocab:
    """Namespaces and the IRIs read or emitted by the compiler."""

    RDF: ClassVar[str] = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
    RDFS: ClassVar[str] = "http://www.w3.org/2000/01/rdf-schema#"
    OWL: ClassVar[str] = "http://www.w3.org/2002/07/owl#"
    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    SH: ClassVar[str] = "http://www.w3.org/ns/shacl#"
    TYPE: ClassVar[str] = RDF + "type"
    FIRST: ClassVar[str] = RDF + "first"
    REST: ClassVar[str] = RDF + "rest"
    NIL: ClassVar[str] = RDF + "nil"
    SUBCLASS: ClassVar[str] = RDFS + "subClassOf"
    SUBPROPERTY: ClassVar[str] = RDFS + "subPropertyOf"
    DOMAIN: ClassVar[str] = RDFS + "domain"
    RANGE: ClassVar[str] = RDFS + "range"
    FOCUS_MUTATION: ClassVar[str] = "urn:dk:mutation:focus"


class TripleIndex:
    """Subject / predicate / object lookups over triples, sorted so every result is deterministic."""

    def __init__(self, triples: Iterable[ox.Triple]) -> None:
        """Index the triples.

        Args:
            triples: The triples to index.
        """
        self.triples = frozenset(triples)
        self._sp: dict[tuple[Term, str], list[Term]] = {}
        self._po: dict[tuple[str, Term], list[Term]] = {}
        self._s: dict[Term, set[str]] = {}
        for t in self.triples:
            subject, obj = cast("Term", t.subject), cast("Term", t.object)
            self._sp.setdefault((subject, t.predicate.value), []).append(obj)
            self._po.setdefault((t.predicate.value, obj), []).append(subject)
            self._s.setdefault(subject, set()).add(t.predicate.value)
        for index in (self._sp, self._po):
            for values in index.values():
                values.sort(key=str)

    def nodes(self) -> list[Term]:
        """Return every subject.

        Returns:
            The subjects, sorted.
        """
        return sorted(self._s, key=str)

    def objects(self, subject: Term, predicate: str) -> list[Term]:
        """Return the objects of ``subject predicate ?o``.

        Args:
            subject: The subject.
            predicate: The predicate IRI.

        Returns:
            The objects, sorted.
        """
        return self._sp.get((subject, predicate), [])

    def subjects(self, predicate: str, obj: Term) -> list[Term]:
        """Return the subjects of ``?s predicate obj``.

        Args:
            predicate: The predicate IRI.
            obj: The object.

        Returns:
            The subjects, sorted.
        """
        return self._po.get((predicate, obj), [])

    def value(self, subject: Term, predicate: str) -> Term | None:
        """Return the first object of ``subject predicate ?o``.

        Args:
            subject: The subject.
            predicate: The predicate IRI.

        Returns:
            The object, or None.
        """
        found = self._sp.get((subject, predicate))
        return found[0] if found else None

    def predicates(self, subject: Term) -> list[str]:
        """Return the predicates used with ``subject``.

        Args:
            subject: The subject.

        Returns:
            The predicate IRIs, sorted.
        """
        return sorted(self._s.get(subject, ()))

    def items(self, head: Term) -> list[Term]:
        """Walk an RDF list.

        Args:
            head: The first list node (``rdf:nil`` for the empty list).

        Returns:
            The members in order.

        Raises:
            ValueError: A node has no ``rdf:first`` or the list loops.
        """
        out: list[Term] = []
        seen: set[Term] = set()
        while not (isinstance(head, ox.NamedNode) and head.value == Vocab.NIL):
            first = self.value(head, Vocab.FIRST)
            rest = self.value(head, Vocab.REST)
            if first is None or rest is None or head in seen:
                msg = f"malformed RDF list at {head}"
                raise ValueError(msg)
            seen.add(head)
            out.append(first)
            head = rest
        return out
