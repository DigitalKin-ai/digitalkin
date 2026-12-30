"""A pinned ontology read for the agent: classes, properties, constraints, task slices, templates."""

from __future__ import annotations

import difflib
import json
import re
from dataclasses import dataclass, field
from typing import Any, ClassVar

import pyoxigraph as ox

from digitalkin.community.agno.toolkits.graph.models import (
    ClassView,
    EditSkeleton,
    PropertyView,
    SkeletonEntity,
    Slot,
    Template,
)


@dataclass
class ClassInfo:
    """One class of the ontology."""

    iri: str
    label: str = ""
    comment: str = ""
    parents: list[str] = field(default_factory=list)
    required: dict[str, tuple[int, int | None]] = field(default_factory=dict)


@dataclass
class PropertyInfo:
    """One property of the ontology."""

    iri: str
    kind: str = "property"
    label: str = ""
    comment: str = ""
    domain: list[str] = field(default_factory=list)
    range: list[str] = field(default_factory=list)
    functional: bool = False
    acyclic: bool = False


class OntologyIndex:
    """Parsed view of a strict ontology.

    Attributes:
        base: The IRI prefix shown as bare names.
        triples: The ontology triples.
        classes: Class IRI to its description.
        props: Property IRI to its description.
    """

    RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
    RDFS = "http://www.w3.org/2000/01/rdf-schema#"
    OWL = "http://www.w3.org/2002/07/owl#"
    XSD = "http://www.w3.org/2001/XMLSchema#"
    KINDS: ClassVar[dict[str, str]] = {
        "ObjectProperty": "object",
        "DatatypeProperty": "datatype",
        "AnnotationProperty": "annotation",
    }

    def __init__(self, triples: list[ox.Triple], base: str) -> None:
        """Index the ontology triples.

        Args:
            triples: The ontology.
            base: IRI prefix of the graph vocabulary.
        """
        self.base = base
        self.triples = triples
        self.classes: dict[str, ClassInfo] = {}
        self.props: dict[str, PropertyInfo] = {}
        by_subject: dict[Any, list[ox.Triple]] = {}
        for t in triples:
            by_subject.setdefault(t.subject, []).append(t)
        for subject, items in by_subject.items():
            if not isinstance(subject, ox.NamedNode):
                continue
            types = {self.text(t.object) for t in items if t.predicate.value == self.RDF + "type"}
            iri = subject.value
            if types & {self.OWL + "Class", self.RDFS + "Class"}:
                self.classes.setdefault(iri, ClassInfo(iri))
            kind = next((self.KINDS[n[len(self.OWL) :]] for n in sorted(types) if n[len(self.OWL) :] in self.KINDS), "")
            functional = self.OWL + "FunctionalProperty" in types
            if kind or functional or self.RDF + "Property" in types:
                found = self.props.setdefault(iri, PropertyInfo(iri, kind or "property"))
                found.functional = functional
                found.acyclic = any(n.endswith("AcyclicProperty") for n in types)
            for t in items:
                self.read(iri, t, by_subject)

    def read(self, iri: str, t: ox.Triple, by_subject: dict[Any, list[ox.Triple]]) -> None:
        """Fold one triple of a subject into the class or property it describes.

        Args:
            iri: The subject IRI.
            t: The triple.
            by_subject: Every triple by subject (to read restrictions).
        """
        p, o = t.predicate.value, t.object
        klass, prop = self.classes.get(iri), self.props.get(iri)
        if p in {self.RDFS + "label", self.RDFS + "comment"}:
            for holder in (klass, prop):
                if holder is not None:
                    name = {"label": "label", "comment": "comment"}[p[len(self.RDFS) :]]
                    self.annotate(holder, name, self.text(o))
        elif p == self.RDFS + "domain" and prop is not None:
            prop.domain.append(self.text(o))
        elif p == self.RDFS + "range" and prop is not None:
            prop.range.append(self.text(o))
        elif p == self.RDFS + "subClassOf" and klass is not None:
            if isinstance(o, ox.NamedNode):
                klass.parents.append(o.value)
            else:
                self.restriction(klass, by_subject.get(o, []))

    @staticmethod
    def text(term: Any) -> str:
        """Value of a term, empty for a quoted triple.

        Args:
            term: A pyoxigraph term.

        Returns:
            The IRI, blank node label or lexical form.
        """
        return "" if isinstance(term, ox.Triple) else term.value

    @staticmethod
    def annotate(holder: ClassInfo | PropertyInfo, field_name: str, value: str) -> None:
        """Set the label or the comment of a class or property.

        Args:
            holder: The class or property.
            field_name: ``label`` or ``comment``.
            value: The text.
        """
        if field_name == "label":
            holder.label = value
        else:
            holder.comment = value

    def restriction(self, klass: ClassInfo, items: list[ox.Triple]) -> None:
        """Record a plain cardinality restriction of a class.

        Args:
            klass: The restricted class.
            items: The triples of the restriction node.
        """
        on = next((self.text(t.object) for t in items if t.predicate.value == self.OWL + "onProperty"), None)
        if on is None:
            return
        low, high = klass.required.get(on, (0, None))
        for t in items:
            name = t.predicate.value[len(self.OWL) :] if t.predicate.value.startswith(self.OWL) else ""
            if name.endswith("ardinality") and self.text(t.object).isdigit():
                count = int(self.text(t.object))
                if name in {"cardinality", "minCardinality"}:
                    low = max(low, count)
                if name in {"cardinality", "maxCardinality"}:
                    high = count
        klass.required[on] = (low, high)

    def local(self, iri: str) -> str:
        """Short form of an IRI: bare name under the base, ``xsd:``/``rdf:``... prefix, else the IRI.

        Args:
            iri: An IRI.

        Returns:
            The short form.
        """
        if iri.startswith(self.base):
            return iri[len(self.base) :]
        for prefix, ns in (("xsd", self.XSD), ("rdf", self.RDF), ("rdfs", self.RDFS), ("owl", self.OWL)):
            if iri.startswith(ns):
                return f"{prefix}:{iri[len(ns) :]}"
        return iri

    def declared(self, iri: str) -> bool:
        """Whether the ontology declares the IRI as a class or property.

        Args:
            iri: An IRI.

        Returns:
            True when declared.
        """
        return iri in self.classes or iri in self.props

    def closest(self, name: str, limit: int = 3) -> list[str]:
        """Declared names closest to ``name`` (case-insensitive match first, then edit distance).

        Args:
            name: A bare name.
            limit: Maximum candidates.

        Returns:
            Bare names, best first.
        """
        names = sorted(self.local(i) for i in (*self.classes, *self.props) if i.startswith(self.base))
        lowered = {n.lower(): n for n in names}
        found = [lowered[name.lower()]] if name.lower() in lowered else []
        near = difflib.get_close_matches(name.lower(), list(lowered), n=limit, cutoff=0.6)
        return (found + [lowered[n] for n in near if lowered[n] not in found])[:limit]

    def ancestors(self, iri: str) -> list[str]:
        """The class and its parents, nearest first.

        Args:
            iri: A class IRI.

        Returns:
            The class then its ancestors.
        """
        seen: list[str] = []
        todo = [iri]
        while todo:
            current = todo.pop(0)
            if current not in seen:
                seen.append(current)
                todo.extend(self.classes[current].parents if current in self.classes else [])
        return seen

    def required_for(self, iri: str) -> dict[str, int]:
        """Predicates a class (and its parents) requires at least once.

        Args:
            iri: A class IRI.

        Returns:
            Property IRI to its minimum count.
        """
        need: dict[str, int] = {}
        for parent in self.ancestors(iri):
            for prop, (low, _) in self.classes[parent].required.items() if parent in self.classes else []:
                if low > 0:
                    need[prop] = max(need.get(prop, 0), low)
        return need

    def words(self, iri: str) -> set[str]:
        """Lowercase words of a term: name split on camelCase, label and comment.

        Args:
            iri: A class or property IRI.

        Returns:
            The words.
        """
        item = self.classes.get(iri) or self.props.get(iri)
        text = f"{self.local(iri)} {item.label if item else ''} {item.comment if item else ''}"
        text = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", text)
        return set(re.findall(r"[^\W_]{3,}", text.lower()))

    def select(self, task: str) -> tuple[list[str], list[str]]:
        """Classes and properties relevant to a task, deterministic.

        Args:
            task: Free text of what the agent wants to do.

        Returns:
            ``(classes, properties)`` IRIs sorted by name; everything when the task matches nothing.
        """
        tokens = set(re.findall(r"[^\W_]{3,}", task.lower()))
        stems = {t[:5] for t in tokens}
        hit = {i for i in (*self.classes, *self.props) if {w[:5] for w in self.words(i)} & stems}
        classes = {i for i in hit if i in self.classes}
        props = {i for i in hit if i in self.props}
        for p in list(props):
            classes |= {c for c in (*self.props[p].domain, *self.props[p].range) if c in self.classes}
        for p, info in self.props.items():
            if set(info.domain) & classes:
                props.add(p)
        if not classes and not props:
            return sorted(self.classes), sorted(self.props)
        for c in list(classes):
            classes |= set(self.ancestors(c)) & self.classes.keys()
        return sorted(classes), sorted(props)

    def describe_class(self, iri: str) -> ClassView:
        """Agent view of a class.

        Args:
            iri: A class IRI.

        Returns:
            Name, label, parents and required predicates with counts.
        """
        info = self.classes[iri]
        need = {
            self.local(p): f"{low}..{high if high is not None else 'n'}" for p, (low, high) in info.required.items()
        }
        return ClassView(
            class_=self.local(iri),
            label=info.label or None,
            subclass_of=[self.local(p) for p in info.parents] or None,
            cardinality=need or None,
        )

    def describe_property(self, iri: str) -> PropertyView:
        """Agent view of a property.

        Args:
            iri: A property IRI.

        Returns:
            Name, kind, domain, range, functional and acyclic flags.
        """
        info = self.props[iri]
        return PropertyView(
            property=self.local(iri),
            kind=info.kind,
            domain=[self.local(d) for d in info.domain] or None,
            range=[self.local(r) for r in info.range] or None,
            functional=True if info.functional else None,
            acyclic=True if info.acyclic else None,
        )

    def template(self, iri: str) -> Template:
        """An ``edit`` skeleton for one class: required and optional predicates with placeholders.

        Args:
            iri: A class IRI.

        Returns:
            The required and optional predicates and a ready ``add_entities`` payload.
        """
        need = self.required_for(iri)
        owned = {p: i for p, i in self.props.items() if set(i.domain) & set(self.ancestors(iri))}
        slots: list[Slot] = []
        for p in sorted(owned):
            target = self.local(owned[p].range[0]) if owned[p].range else "value"
            place = f"<{target}>" if owned[p].kind == "object" else f"<{target} value>"
            slots.append(Slot(predicate=self.local(p), object=place))
        required = [self.local(p) for p in sorted(need)]
        return Template(
            class_=self.local(iri),
            required=required,
            optional=[s.predicate for s in slots if s.predicate not in required],
            edit=EditSkeleton(
                add_entities=[
                    SkeletonEntity(
                        uri=f"<{self.local(iri).lower()}_name>",
                        rdf_type=self.local(iri),
                        properties=[s for s in slots if s.predicate in required],
                    )
                ]
            ),
        )


class Budget:
    """Deterministic token budget: estimate tokens as characters / 4 and cut from the lowest priority."""

    @classmethod
    def tokens(cls, value: Any) -> int:
        """Token estimate of a JSON-like value.

        Args:
            value: Any JSON-serializable value.

        Returns:
            Characters divided by four, rounded up.
        """
        return -(-len(json.dumps(value, ensure_ascii=False)) // 4)

    @classmethod
    def fit(
        cls, sections: dict[str, Any], budget: int, order: tuple[str, ...], truncated: dict[str, Any]
    ) -> dict[str, int]:
        """Cut sections in place until the whole fits, last item of the lowest-priority section first.

        Args:
            sections: Section name to a list or a dict (mutated).
            budget: Token budget.
            order: Section names from lowest to highest priority; unnamed sections are never cut.
            truncated: The dumped ``Truncation`` (``cut`` empty); the first cut adds it to ``sections`` as
                ``truncated``, so the budget counts it, and fills its ``cut``.

        Returns:
            Section name to the number of items cut (empty when everything fits).
        """
        cut: dict[str, int] = truncated["cut"]
        for name in order:
            while cls.tokens(sections) > budget and sections.get(name):
                body = sections[name]
                if isinstance(body, dict):
                    body.pop(next(reversed(body)))
                else:
                    body.pop()
                cut[name] = cut.get(name, 0) + 1
                sections["truncated"] = truncated
        return cut
