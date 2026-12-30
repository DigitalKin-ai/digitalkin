"""Agent text to graph terms, and back."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Literal

import pyoxigraph as ox
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
from digitalkin.community.agno.toolkits.graph.text import Clip, InvalidInputError, InvalidReason
from digitalkin.logger import logger
from digitalkin.services.graph.client import IRI, BlankNode, Term
from digitalkin.services.graph.client import Literal as RdfLiteral
from digitalkin.services.graph.xsd import XsdLexical

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping


class Lean(BaseModel):
    """Input model whose JSON schema carries no titles and no class description (the agent pays for every token)."""

    @staticmethod
    def trim(schema: dict[str, Any]) -> None:
        """Drop the generated titles and the class docstring from a model schema.

        Args:
            schema: The JSON schema, edited in place.
        """
        schema.pop("title", None)
        schema.pop("description", None)
        for prop in schema.get("properties", {}).values():
            prop.pop("title", None)

    model_config = ConfigDict(json_schema_extra=trim)


class TripleIn(Lean):
    """One triple written by the agent."""

    subject: str = Field(default="", description="Subject name or IRI; omit inside an entity")
    predicate: str = Field(description="Predicate name or IRI")
    object: str = Field(
        description=(
            'A name (object property) or the plain value (datatype property, e.g. "0.95"), typed by the ontology range'
        )
    )
    object_is_literal: bool = Field(default=False, description="Force a literal")
    datatype: str | None = Field(default=None, description="XSD datatype, e.g. xsd:integer")
    language: str | None = Field(default=None, description="Language tag, e.g. fr")


class EntityIn(Lean):
    """A typed entity with optional more triples."""

    uri: str = Field(description="Entity name or IRI")
    rdf_type: str = Field(description="Class (rdf:type)")
    label: str | None = Field(default=None, description="rdfs:label")
    properties: list[TripleIn] = Field(default_factory=list, description="More triples about the entity")


class Change(BaseModel):
    """The change an ``edit`` or a ``validate`` carries."""

    add_entities: list[EntityIn] = Field(default_factory=list)
    add_triples: list[TripleIn] = Field(default_factory=list)
    remove_triples: list[TripleIn] = Field(default_factory=list)
    remove_entities: list[str] = Field(default_factory=list)

    @classmethod
    def parse(cls, **fields: object) -> Change:
        """Validate the change fields of a tool call (models or plain dicts).

        Args:
            **fields: ``add_entities``, ``add_triples``, ``remove_triples`` and ``remove_entities``; ``None`` is empty.

        Returns:
            The change.

        Raises:
            InvalidInputError: ``CHANGE_MALFORMED`` naming the first field at fault.
        """
        try:
            return cls.model_validate({k: v for k, v in fields.items() if v is not None})
        except ValidationError as error:
            first = error.errors()[0]
            where = ".".join(str(p) for p in first["loc"])
            raise InvalidInputError(
                InvalidReason.CHANGE_MALFORMED,
                str(first["loc"][0]) if first["loc"] else "change",
                f"'{where}' is malformed: {first['msg']}",
                ["send the shapes of edit: add_entities [{uri, rdf_type, properties}], add_triples [{subject, ...}]"],
            ) from error


class TermMaker:
    """Builds client terms from agent text, typing literals from the ontology."""

    XSD = OntologyIndex.XSD
    PREFIXES = ("rdf", "rdfs", "owl", "xsd")

    def __init__(self, base: str, ontology: OntologyIndex | None = None, *, reject_slash: bool = False) -> None:
        """Prepare the namespace table.

        Args:
            base: IRI prefix of the graph vocabulary (``kg:``).
            ontology: The graph ontology, when it has one.
            reject_slash: Refuse a bare or ``kg:`` name holding ``/`` (IRI policy ``reject_slash``).
        """
        self.base = base
        self.ontology = ontology
        self.reject_slash = reject_slash
        self.table = {
            "kg": base,
            "rdf": OntologyIndex.RDF,
            "rdfs": OntologyIndex.RDFS,
            "owl": OntologyIndex.OWL,
            "xsd": OntologyIndex.XSD,
        }

    def iri(self, text: str, field: str = "term") -> str:
        """Resolve a name, a prefixed name or an absolute IRI.

        Args:
            text: The agent text.
            field: Argument name, for errors.

        Returns:
            The absolute IRI.

        Raises:
            InvalidInputError: ``UNKNOWN_PREFIX`` for a prefix other than kg, rdf, rdfs, owl, xsd; ``EMPTY_TERM``.
        """
        value = text.strip()
        if value.startswith("<") and value.endswith(">"):
            value = value[1:-1]
        if not value:
            raise InvalidInputError(
                InvalidReason.EMPTY_TERM, field, f"'{field}' is empty", ["send a name such as Step or kg:Step"]
            )
        if "://" in value or value.startswith(("urn:", "mailto:")):
            return self.checked(value, field)
        head, sep, tail = value.partition(":")
        if sep:
            if head in self.table:
                return self.checked(
                    self.slashed(tail, field, self.table[head]) if head == "kg" else self.table[head] + tail, field
                )
            msg = f"'{field}' uses a prefix that is not known; only kg, rdf, rdfs, owl, xsd are"
            raise InvalidInputError(
                InvalidReason.UNKNOWN_PREFIX, field, msg, ["write a bare name or an absolute IRI"], value=value
            )
        return self.checked(self.slashed(value, field, self.base), field)

    @staticmethod
    def checked(iri: str, field: str) -> str:
        """Return an IRI after checking it is one (no space, ``>``, quote, control character...).

        Args:
            iri: The absolute IRI.
            field: Argument name, for errors.

        Returns:
            The same IRI.

        Raises:
            InvalidInputError: ``INVALID_IRI`` when the text is not a valid IRI.
        """
        try:
            ox.NamedNode(iri)
        except ValueError as error:
            # TODO(validate): GRAPH-TOOLKIT-IRI-CHECK an invalid IRI is refused before the call
            logger.info("[VALIDATE GRAPH-TOOLKIT-IRI-CHECK] field %s is not a valid IRI", field)
            msg = f"'{field}' is not a valid IRI ({error})"
            raise InvalidInputError(
                InvalidReason.INVALID_IRI,
                field,
                msg,
                ["use letters, digits, '_' or '-' in names; an absolute IRI has no space, '<', '>' or quote"],
                value=iri,
            ) from error
        return iri

    def slashed(self, name: str, field: str, base: str) -> str:
        """Join a base and a bare name, refusing ``/`` under the ``reject_slash`` policy.

        Args:
            name: The bare name.
            field: Argument name, for errors.
            base: The IRI prefix.

        Returns:
            The IRI.

        Raises:
            InvalidInputError: ``IRI_CONVENTION`` when the name holds ``/``.
        """
        if self.reject_slash and "/" in name:
            msg = f"'{field}' holds a bare name with '/'; the IRI policy forbids it"
            raise InvalidInputError(
                InvalidReason.IRI_CONVENTION,
                field,
                msg,
                [f"write the name with '_' instead of '/': {name.replace('/', '_')}"],
                value=name,
            )
        return base + name

    def datatype(self, text: str) -> str:
        """Resolve a datatype name (``xsd:double``, ``double`` or an absolute IRI).

        Args:
            text: The agent text.

        Returns:
            The datatype IRI.
        """
        return self.checked(text if "://" in text else (self.XSD + text.removeprefix("xsd:")), "datatype")

    def term(self, text: str, field: str = "term") -> IRI:
        """An IRI term.

        Args:
            text: The agent text.
            field: Argument name, for errors.

        Returns:
            The term.
        """
        return IRI(self.iri(text, field))

    def object(self, triple: TripleIn, field: str = "object") -> IRI | RdfLiteral:
        """The object term of a triple: an IRI or a literal typed by the ontology range.

        Args:
            triple: The agent triple.
            field: Argument name, for errors.

        Returns:
            The term.

        Raises:
            InvalidInputError: The literal does not fit its datatype.
        """
        predicate = self.iri(triple.predicate, "predicate")
        info = self.ontology.props.get(predicate) if self.ontology is not None else None
        declared = triple.datatype is not None or triple.language is not None or triple.object_is_literal
        if info is not None and info.kind == "object" and not declared:
            return self.term(triple.object, field)
        if info is not None and info.kind in {"datatype", "annotation"}:
            declared = True
        text = triple.object
        if not declared:
            plain = predicate in {OntologyIndex.RDFS + "label", OntologyIndex.RDFS + "comment"}
            literal = plain or (info is None and (re.search(r"\s", text) is not None or self.unprefixed(text)))
            if not literal:
                return self.term(text, field)
        datatype = ""
        if triple.language is None:
            if triple.datatype is not None:
                datatype = self.datatype(triple.datatype)
            elif info is not None and len(info.range) == 1 and info.range[0].startswith(self.XSD):
                datatype = info.range[0]
        if not XsdLexical.valid(text, datatype):
            name = XsdLexical.local(datatype)
            # TODO(validate): GRAPH-TOOLKIT-XSD the XsdLexical pre-check is stricter: "2026-11-18" is no xsd:dateTime
            logger.info("[VALIDATE GRAPH-TOOLKIT-XSD] literal of field %s refused as %s", field, name)
            msg = f"'{field}' is not a valid {name} lexical form"
            hint = f"write a {name} value such as {XsdLexical.sample(name)}, or drop the datatype to store text"
            raise InvalidInputError(InvalidReason.LITERAL_FORMAT, field, msg, [hint], value=text)
        return RdfLiteral(text, lang=triple.language, datatype=datatype or None)

    def unprefixed(self, text: str) -> bool:
        """Whether a text has a colon prefix that is not a known one and is no absolute IRI.

        Args:
            text: Object text.

        Returns:
            True for texts such as ``setups:demo``.
        """
        head, sep, _ = text.partition(":")
        return bool(sep) and head not in self.table and "://" not in text and not text.startswith(("urn:", "mailto:"))


class TermReader:
    """Graph terms to short agent text, literals clipped."""

    @classmethod
    def text(cls, term: Term | None, base: str = "") -> str:
        """Short form of a term.

        Args:
            term: The term (``None``: an unbound variable).
            base: IRI prefix to strip from IRIs.

        Returns:
            Bare name, ``_:b`` for a blank node, or the clipped lexical form (``@lang`` appended).
        """
        if isinstance(term, IRI):
            return term.value[len(base) :] if base and term.value.startswith(base) else term.value
        if isinstance(term, BlankNode):
            return f"_:{term.label}"
        if isinstance(term, RdfLiteral):
            return Clip.text(term.lexical) + (f"@{term.language}" if term.language else "")
        return ""

    @classmethod
    def row(cls, variables: Iterable[str], row: Mapping[str, Term], base: str = "") -> dict[str, str]:
        """One solution as a column dict.

        Args:
            variables: Column names.
            row: The solution (an unbound variable is absent).
            base: IRI prefix to strip.

        Returns:
            Column to short text (empty for an unbound variable).
        """
        return {v: cls.text(row.get(v), base) for v in variables}


class ClassDef(Lean):
    """An OWL/RDFS class to declare."""

    uri: str = Field(description="Class name or prefixed name, e.g. Paper or kg:Paper")
    label: str | None = Field(default=None, description="rdfs:label")
    comment: str | None = Field(default=None, description="rdfs:comment")
    subclass_of: list[str] = Field(default_factory=list, description="Parent classes")


class PropertyDef(Lean):
    """An OWL/RDFS property to declare."""

    uri: str = Field(description="Property name or prefixed name")
    label: str | None = Field(default=None, description="rdfs:label")
    comment: str | None = Field(default=None, description="rdfs:comment")
    domain: str | None = Field(default=None, description="Domain class")
    range: str | None = Field(default=None, description="Range class or datatype, e.g. xsd:string")
    property_type: Literal["object", "datatype"] = Field(default="object", description="object or datatype property")


class GateIn(Lean):
    """A custom rule written in SPARQL."""

    gate_id: str = Field(description="Rule id: letters, digits, - and _, e.g. TASK-NEEDS-OWNER")
    sparql: str = Field(
        description="SELECT of the offending rows (passes when empty) or ASK; prefixes kg, rdf, rdfs, owl, xsd known"
    )
    pass_when: Literal["empty", "ask_false", "ask_true"] = Field(default="empty", description="What passes")
    description: str = Field(description="What the rule enforces, shown to whoever breaks it")


class ConstraintDef(Lean):
    """A constraint on a property."""

    property_uri: str = Field(description="Constrained property")
    constraint_type: Literal["functional", "min_cardinality", "max_cardinality", "exact_cardinality"] = Field(
        description="Kind of constraint"
    )
    value: int | None = Field(default=None, description="Cardinality value")
    on_class: str | None = Field(default=None, description="Class the cardinality applies to")
