"""The strict built-in gates of the graph service, compiled from a pinned ontology for the local engine.

Same ids, versions, scope classes, row variables and hints as the service (``libs/application/src/graph/gates``):
CLOSED-VOCAB, SCHEMA-FROZEN, NON-EMPTY, SCHEMA-DOMAIN, RANGE, CARDINALITY, FUNCTIONAL, IRI-NO-SLASH and one
``ACYCLIC:<local>`` per predicate typed ``kin://<base>/AcyclicProperty``. The ontology is inlined in each query, so a
gate never reads the ontology graph; ``?focus`` is the subject a LOCAL gate checks. The service checks literal ranges
in code; here the same rule is a SPARQL filter (derived XSD types fit their base, integers fit decimal / double /
float, numeric ranges refuse NaN and INF, a tagged string fits xsd:string).
"""

import difflib
import re
from collections.abc import Iterable
from itertools import starmap
from typing import ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph.xsd import XsdLexical


class EmbeddedBuiltins:  # ruff: ignore[too-many-public-methods]  # one method per service built-in
    """The built-in gates of one ontology, and the hints of their failures."""

    RDF: ClassVar[str] = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
    RDFS: ClassVar[str] = "http://www.w3.org/2000/01/rdf-schema#"
    OWL: ClassVar[str] = "http://www.w3.org/2002/07/owl#"
    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    SCHEMA_PREDICATES: ClassVar[tuple[str, ...]] = (
        "http://www.w3.org/2000/01/rdf-schema#subClassOf",
        "http://www.w3.org/2000/01/rdf-schema#subPropertyOf",
        "http://www.w3.org/2000/01/rdf-schema#domain",
        "http://www.w3.org/2000/01/rdf-schema#range",
        "http://www.w3.org/2002/07/owl#onProperty",
        "http://www.w3.org/2002/07/owl#inverseOf",
        "http://www.w3.org/2002/07/owl#equivalentClass",
        "http://www.w3.org/2002/07/owl#equivalentProperty",
        "http://www.w3.org/2002/07/owl#oneOf",
        "http://www.w3.org/2002/07/owl#unionOf",
        "http://www.w3.org/2002/07/owl#intersectionOf",
        "http://www.w3.org/2002/07/owl#minCardinality",
        "http://www.w3.org/2002/07/owl#maxCardinality",
        "http://www.w3.org/2002/07/owl#cardinality",
        "http://www.w3.org/2002/07/owl#onClass",
        "http://www.w3.org/2002/07/owl#someValuesFrom",
        "http://www.w3.org/2002/07/owl#allValuesFrom",
        "http://www.w3.org/2002/07/owl#hasValue",
    )
    SCHEMA_TYPES: ClassVar[tuple[str, ...]] = (
        "http://www.w3.org/2002/07/owl#Class",
        "http://www.w3.org/2000/01/rdf-schema#Class",
        "http://www.w3.org/1999/02/22-rdf-syntax-ns#Property",
        "http://www.w3.org/2002/07/owl#ObjectProperty",
        "http://www.w3.org/2002/07/owl#DatatypeProperty",
        "http://www.w3.org/2002/07/owl#AnnotationProperty",
        "http://www.w3.org/2002/07/owl#FunctionalProperty",
        "http://www.w3.org/2002/07/owl#InverseFunctionalProperty",
        "http://www.w3.org/2002/07/owl#TransitiveProperty",
        "http://www.w3.org/2002/07/owl#SymmetricProperty",
        "http://www.w3.org/2002/07/owl#Restriction",
        "http://www.w3.org/2002/07/owl#Ontology",
    )
    PROPERTY_KINDS: ClassVar[frozenset[str]] = frozenset({
        OWL + "ObjectProperty",
        OWL + "DatatypeProperty",
        OWL + "AnnotationProperty",
        OWL + "FunctionalProperty",
        RDF + "Property",
    })
    TOP: ClassVar[frozenset[str]] = frozenset({OWL + "Thing", RDFS + "Resource"})
    STRICT_ONLY: ClassVar[frozenset[str]] = frozenset({"CLOSED-VOCAB", "SCHEMA-FROZEN", "NON-EMPTY"})
    ACYCLIC_MARKER: ClassVar[re.Pattern[str]] = re.compile(r"^kin://[^/]+/AcyclicProperty$")
    XSD_PARENT: ClassVar[dict[str, str]] = {
        "integer": "decimal",
        "long": "integer",
        "int": "long",
        "short": "int",
        "byte": "short",
        "nonNegativeInteger": "integer",
        "positiveInteger": "nonNegativeInteger",
        "unsignedLong": "nonNegativeInteger",
        "unsignedInt": "unsignedLong",
        "unsignedShort": "unsignedInt",
        "unsignedByte": "unsignedShort",
        "nonPositiveInteger": "integer",
        "negativeInteger": "nonPositiveInteger",
        "normalizedString": "string",
        "token": "normalizedString",
        "language": "token",
        "Name": "token",
        "NMTOKEN": "token",
        "NCName": "Name",
        "dateTimeStamp": "dateTime",
        "yearMonthDuration": "duration",
        "dayTimeDuration": "duration",
    }
    INTEGER_BOUNDS: ClassVar[dict[str, tuple[int | None, int | None]]] = {
        "long": (-(2**63), 2**63 - 1),
        "int": (-(2**31), 2**31 - 1),
        "short": (-32768, 32767),
        "byte": (-128, 127),
        "nonNegativeInteger": (0, None),
        "positiveInteger": (1, None),
        "unsignedLong": (0, 2**64 - 1),
        "unsignedInt": (0, 2**32 - 1),
        "unsignedShort": (0, 65535),
        "unsignedByte": (0, 255),
        "nonPositiveInteger": (None, 0),
        "negativeInteger": (None, -1),
    }
    EXAMPLES: ClassVar[dict[str, str]] = {
        "dateTime": "2026-01-31T12:00:00",
        "dateTimeStamp": "2026-01-31T12:00:00Z",
        "date": "2026-01-31",
        "time": "12:00:00",
        "gYear": "2026",
        "gYearMonth": "2026-01",
        "duration": "P1D",
        "dayTimeDuration": "PT24H",
        "boolean": "true",
        "integer": "42",
        "positiveInteger": "1",
        "negativeInteger": "-1",
        "nonPositiveInteger": "0",
        "decimal": "3.14",
        "double": "3.14",
        "float": "3.14",
        "string": "text",
        "anyURI": "https://example.org/x",
    }

    def __init__(self, triples: Iterable[ox.Triple]) -> None:  # ruff: ignore[complex-structure]
        """Index the ontology the way the service does.

        Args:
            triples: The pinned ontology.
        """
        types: dict[str, set[str]] = {}
        self.parents: dict[str, set[str]] = {}
        self.super_props: dict[str, set[str]] = {}
        self.sub_props_of: dict[str, set[str]] = {}
        self.direct_domains: dict[str, set[str]] = {}
        self.direct_ranges: dict[str, set[str]] = {}
        self.subjects: set[str] = set()
        inverse: list[tuple[str, str]] = []
        on_property: dict[str, str] = {}
        limits: list[tuple[str, str, int]] = []
        for t in triples:
            s, p, o = self.key(t.subject), t.predicate.value, self.key(t.object)
            if isinstance(t.subject, ox.NamedNode):
                self.subjects.add(s)
            if p == self.RDF + "type":
                types.setdefault(s, set()).add(o)
            elif p == self.RDFS + "subClassOf":
                self.parents.setdefault(s, set()).add(o)
            elif p == self.RDFS + "subPropertyOf":
                self.super_props.setdefault(s, set()).add(o)
                self.sub_props_of.setdefault(o, set()).add(s)
            elif p == self.RDFS + "domain":
                self.direct_domains.setdefault(s, set()).add(o)
            elif p == self.RDFS + "range":
                self.direct_ranges.setdefault(s, set()).add(o)
            elif p == self.OWL + "inverseOf":
                inverse.append((s, o))
            elif p == self.OWL + "onProperty":
                on_property[s] = o
            elif (
                p in {self.OWL + "minCardinality", self.OWL + "maxCardinality", self.OWL + "cardinality"}
                and isinstance(t.object, ox.Literal)
                and t.object.value.isdigit()
            ):
                kind = "min" if p.endswith("minCardinality") else "max" if p.endswith("maxCardinality") else "exact"
                limits.append((s, kind, int(t.object.value)))
        named = {n: k for n, k in types.items() if not n.startswith("_:")}
        self.classes = {n for n, k in named.items() if k & {self.OWL + "Class", self.RDFS + "Class"}}
        self.datatypes = {n for n, k in types.items() if self.RDFS + "Datatype" in k}
        self.functional = {n for n, k in types.items() if self.OWL + "FunctionalProperty" in k}
        self.properties = {
            n
            for n, kinds in named.items()
            if any(self.ACYCLIC_MARKER.match(k) or self.closure(k, self.parents) & self.PROPERTY_KINDS for k in kinds)
        }
        self.restrictions = sorted(
            (owner, on_property[r], kind, limit)
            for r, kind, limit in limits
            if r in on_property
            for owner, parents in self.parents.items()
            if r in parents
        )
        self.acyclic: list[tuple[str, list[str], list[str]]] = []
        for node in sorted(n for n, kinds in named.items() if any(self.ACYCLIC_MARKER.match(k) for k in kinds)):
            forward = self.closure(node, self.sub_props_of)
            partners = {b for a, b in inverse if a in forward} | {a for a, b in inverse if b in forward}
            reverse = {sub for partner in partners for sub in self.closure(partner, self.sub_props_of)} - forward
            self.acyclic.append((node, sorted(forward), sorted(reverse)))
        self.gates = [self.closed_vocab(), self.schema_frozen(), self.non_empty(), self.schema_domain(), self.range()]
        self.gates += [self.cardinality(), self.functional_gate(), self.iri_no_slash()]
        self.gates += list(starmap(self.acyclic_gate, self.acyclic))

    @staticmethod
    def key(term: ox.NamedNode | ox.BlankNode | ox.Literal | ox.Triple) -> str:
        """Index key of a term: the IRI, ``_:label`` for a blank node, the lexical form of a literal.

        Args:
            term: An RDF term.

        Returns:
            The key.
        """
        return (
            f"_:{term.value}"
            if isinstance(term, ox.BlankNode)
            else term.value
            if not isinstance(term, ox.Triple)
            else ""
        )

    @staticmethod
    def closure(start: str, step: dict[str, set[str]]) -> set[str]:
        """``start`` and every node reached through ``step``.

        Args:
            start: The first node.
            step: Node to next nodes.

        Returns:
            The reached nodes.
        """
        seen, todo = {start}, [start]
        while todo:
            for nxt in step.get(todo.pop(), ()):
                if nxt not in seen:
                    seen.add(nxt)
                    todo.append(nxt)
        return seen

    def below(self, cls: str) -> list[str]:
        """``cls`` and its subclasses.

        Args:
            cls: A class IRI.

        Returns:
            The classes, sorted.
        """
        return sorted(c for c in {cls, *self.parents} if cls in self.closure(c, self.parents))

    def inherited(self, prop: str, direct: dict[str, set[str]]) -> list[str]:
        """Domains or ranges of a property and of its super-properties, top classes left out.

        Args:
            prop: A property IRI.
            direct: The direct domains or ranges.

        Returns:
            The classes or datatypes, sorted.
        """
        return sorted({v for sp in self.closure(prop, self.super_props) for v in direct.get(sp, ())} - self.TOP)

    @staticmethod
    def iris(values: Iterable[str]) -> str:
        """Write IRIs for a VALUES or IN list.

        Args:
            values: IRIs.

        Returns:
            ``<a> <b>``.
        """
        return " ".join(f"<{v}>" for v in values)

    @staticmethod
    def gate(
        gate_id: str, version: str, scope: graph_enums_pb2.GateScopeClass, description: str, sparql: str
    ) -> graph_messages_pb2.GateDefinition:
        """A built-in gate definition (passes when the query returns no row).

        Args:
            gate_id: The service id.
            version: The service version.
            scope: The scope class.
            description: The service description.
            sparql: The query.

        Returns:
            The gate.
        """
        return graph_messages_pb2.GateDefinition(
            gate_id=gate_id,
            version=version,
            sparql=sparql,
            pass_when=graph_enums_pb2.EMPTY,
            severity=graph_enums_pb2.BLOCKING,
            scope_class=scope,
            description=description,
            builtin=True,
        )

    @staticmethod
    def union(blocks: list[str], variables: str) -> str:
        """Union of the blocks inside the data graph; a query of no row when there is none.

        Args:
            blocks: Group graph patterns.
            variables: The projection.

        Returns:
            The query.
        """
        body = " UNION ".join(blocks) if blocks else "VALUES ?focus { }"
        return f"SELECT DISTINCT {variables} WHERE {{ GRAPH {{{{data}}}} {{ {body} }} }}"

    def closed_vocab(self) -> graph_messages_pb2.GateDefinition:
        """CLOSED-VOCAB: every predicate and every ``rdf:type`` of the data is declared.

        Returns:
            The gate.
        """
        free = [self.RDF + "type", self.RDFS + "label", self.RDFS + "comment"]
        preds = ", ".join(f"<{p}>" for p in [*free, *sorted(self.properties)])
        types = ", ".join(f"<{c}>" for c in [self.OWL + "NamedIndividual", self.OWL + "Thing", *sorted(self.classes)])
        return self.gate(
            "CLOSED-VOCAB",
            "2",
            graph_enums_pb2.LOCAL,
            "Strict mode: every predicate used in the data is declared in the ontology (or is rdf:type/rdfs:label/"
            "rdfs:comment), and every rdf:type is a declared class (owl:NamedIndividual and owl:Thing are always "
            "allowed).",
            "SELECT DISTINCT ?focus ?term ?kind WHERE { GRAPH {{data}} { "
            f'{{ ?focus ?term ?o FILTER(?term NOT IN ({preds})) BIND("predicate" AS ?kind) }} UNION '
            f'{{ ?focus a ?term FILTER(!isIRI(?term) || ?term NOT IN ({types})) BIND("class" AS ?kind) }} }} }}',
        )

    def schema_frozen(self) -> graph_messages_pb2.GateDefinition:
        """SCHEMA-FROZEN: no schema-level triple, nothing added to a term the ontology defines.

        Returns:
            The gate.
        """
        subjects = ", ".join(f"<{s}>" for s in sorted(self.subjects)) or "<urn:dk:none>"
        return self.gate(
            "SCHEMA-FROZEN",
            "1",
            graph_enums_pb2.LOCAL,
            "Strict mode: the data holds no schema-level triple and adds nothing to a term the ontology defines.",
            "SELECT DISTINCT ?focus ?s ?p ?o WHERE { GRAPH {{data}} { ?focus ?p ?o BIND(?focus AS ?s) "
            f"FILTER(?p IN ({', '.join(f'<{p}>' for p in self.SCHEMA_PREDICATES)}) "
            f"|| (?p = <{self.RDF}type> && (?o IN ({', '.join(f'<{t}>' for t in self.SCHEMA_TYPES)}) "
            f'|| REGEX(STR(?o), "^kin://[^/]+/AcyclicProperty$"))) || ?focus IN ({subjects})) }} }}',
        )

    def non_empty(self) -> graph_messages_pb2.GateDefinition:
        """NON-EMPTY: the graph holds at least one entity typed with a declared class.

        Returns:
            The gate.
        """
        return self.gate(
            "NON-EMPTY",
            "1",
            graph_enums_pb2.GLOBAL,
            "Strict mode: the data graph holds at least one entity typed with a class declared in the ontology (an "
            "emptied or untyped graph is refused).",
            "SELECT ?problem WHERE { FILTER NOT EXISTS { GRAPH {{data}} { "
            f"VALUES ?c {{ {self.iris(sorted(self.classes))} }} ?s a ?c }} }} "
            'BIND("no entity typed with a class declared in the ontology" AS ?problem) }',
        )

    def schema_domain(self) -> graph_messages_pb2.GateDefinition:
        """SCHEMA-DOMAIN: every subject of a property with a domain is typed with it (or a subclass).

        Returns:
            The gate.
        """
        blocks = [
            f"{{ ?focus <{p}> ?o FILTER NOT EXISTS {{ VALUES ?c {{ {self.iris(self.below(d))} }} ?focus a ?c }} "
            f"BIND(?focus AS ?s) BIND(<{p}> AS ?p) BIND(<{d}> AS ?domain) }}"
            for p in sorted(self.properties)
            for d in self.inherited(p, self.direct_domains)
        ]
        return self.gate(
            "SCHEMA-DOMAIN",
            "2",
            graph_enums_pb2.LOCAL,
            "Every subject of a property with an rdfs:domain is typed with that class (or a subclass); a "
            "super-property's domain applies to its sub-properties (rdfs:subPropertyOf*).",
            self.union(blocks, "?focus ?s ?p ?domain"),
        )

    def derived(self, base: str) -> list[str]:
        """XSD local names that fit a base range: its derived types, and the numerics for double / float.

        Args:
            base: The local name of the range.

        Returns:
            The fitting local names.
        """
        names = {*self.XSD_PARENT, *self.XSD_PARENT.values()}
        fits = {n for n in names if base in self.closure(n, {k: {v} for k, v in self.XSD_PARENT.items()})} | {base}
        if base in {"double", "float"}:
            fits |= {n for n in names if "decimal" in self.closure(n, {k: {v} for k, v in self.XSD_PARENT.items()})}
            fits |= {"double", "float"} if base == "double" else {"float"}
        return sorted(fits)

    def literal_fit(self, rng: str) -> str:
        """SPARQL condition on ``?o`` of a value fitting a literal range.

        Args:
            rng: The range IRI.

        Returns:
            The condition.
        """
        if rng in {self.RDFS + "Literal", self.RDF + "PlainLiteral"}:
            return "isLiteral(?o)"
        if rng == self.RDF + "langString":
            return '(isLiteral(?o) && LANG(?o) != "")'
        if not rng.startswith(self.XSD):
            return f"(isLiteral(?o) && sameTerm(DATATYPE(?o), <{rng}>))"
        base = rng.removeprefix(self.XSD)
        fit = f"(isLiteral(?o) && DATATYPE(?o) IN ({', '.join(f'<{self.XSD}{n}>' for n in self.derived(base))})"
        if base == "string":
            fit = f'({fit}) || (isLiteral(?o) && LANG(?o) != "")'
        numeric = {"decimal", "double", "float", *self.derived("decimal")}
        if base in numeric:
            fit += ' && !REGEX(STR(?o), "^[+-]?INF$|^NaN$")'
        fit += XsdLexical.cast_check(rng, f"<{rng}>").replace("?value", "?o")
        low, high = self.INTEGER_BOUNDS.get(base, (None, None))
        if low is not None:
            fit += f" && <{self.XSD}integer>(STR(?o)) >= {low}"
        if high is not None:
            fit += f" && <{self.XSD}integer>(STR(?o)) <= {high}"
        return fit + ")"

    def range(self) -> graph_messages_pb2.GateDefinition:
        """RANGE: every value of a property with a range matches it.

        Returns:
            The gate.
        """
        blocks = []
        for p in sorted(self.properties):
            for r in self.inherited(p, self.direct_ranges):
                literal = (
                    r.startswith(self.XSD)
                    or r in self.datatypes
                    or r
                    in {
                        self.RDFS + "Literal",
                        self.RDF + "PlainLiteral",
                        self.RDF + "langString",
                    }
                )
                fit = (
                    self.literal_fit(r)
                    if literal
                    else f"(!isLiteral(?o) && EXISTS {{ VALUES ?c {{ {self.iris(self.below(r))} }} ?o a ?c }})"
                )
                blocks.append(
                    f"{{ ?focus <{p}> ?o FILTER(!({fit})) BIND(?focus AS ?s) BIND(<{p}> AS ?p) BIND(<{r}> AS ?range) }}"
                )
        return self.gate(
            "RANGE",
            "2",
            graph_enums_pb2.LOCAL,
            "Every value of a property with an rdfs:range matches it (a super-property's range applies to its "
            "sub-properties): a well-formed, finite literal of the datatype or a derived datatype for an xsd range "
            "(integer values also satisfy xsd:decimal/double/float), any literal for rdfs:Literal or "
            "rdf:PlainLiteral, an instance of the class (or a subclass) for a class range.",
            self.union(blocks, "?focus ?s ?p ?o ?range"),
        )

    def cardinality(self) -> graph_messages_pb2.GateDefinition:
        """CARDINALITY: min / max / exact restrictions hold for every instance of the restricted class.

        Returns:
            The gate.
        """
        blocks = []
        for owner, prop, kind, limit in self.restrictions:
            broken = {"min": f"< {limit}", "max": f"> {limit}", "exact": f"!= {limit}"}[kind]
            blocks.append(
                "{ { SELECT ?focus (COUNT(DISTINCT ?o) AS ?count) WHERE { "
                f"VALUES ?t {{ {self.iris(self.below(owner))} }} ?focus a ?t "
                f"OPTIONAL {{ VALUES ?q {{ {self.iris(sorted(self.closure(prop, self.sub_props_of)))} }} "
                f"?focus ?q ?o }} }} GROUP BY ?focus HAVING (COUNT(DISTINCT ?o) {broken}) }} BIND(?focus AS ?s) "
                f'BIND(<{prop}> AS ?p) BIND("{kind}" AS ?kind) BIND({limit} AS ?limit) }}'
            )
        return self.gate(
            "CARDINALITY",
            "2",
            graph_enums_pb2.LOCAL,
            "owl:min/max/exact cardinality restrictions hold for every instance of the restricted class "
            "(closed-world reading: a missing value is a violation; values of sub-properties count).",
            self.union(blocks, "?focus ?s ?p ?kind ?limit ?count"),
        )

    def functional_gate(self) -> graph_messages_pb2.GateDefinition:
        """FUNCTIONAL: a functional property has at most one value per subject, sub-properties counted.

        Returns:
            The gate.
        """
        blocks = [
            f"{{ {{ SELECT ?focus WHERE {{ VALUES ?q {{ {self.iris(sorted(self.closure(f, self.sub_props_of)))} }} "
            "?focus ?q ?o } GROUP BY ?focus HAVING (COUNT(DISTINCT ?o) > 1) } "
            f"BIND(?focus AS ?s) BIND(<{f}> AS ?p) }}"
            for f in sorted(self.functional)
        ]
        return self.gate(
            "FUNCTIONAL",
            "2",
            graph_enums_pb2.LOCAL,
            "An owl:FunctionalProperty has at most one value (one RDF term) per subject, counting the values of its "
            "sub-properties.",
            self.union(blocks, "?focus ?s ?p"),
        )

    def iri_no_slash(self) -> graph_messages_pb2.GateDefinition:
        """IRI-NO-SLASH: no ``kin://`` IRI has a ``/`` in its local name.

        Returns:
            The gate.
        """
        return self.gate(
            "IRI-NO-SLASH",
            "2",
            graph_enums_pb2.LOCAL,
            "No kin:// IRI (of any base) has a '/' in its local name (such IRIs cannot be written as kg:x in SPARQL).",
            "SELECT DISTINCT ?focus ?iri WHERE { GRAPH {{data}} { "
            "{ ?focus ?p ?o BIND(?focus AS ?iri) } UNION { ?focus ?iri ?o } UNION { ?focus ?p ?iri } "
            'FILTER(isIRI(?iri) && STRSTARTS(STR(?iri), "kin://") '
            '&& CONTAINS(STRAFTER(STRAFTER(STR(?iri), "kin://"), "/"), "/")) } }',
        )

    def acyclic_gate(self, prop: str, forward: list[str], reverse: list[str]) -> graph_messages_pb2.GateDefinition:
        """ACYCLIC:<local>: no node reaches itself through an acyclic property (and its inverses read backwards).

        Args:
            prop: The predicate declared acyclic.
            forward: It and its sub-properties.
            reverse: Their inverse partners and sub-properties.

        Returns:
            The gate.
        """
        local = prop.split("://", 1)[-1].split("/", 1)[-1] if prop.startswith("kin://") else re.split(r"[/#]", prop)[-1]
        steps = [f"<{p}>" for p in forward] + [f"^<{p}>" for p in reverse]
        path = steps[0] if len(steps) == 1 else f"({'|'.join(steps)})"
        return self.gate(
            f"ACYCLIC:{re.sub(r'[^A-Za-z0-9_.-]', '_', local) or '_'}",
            "1",
            graph_enums_pb2.PATH,
            f"{self.render(prop)} is acyclic (declared AcyclicProperty): no node reaches itself.",
            f"SELECT DISTINCT ?node WHERE {{ GRAPH {{{{data}}}} {{ ?node {path}+ ?node }} }}",
        )

    def render(self, value: str) -> str:
        """A term as the service shows it: rdf, rdfs, owl and xsd as CURIEs, any other IRI in full.

        Args:
            value: An IRI, or a term as the engine writes it (``<iri>``, ``"text"^^<iri>``).

        Returns:
            The rendering.
        """
        for ns, prefix in ((self.RDF, "rdf:"), (self.RDFS, "rdfs:"), (self.OWL, "owl:"), (self.XSD, "xsd:")):
            value = re.sub(rf"<{re.escape(ns)}([A-Za-z_][\w.-]*)>", rf"{prefix}\1", value)
            if value.startswith(ns) and re.fullmatch(r"[A-Za-z_][\w.-]*", value[len(ns) :]):
                return prefix + value[len(ns) :]
        return value if value.startswith(("<", '"', "_:", "rdf:", "rdfs:", "owl:", "xsd:")) else f"<{value}>"

    @staticmethod
    def plain(value: str) -> str:
        """The text of a literal as the engine writes it.

        Args:
            value: ``"text"``, ``"text"^^<iri>`` or ``"text"@en``.

        Returns:
            The text.
        """
        found = re.match(r'^"(.*)"(?:\^\^.*|@.*)?$', value, re.DOTALL)
        return found.group(1) if found else value

    def closest(self, term: str, candidates: Iterable[str]) -> list[str]:
        """The declared terms spelled most like ``term`` (difflib cutoff 0.6), at most three.

        Args:
            term: The term as shown in a row.
            candidates: Declared IRIs.

        Returns:
            The renderings, best first.
        """
        local = {re.split(r"[/#:]", c.strip("<>"))[-1].lower(): c for c in candidates}
        key = re.split(r"[/#:]", term.strip("<>"))[-1].lower()
        return [self.render(local[m]) for m in difflib.get_close_matches(key, sorted(local), n=3, cutoff=0.6)]

    def hints(self, gate_id: str, rows: list[dict[str, str]]) -> list[str]:  # ruff: ignore[complex-structure]
        """Corrective hints of a failed built-in, from its first five rows, as the service writes them.

        Args:
            gate_id: The gate id.
            rows: The verdict rows (engine renderings).

        Returns:
            The hints.
        """
        out: list[str] = []
        r = [{k: self.render(v) for k, v in row.items()} for row in rows[:5]]
        for row in r:
            if gate_id == "CLOSED-VOCAB":
                term = row.get("term", "")
                if re.match(r"^(owl|rdfs|rdf):", term):
                    out.append(f"{term} is schema vocabulary: it cannot be used in data (strict mode).")
                    continue
                predicate = self.plain(row.get("kind", "")) == "predicate"
                near = self.closest(term, self.properties if predicate else self.classes)
                tail = f" Did you mean {' or '.join(near)}?" if near else " Read the ontology for the declared terms."
                out.append(f"{term} is not a declared {'property' if predicate else 'class'}.{tail}")
            elif gate_id == "RANGE":
                out.append(self.range_hint(row))
            elif gate_id == "SCHEMA-DOMAIN":
                out.append(f"{row.get('s')} must be typed {row.get('domain')} (or a subclass) to use {row.get('p')}.")
            elif gate_id == "CARDINALITY":
                out.append(
                    f"{row.get('s')} has {self.plain(row.get('count', '?'))} value(s) for {row.get('p')}; "
                    f"{self.plain(row.get('kind', '?'))} cardinality is {self.plain(row.get('limit', '?'))}."
                )
            elif gate_id == "FUNCTIONAL":
                out.append(f"{row.get('s')} has several values for the functional property {row.get('p')}; keep one.")
            elif gate_id == "IRI-NO-SLASH":
                out.append(f"rename {row.get('iri')}: a kin:// IRI has no '/' in its local name.")
            elif gate_id == "NON-EMPTY":
                sample = ", ".join(self.render(c) for c in sorted(self.classes)[:3]) or "the ontology classes"
                out.append(
                    "the graph holds no entity typed with a declared class: add at least one, e.g. "
                    f"`<my_entity> a <Class>` with a class among {sample}."
                )
            elif gate_id == "SCHEMA-FROZEN":
                out.append(
                    f"The ontology is frozen (strict mode): {row.get('s')} {row.get('p')} {row.get('o')} is a schema "
                    "change. Pin a new ontology and bind it with SetGraphRules."
                )
                break
            elif gate_id.startswith("ACYCLIC:"):
                out.append(f"{row.get('node')} is on a cycle: remove one of the edges that close it.")
        return out

    def range_hint(self, row: dict[str, str]) -> str:
        """Hint of one RANGE row.

        Args:
            row: The rendered row (``s``, ``p``, ``o``, ``range``).

        Returns:
            The hint.
        """
        rng, p, o = row.get("range", ""), row.get("p"), row.get("o")
        if rng in {"rdfs:Literal", "rdf:PlainLiteral"}:
            return f"{p} expects a literal (got {o}): write a quoted value."
        if rng.startswith("xsd:") or rng == "rdf:langString":
            return f'{p} expects {rng}: write the value as "{self.EXAMPLES.get(rng[4:], "value")}"^^{rng} (got {o}).'
        if rng.strip("<>") in self.datatypes:
            return f"{p} expects a literal of the datatype {rng} (got {o})."
        return f"{p} expects a {rng} (or subclass): {o} is not typed so."
