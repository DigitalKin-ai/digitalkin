"""Strict built-ins compiled from a pinned ontology: closed vocabulary, domain, range, cardinality, functional, acyclic.

Gate ids carry the prefix ``ONT-`` so they never collide with the service's own built-ins (``CLOSED-VOCAB``,
``ACYCLIC:dependsOn``...). Everything the ontology contributes (declared terms, subclasses, sub-properties) is inlined
in the query at compile time: a gate never reads the ontology graph. A very large ontology can exceed the 16 KiB gate
limit; compilation then fails with a clear message.

Reading: a property inherits the domain and range of its super-properties; a cardinality restriction on a class holds
for its subclasses and counts the values of sub-properties; ``rdfs:domain`` and ``rdfs:range`` are closed-world checks
(a typed subject / value is required); an acyclic property is one typed with a class whose local name is
``AcyclicProperty``. Not compiled: ``owl:inverseOf`` (not enforced), ``rdfs:domain`` mutations.
"""

from typing import ClassVar

import pyoxigraph as ox

from digitalkin.services.graph.rules.closure import OntologyClosure
from digitalkin.services.graph.rules.gate_factory import GateFactory, SparqlText
from digitalkin.services.graph.rules.mutation import Mutation, MutationGrid
from digitalkin.services.graph.rules.triple_index import TripleIndex, Vocab
from digitalkin.services.graph.xsd import XsdLexical


class StrictBuiltins:
    """Compiles the strict built-in gates of an ontology on a ``GateFactory``."""

    ALWAYS: ClassVar[tuple[str, ...]] = (Vocab.TYPE, Vocab.RDFS + "label", Vocab.RDFS + "comment")

    def __init__(self, ontology: TripleIndex, factory: GateFactory) -> None:
        """Prepare a compilation.

        Args:
            ontology: The pinned ontology.
            factory: Where the gates go.
        """
        self.o = ontology
        self.f = factory
        self.mutations: list[Mutation] = []

    def typed(self, kinds: frozenset[str]) -> list[ox.NamedNode]:
        """Return the named subjects typed with any of ``kinds``.

        Args:
            kinds: Type IRIs.

        Returns:
            The subjects, sorted.
        """
        found = {s for k in kinds for s in self.o.subjects(Vocab.TYPE, ox.NamedNode(k)) if isinstance(s, ox.NamedNode)}
        return sorted(found, key=str)

    def range_expr(self, rng: ox.NamedNode) -> str | None:
        """Conformance expression of a range over ``?value``.

        Args:
            rng: The ``rdfs:range`` value.

        Returns:
            The expression, or None when the range constrains nothing (``owl:Thing``, ``rdfs:Resource``).
        """
        v = rng.value
        if v in {Vocab.OWL + "Thing", Vocab.RDFS + "Resource"}:
            return None
        if v == Vocab.RDFS + "Literal":
            return "isLiteral(?value)"
        if v == Vocab.RDF + "langString":
            return '(isLiteral(?value) && LANG(?value) != "")'
        if v.startswith(Vocab.XSD):
            return f"(isLiteral(?value) && sameTerm(DATATYPE(?value), {rng}){XsdLexical.cast_check(v, str(rng))})"
        below = " ".join(str(c) for c in OntologyClosure.descendants(self.o, rng))
        return f"(!isLiteral(?value) && EXISTS {{ VALUES ?c {{ {below} }} ?value a ?c }})"

    def compile(self, acyclic_marker: str | None = None) -> None:
        """Compile every built-in the ontology gives; gates land in the factory, mutations in ``self``.

        Args:
            acyclic_marker: Class IRI marking acyclic properties (default: any type named ``AcyclicProperty``).
        """
        o, f = self.o, self.f
        types = {t.object for t in o.triples if t.predicate.value == Vocab.TYPE and isinstance(t.object, ox.NamedNode)}
        marker = (
            {ox.NamedNode(acyclic_marker)}
            if acyclic_marker
            else {m for m in types if m.value.endswith(("#AcyclicProperty", "/AcyclicProperty"))}
        )
        classes = self.typed(OntologyClosure.CLASS_TYPES)
        props = (
            self.typed(OntologyClosure.PROPERTY_TYPES | {m.value for m in marker})
            if marker
            else self.typed(OntologyClosure.PROPERTY_TYPES)
        )
        self.closed_vocab(classes, props)
        for prop in props:
            subs = OntologyClosure.descendants(o, prop, Vocab.SUBPROPERTY)
            path = SparqlText.alt(subs)
            listing = f"VALUES ?p {{ {' '.join(str(s) for s in subs)} }} ?focus ?p ?o"
            for domain in o.objects(prop, Vocab.DOMAIN):
                if not isinstance(domain, ox.NamedNode) or domain.value in {
                    Vocab.OWL + "Thing",
                    Vocab.RDFS + "Resource",
                }:
                    continue
                below = " ".join(str(c) for c in OntologyClosure.descendants(o, domain))
                sparql = (
                    f"SELECT DISTINCT ?focus ?p WHERE {{ GRAPH {{{{data}}}} {{ {listing} "
                    f"FILTER NOT EXISTS {{ VALUES ?c {{ {below} }} ?focus a ?c }} }} }}"
                )
                f.add(
                    "ONT-DOMAIN",
                    ("domain", str(prop), str(domain)),
                    sparql,
                    scope="LOCAL",
                    description=f"subjects of {prop} are {domain}",
                )
            for rng in o.objects(prop, Vocab.RANGE):
                expr = self.range_expr(rng) if isinstance(rng, ox.NamedNode) else None
                if expr is None:
                    continue
                sparql = (
                    f"SELECT DISTINCT ?focus ?value WHERE {{ GRAPH {{{{data}}}} {{ ?focus {path} ?value "
                    f"FILTER(!({expr})) }} }}"
                )
                gid = f.add(
                    "ONT-RANGE",
                    ("range", str(prop), str(rng)),
                    sparql,
                    scope="LOCAL",
                    description=f"values of {prop} are {rng}",
                )
                classes_in = [rng] if isinstance(rng, ox.NamedNode) and not rng.value.startswith(Vocab.XSD) else []
                self.mutations.append(
                    MutationGrid.values(
                        gid, "rdfs:range", (), prop.value, inverse=False, expr=expr, hints=[], classes=classes_in
                    )
                )
            if ox.NamedNode(Vocab.OWL + "FunctionalProperty") in o.objects(prop, Vocab.TYPE):
                sparql = (
                    f"SELECT ?focus (COUNT(DISTINCT ?value) AS ?count) WHERE {{ GRAPH {{{{data}}}} "
                    f"{{ ?focus {path} ?value }} }} "
                    "GROUP BY ?focus HAVING (COUNT(DISTINCT ?value) > 1)"
                )
                gid = f.add(
                    "ONT-FUNCTIONAL",
                    ("functional", str(prop)),
                    sparql,
                    scope="LOCAL",
                    description=f"{prop} has at most one value",
                )
                self.mutations.append(
                    MutationGrid.cardinality(
                        gid, "owl:FunctionalProperty", (), prop.value, inverse=False, break_count=2, pass_count=1
                    )
                )
            if prop in props and types & marker and any(m in o.objects(prop, Vocab.TYPE) for m in marker):
                local = prop.value.rsplit("#", 1)[-1].rsplit("/", 1)[-1]
                gid = f.add(
                    "ONT-ACYCLIC",
                    ("acyclic", str(prop)),
                    f"SELECT DISTINCT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus {path}+ ?focus }} }}",
                    scope="PATH",
                    description=f"{local} has no cycle",
                )
                self.mutations.append(
                    Mutation(
                        gate_id=gid,
                        component="kg:AcyclicProperty",
                        targets=(),
                        path=prop.value,
                        inverse=False,
                        break_values=(ox.NamedNode(Vocab.FOCUS_MUTATION),),
                        break_context=(),
                        pass_values=(MutationGrid.fresh(),),
                        pass_context=(),
                    )
                )
        self.cardinalities()

    def closed_vocab(self, classes: list[ox.NamedNode], props: list[ox.NamedNode]) -> None:
        """Gate: every predicate and every ``rdf:type`` of the data is declared in the ontology.

        Args:
            classes: Declared classes.
            props: Declared properties.
        """
        preds = " ".join(str(ox.NamedNode(i)) for i in self.ALWAYS) + " " + " ".join(str(p) for p in props)
        types = " ".join(str(c) for c in classes) + f" <{Vocab.OWL}NamedIndividual> <{Vocab.OWL}Thing>"
        pred_list = preds.replace("> <", ">, <")
        type_list = types.replace("> <", ">, <")
        # ?focus is bound by a top-level triple, so the service can run the gate once over a large write
        sparql = (
            "SELECT DISTINCT ?focus ?term ?kind WHERE { GRAPH {{data}} { ?focus ?p ?o "
            f'BIND(IF(?p NOT IN ({pred_list}), "predicate", IF(?p = <{Vocab.TYPE}> && '
            f'(!isIRI(?o) || ?o NOT IN ({type_list})), "class", "")) AS ?kind) FILTER(?kind != "") '
            'BIND(IF(?kind = "class", ?o, ?p) AS ?term) } }'
        )
        gid = self.f.add(
            "ONT-CLOSED-VOCAB",
            ("closed-vocab", preds, types),
            sparql,
            scope="LOCAL",
            description="every predicate and type is declared in the ontology",
        )
        self.mutations.append(
            Mutation(
                gate_id=gid,
                component="closed-vocabulary",
                targets=(),
                path="urn:dk:mutation:undeclared",
                inverse=False,
                break_values=(MutationGrid.fresh(),),
                break_context=(),
                pass_values=(),
                pass_context=(),
            )
        )

    def cardinalities(self) -> None:
        """Gates of ``owl:minCardinality`` / ``maxCardinality`` / ``cardinality`` restrictions on classes."""
        o = self.o
        for t in sorted(o.triples, key=str):
            if (
                t.predicate.value != Vocab.SUBCLASS
                or not isinstance(t.object, ox.BlankNode)
                or not isinstance(t.subject, ox.NamedNode)
            ):
                continue
            on = o.value(t.object, Vocab.OWL + "onProperty")
            if not isinstance(on, ox.NamedNode):
                continue
            below = OntologyClosure.descendants(o, t.subject)
            target = SparqlText.targets(below, [], [], [])
            path = SparqlText.alt(OntologyClosure.descendants(o, on, Vocab.SUBPROPERTY))
            for local, mins, maxs in (
                ("minCardinality", True, False),
                ("maxCardinality", False, True),
                ("cardinality", True, True),
            ):
                lit = o.value(t.object, Vocab.OWL + local)
                if lit is None:
                    continue
                n = int(lit.value)
                key = ("cardinality", str(t.subject), str(on), local, str(n))
                names = (str(t.subject),)
                if mins and n > 0:
                    gid = self.f.add(
                        "ONT-CARD-MIN",
                        key,
                        SparqlText.count_gate(target, path, minimum=n),
                        scope="LOCAL",
                        description=f"{t.subject}: at least {n} {on}",
                    )
                    self.mutations.append(
                        MutationGrid.cardinality(
                            gid, f"owl:{local}", names, on.value, inverse=False, break_count=n - 1, pass_count=n
                        )
                    )
                if maxs:
                    gid = self.f.add(
                        "ONT-CARD-MAX",
                        key,
                        SparqlText.count_gate(target, path, maximum=n),
                        scope="LOCAL",
                        description=f"{t.subject}: at most {n} {on}",
                    )
                    self.mutations.append(
                        MutationGrid.cardinality(
                            gid, f"owl:{local}", names, on.value, inverse=False, break_count=n + 1, pass_count=n
                        )
                    )
