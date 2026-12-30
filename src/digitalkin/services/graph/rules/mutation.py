"""Mutation grid: for each compiled constraint, the edit that breaks it and the neighbour that must pass.

DEV-1007 builds instances from it. A ``Mutation`` reads: take a node that satisfies every other rule, replace the
values of ``path`` on it (``inverse``: the nodes pointing to it) by ``break_values`` and add ``break_context`` -- the
gate ``gate_id`` must fail; with ``pass_values`` and ``pass_context`` instead it must pass. ``Vocab.FOCUS_MUTATION``
stands for the node itself in a value or a context triple. Values are the smallest that break or satisfy this
constraint alone: the generator reconciles them with the other constraints of the same path. ``None`` means no witness
was found (the generator must synthesize one); ``()`` means the path is left empty.

A witness is searched by evaluating the constraint's own expression on stock and parameter-derived candidates, so the
grid and the gate cannot disagree. Constraints without a mutation: SHACL-SPARQL (opaque), domain and complex paths.
"""

import datetime as dt
import decimal
from dataclasses import dataclass

import pyoxigraph as ox

from digitalkin.services.graph.rules.triple_index import Term, Vocab


@dataclass(frozen=True, slots=True)
class Mutation:
    """The breaking edit and the passing neighbour of one gate.

    Attributes:
        gate_id: The gate the edit is for.
        component: The constraint (``sh:minCount``, ``rdfs:range``, ``owl:FunctionalProperty``...).
        targets: Target classes / nodes of the gate (N-Triples), the nodes the edit applies to.
        path: The property IRI the edit changes, None when the path is not a single property.
        inverse: The path is read backwards (``sh:inversePath``).
        break_values: Values of the path that make the gate fail.
        break_context: Extra triples of the failing neighbour.
        pass_values: Values of the path that keep the gate passing.
        pass_context: Extra triples of the passing neighbour.
    """

    gate_id: str
    component: str
    targets: tuple[str, ...]
    path: str | None
    inverse: bool
    break_values: tuple[Term, ...] | None
    break_context: tuple[ox.Triple, ...]
    pass_values: tuple[Term, ...] | None
    pass_context: tuple[ox.Triple, ...]


class MutationGrid:
    """Builds mutations, searching witnesses with the constraint's own expression."""

    @staticmethod
    def fresh(i: int = 0) -> ox.NamedNode:
        """Return a fresh IRI no data uses.

        Args:
            i: Its index.

        Returns:
            The IRI.
        """
        return ox.NamedNode(f"urn:dk:mutation:v{i}")

    @classmethod
    def cardinality(
        cls,
        gate_id: str,
        component: str,
        targets: tuple[str, ...],
        path: str,
        *,
        inverse: bool,
        break_count: int,
        pass_count: int,
    ) -> Mutation:
        """Mutation of a count constraint.

        Args:
            gate_id: The gate.
            component: The constraint name.
            targets: The gate targets.
            path: The property IRI.
            inverse: The path is inverse.
            break_count: Number of values that breaks it.
            pass_count: Number of values that satisfies it.

        Returns:
            The mutation, with fresh IRIs as values.
        """
        return Mutation(
            gate_id,
            component,
            targets,
            path,
            inverse,
            tuple(cls.fresh(i) for i in range(break_count)),
            (),
            tuple(cls.fresh(i) for i in range(pass_count)),
            (),
        )

    @classmethod
    def around(cls, bound: Term) -> list[Term]:
        """Candidates just below, at and just above a numeric or temporal bound.

        Args:
            bound: The bound of a ``sh:min*`` / ``sh:max*`` constraint.

        Returns:
            Literals of the same datatype, or nothing when the bound is not numeric or temporal.
        """
        if not isinstance(bound, ox.Literal):
            return []
        dtype = bound.datatype
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            if dtype.value.rsplit("#", 1)[-1] in {"integer", "int", "long", "decimal", "double", "float"}:
                x = decimal.Decimal(bound.value)
                return [ox.Literal(str(x + d), datatype=dtype) for d in (-1, 0, 1)]
            if dtype.value.endswith("#dateTime"):
                t = dt.datetime.fromisoformat(bound.value)
                return [
                    ox.Literal((t + dt.timedelta(days=d)).isoformat().replace("+00:00", "Z"), datatype=dtype)
                    for d in (-1, 0, 1)
                ]
            if dtype.value.endswith("#date"):
                d0 = dt.date.fromisoformat(bound.value[:10])
                return [ox.Literal((d0 + dt.timedelta(days=d)).isoformat(), datatype=dtype) for d in (-1, 0, 1)]
        except (ValueError, decimal.InvalidOperation):
            return []
        return []

    @classmethod
    def stock(cls, classes: list[ox.NamedNode]) -> list[tuple[Term, tuple[ox.Triple, ...]]]:
        """Generic candidates: a fresh IRI, an instance of each class, and literals of the usual types.

        Args:
            classes: Classes the constraint mentions.

        Returns:
            Candidate values with the triples they need.
        """
        xsd = Vocab.XSD
        out: list[tuple[Term, tuple[ox.Triple, ...]]] = [(cls.fresh(), ())]
        out += [(cls.fresh(), (ox.Triple(cls.fresh(), ox.NamedNode(Vocab.TYPE), c),)) for c in sorted(classes, key=str)]
        out += [(ox.Literal(v), ()) for v in ("", "a", "A", "0", "abc", "Abc", "a@b.c", "2000-01-01", "x y")]
        out += [
            (ox.Literal(v, datatype=ox.NamedNode(xsd + t)), ())
            for v, t in (
                ("1", "integer"),
                ("0", "integer"),
                ("-1", "integer"),
                ("1.5", "decimal"),
                ("1.5E0", "double"),
                ("true", "boolean"),
                ("2000-01-01T00:00:00Z", "dateTime"),
                ("2000-01-01", "date"),
            )
        ]
        out += [(ox.Literal("a", language="en"), ()), (ox.NamedNode("http://a.b/c"), ())]
        return out

    @classmethod
    def holds(cls, expr: str, term: Term, context: tuple[ox.Triple, ...]) -> bool:
        """Evaluate a conformance expression on one candidate.

        Args:
            expr: Boolean expression over ``?value``.
            term: The candidate.
            context: Triples the candidate needs.

        Returns:
            Whether the candidate conforms.
        """
        store = ox.Store()
        store.extend(ox.Quad(t.subject, t.predicate, t.object) for t in context)
        return bool(store.query(f"ASK {{ BIND({term} AS ?value) FILTER({expr}) }}"))

    @classmethod
    def values(
        cls,
        gate_id: str,
        component: str,
        targets: tuple[str, ...],
        path: str | None,
        *,
        inverse: bool,
        expr: str,
        hints: list[Term],
        classes: list[ox.NamedNode],
    ) -> Mutation:
        """Mutation of a value constraint: the first candidate that violates ``expr`` and the first that satisfies it.

        Args:
            gate_id: The gate.
            component: The constraint name.
            targets: The gate targets.
            path: The property IRI, None for a complex path.
            inverse: The path is inverse.
            expr: The conformance expression over ``?value``.
            hints: Candidates derived from the parameters (listed values, bounds, languages).
            classes: Classes the expression mentions.

        Returns:
            The mutation; a side without witness is ``None``.
        """
        breaks: tuple[Term, ...] | None = None
        passes: tuple[Term, ...] | None = None
        b_ctx: tuple[ox.Triple, ...] = ()
        p_ctx: tuple[ox.Triple, ...] = ()
        for term, ctx in [*((h, ()) for h in hints), *cls.stock(classes)]:
            ok = cls.holds(expr, term, ctx)
            if ok and passes is None:
                passes, p_ctx = (term,), ctx
            elif not ok and breaks is None:
                breaks, b_ctx = (term,), ctx
            if breaks is not None and passes is not None:
                break
        return Mutation(gate_id, component, targets, path, inverse, breaks, b_ctx, passes, p_ctx)
