"""Valid instances generated from the compiled rules: one small cluster of triples per class, accepted by every gate."""

import pyoxigraph as ox

from digitalkin.exceptions import DigitalKinError
from digitalkin.services.graph.rules.compiler import CompiledRules
from digitalkin.services.graph.rules.edit import Edit
from digitalkin.services.graph.rules.gates import GateEvaluator
from digitalkin.services.graph.rules.mutation import MutationGrid
from digitalkin.services.graph.rules.schema import SchemaView
from digitalkin.services.graph.rules.triple_index import Term, Vocab


class GenerationError(DigitalKinError):
    """No instance of a class satisfies every gate (the constraints contradict each other or need a cycle)."""


class InstanceGenerator:
    """Builds, for each class, the smallest cluster the gates accept.

    The mutation grid gives, per constraint, values that satisfy it alone. Starting from ``<root> a <class>``, the
    generator repeatedly takes the gates that still fail, tries the candidate values of their paths (the grid's
    values, then generic literals) and keeps the edit that lowers the number of offending rows the most. A value that
    needs a typed node (``sh:class``, ``rdfs:range``) gets a cluster of that class, built the same way.
    """

    ROOT = "urn:dk:gen:"

    def __init__(self, rules: CompiledRules) -> None:
        """Prepare the candidate values.

        Args:
            rules: The compiled rules.
        """
        self.rules = rules
        self.schema = SchemaView(rules)
        self.gates = GateEvaluator.unbudgeted(rules.gates)
        self.pool: dict[tuple[str, bool], list[tuple[tuple[Term, ...], tuple[ox.Triple, ...]]]] = {}
        for m in rules.mutations:
            if m.path is None or m.path.startswith("urn:dk:mutation:"):
                continue
            found = self.pool.setdefault((m.path, m.inverse), [((), ())])
            sides = ((m.pass_values, m.pass_context), (m.break_values, m.break_context))
            for values, ctx in sides:
                if values is None:
                    continue
                for option in (values, *((v,) for v in values)):
                    if (option, ctx) not in found and ox.NamedNode(Vocab.FOCUS_MUTATION) not in option:
                        found.append((option, ctx))
        self.templates: dict[ox.NamedNode, frozenset[ox.Triple]] = {}
        self.active: set[ox.NamedNode] = set()
        self.scores: dict[frozenset[ox.Triple], dict[str, int]] = {}

    @classmethod
    def root(cls, kind: ox.NamedNode) -> ox.NamedNode:
        """Return the node an instance of a class is rooted at.

        Args:
            kind: The class.

        Returns:
            ``urn:dk:gen:<local name>``.
        """
        return ox.NamedNode(cls.ROOT + Edit.local(kind.value))

    def instances(self) -> dict[ox.NamedNode, frozenset[ox.Triple]]:
        """Generate one valid cluster per class.

        Returns:
            Class to its triples, rooted at ``root(class)``.

        Raises:
            GenerationError: A class has no valid instance.
        """
        return {c: self.template(c) for c in self.schema.classes}

    def template(self, kind: ox.NamedNode) -> frozenset[ox.Triple]:
        """Return the cluster of a class, built once.

        Args:
            kind: The class.

        Returns:
            Its triples, rooted at ``root(kind)``.

        Raises:
            GenerationError: No valid instance, or the class requires an instance of itself.
        """
        if kind in self.templates:
            return self.templates[kind]
        if kind in self.active:
            msg = f"{kind} requires an instance of itself"
            raise GenerationError(msg)
        self.active.add(kind)
        try:
            self.templates[kind] = self.build(kind)
        finally:
            self.active.discard(kind)
        return self.templates[kind]

    def build(self, kind: ox.NamedNode) -> frozenset[ox.Triple]:
        """Climb from the bare typed root to a graph no gate rejects.

        Args:
            kind: The class.

        Returns:
            The cluster.

        Raises:
            GenerationError: No candidate lowers the failures.
        """
        root = self.root(kind)
        graph = frozenset({ox.Triple(root, ox.NamedNode(Vocab.TYPE), kind)})
        stock = MutationGrid.stock(self.schema.classes)
        for _ in range(32):
            fails = self.failing(graph)
            if not fails:
                return graph
            wanted = [
                (m.path, m.inverse)
                for m in self.rules.mutations
                if m.gate_id in fails and m.path is not None and not m.path.startswith("urn:dk:mutation:")
            ]
            phases: list[list[tuple[tuple[str, bool], tuple[tuple[Term, ...], tuple[ox.Triple, ...]]]]] = [
                [(k, option) for k in dict.fromkeys(wanted) for option in self.pool.get(k, [((), ())])],
                [
                    ((p.value, False), ((v,), ctx))
                    for p in self.schema.props
                    for v, ctx in stock
                    if isinstance(v, ox.Literal) or ctx
                ],
            ]
            best, score = None, sum(fails.values())
            for phase in phases:
                for (path, inverse), (values, ctx) in phase:
                    candidate = self.apply(graph, root, path, values, ctx, inverse=inverse)
                    s = sum(self.failing(candidate).values())
                    if s < score:
                        best, score = candidate, s
                if best is not None:
                    break
            if best is None:
                msg = f"no valid instance of {kind}: gates still failing {sorted(fails)}"
                raise GenerationError(msg)
            graph = best
        msg = f"no valid instance of {kind} within 32 edits"
        raise GenerationError(msg)

    def failing(self, graph: frozenset[ox.Triple]) -> dict[str, int]:
        """Score a cluster against every gate, once per distinct cluster.

        Args:
            graph: The cluster.

        Returns:
            Gate id to offending rows (``GateEvaluator.failing``).
        """
        if graph not in self.scores:
            self.scores[graph] = GateEvaluator.failing(self.gates, graph)
        return self.scores[graph]

    def apply(
        self,
        graph: frozenset[ox.Triple],
        root: ox.NamedNode,
        path: str,
        values: tuple[Term, ...],
        ctx: tuple[ox.Triple, ...],
        *,
        inverse: bool,
    ) -> frozenset[ox.Triple]:
        """Replace the values of a path on the root, giving each typed node the cluster of its class.

        Args:
            graph: The current cluster.
            root: Its root.
            path: The property.
            values: New values.
            ctx: Extra triples of the candidate.
            inverse: The path is inverse.

        Returns:
            The new cluster.
        """
        out = Edit.replace(graph, root, path, values, ctx, inverse=inverse)
        prefix = f"{root.value}/{Edit.tag(path, inverse=inverse)}"
        for t in sorted(out, key=str):
            s = t.subject
            if (
                t.predicate.value == Vocab.TYPE
                and isinstance(s, ox.NamedNode)
                and s.value.startswith(prefix)
                and s.value[len(prefix) :][:1].isdigit()
                and t.object in self.schema.supers
            ):
                out.discard(t)
                old = self.root(t.object).value  # type: ignore[arg-type]
                out.update(self.move(self.template(t.object), old, s.value))  # type: ignore[arg-type]
        return frozenset(out)

    @classmethod
    def move(cls, triples: frozenset[ox.Triple], old: str, new: str) -> frozenset[ox.Triple]:
        """Re-root a cluster.

        Args:
            triples: The cluster.
            old: Its root IRI.
            new: The new root IRI.

        Returns:
            The cluster with every node below ``old`` moved below ``new``.
        """

        def shift(term: Term) -> Term:
            if isinstance(term, ox.NamedNode) and term.value.startswith(old):
                return ox.NamedNode(new + term.value[len(old) :])
            return term

        return frozenset(ox.Triple(shift(t.subject), t.predicate, shift(t.object)) for t in triples)  # type: ignore[arg-type]


__all__ = ["GenerationError", "InstanceGenerator"]
