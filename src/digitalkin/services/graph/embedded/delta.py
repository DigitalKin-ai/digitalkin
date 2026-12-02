"""The net triples a patch adds and removes, computed against the stored graph without touching it."""

from typing import cast

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_messages_pb2

from digitalkin.services.graph.embedded.rdf import GraphTerms


class DeltaBuilder:
    """Accumulates the net triples added and removed by typed patch operations against a stored graph."""

    def __init__(self, store: ox.Store, name: ox.NamedNode) -> None:
        """Start an empty delta.

        Args:
            store: The store holding the graph.
            name: The graph name in the store.
        """
        self.store = store
        self.name = name
        self.added: set[ox.Triple] = set()
        self.removed: set[ox.Triple] = set()
        self.skipped = 0

    def exists(self, t: ox.Triple) -> bool:
        """Whether a triple is in the graph once the delta so far is applied.

        Args:
            t: The triple.

        Returns:
            True when present.
        """
        return t in self.added or (
            t not in self.removed and ox.Quad(t.subject, t.predicate, t.object, self.name) in self.store
        )

    def matching(
        self,
        s: ox.NamedNode | ox.BlankNode | ox.Literal | None,
        p: ox.NamedNode | ox.BlankNode | ox.Literal | None,
        o: ox.NamedNode | ox.BlankNode | ox.Literal | None,
    ) -> set[ox.Triple]:
        """The triples matching a pattern once the delta so far is applied.

        Args:
            s: Subject, or ``None`` for any.
            p: Predicate, or ``None`` for any.
            o: Object, or ``None`` for any.

        Returns:
            The matching triples.
        """
        found = {q.triple for q in self.store.quads_for_pattern(s, p, o, self.name)} - self.removed  # type: ignore[arg-type]
        found |= {
            t for t in self.added if s in {None, t.subject} and p in {None, t.predicate} and o in {None, t.object}
        }
        return found

    def drop(self, t: ox.Triple) -> None:
        """Remove a triple from the graph.

        Args:
            t: The triple.
        """
        if t in self.added:
            self.added.discard(t)
        else:
            self.removed.add(t)

    def put(self, t: ox.Triple) -> None:
        """Add a triple to the graph.

        Args:
            t: The triple.
        """
        if t in self.removed:
            self.removed.discard(t)
        else:
            self.added.add(t)

    def apply(self, op: graph_messages_pb2.PatchOperation) -> None:
        """Apply one typed operation.

        Args:
            op: The operation (one branch set).
        """
        kind = op.WhichOneof("op")
        if kind == "add":
            t = GraphTerms.triple_to_ox(op.add)
            GraphTerms.refuse_literals((t,))
            if self.exists(t):
                self.skipped += 1
            else:
                self.put(t)
        elif kind == "remove":
            t = GraphTerms.triple_to_ox(op.remove)
            if self.exists(t):
                self.drop(t)
            else:
                self.skipped += 1
        elif kind == "remove_matching":
            pat = op.remove_matching
            hits = self.matching(
                GraphTerms.to_ox(pat.subject) if pat.HasField("subject") else None,
                GraphTerms.to_ox(pat.predicate) if pat.HasField("predicate") else None,
                GraphTerms.to_ox(pat.object) if pat.HasField("object") else None,
            )
            self.skipped += not hits
            for t in hits:
                self.drop(t)
        else:
            rv = op.replace_values
            s = cast("ox.NamedNode | ox.BlankNode", GraphTerms.to_ox(rv.subject))
            p = cast("ox.NamedNode", GraphTerms.to_ox(rv.predicate))
            wanted = {ox.Triple(s, p, GraphTerms.to_ox(v)) for v in rv.values}
            GraphTerms.refuse_literals(wanted)
            current = self.matching(s, p, None)
            self.skipped += wanted == current
            for t in current - wanted:
                self.drop(t)
            for t in wanted - current:
                self.put(t)
