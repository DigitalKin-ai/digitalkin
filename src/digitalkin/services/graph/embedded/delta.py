"""The net triples a patch adds and removes, computed against the stored graph without touching it."""

from typing import cast

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_messages_pb2

from digitalkin.logger import logger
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
        self.blanks: dict[str, ox.BlankNode] = {}

    def term(self, term: graph_messages_pb2.Term) -> ox.NamedNode | ox.BlankNode | ox.Literal:
        """Convert a term of the patch; a blank node label names a fresh node, the same one within the patch.

        Args:
            term: The proto term.

        Returns:
            The pyoxigraph term. A stored blank node is never reached by its label.
        """
        out = GraphTerms.to_ox(term)
        if isinstance(out, ox.BlankNode):
            fresh = self.blanks.get(out.value)
            if fresh is None:
                # TODO(validate): GRAPH-BLANK-LABEL-SCOPE a patch blank node label is a fresh node, never a stored one
                logger.info("[VALIDATE GRAPH-BLANK-LABEL-SCOPE] label _:%s is scoped to this patch", out.value)
                fresh = self.blanks[out.value] = ox.BlankNode()
            return fresh
        return out

    def triple(self, triple: graph_messages_pb2.Triple) -> ox.Triple:
        """Convert a triple of the patch (see ``term``).

        Args:
            triple: The proto triple.

        Returns:
            The pyoxigraph triple.
        """
        return ox.Triple(
            cast("ox.NamedNode | ox.BlankNode", self.term(triple.subject)),
            cast("ox.NamedNode", self.term(triple.predicate)),
            self.term(triple.object),
        )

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
            t = self.triple(op.add)
            GraphTerms.refuse_literals((t,))
            if self.exists(t):
                self.skipped += 1
            else:
                self.put(t)
        elif kind == "remove":
            t = self.triple(op.remove)
            if self.exists(t):
                self.drop(t)
            else:
                self.skipped += 1
        elif kind == "remove_matching":
            pat = op.remove_matching
            hits = self.matching(
                self.term(pat.subject) if pat.HasField("subject") else None,
                self.term(pat.predicate) if pat.HasField("predicate") else None,
                self.term(pat.object) if pat.HasField("object") else None,
            )
            self.skipped += not hits
            for t in hits:
                self.drop(t)
        else:
            rv = op.replace_values
            s = cast("ox.NamedNode | ox.BlankNode", self.term(rv.subject))
            p = cast("ox.NamedNode", self.term(rv.predicate))
            wanted = {ox.Triple(s, p, self.term(v)) for v in rv.values}
            GraphTerms.refuse_literals(wanted)
            current = self.matching(s, p, None)
            self.skipped += wanted == current
            for t in current - wanted:
                self.drop(t)
            for t in wanted - current:
                self.put(t)
