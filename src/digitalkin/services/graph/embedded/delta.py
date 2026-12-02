"""The net triples a patch adds and removes, computed against the stored graph without touching it."""

from typing import cast

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.errors import GraphServiceError


class DeltaBuilder:
    """Accumulates the net triples added and removed by typed patch operations against a stored graph.

    As on the graph service, after each operation the delta holds at most ``max_delta_triples`` triples and
    ``max_delta_bytes`` of N-Triples text (a line and its newline per triple, in UTF-16 code units as the service counts
    them), and a patch reads at most
    ``max_delta_triples`` stored triples per pattern and four times that in all.
    """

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
        self.text = 0
        self.reads = 4 * EmbeddedLimits.max_delta_triples
        self.blanks: dict[str, ox.BlankNode] = {}

    @staticmethod
    def refuse(size: int, text: int) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Refuse a delta past ``max_delta_triples`` triples or ``max_delta_bytes`` of N-Triples text.

        Args:
            size: Triples of the delta (or stored triples read for one pattern).
            text: Bytes of the delta as N-Triples lines.

        Raises:
            GraphServiceError: ``PATCH_TOO_LARGE``.
        """
        cap = EmbeddedLimits.max_delta_triples
        if size <= cap and text <= EmbeddedLimits.max_delta_bytes:
            return
        # TODO(validate): GRAPH-DELTA-CAPS a delta past 50 000 triples or 64 MiB of text is PATCH_TOO_LARGE
        logger.info("[VALIDATE GRAPH-DELTA-CAPS] delta of %d triples, %d bytes refused", size, text)
        if size > cap:
            raise GraphServiceError.of(
                graph_enums_pb2.PATCH_TOO_LARGE,
                f"A patch may change at most {cap} triples",
                hints=["Split the change into several patches, or use Import REPLACE for a bulk rewrite."],
            )
        raise GraphServiceError.of(
            graph_enums_pb2.PATCH_TOO_LARGE,
            f"A patch may change at most {EmbeddedLimits.max_delta_bytes} bytes of triples",
            hints=["Split the change into several patches, or use Import for large literals."],
        )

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
        cap = EmbeddedLimits.max_delta_triples
        found: set[ox.Triple] = set()
        for q in self.store.quads_for_pattern(s, p, o, self.name):  # type: ignore[arg-type]
            found.add(q.triple)
            if len(found) > cap:
                self.refuse(len(found), 0)
        self.reads -= len(found)
        if self.reads < 0:
            self.refuse(cap + 1, 0)
        found -= self.removed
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
            self.text -= GraphChecks.utf16(str(t)) + 3
        else:
            self.removed.add(t)
            self.text += GraphChecks.utf16(str(t)) + 3

    def put(self, t: ox.Triple) -> None:
        """Add a triple to the graph.

        Args:
            t: The triple.
        """
        if t in self.removed:
            self.removed.discard(t)
            self.text -= GraphChecks.utf16(str(t)) + 3
        else:
            self.added.add(t)
            self.text += GraphChecks.utf16(str(t)) + 3

    def apply(self, op: graph_messages_pb2.PatchOperation) -> None:
        """Apply one typed operation, then check the delta against its caps (see ``refuse``).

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
        self.refuse(len(self.added) + len(self.removed), self.text)
