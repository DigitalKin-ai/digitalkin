"""Editing a graph around a focus node: replace the values of a path, binding the grid's fresh IRIs."""

from collections.abc import Iterable

import pyoxigraph as ox

from digitalkin.services.graph.rules.triple_index import Term, Vocab


class Edit:
    """Binding of ``Mutation`` placeholders (``urn:dk:mutation:vN``, the focus marker) and path replacement."""

    FRESH = "urn:dk:mutation:v"

    @staticmethod
    def local(iri: str) -> str:
        """Return the local name of an IRI.

        Args:
            iri: The IRI.

        Returns:
            What follows the last ``#``, ``/`` or ``:``.
        """
        return iri.rsplit("#", 1)[-1].rsplit("/", 1)[-1].rsplit(":", 1)[-1]

    @classmethod
    def tag(cls, path: str, *, inverse: bool) -> str:
        """Name the nodes created for the values of a path.

        Args:
            path: The property IRI.
            inverse: The path is read backwards.

        Returns:
            The tag, unique per (path, direction) on a node.
        """
        return ("inv-" if inverse else "") + cls.local(path)

    @classmethod
    def term(cls, term: Term, focus: ox.NamedNode, tag: str) -> Term:
        """Bind one placeholder.

        Args:
            term: A term of a mutation.
            focus: The node the edit is about.
            tag: The tag of the path.

        Returns:
            The focus for the focus marker, ``<focus>/<tag><i>`` for a fresh IRI, the term otherwise.
        """
        if isinstance(term, ox.NamedNode):
            if term.value == Vocab.FOCUS_MUTATION:
                return focus
            index = term.value.removeprefix(cls.FRESH)
            if term.value.startswith(cls.FRESH) and index.isdigit():
                return ox.NamedNode(f"{focus.value}/{tag}{index}")
        return term

    @classmethod
    def triple(cls, triple: ox.Triple, focus: ox.NamedNode, tag: str) -> ox.Triple:
        """Bind the placeholders of a triple.

        Args:
            triple: A context triple.
            focus: The node the edit is about.
            tag: The tag of the path.

        Returns:
            The bound triple.
        """
        return ox.Triple(
            cls.term(triple.subject, focus, tag),  # type: ignore[arg-type]
            triple.predicate,
            cls.term(triple.object, focus, tag),  # type: ignore[arg-type]
        )

    @staticmethod
    def owned(triple: ox.Triple, focus: ox.NamedNode, prop: ox.NamedNode, prefix: str, *, inverse: bool) -> bool:
        """Tell whether a triple holds a value of the path or belongs to a node created for one.

        Args:
            triple: The triple.
            focus: The node the edit is about.
            prop: The path.
            prefix: ``<focus>/<tag>``.
            inverse: The path is read backwards.

        Returns:
            True when the edit replaces it.
        """
        if triple.predicate == prop and (triple.object == focus if inverse else triple.subject == focus):
            return True
        s = triple.subject
        return isinstance(s, ox.NamedNode) and s.value.startswith(prefix) and s.value[len(prefix) :][:1].isdigit()

    @classmethod
    def replace(
        cls,
        base: Iterable[ox.Triple],
        focus: ox.NamedNode,
        path: str,
        values: Iterable[Term],
        context: Iterable[ox.Triple],
        *,
        inverse: bool,
    ) -> set[ox.Triple]:
        """Replace the values of a path on a node.

        Args:
            base: The graph.
            focus: The node.
            path: The property IRI.
            values: The new values (placeholders allowed); with ``inverse``, the new subjects.
            context: Extra triples (placeholders allowed).
            inverse: The path is read backwards.

        Returns:
            The edited graph.

        Raises:
            ValueError: A literal would become a subject.
        """
        tag = cls.tag(path, inverse=inverse)
        prop = ox.NamedNode(path)
        prefix = f"{focus.value}/{tag}"
        out = {t for t in base if not cls.owned(t, focus, prop, prefix, inverse=inverse)}
        for v in values:
            bound = cls.term(v, focus, tag)
            if inverse:
                if isinstance(bound, ox.Literal):
                    msg = "a literal cannot point to the focus"
                    raise ValueError(msg)
                out.add(ox.Triple(bound, prop, focus))
            else:
                out.add(ox.Triple(focus, prop, bound))
        out.update(cls.triple(t, focus, tag) for t in context)
        return out
