"""Immutable patch builder and write provenance."""

from collections.abc import Iterable
from typing import Self, TypeAlias

from pydantic import BaseModel, ConfigDict

from digitalkin.services.graph.client.terms import IRI, BlankNode, Term, TermLike, Terms, Triple
from digitalkin.services.graph.errors import GraphInvalidRequestError


class Provenance(BaseModel):
    """Who or what produced a write, stored with the version.

    Attributes:
        model: The model that produced the write.
        reasoning_ref: A reference to the reasoning behind it.
    """

    model_config = ConfigDict(frozen=True)

    model: str | None = None
    reasoning_ref: str | None = None


class AddTriple(BaseModel):
    """Add one triple (a no-op when present).

    Attributes:
        triple: The triple.
    """

    model_config = ConfigDict(frozen=True)

    triple: Triple


class RemoveTriple(BaseModel):
    """Remove one triple (a no-op when absent).

    Attributes:
        triple: The triple.
    """

    model_config = ConfigDict(frozen=True)

    triple: Triple


class RemoveMatching(BaseModel):
    """Remove every triple matching a pattern; an unset position is a wildcard.

    Attributes:
        subject: The subject to match.
        predicate: The predicate to match.
        object: The object to match.
    """

    model_config = ConfigDict(frozen=True)

    subject: IRI | BlankNode | None = None
    predicate: IRI | None = None
    object: Term | None = None


class ReplaceValues(BaseModel):
    """Make the values of ``(subject, predicate)`` exactly ``values``.

    Attributes:
        subject: The subject.
        predicate: The predicate.
        values: The values the pair ends up with (empty removes them all).
    """

    model_config = ConfigDict(frozen=True)

    subject: IRI | BlankNode
    predicate: IRI
    values: tuple[Term, ...]


Operation: TypeAlias = AddTriple | RemoveTriple | RemoveMatching | ReplaceValues


class Patch(BaseModel):
    """An atomic change set, built by chaining; every method returns a new patch.

    A patch holds typed operations, applied in order, or one SPARQL Update (``Patch.sparql``), never both.
    Chaining ``add`` copies the operation tuple each time: load many triples with ``add_many``.

    Attributes:
        operations: The typed operations.
        update: The SPARQL Update text, empty when the patch holds operations.
    """

    model_config = ConfigDict(frozen=True)

    operations: tuple[Operation, ...] = ()
    update: str = ""

    @classmethod
    def sparql(cls, update: str) -> Self:
        """Build a patch from a SPARQL Update (INSERT DATA, DELETE DATA, DELETE WHERE, DELETE/INSERT WHERE).

        Args:
            update: The update text.

        Returns:
            The patch.
        """
        return cls(update=update)

    def _extend(self, *operations: Operation) -> Self:
        """Return a copy with operations appended.

        Raises:
            GraphInvalidRequestError: The patch holds a SPARQL Update.
        """
        if self.update:
            msg = "a patch holds typed operations or a SPARQL Update, not both"
            raise GraphInvalidRequestError(msg)
        return self.model_copy(update={"operations": (*self.operations, *operations)})

    def add(self, subject: IRI | BlankNode, predicate: IRI, object: TermLike) -> Self:  # ruff: ignore[builtin-argument-shadowing]
        """Add a triple.

        Args:
            subject: An IRI or a blank node.
            predicate: An IRI.
            object: A term, or a Python value typed to a literal.

        Returns:
            The extended patch.
        """
        return self._extend(AddTriple(triple=Triple(subject=subject, predicate=predicate, object=Terms.coerce(object))))

    def add_many(self, triples: Iterable[tuple[IRI | BlankNode, IRI, TermLike]]) -> Self:
        """Add many triples with one copy of the operation tuple.

        Args:
            triples: ``(subject, predicate, object)`` tuples.

        Returns:
            The extended patch.
        """
        return self._extend(
            *(AddTriple(triple=Triple(subject=s, predicate=p, object=Terms.coerce(o))) for s, p, o in triples)
        )

    def remove(self, subject: IRI | BlankNode, predicate: IRI, object: TermLike) -> Self:  # ruff: ignore[builtin-argument-shadowing]
        """Remove a triple.

        Args:
            subject: An IRI or a blank node.
            predicate: An IRI.
            object: A term, or a Python value typed to a literal.

        Returns:
            The extended patch.
        """
        return self._extend(
            RemoveTriple(triple=Triple(subject=subject, predicate=predicate, object=Terms.coerce(object)))
        )

    def remove_matching(
        self,
        *,
        subject: IRI | BlankNode | None = None,
        predicate: IRI | None = None,
        object: TermLike | None = None,  # ruff: ignore[builtin-argument-shadowing]
    ) -> Self:
        """Remove every triple matching a pattern.

        Args:
            subject: The subject to match (absent: any).
            predicate: The predicate to match (absent: any).
            object: The object to match (absent: any).

        Returns:
            The extended patch.

        Raises:
            GraphInvalidRequestError: Neither the subject nor the predicate is bound (use ``load`` with REPLACE or
                ``drop`` to empty a graph).
        """
        if subject is None and predicate is None:
            msg = "remove_matching needs a subject or a predicate"
            raise GraphInvalidRequestError(msg)
        return self._extend(
            RemoveMatching(
                subject=subject, predicate=predicate, object=None if object is None else Terms.coerce(object)
            )
        )

    def replace(self, subject: IRI | BlankNode, predicate: IRI, *values: TermLike) -> Self:
        """Make ``values`` the only values of ``(subject, predicate)``.

        Args:
            subject: An IRI or a blank node.
            predicate: An IRI.
            *values: The new values, none to clear the pair.

        Returns:
            The extended patch.
        """
        return self._extend(
            ReplaceValues(subject=subject, predicate=predicate, values=tuple(Terms.coerce(v) for v in values))
        )

    def __add__(self, other: "Patch") -> "Patch":
        """Concatenate two patches of typed operations.

        Args:
            other: The patch applied after this one.

        Returns:
            The combined patch.

        Raises:
            GraphInvalidRequestError: One of the patches holds a SPARQL Update.
        """
        if other.update:
            msg = "a patch holds typed operations or a SPARQL Update, not both"
            raise GraphInvalidRequestError(msg)
        return self._extend(*other.operations)
