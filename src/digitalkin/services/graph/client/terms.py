"""RDF terms of the knowledge-graph client: IRI, blank node, typed literal, triple."""

import datetime as dt
from decimal import Decimal
from typing import ClassVar, TypeAlias, overload

from pydantic import BaseModel, ConfigDict

from digitalkin.logger import logger
from digitalkin.services.graph.errors import GraphInvalidRequestError

LiteralValue: TypeAlias = str | bool | int | float | Decimal | dt.date | dt.datetime


class WireInt:
    """Integer bounds of the graph service (C-22): the SDK refuses what the service would refuse."""

    @overload
    @staticmethod
    def check(value: int, *, version: bool = False) -> int: ...

    @overload
    @staticmethod
    def check(value: None, *, version: bool = False) -> None: ...

    @staticmethod
    def check(value: int | None, *, version: bool = False) -> int | None:
        """Refuse an integer the graph service cannot hold exactly.

        A version (graph or ACL) must stay within 0..2**53 - 1: the TypeScript service holds versions as JS numbers,
        exact only up to ``Number.MAX_SAFE_INTEGER``. An integer literal must fit a signed 64-bit integer, the
        widest integer the service codec reads exactly. The service refuses anything beyond, so the SDK refuses it
        before sending, with the same rule in the local engine and the remote one.

        Args:
            value: The integer (``None`` passes through: an absent optional field).
            version: ``True`` for a version number, ``False`` for an integer literal.

        Returns:
            The value, unchanged.

        Raises:
            GraphInvalidRequestError: The value is out of bounds.
        """
        if value is None:
            return None
        if version and not 0 <= value < 2**53:
            msg = f"version {value} is outside 0..2**53 - 1 (the graph service holds versions as JS safe integers)"
            # TODO(validate): GRAPH-VERSION-MAX-SAFE a version of 2**53 is refused before sending, as the service does
            logger.info("[VALIDATE GRAPH-VERSION-MAX-SAFE] %s", msg)
            raise GraphInvalidRequestError(msg)
        if not version and not -(2**63) <= value < 2**63:
            msg = f"integer {value} does not fit 64 bits signed (the graph service refuses wider integers)"
            raise GraphInvalidRequestError(msg)
        return value


class IRI(BaseModel):
    """An absolute IRI.

    Attributes:
        value: The IRI text.
    """

    model_config = ConfigDict(frozen=True)

    value: str

    def __init__(self, value: str, /) -> None:
        """Build an IRI.

        Args:
            value: The absolute IRI.

        Raises:
            GraphInvalidRequestError: The IRI is empty.
        """
        if not value:
            msg = "an IRI cannot be empty"
            raise GraphInvalidRequestError(msg)
        super().__init__(value=value)

    def __str__(self) -> str:
        """Return the IRI text."""
        return self.value


class BlankNode(BaseModel):
    """A blank node, scoped to one request or one result.

    Attributes:
        label: The blank node label (no ``_:`` prefix).
    """

    model_config = ConfigDict(frozen=True)

    label: str

    def __init__(self, label: str, /) -> None:
        """Build a blank node.

        Args:
            label: The label, without ``_:``.

        Raises:
            GraphInvalidRequestError: The label is empty.
        """
        if not label:
            msg = "a blank node label cannot be empty"
            raise GraphInvalidRequestError(msg)
        super().__init__(label=label)

    def __str__(self) -> str:
        """Return the label with its ``_:`` prefix."""
        return f"_:{self.label}"


class Literal(BaseModel):
    """An RDF literal. A Python value is typed to its XSD datatype.

    ``bool`` is ``xsd:boolean``, ``int`` ``xsd:integer``, ``float`` ``xsd:double``, ``Decimal`` ``xsd:decimal``,
    ``date`` ``xsd:date``, a timezone-aware ``datetime`` ``xsd:dateTime`` and a ``str`` a plain string (or a
    language-tagged one with ``lang``). An offset XSD cannot write (seconds, beyond 14 hours) is converted to UTC.
    An empty ``datatype`` stands for ``xsd:string`` and ``rdf:langString``.

    Attributes:
        lexical: The lexical form.
        datatype: The datatype IRI, empty for a plain or language-tagged string.
        language: The BCP 47 tag, empty for none.
        direction: The RDF 1.2 base direction: ``""``, ``"ltr"`` or ``"rtl"``.
    """

    model_config = ConfigDict(frozen=True)

    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    _INTEGERS: ClassVar[frozenset[str]] = frozenset({
        "integer",
        "long",
        "int",
        "short",
        "byte",
        "nonNegativeInteger",
        "nonPositiveInteger",
        "positiveInteger",
        "negativeInteger",
        "unsignedLong",
        "unsignedInt",
        "unsignedShort",
        "unsignedByte",
    })

    lexical: str
    datatype: str = ""
    language: str = ""
    direction: str = ""

    def __init__(  # ruff: ignore[too-many-branches, complex-structure]
        self,
        value: LiteralValue,
        /,
        *,
        lang: str | None = None,
        direction: str | None = None,
        datatype: str | None = None,
    ) -> None:
        """Build a literal from a Python value.

        Args:
            value: The Python value.
            lang: Language tag of a string.
            direction: Base direction (``"ltr"`` or ``"rtl"``) of a language-tagged string.
            datatype: Explicit datatype IRI of a string value (e.g. ``xsd:gYear``).

        Raises:
            GraphInvalidRequestError: A naive ``datetime``, a non-finite ``Decimal``, an ``int`` beyond 64 bits
                signed, ``lang`` or ``datatype`` on a non-string, or both ``lang`` and ``datatype``.
            TypeError: The type has no XSD mapping.
        """
        if (lang or direction or datatype) and not isinstance(value, str):
            msg = "lang, direction and datatype apply to a str value only"
            raise GraphInvalidRequestError(msg)
        if lang and datatype:
            msg = "a language-tagged literal has no datatype"
            raise GraphInvalidRequestError(msg)
        xsd = self.XSD
        if isinstance(value, str):
            super().__init__(lexical=value, datatype=datatype or "", language=lang or "", direction=direction or "")
        elif isinstance(value, bool):
            super().__init__(lexical="true" if value else "false", datatype=f"{xsd}boolean")
        elif isinstance(value, int):
            super().__init__(lexical=str(WireInt.check(value)), datatype=f"{xsd}integer")
        elif isinstance(value, float):
            if value != value:  # ruff: ignore[comparison-with-itself]
                lexical = "NaN"
            elif value in {float("inf"), float("-inf")}:
                lexical = "INF" if value > 0 else "-INF"
            else:
                lexical = repr(value)
            super().__init__(lexical=lexical, datatype=f"{xsd}double")
        elif isinstance(value, Decimal):
            if not value.is_finite():
                msg = f"{value} has no xsd:decimal form"
                raise GraphInvalidRequestError(msg)
            super().__init__(lexical=format(value, "f"), datatype=f"{xsd}decimal")
        elif isinstance(value, dt.datetime):
            offset = value.utcoffset()
            if offset is None:
                msg = "a datetime literal needs a timezone (naive datetimes are ambiguous)"
                raise GraphInvalidRequestError(msg)
            if offset.microseconds or offset.seconds % 60 or abs(offset) > dt.timedelta(hours=14):
                try:
                    value = value.astimezone(dt.UTC)
                except OverflowError as e:
                    msg = f"{value!r} has no xsd:dateTime form"
                    raise GraphInvalidRequestError(msg) from e
            super().__init__(lexical=value.isoformat(), datatype=f"{xsd}dateTime")
        elif isinstance(value, dt.date):
            super().__init__(lexical=value.isoformat(), datatype=f"{xsd}date")
        else:
            msg = f"no XSD datatype for {type(value).__name__}"
            raise TypeError(msg)

    @property
    def value(self) -> LiteralValue:  # ruff: ignore[too-many-return-statements]
        """The Python value of the literal.

        A string, an unknown datatype and a language-tagged literal give the lexical form.

        Returns:
            The value typed by the XSD datatype.

        Raises:
            ValueError: The lexical form does not fit its XSD datatype.
        """
        if not self.datatype.startswith(self.XSD):
            return self.lexical
        name = self.datatype[len(self.XSD) :]
        text = self.lexical.strip()
        if name in self._INTEGERS:
            return int(text)
        if name in {"double", "float"}:
            return float(text)
        if name == "decimal":
            return Decimal(text)
        if name == "boolean":
            if text not in {"true", "false", "1", "0"}:
                msg = f"{self.lexical!r} is not an xsd:boolean"
                raise ValueError(msg)
            return text in {"true", "1"}
        if name == "dateTime":
            return dt.datetime.fromisoformat(text)
        if name == "date":
            return dt.date.fromisoformat(text)
        return self.lexical

    def __str__(self) -> str:
        """Return the lexical form."""
        return self.lexical


Term: TypeAlias = IRI | BlankNode | Literal
TermLike: TypeAlias = IRI | BlankNode | Literal | LiteralValue


class Terms:
    """Coercion of Python values to terms."""

    @staticmethod
    def coerce(value: TermLike) -> Term:
        """Return a term: a term is kept, any other value becomes a literal.

        A bare ``str`` is a plain string literal, never an IRI: wrap IRIs in ``IRI(...)``.

        Args:
            value: A term or a Python value.

        Returns:
            The term.
        """
        if isinstance(value, IRI | BlankNode | Literal):
            return value
        return Literal(value)


class Triple(BaseModel):
    """An RDF triple.

    Attributes:
        subject: An IRI or a blank node.
        predicate: An IRI.
        object: Any term.
    """

    model_config = ConfigDict(frozen=True)

    subject: IRI | BlankNode
    predicate: IRI
    object: Term
