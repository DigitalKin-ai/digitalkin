"""XSD 1.1 lexical forms: what a literal may look like, its canonical form and what the gates cast.

Used by the toolkit pre-check, ``GraphCanonicalizer`` (digests), the SHACL compiler and the strict built-ins. A lexical
form this module accepts for a datatype is one the gates' ``xsd:<datatype>(STR(?value))`` cast accepts too (the cast of
the store is wider, never narrower; whitespace is not collapsed there, so it is not here).
"""

import json
import math
import re
import struct
from decimal import Decimal
from typing import ClassVar

from digitalkin.logger import logger


class XsdLexical:
    """Lexical validation, canonical forms and gate well-formedness of the XSD datatypes the graph service checks."""

    NS: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    GATED: ClassVar[frozenset[str]] = frozenset(["integer", "decimal", "float", "double", "boolean", "dateTime"])
    RANGES: ClassVar[dict[str, tuple[int | None, int | None]]] = {
        "integer": (None, None),
        "long": (-(2**63), 2**63 - 1),
        "int": (-(2**31), 2**31 - 1),
        "short": (-(2**15), 2**15 - 1),
        "byte": (-(2**7), 2**7 - 1),
        "nonNegativeInteger": (0, None),
        "nonPositiveInteger": (None, 0),
        "positiveInteger": (1, None),
        "negativeInteger": (None, -1),
        "unsignedLong": (0, 2**64 - 1),
        "unsignedInt": (0, 2**32 - 1),
        "unsignedShort": (0, 2**16 - 1),
        "unsignedByte": (0, 2**8 - 1),
    }
    SAMPLES: ClassVar[dict[str, str]] = {
        "boolean": "true",
        "date": "2026-11-18",
        "dateTime": "2026-11-18T10:00:00Z",
        "decimal": "0.95",
        "double": "0.95",
        "float": "0.95",
    }
    DAYS: ClassVar[tuple[int, ...]] = (31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)

    _SIGN: ClassVar[str] = r"[+-]?"
    _ZONE: ClassVar[str] = r"(?:Z|[+-](?:(?:0[0-9]|1[0-3]):[0-5][0-9]|14:00))?"
    _DATE: ClassVar[str] = r"(-?(?:[1-9][0-9]{3,}|0[0-9]{3}))-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])"
    _TIME: ClassVar[str] = r"(?:(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](?:\.[0-9]+)?|24:00:00(?:\.0+)?)"
    _INTEGER: ClassVar[re.Pattern[str]] = re.compile(r"([+-]?)([0-9]+)")
    _DECIMAL: ClassVar[re.Pattern[str]] = re.compile(r"([+-]?)(?:([0-9]+)(?:\.([0-9]*))?|\.([0-9]+))")
    _FLOATING: ClassVar[re.Pattern[str]] = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
    _SPECIAL: ClassVar[re.Pattern[str]] = re.compile(r"([+-]?)(INF)|(NaN)")
    _BOOLEAN: ClassVar[re.Pattern[str]] = re.compile(r"true|false|1|0")
    _DATE_ONLY: ClassVar[re.Pattern[str]] = re.compile(_DATE + _ZONE)
    _DATE_TIME: ClassVar[re.Pattern[str]] = re.compile(_DATE + "T" + _TIME + _ZONE)
    _WHITESPACE: ClassVar[str] = " \t\n\r"

    @classmethod
    def local(cls, datatype: str) -> str:
        """Local name of an XSD datatype IRI.

        Args:
            datatype: A datatype IRI.

        Returns:
            The local name, or an empty string for any other datatype.
        """
        return datatype[len(cls.NS) :] if datatype.startswith(cls.NS) else ""

    @classmethod
    def checks(cls, datatype: str) -> bool:
        """Whether a lexical check exists for a datatype.

        Args:
            datatype: The datatype IRI.

        Returns:
            True for the gated datatypes, the derived integers and ``xsd:date``.
        """
        name = cls.local(datatype)
        return name in cls.GATED or name in cls.RANGES or name == "date"

    @classmethod
    def valid(cls, lexical: str, datatype: str) -> bool:  # ruff: ignore[too-many-return-statements]
        """Whether a lexical form is well-formed for its datatype (true for a datatype that is not checked).

        Args:
            lexical: The value text, exactly as it would be stored.
            datatype: The datatype IRI.

        Returns:
            False when the form is ill-typed.
        """
        name = cls.local(datatype)
        if name in cls.RANGES:
            return cls._in_range(lexical, cls.RANGES[name])
        if name == "decimal":
            return cls._DECIMAL.fullmatch(lexical) is not None
        if name in {"double", "float"}:
            return cls._FLOATING.fullmatch(lexical) is not None or cls._SPECIAL.fullmatch(lexical) is not None
        if name == "boolean":
            return cls._BOOLEAN.fullmatch(lexical) is not None
        if name == "date":
            return cls._calendar(cls._DATE_ONLY.fullmatch(lexical))
        if name == "dateTime":
            return cls._calendar(cls._DATE_TIME.fullmatch(lexical))
        return True

    @classmethod
    def problem(cls, lexical: str, datatype: str) -> str:  # ruff: ignore[too-many-return-statements]
        """Say in plain words why a literal is refused, with the bounds of the graph service (64 bits signed).

        Args:
            lexical: The value text, exactly as it would be stored.
            datatype: The datatype IRI.

        Returns:
            The refusal message (the value is cut at 64 characters), or an empty string when it is accepted.
        """
        name = cls.local(datatype)
        shown = lexical[:64]
        if name in cls.RANGES:
            if cls._INTEGER.fullmatch(lexical) is None:
                return f"Not an integer: {json.dumps(shown, ensure_ascii=False)}"
            low, high = cls.RANGES[name]
            bounds = (
                -(2**63) if low is None else max(low, -(2**63)),
                2**63 - 1 if high is None else min(high, 2**63 - 1),
            )
            if cls._in_range(lexical, bounds):
                return ""
            return f"The integer {shown} is outside the 64-bit range of xsd:{name}"
        if name == "decimal":
            match = cls._DECIMAL.fullmatch(lexical)
            if match is None:
                return f"Not a decimal: {json.dumps(shown, ensure_ascii=False)}"
            places = len(match.group(3) or match.group(4) or "")
            if places > 18 or len((match.group(2) or "").lstrip("0")) > 20:  # ruff: ignore[magic-value-comparison]
                return f"The decimal {shown} has more than 18 decimals or reaches 10^20"
            return ""
        if cls.valid(lexical, datatype):
            return ""
        kinds = {"double": "a floating-point number", "float": "a floating-point number", "boolean": "a boolean"}
        return f"Not {kinds.get(name, f'a valid xsd:{name}')}: {json.dumps(shown, ensure_ascii=False)}"

    @classmethod
    def _in_range(cls, lexical: str, bounds: tuple[int | None, int | None]) -> bool:
        """Whether an integer lexical form is well-formed and inside the range of its datatype.

        Args:
            lexical: The value text.
            bounds: Inclusive ``(minimum, maximum)``, ``None`` for no bound.

        Returns:
            True when it fits.
        """
        match = cls._INTEGER.fullmatch(lexical)
        if match is None:
            return False
        digits = match.group(2).lstrip("0")
        negative = match.group(1) == "-" and bool(digits)
        low, high = bounds
        if len(digits) > 40:  # ruff: ignore[magic-value-comparison]
            return (low is None) if negative else (high is None)
        value = -int(digits or "0") if negative else int(digits or "0")
        return (low is None or value >= low) and (high is None or value <= high)

    @classmethod
    def _calendar(cls, match: re.Match[str] | None) -> bool:
        """Whether the day of a matched ``xsd:date`` / ``xsd:dateTime`` exists in its month.

        Args:
            match: The lexical match (year, month, day groups), or ``None``.

        Returns:
            True when the pattern matched and the day exists (leap years of the proleptic calendar included).
        """
        if match is None:
            return False
        year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
        leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
        return day <= cls.DAYS[month - 1] + (1 if leap and month == 2 else 0)  # ruff: ignore[magic-value-comparison]

    @classmethod
    def sample(cls, name: str) -> str:
        """A well-formed example of a datatype.

        Args:
            name: Local name of an XSD datatype.

        Returns:
            Example text.
        """
        return cls.SAMPLES.get(name, "42")

    @classmethod
    def cast_check(cls, datatype: str, term: str) -> str:
        """SPARQL conjunct of the gates: the value's text must cast to the datatype (``INF`` and the like stay legal).

        Args:
            datatype: The datatype IRI.
            term: The datatype as written in the query (``<iri>``).

        Returns:
            `` && COALESCE(isLiteral(<term>(STR(?value))), false)`` for a gated datatype, else an empty string.
        """
        if cls.local(datatype) in cls.GATED:
            return f" && COALESCE(isLiteral({term}(STR(?value))), false)"
        return ""

    @classmethod
    def canonical(cls, lexical: str, datatype: str) -> str:  # ruff: ignore[too-many-return-statements]
        """Put a literal in the canonical lexical form of its datatype.

        ``xsd:integer`` and its derived types lose the ``+`` sign and the leading zeros; ``xsd:decimal`` is
        written ``whole.frac`` without trailing zero, and ``whole`` alone when the fraction is empty
        (``0.1``, ``1``, ``0``, XSD 1.1 as the graph service writes it);
        ``xsd:double`` and ``xsd:float`` are written ``d.dddE<exp>`` on the shortest digits that round-trip
        (``1.0E0``, ``-0.0E0``, ``INF``, ``NaN``); ``xsd:boolean`` is ``true`` or ``false``. Any other
        datatype, and any ill-typed lexical form, is returned unchanged. Integers and decimals are handled
        as digit strings, so ``2^53 + 1`` stays exact. Surrounding XSD whitespace is collapsed first.

        Args:
            lexical: The lexical form as written.
            datatype: The datatype IRI.

        Returns:
            The canonical lexical form.
        """
        name = cls.local(datatype)
        text = lexical.strip(cls._WHITESPACE)
        if name in cls.RANGES:
            match = cls._INTEGER.fullmatch(text)
            if match is None:
                return lexical
            digits = match.group(2).lstrip("0") or "0"
            return ("-" if match.group(1) == "-" and digits != "0" else "") + digits
        if name == "decimal":
            match = cls._DECIMAL.fullmatch(text)
            if match is None:
                return lexical
            whole = (match.group(2) or "").lstrip("0") or "0"
            frac = (match.group(3) or match.group(4) or "").rstrip("0")
            return ("-" if match.group(1) == "-" and (whole, frac) != ("0", "") else "") + (
                f"{whole}.{frac}" if frac else whole
            )
        if name == "boolean":
            return {"true": "true", "1": "true", "false": "false", "0": "false"}.get(text, lexical)
        if name in {"double", "float"}:
            return cls._floating(lexical, text, single=name == "float")
        return lexical

    @staticmethod
    def _single(value: float) -> float:
        """Round a double to the nearest 32-bit float, infinite past the largest one.

        CPython 3.13.18 raises ``OverflowError`` where 3.13.12 returned an infinity (``3.403e38``); both read as one.

        Args:
            value: The double.

        Returns:
            The 32-bit value as a double.
        """
        try:
            return struct.unpack("f", struct.pack("f", value))[0]
        except OverflowError:
            # TODO(validate): GRAPH-FLOAT-PACK-OVERFLOW xsd:float past FLT_MAX canonicalizes the same on every CPython
            logger.info("[VALIDATE GRAPH-FLOAT-PACK-OVERFLOW] %r packs past the 32-bit range: infinite", value)
            return math.copysign(math.inf, value)

    @classmethod
    def _floating(cls, lexical: str, text: str, *, single: bool) -> str:
        """Canonical form of an ``xsd:double`` or ``xsd:float``.

        Args:
            lexical: The lexical form as written (returned when ill-typed).
            text: The whitespace-collapsed form.
            single: True for ``xsd:float`` (shortest digits of the 32-bit value).

        Returns:
            The canonical lexical form.
        """
        special = cls._SPECIAL.fullmatch(text)
        if special is not None:
            return "NaN" if special.group(3) else ("-INF" if special.group(1) == "-" else "INF")
        if cls._FLOATING.fullmatch(text) is None:
            return lexical
        value = float(text)
        if single:
            value = cls._single(value)
        if value in {float("inf"), float("-inf")}:
            return "-INF" if value < 0 else "INF"
        sign = "-" if str(value).startswith("-") else ""
        if value == 0:
            return f"{sign}0.0E0"
        if single:
            for precision in range(9):
                shortest = f"{value:.{precision}e}"
                if cls._single(float(shortest)) == value:
                    break
        else:
            shortest = repr(value)
        parts = Decimal(shortest).as_tuple()
        digits = "".join(map(str, parts.digits)).rstrip("0") or "0"
        exponent = len("".join(map(str, parts.digits))) - 1 + int(parts.exponent)
        return f"{sign}{digits[0]}.{digits[1:] or '0'}E{exponent}"
