"""Query variables and bindings, read on the text of a query the way the service reads its tree.

The service binds a value with a ``VALUES`` block at the head of the WHERE of the query and of every sub-query that
names the variable (``libs/application/src/graph/query/query-bindings.ts``). A variable is *read* when a WHERE names
it: a variable named only in a projection, ``GROUP BY``, ``HAVING`` or ``ORDER BY`` stays unbound.
"""

import re
from typing import ClassVar

import pyoxigraph as ox

from digitalkin.services.graph.embedded.rdf import EmbeddedSparql


class SparqlBinder:
    """Finds the WHERE groups of a query and binds variables in them."""

    VARIABLE: ClassVar[re.Pattern[str]] = re.compile(r"[?$](\w+)")
    SUBSELECT: ClassVar[re.Pattern[str]] = re.compile(r"\s*SELECT(?![\w:])", re.IGNORECASE)
    WHERE_BEFORE: ClassVar[re.Pattern[str]] = re.compile(r"(?<![\w:?$])WHERE\s*$", re.IGNORECASE)
    CONSTRUCT: ClassVar[re.Pattern[str]] = re.compile(r"(?<![\w:?$])CONSTRUCT(?![\w:])", re.IGNORECASE)

    @classmethod
    def mask(cls, sparql: str) -> str:
        """Blank comments, IRIs and strings, keeping every position.

        Args:
            sparql: The normalized query text.

        Returns:
            The text, as long as the input.
        """
        return EmbeddedSparql.LEXEMES.sub(lambda m: " " * len(m.group()), sparql)

    @classmethod
    def groups(cls, mask: str, start: int, end: int) -> list[tuple[int, int]]:
        """List the top-level ``{...}`` groups of a span, outside any parenthesis.

        Args:
            mask: The masked text.
            start: First index of the span.
            end: End of the span (excluded).

        Returns:
            The ``(open, close)`` indexes of each group, in order.
        """
        found: list[tuple[int, int]] = []
        brace = paren = 0
        opened = -1
        for i in range(start, end):
            c = mask[i]
            if c == "{":
                if brace == 0 and paren == 0:
                    opened = i
                brace += 1
            elif c == "}":
                brace -= 1
                if brace == 0 and opened >= 0:
                    found.append((opened, i))
                    opened = -1
            elif brace == 0:
                paren += (c == "(") - (c == ")")
        return found

    @classmethod
    def wheres(cls, mask: str, start: int = 0, end: int | None = None) -> list[tuple[int, int, list[tuple[int, int]]]]:
        """Find the WHERE group of a query and of each sub-query inside it.

        Args:
            mask: The masked text.
            start: First index of the (sub-)query.
            end: End of the (sub-)query (excluded; the whole text when ``None``).

        Returns:
            For each WHERE group, outer first, its ``(open, close)`` and the spans of the sub-queries it holds.
        """
        end = len(mask) if end is None else end
        top = cls.groups(mask, start, end)
        if not top:
            return []
        chosen = next((g for g in top if cls.WHERE_BEFORE.search(mask, start, g[0])), None)
        if chosen is None:
            chosen = top[1] if len(top) > 1 and cls.CONSTRUCT.search(mask, start, top[0][0]) else top[0]
        spans: list[tuple[int, int]] = []
        opened: list[int] = []
        for i in range(chosen[0] + 1, chosen[1]):
            if mask[i] == "{":
                opened.append(i)
            elif mask[i] == "}":
                begin = opened.pop()
                if cls.SUBSELECT.match(mask, begin + 1):
                    spans.append((begin, i))
        outer = [s for s in spans if not any(a < s[0] and s[1] < b for a, b in spans)]
        out = [(chosen[0], chosen[1], outer)]
        for a, b in outer:
            out.extend(cls.wheres(mask, a + 1, b))
        return out

    @classmethod
    def names(cls, mask: str, start: int = 0, end: int | None = None) -> set[str]:
        """Collect the variables a span names.

        Args:
            mask: The masked text.
            start: First index.
            end: End (excluded; the whole text when ``None``).

        Returns:
            The variable names, without sigil.
        """
        return {m.group(1) for m in cls.VARIABLE.finditer(mask, start, len(mask) if end is None else end)}

    @classmethod
    def read(cls, mask: str) -> set[str]:
        """Collect the variables a WHERE of the query reads (projections and modifiers do not count).

        Args:
            mask: The masked text.

        Returns:
            The variable names.
        """
        out: set[str] = set()
        for opened, closed, subs in cls.wheres(mask):
            cursor = opened + 1
            for a, b in sorted(subs):
                out |= cls.names(mask, cursor, a)
                cursor = b + 1
            out |= cls.names(mask, cursor, closed)
        return out

    @classmethod
    def bind(cls, sparql: str, terms: dict[str, ox.NamedNode | ox.Literal]) -> str:
        """Bind variables with a ``VALUES`` block at the head of every WHERE that names them.

        Args:
            sparql: The normalized query text.
            terms: Variable name to value; written in N-Triples form, escaped, never interpolated raw.

        Returns:
            The query text with the blocks added.
        """
        if not terms:
            return sparql
        mask = cls.mask(sparql)
        text = sparql
        for opened, closed, _ in sorted(cls.wheres(mask), reverse=True):
            inside = cls.names(mask, opened, closed)
            mentioned = [n for n in terms if n in inside]
            if mentioned:
                head = " ".join(f"?{n}" for n in mentioned)
                row = " ".join(str(terms[n]) for n in mentioned)
                text = f"{text[: opened + 1]} VALUES ({head}) {{ ({row}) }} {text[opened + 1 :]}"
        return text
