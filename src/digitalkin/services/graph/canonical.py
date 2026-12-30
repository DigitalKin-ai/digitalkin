r"""Canonical hash of a graph: ``rdfc10-xsd``.

Two graphs that hold the same information hash the same, whatever the blank node labels, the order of
the triples or the way their numbers are written. The algorithm is the contract the graph back
replays in TypeScript (see ``tests/shared/README.md``):

1. every literal of a known XSD datatype is put in its canonical lexical form (``XsdLexical.canonical``);
2. the triples are canonicalized with RDFC-1.0 (blank nodes become ``_:c14n0``, ``_:c14n1``...);
3. each quad is written as one N-Quads line escaped as rdf-canonize 5.0.0 does (below), the lines are sorted by
   code point (UTF-8 byte order) and joined, each ending with ``\n``;
4. the digest is the lowercase hex sha256 of those bytes.

Escaping in step 3: in a literal, backspace, tab, LF, form feed, CR, ``"`` and ``\`` are written as ECHARs
(``\b \t \n \f \r \" \\``) and every other U+0000-U+001F and U+007F as ``\uXXXX`` (uppercase hex); in an IRI,
U+0000-U+0020 and ``<>"{}|^`\`` are written as ``\uXXXX``. Everything else is written as is, in UTF-8. A literal is
written ``"…"``, followed by ``@lang`` (lowercase) or ``^^<datatype>``; ``xsd:string`` carries no suffix.
"""

import hashlib
import logging
from collections.abc import Iterable
from typing import ClassVar

import pyoxigraph as ox

from digitalkin.services.graph.xsd import XsdLexical

logger = logging.getLogger(__name__)


class GraphCanonicalizer:
    """Canonical forms and the ``rdfc10-xsd`` digest of a graph."""

    hash_algo: ClassVar[str] = "rdfc10-xsd"
    _LITERAL_ESCAPES: ClassVar[dict[int, str]] = {
        **{c: f"\\u{c:04X}" for c in (*range(32), 127)},
        **{
            ord(k): v
            for k, v in {
                "\b": "\\b",
                "\t": "\\t",
                "\n": "\\n",
                "\f": "\\f",
                "\r": "\\r",
                '"': '\\"',
                "\\": "\\\\",
            }.items()
        },
    }
    _IRI_ESCAPES: ClassVar[dict[int, str]] = {c: f"\\u{c:04X}" for c in (*range(33), *map(ord, '<>"{}|^`\\'))}

    @classmethod
    def literal(cls, lexical: str, datatype: str) -> str:
        """Put a literal in the canonical lexical form of its datatype (see ``XsdLexical.canonical``).

        Args:
            lexical: The lexical form as written.
            datatype: The datatype IRI.

        Returns:
            The canonical lexical form.
        """
        return XsdLexical.canonical(lexical, datatype)

    @classmethod
    def _term(cls, term: ox.NamedNode | ox.BlankNode | ox.Literal) -> str:
        """Write one canonicalized term for an N-Quads line.

        Args:
            term: An IRI, a blank node or a literal.

        Returns:
            The term in N-Quads syntax.

        Raises:
            TypeError: A triple term (RDF-star).
        """
        if isinstance(term, ox.NamedNode):
            return f"<{term.value.translate(cls._IRI_ESCAPES)}>"
        if isinstance(term, ox.BlankNode):
            return f"_:{term.value}"
        if not isinstance(term, ox.Literal):
            msg = f"unsupported term {term!r}: only IRIs, blank nodes and literals are hashed"
            raise TypeError(msg)
        text = term.value.translate(cls._LITERAL_ESCAPES)
        if term.language:
            return f'"{text}"@{term.language.lower()}'
        if term.datatype.value == f"{XsdLexical.NS}string":
            return f'"{text}"'
        return f'"{text}"^^<{term.datatype.value.translate(cls._IRI_ESCAPES)}>'

    @classmethod
    def canonical_nquads(cls, triples: Iterable[ox.Triple]) -> str:
        """Canonicalize a graph and write it as sorted N-Quads.

        Args:
            triples: The triples of one graph.

        Returns:
            The sorted lines (code point order), each ending with a line feed; empty for an empty graph.
        """
        quads = []
        for t in triples:
            obj = t.object
            if isinstance(obj, ox.Literal) and not obj.language:
                obj = ox.Literal(cls.literal(obj.value, obj.datatype.value), datatype=obj.datatype)
            quads.append(ox.Quad(t.subject, t.predicate, obj))
        dataset = ox.Dataset(quads)
        dataset.canonicalize(ox.CanonicalizationAlgorithm.RDFC_1_0)
        lines = sorted(f"{cls._term(q.subject)} {cls._term(q.predicate)} {cls._term(q.object)} .\n" for q in dataset)
        return "".join(lines)

    @classmethod
    def digest(cls, triples: Iterable[ox.Triple]) -> str:
        """Hash a graph with ``rdfc10-xsd``.

        Args:
            triples: The triples of one graph.

        Returns:
            The lowercase hex sha256 of the canonical N-Quads.
        """
        sha = hashlib.sha256(cls.canonical_nquads(triples).encode()).hexdigest()
        # TODO(validate): GRAPH-HASH-ALIGN-BACK a digest computed here equals the graph service's content_sha256
        logger.info("[VALIDATE GRAPH-HASH-ALIGN-BACK] rdfc10-xsd digest %s (decimal 1, rdf-canonize escapes)", sha)
        return sha

    @classmethod
    def digest_document(cls, document: str | bytes, fmt: ox.RdfFormat = ox.RdfFormat.N_TRIPLES) -> str:
        """Parse an RDF document and hash its graph with ``rdfc10-xsd``.

        Args:
            document: The serialized graph.
            fmt: Its format (N-Triples or Turtle).

        Returns:
            The lowercase hex sha256.
        """
        return cls.digest(q.triple for q in ox.parse(document, format=fmt))
