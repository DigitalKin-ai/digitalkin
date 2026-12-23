"""RDF helpers of the local graph strategy: proto terms to pyoxigraph and back, SPARQL guards."""

import json
import re
from collections.abc import Iterable, Iterator
from typing import ClassVar, cast

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.errors import (
    DefinitionInvalidError,
    GateViolationError,
    GraphInvalidRequestError,
    GraphServiceError,
    QueryRefusedError,
)
from digitalkin.services.graph.xsd import XsdLexical


class GraphTerms:
    """Conversions between ``Term`` / ``Triple`` messages and pyoxigraph terms."""

    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    XSD_STRING: ClassVar[str] = XSD + "string"
    XSD_DATETIME: ClassVar[str] = XSD + "dateTime"

    @staticmethod
    def to_ox(term: graph_messages_pb2.Term) -> ox.NamedNode | ox.BlankNode | ox.Literal:
        """Convert a ``Term`` message.

        Args:
            term: The proto term (one branch set).

        Returns:
            The pyoxigraph term.

        Raises:
            GraphInvalidRequestError: The term is empty, or a blank node label or language tag is invalid.
            GateViolationError: ``IRI_CONVENTION`` for an invalid IRI or datatype IRI.
        """
        kind = term.WhichOneof("value")
        if kind == "iri":
            try:
                return ox.NamedNode(term.iri)
            except ValueError as e:
                raise GateViolationError(graph_enums_pb2.IRI_CONVENTION, f"invalid IRI {term.iri!r}: {e}") from e
        if kind == "blank_node":
            try:
                return ox.BlankNode(term.blank_node)
            except ValueError as e:
                msg = f"invalid blank node label {term.blank_node!r}"
                raise GraphInvalidRequestError(msg) from e
        if kind == "literal":
            lit = term.literal
            if lit.language:
                try:
                    return ox.Literal(lit.lexical, language=lit.language)
                except ValueError as e:
                    msg = f"invalid language tag {lit.language!r}"
                    raise GraphInvalidRequestError(msg) from e
            try:
                return ox.Literal(lit.lexical, datatype=ox.NamedNode(lit.datatype) if lit.datatype else None)
            except ValueError as e:
                raise GateViolationError(
                    graph_enums_pb2.IRI_CONVENTION, f"invalid datatype IRI {lit.datatype!r}: {e}"
                ) from e
        msg = "a term is required"
        raise GraphInvalidRequestError(msg)

    @classmethod
    def from_ox(cls, term: ox.NamedNode | ox.BlankNode | ox.Literal) -> graph_messages_pb2.Term:
        """Convert a pyoxigraph term.

        Args:
            term: The pyoxigraph term.

        Returns:
            The proto term.
        """
        if isinstance(term, ox.NamedNode):
            return graph_messages_pb2.Term(iri=term.value)
        if isinstance(term, ox.BlankNode):
            return graph_messages_pb2.Term(blank_node=term.value)
        if term.language:
            lit = graph_messages_pb2.Literal(lexical=term.value, language=term.language)
        elif term.datatype.value != cls.XSD_STRING:
            lit = graph_messages_pb2.Literal(lexical=term.value, datatype=term.datatype.value)
        else:
            lit = graph_messages_pb2.Literal(lexical=term.value)
        return graph_messages_pb2.Term(literal=lit)

    @classmethod
    def triple_to_ox(cls, triple: graph_messages_pb2.Triple) -> ox.Triple:
        """Convert a ``Triple`` message.

        Args:
            triple: The proto triple.

        Returns:
            The pyoxigraph triple.
        """
        # pyoxigraph validates the subject and predicate kinds at runtime; its stub is stricter than the proto.
        subject = cast("ox.NamedNode | ox.BlankNode", cls.to_ox(triple.subject))
        predicate = cast("ox.NamedNode", cls.to_ox(triple.predicate))
        return ox.Triple(subject, predicate, cls.to_ox(triple.object))

    @classmethod
    def triple_from_ox(cls, triple: ox.Triple) -> graph_messages_pb2.Triple:
        """Convert a pyoxigraph triple.

        Args:
            triple: The pyoxigraph triple.

        Returns:
            The proto triple.
        """
        # Quoted triples (RDF-star) are not part of the proto ``Term``; the stub types them as possible terms.
        subject = cast("ox.NamedNode | ox.BlankNode", triple.subject)
        obj = cast("ox.NamedNode | ox.BlankNode | ox.Literal", triple.object)
        return graph_messages_pb2.Triple(
            subject=cls.from_ox(subject),
            predicate=cls.from_ox(triple.predicate),
            object=cls.from_ox(obj),
        )

    @staticmethod
    def quads(triples: Iterable[ox.Triple], name: ox.NamedNode) -> Iterator[ox.Quad]:
        """Place triples in a named graph.

        Args:
            triples: The triples.
            name: The graph name.

        Returns:
            One quad per triple.
        """
        return (ox.Quad(t.subject, t.predicate, t.object, name) for t in triples)

    @staticmethod
    def has_blank(triple: ox.Triple) -> bool:
        """Whether a triple mentions a blank node.

        Args:
            triple: The triple.

        Returns:
            True for a blank subject or object.
        """
        return isinstance(triple.subject, ox.BlankNode) or isinstance(triple.object, ox.BlankNode)

    @staticmethod
    def refuse_quoted(triples: Iterable[ox.Triple]) -> None:
        """Refuse RDF-star: the proto ``Term`` and the canonical hash have no quoted triple.

        Args:
            triples: The triples to check.

        Raises:
            GraphInvalidRequestError: A subject or object is a quoted triple.
        """
        for t in triples:
            if isinstance(t.subject, ox.Triple) or isinstance(t.object, ox.Triple):
                msg = "RDF-star quoted triples are not supported"
                raise GraphInvalidRequestError(msg)

    @staticmethod
    def refuse_literals(triples: Iterable[ox.Triple]) -> None:
        """Refuse a literal object that is too long, ill-typed or out of range: nothing of the write is kept.

        Args:
            triples: The triples to check.

        Raises:
            GateViolationError: ``LITERAL_FORMAT`` for the first offending literal.
        """
        for t in triples:
            obj = t.object
            if not isinstance(obj, ox.Literal):
                continue
            if len(obj.value) > 65536:  # ruff: ignore[magic-value-comparison]
                msg = "A literal is limited to 65536 characters"
                # TODO(validate): GRAPH-LITERAL-TOO-LONG a literal over 65536 characters in RDF text is refused locally
                logger.info("[VALIDATE GRAPH-LITERAL-TOO-LONG] %s", msg)
                raise GateViolationError(graph_enums_pb2.LITERAL_FORMAT, msg)
            if not obj.language:
                msg = XsdLexical.problem(obj.value, obj.datatype.value)
                if msg:
                    # TODO(validate): GRAPH-LITERAL-FORMAT an ill-typed or out-of-range literal is refused locally
                    logger.info("[VALIDATE GRAPH-LITERAL-FORMAT] %s", msg)
                    raise GateViolationError(graph_enums_pb2.LITERAL_FORMAT, msg)

    @classmethod
    def rdf_format(cls, fmt: graph_enums_pb2.RdfFormat) -> ox.RdfFormat:
        """Map an ``RdfFormat`` value (unspecified = Turtle).

        Args:
            fmt: The proto enum value.

        Returns:
            The pyoxigraph format.

        Raises:
            GraphInvalidRequestError: For a format the local strategy does not handle.
        """
        formats = {
            graph_enums_pb2.RDF_FORMAT_UNSPECIFIED: ox.RdfFormat.TURTLE,
            graph_enums_pb2.TURTLE: ox.RdfFormat.TURTLE,
            graph_enums_pb2.N_TRIPLES: ox.RdfFormat.N_TRIPLES,
            graph_enums_pb2.N_QUADS: ox.RdfFormat.N_QUADS,
            graph_enums_pb2.TRIG: ox.RdfFormat.TRIG,
            graph_enums_pb2.JSON_LD: ox.RdfFormat.JSON_LD,
            graph_enums_pb2.RDF_XML: ox.RdfFormat.RDF_XML,
        }
        if fmt not in formats:
            msg = f"unsupported RDF format {fmt}"
            raise GraphInvalidRequestError(msg)
        return formats[fmt]

    @staticmethod
    def result_head(variables: list[str], *, as_json: bool) -> str:
        """Give the text a SPARQL 1.1 Query Results TSV or JSON document starts with, as the graph service writes it.

        Args:
            variables: The projected variables.
            as_json: The JSON document (else TSV).

        Returns:
            The head: the TSV header line, or the JSON text up to the first binding.
        """
        if as_json:
            names = json.dumps(variables, separators=(",", ":"), ensure_ascii=False)
            return f'{{"head":{{"vars":{names}}},"results":{{"bindings":['
        return "\t".join(f"?{v}" for v in variables) + "\n"

    @classmethod
    def result_row(
        cls, variables: list[str], row: Iterable[ox.NamedNode | ox.BlankNode | ox.Literal | None], *, as_json: bool
    ) -> str:
        """Encode one SELECT row as the graph service does: a TSV line in Oxigraph's form, or a compact JSON binding.

        TSV writes an ``xsd:integer``, ``xsd:decimal``, ``xsd:double`` or ``xsd:boolean`` in its short Turtle form
        (``2000``, ``1.5``, ``1.0E3``, ``true``) when its lexical form allows it, every other term in N-Triples. JSON
        gives a plain string no ``datatype``.

        Args:
            variables: The projected variables.
            row: The row, aligned with ``variables`` (``None`` = unbound).
            as_json: The JSON binding (else the TSV line).

        Returns:
            The text of the row.
        """
        if not as_json:
            short = {
                cls.XSD + "integer": r"[+-]?\d+",
                cls.XSD + "decimal": r"[+-]?\d*\.\d+",
                cls.XSD + "double": r"[+-]?(\d+\.?\d*|\.\d+)[eE][+-]?\d+",
                cls.XSD + "boolean": "true|false",
            }
            return (
                "\t".join(
                    ""
                    if t is None
                    else t.value
                    if isinstance(t, ox.Literal)
                    and t.datatype.value in short
                    and re.fullmatch(short[t.datatype.value], t.value, re.ASCII)
                    else str(t)
                    for t in row
                )
                + "\n"
            )
        binding = {}
        for name, term in zip(variables, row, strict=True):
            if term is None:
                continue
            if isinstance(term, ox.NamedNode):
                binding[name] = {"type": "uri", "value": term.value}
            elif isinstance(term, ox.BlankNode):
                binding[name] = {"type": "bnode", "value": term.value}
            elif term.language:
                binding[name] = {"type": "literal", "value": term.value, "xml:lang": term.language}
            elif term.datatype.value == cls.XSD_STRING:
                binding[name] = {"type": "literal", "value": term.value}
            else:
                binding[name] = {"type": "literal", "value": term.value, "datatype": term.datatype.value}
        return json.dumps(binding, separators=(",", ":"), ensure_ascii=False)


class EmbeddedSparql:
    r"""Guards and form detection for the SPARQL accepted by the local strategy.

    The text that runs is the text that was guarded: ``checked_query`` / ``checked_update`` return the normalized
    text (line terminators ``\\r\\n`` and ``\\r`` become ``\\n``, the only characters that end a SPARQL comment) and
    refuse ``SERVICE`` and the other forbidden keywords in it; callers execute that return value, nothing else.
    """

    LINE_END: ClassVar[re.Pattern[str]] = re.compile(r"\r\n?")
    LEXEMES: ClassVar[re.Pattern[str]] = re.compile(
        r"#[^\r\n]*"
        r"|<[^<>\"{}|^`\\\x00-\x20]*>"
        r"|\"\"\"(?:[^\"\\]|\\[\s\S]|\"(?!\"\"))*\"\"\""
        r"|'''(?:[^'\\]|\\[\s\S]|'(?!''))*'''"
        r"|\"(?:\\.|[^\"\\\r\n])*\""
        r"|'(?:\\.|[^'\\\r\n])*'"
    )
    QUERY_FORBIDDEN: ClassVar[re.Pattern[str]] = re.compile(
        r"(?<![\w:?$])(FROM|SERVICE|LOAD|INSERT|DELETE|CLEAR|CREATE|DROP|COPY|MOVE|ADD|WITH|USING)(?![\w:])",
        re.IGNORECASE,
    )
    UPDATE_FORBIDDEN: ClassVar[re.Pattern[str]] = re.compile(
        r"(?<![\w:?$])(GRAPH|WITH|USING|LOAD|CLEAR|CREATE|DROP|COPY|MOVE|ADD|SERVICE)(?![\w:])", re.IGNORECASE
    )
    DESCRIBE: ClassVar[re.Pattern[str]] = re.compile(r"(?<![\w:?$])DESCRIBE(?![\w:])", re.IGNORECASE)
    ORDER_BY: ClassVar[re.Pattern[str]] = re.compile(r"ORDER\s+BY", re.IGNORECASE)
    PLACEHOLDER: ClassVar[re.Pattern[str]] = re.compile(r"\{\{(base|data|ontology)\}\}")
    PROLOGUE: ClassVar[re.Pattern[str]] = re.compile(
        r"\s*(?:(?:PREFIX\s+[^\s\x00]*:\s*\x00+|BASE\s*\x00+)\s*)*", re.IGNORECASE
    )
    DATA_OP: ClassVar[re.Pattern[str]] = re.compile(
        r"(INSERT\s+DATA|DELETE\s+DATA|DELETE\s+WHERE)(?![\w:])\s*", re.IGNORECASE
    )
    MODIFY_OP: ClassVar[re.Pattern[str]] = re.compile(
        r"\s*(?:(DELETE)\s*\{\}\s*)?(?:(INSERT)\s*\{\}\s*)?WHERE\s*\{\}\s*", re.IGNORECASE
    )
    BRACKETS: ClassVar[re.Pattern[str]] = re.compile(r"[{}();]")
    BLANK: ClassVar[re.Pattern[str]] = re.compile(r"_:|\[")
    VARIABLE: ClassVar[re.Pattern[str]] = re.compile(r"[?$](\w+)")
    TEMPLATE_VARIABLE: ClassVar[str] = "urn:dk:update-variable:"
    PREFIX_USED: ClassVar[re.Pattern[str]] = re.compile(r"(?<![\w.:?$-])([A-Za-z][\w.-]*)?:")
    PREFIX_DECLARED: ClassVar[re.Pattern[str]] = re.compile(r"PREFIX\s+([^\s\x00:]*):", re.IGNORECASE)
    PREDECLARED: ClassVar[dict[str, str]] = {
        "kg": "kin://kg/",
        "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
        "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
        "owl": "http://www.w3.org/2002/07/owl#",
        "xsd": "http://www.w3.org/2001/XMLSchema#",
    }

    @classmethod
    def normalize(cls, sparql: str) -> str:
        r"""Replace every line terminator by a line feed.

        Args:
            sparql: The query or update text.

        Returns:
            The text with ``\\r\\n`` and ``\\r`` turned into ``\\n``.
        """
        return cls.LINE_END.sub("\n", sparql)

    @classmethod
    def stripped(cls, sparql: str) -> str:
        """Blank out comments, IRIs and string literals so keywords can be searched safely.

        Args:
            sparql: The query or update text.

        Returns:
            The text with those parts replaced by spaces.
        """
        return cls.LEXEMES.sub(" ", cls.normalize(sparql))

    @classmethod
    def unknown_prefix(cls, sparql: str) -> str | None:
        """Find the undeclared prefix that makes a query fail to parse.

        Args:
            sparql: The query text, already refused by the parser.

        Returns:
            The first prefix used, not declared and not predeclared (empty string for ``:``) when declaring every
            such prefix makes the query parse, else ``None``.
        """
        masked = cls.LEXEMES.sub(lambda m: (" " if m.group()[0] == "#" else "\x00") * len(m.group()), sparql)
        declared = {m.group(1) for m in cls.PREFIX_DECLARED.finditer(masked)} | cls.PREDECLARED.keys()
        missing = list(dict.fromkeys(m.group(1) or "" for m in cls.PREFIX_USED.finditer(masked)))
        missing = [p for p in missing if p not in declared]
        if not missing:
            return None
        try:
            ox.Store().query("".join(f"PREFIX {p}: <urn:x:> " for p in missing) + sparql, prefixes=cls.PREDECLARED)
        except (SyntaxError, ValueError, RuntimeError, OSError):
            return None
        return missing[0]

    @classmethod
    def prefix_refusal(cls, *sparqls: str | None) -> GraphServiceError | None:
        """Build the ``UNKNOWN_PREFIX`` refusal of the first text that uses an undeclared prefix.

        Args:
            *sparqls: Texts the parser refused (``None`` is skipped).

        Returns:
            The refusal, or ``None`` when no text has an undeclared prefix.
        """
        prefix = next((p for q in sparqls if q and (p := cls.unknown_prefix(q)) is not None), None)
        if prefix is None:
            return None
        # TODO(validate): GRAPH-UNKNOWN-PREFIX UNKNOWN_PREFIX with the service's message and hint at every SPARQL entry
        logger.info("[VALIDATE GRAPH-UNKNOWN-PREFIX] undeclared prefix '%s:'", prefix)
        return GraphServiceError.of(
            graph_enums_pb2.UNKNOWN_PREFIX,
            f"The prefix '{prefix}:' is not defined",
            hints=[f"Use {', '.join(f'{p}:' for p in cls.PREDECLARED)} or declare it with PREFIX."],
        )

    @classmethod
    def predeclared(cls, sparql: str) -> None:
        """Log the predeclared prefixes a text uses without declaring them.

        Args:
            sparql: A query or update text.
        """
        masked = cls.stripped(sparql)
        declared = {m.group(1) for m in cls.PREFIX_DECLARED.finditer(masked)}
        used = sorted(
            {m.group(1) for m in cls.PREFIX_USED.finditer(masked) if m.group(1) in cls.PREDECLARED} - declared
        )
        if used:
            # TODO(validate): GRAPH-PREDECLARED-PREFIXES kg, rdf, rdfs, owl, xsd hold without PREFIX; a PREFIX overrides
            logger.info("[VALIDATE GRAPH-PREDECLARED-PREFIXES] %s used without PREFIX", ", ".join(used))

    @classmethod
    def nesting(cls, mask: str) -> None:
        """Refuse SPARQL whose ``(``, ``{`` and ``[`` nest deeper than ``max_sparql_nesting``, as the service does.

        Args:
            mask: The text with comments, IRIs and strings blanked out.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED``.
        """
        depth = 0
        for found in re.finditer(r"[(){}\[\]]", mask):
            if found.group() not in "({[":
                depth -= 1
                continue
            depth += 1
            if depth > EmbeddedLimits.max_sparql_nesting:
                # TODO(validate): GRAPH-SPARQL-NESTING SPARQL nested past 64 brackets is QUERY_REJECTED before parsing
                logger.info("[VALIDATE GRAPH-SPARQL-NESTING] SPARQL nested past %d refused", depth - 1)
                raise QueryRefusedError(
                    graph_enums_pb2.QUERY_REJECTED,
                    f"SPARQL nested more than {EmbeddedLimits.max_sparql_nesting} deep",
                    hints=["Flatten the query: split nested groups, paths or expressions."],
                )

    @classmethod
    def checked_query(cls, sparql: str) -> str:
        """Refuse SPARQL nested too deep, then FROM, FROM NAMED, SERVICE and any update verb in a query.

        Args:
            sparql: The query text.

        Returns:
            The normalized text to execute.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED``.
        """
        text = cls.normalize(sparql)
        # TODO(validate): GRAPH-SPARQL-GUARD the guarded, line-normalized text runs; SERVICE / LOAD are refused
        if text != sparql:
            logger.info("[VALIDATE GRAPH-SPARQL-GUARD] query line terminators normalized before the guard")
        mask = cls.LEXEMES.sub(" ", text)
        cls.nesting(mask)
        found = cls.QUERY_FORBIDDEN.search(mask)
        if found:
            if found.group(1).upper() in {"SERVICE", "LOAD"}:
                logger.info("[VALIDATE GRAPH-SPARQL-GUARD] query refused: %s", found.group(1).upper())
            msg = f"{found.group(1).upper()} is not allowed: the dataset is closed and queries are read-only"
            raise QueryRefusedError(graph_enums_pb2.QUERY_REJECTED, msg)
        return text

    @classmethod
    def checked_update(cls, sparql: str) -> str:
        """Refuse deep nesting, then GRAPH, WITH, USING, LOAD, CLEAR, CREATE, DROP, COPY, MOVE, ADD and SERVICE.

        Args:
            sparql: The update text.

        Returns:
            The normalized text to execute.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED``.
        """
        text = cls.normalize(sparql)
        # TODO(validate): GRAPH-SPARQL-GUARD the guarded, line-normalized text runs; SERVICE / LOAD are refused
        if text != sparql:
            logger.info("[VALIDATE GRAPH-SPARQL-GUARD] update line terminators normalized before the guard")
        mask = cls.LEXEMES.sub(" ", text)
        cls.nesting(mask)
        found = cls.UPDATE_FORBIDDEN.search(mask)
        if found:
            # TODO(validate): GRAPH-UPDATE-DELTA GRAPH/WITH/USING/CLEAR/CREATE/DROP/ADD/MOVE/COPY refused
            logger.info("[VALIDATE GRAPH-UPDATE-DELTA] update refused: %s", found.group(1).upper())
            msg = f"{found.group(1).upper()} is not allowed in a patch update"
            raise QueryRefusedError(graph_enums_pb2.QUERY_REJECTED, msg)
        return text

    @classmethod
    def update_steps(cls, sparql: str) -> list[tuple[str | None, str | None, str | None]]:
        """Split an update into its operations and express each as its templates and its ``WHERE``.

        The text is cut at the ``;`` outside braces, parentheses, IRIs, strings and comments. A template ``{T}`` reads
        ``CONSTRUCT {T} WHERE { VALUES (?v ...) { (<TEMPLATE_VARIABLE v> ...) } }``: its triples, each variable ``?v``
        standing as the IRI ``TEMPLATE_VARIABLE`` + ``v``, to fill once per solution of the ``WHERE``.
        ``INSERT DATA {T}`` and ``DELETE DATA {T}`` have no ``WHERE``; ``DELETE WHERE {P}`` deletes ``P`` where ``P``;
        ``DELETE {D} INSERT {I} WHERE {W}``. Every query carries the ``PREFIX`` and ``BASE`` declarations read so far.
        As on the graph service, an operation with a ``WHERE`` comes first: its ``WHERE`` reads the head, which would
        not show what earlier operations did.

        Args:
            sparql: The update text.

        Returns:
            One ``(deleted, inserted, where)`` triple of query texts per operation (``None`` = nothing deleted /
            inserted, no ``WHERE``); ``where`` is ``SELECT * WHERE {W}``.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED`` for a forbidden keyword, an operation with a ``WHERE`` after
                another one or a ``WHERE`` the cost guard refuses, ``QUERY_SYNTAX`` for anything that is not one of
                the supported operations.
        """
        text = cls.checked_update(sparql)
        cls.predeclared(text)
        mask = cls.LEXEMES.sub(lambda m: (" " if m.group()[0] == "#" else "\x00") * len(m.group()), text)
        steps: list[tuple[str | None, str | None, str | None]] = []
        carried = ""
        chunks = cls._chunks(mask)
        for index, (begin, end, groups) in enumerate(chunks):
            head = cls.PROLOGUE.match(mask[begin:end])
            skip = head.end() if head else 0
            empty = not mask[begin + skip : end].strip()
            if (text[begin : begin + skip].strip() and index) or (empty and index < len(chunks) - 1):
                msg = "an update is operations separated by ';', with its PREFIX and BASE declarations first"
                raise QueryRefusedError(graph_enums_pb2.QUERY_SYNTAX, msg)
            carried += text[begin : begin + skip]
            if not empty:
                steps.append(cls._update_step(mask[begin:end], text[begin:end], groups, carried, first=not steps))
        return steps

    @classmethod
    def _chunks(cls, mask: str) -> list[tuple[int, int, list[tuple[int, int]]]]:
        """Cut an update at the ``;`` outside braces and parentheses, and find the top-level braces of each cut.

        Args:
            mask: The update with comments blanked out and IRIs and strings turned into NUL.

        Returns:
            One ``(begin, end, groups)`` per operation, ``groups`` being the ``(open, close)`` offsets of its
            top-level braces relative to ``begin``.

        Raises:
            QueryRefusedError: ``QUERY_SYNTAX`` for unbalanced brackets.
        """
        chunks: list[tuple[int, int, list[tuple[int, int]]]] = []
        groups: list[tuple[int, int]] = []
        depth = begin = 0
        for found in cls.BRACKETS.finditer(mask + ";"):
            char = found.group()
            if char in "{(":
                if depth == 0 and char == "{":
                    groups.append((found.start() - begin, -1))
                depth += 1
            elif char in "})":
                depth -= 1
                if depth == 0 and char == "}":
                    groups[-1] = (groups[-1][0], found.start() - begin)
            elif depth == 0:
                chunks.append((begin, found.start(), groups))
                begin, groups = found.end(), []
            if depth < 0:
                break
        if depth:
            msg = "unbalanced brackets in the update"
            raise QueryRefusedError(graph_enums_pb2.QUERY_SYNTAX, msg)
        return chunks

    @classmethod
    def _guard_where(cls, prologue: str, where: str) -> str:
        """Apply the cost guard to the ``WHERE`` of an update, as the service does, after the syntax check.

        Args:
            prologue: The ``PREFIX`` / ``BASE`` declarations in force.
            where: The text between the braces of the ``WHERE``.

        Returns:
            The ``SELECT *`` query of the ``WHERE``.

        Raises:
            QueryRefusedError: ``QUERY_SYNTAX`` for a ``WHERE`` that does not parse, ``QUERY_REJECTED`` for a cost.
        """
        select = f"{prologue}SELECT * WHERE {{{where}}}"
        cls.form(select)
        try:
            GraphChecks.cost_guard(select)
        except QueryRefusedError as e:
            # TODO(validate): GRAPH-COST-GUARD-UPDATE an update WHERE the service refuses as costly is refused
            logger.info("[VALIDATE GRAPH-COST-GUARD-UPDATE] update refused: %s", e.message)
            raise
        return select

    @classmethod
    def _update_step(  # ruff: ignore[complex-structure] - one path per operation form
        cls, mask: str, text: str, groups: list[tuple[int, int]], prologue: str, *, first: bool
    ) -> tuple[str | None, str | None, str | None]:
        """Express one update operation as the queries of its templates and of its ``WHERE``.

        Args:
            mask: The operation with comments blanked out and IRIs and strings turned into NUL.
            text: The operation as written.
            groups: The ``(open, close)`` offsets of its top-level braces.
            prologue: The ``PREFIX`` / ``BASE`` declarations in force.
            first: No operation comes before it.

        Returns:
            The ``(deleted, inserted, where)`` query texts.

        Raises:
            QueryRefusedError: ``QUERY_SYNTAX`` when it is none of the supported operations or breaks the rule of its
                form (a blank node in a delete, a variable in a data block); ``QUERY_REJECTED`` for an operation with
                a ``WHERE`` that is not the first.
        """
        shape = mask
        for opened, closed in reversed(groups):
            shape = shape[:opened] + "{}" + shape[closed + 1 :]
        shape = shape[cls.PROLOGUE.match(shape).end() :]  # type: ignore[union-attr]
        bodies = [(text[o + 1 : c], mask[o + 1 : c]) for o, c in groups]
        data = cls.DATA_OP.match(shape)
        modify = cls.MODIFY_OP.fullmatch(shape)
        if data is not None and shape[data.end() :].strip() == "{}":
            verb, kind = data.group(1).upper().split()
        elif modify is None or not (modify.group(1) or modify.group(2)):
            msg = "only INSERT DATA, DELETE DATA, DELETE WHERE and DELETE / INSERT ... WHERE are supported"
            raise QueryRefusedError(graph_enums_pb2.QUERY_SYNTAX, msg)
        else:
            verb, kind = "", "WHERE"
        if kind == "WHERE" and not first:
            # TODO(validate): GRAPH-UPDATE-WHERE-FIRST an update operation with a WHERE after another one is refused
            logger.info("[VALIDATE GRAPH-UPDATE-WHERE-FIRST] update refused: a WHERE operation after another one")
            raise QueryRefusedError(
                graph_enums_pb2.QUERY_REJECTED,
                "A WHERE operation must come first in its update",
                hints=["Send it as a patch of its own."],
            )
        if verb:
            body, marks = bodies[0]
            if verb == "DELETE" and cls.BLANK.search(marks):
                msg = "a blank node is not allowed in a delete"
                raise QueryRefusedError(graph_enums_pb2.QUERY_SYNTAX, msg)
            if kind == "DATA" and cls.VARIABLE.search(marks):
                msg = "a variable is not allowed in a DATA block"
                raise QueryRefusedError(graph_enums_pb2.QUERY_SYNTAX, msg)
            select = cls._guard_where(prologue, body) if kind == "WHERE" else None
            query = cls._template(prologue, body, marks)
            return (query, None, select) if verb == "DELETE" else (None, query, select)
        select = cls._guard_where(prologue, bodies[-1][0])
        deleted = inserted = None
        if modify.group(1):  # type: ignore[union-attr]
            if cls.BLANK.search(bodies[0][1]):
                msg = "a blank node is not allowed in a delete"
                raise QueryRefusedError(graph_enums_pb2.QUERY_SYNTAX, msg)
            deleted = cls._template(prologue, *bodies[0])
        if modify.group(2):  # type: ignore[union-attr]
            inserted = cls._template(prologue, *bodies[bool(modify.group(1))])  # type: ignore[union-attr]
        return deleted, inserted, select

    @classmethod
    def _template(cls, prologue: str, body: str, marks: str) -> str:
        """Write the query that reads the triples of a template, each variable standing as a ``TEMPLATE_VARIABLE`` IRI.

        Args:
            prologue: The ``PREFIX`` / ``BASE`` declarations in force.
            body: The template as written.
            marks: The template with comments blanked out and IRIs and strings turned into NUL.

        Returns:
            The ``CONSTRUCT`` query.
        """
        names = list(dict.fromkeys(cls.VARIABLE.findall(marks)))
        values = (
            f"VALUES ({' '.join(f'?{n}' for n in names)}) "
            f"{{ ({' '.join(f'<{cls.TEMPLATE_VARIABLE}{n}>' for n in names)}) }}"
            if names
            else ""
        )
        return f"{prologue}CONSTRUCT {{{body}}} WHERE {{{values}}}"

    @classmethod
    def guard_query(cls, sparql: str) -> None:
        """Refuse a forbidden keyword in a query (see ``checked_query``).

        Args:
            sparql: The query text.
        """
        cls.checked_query(sparql)

    @classmethod
    def guard_update(cls, sparql: str) -> None:
        """Refuse a forbidden keyword in an update (see ``checked_update``).

        Args:
            sparql: The update text.
        """
        cls.checked_update(sparql)

    @classmethod
    def form(cls, sparql: str) -> tuple[graph_enums_pb2.QueryForm, list[str]]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Guard a query, then parse it on an empty store to find its form and SELECT variables.

        Args:
            sparql: The query text.

        Returns:
            The ``QueryForm`` value and the SELECT variables.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED`` for a forbidden keyword, ``UNKNOWN_PREFIX`` for an undeclared
                prefix, ``QUERY_SYNTAX`` when the query does not parse.
            DefinitionInvalidError: ``QUERY_FUNCTION_UNSUPPORTED`` when it calls a function the engine does not know.
        """
        text = cls.checked_query(sparql)
        cls.predeclared(text)
        try:
            result = ox.Store().query(text, prefixes=cls.PREDECLARED)
        except SyntaxError as e:
            refusal = cls.prefix_refusal(text)
            if refusal is not None:
                raise refusal from e
            raise QueryRefusedError(graph_enums_pb2.QUERY_SYNTAX, str(e)) from e
        except (RuntimeError, ValueError, OSError) as e:
            # pyoxigraph raises a bare RuntimeError for an unknown (custom) function: still an in-band refusal
            if "function" not in str(e):
                raise QueryRefusedError(graph_enums_pb2.QUERY_SYNTAX, str(e)) from e
            called = re.search(r"<[^>]*>", str(e))
            # TODO(validate): GRAPH-QUERY-FUNCTION-CLASS an unknown function is a DefinitionInvalidError, as remotely
            logger.info("[VALIDATE GRAPH-QUERY-FUNCTION-CLASS] %s", e)
            raise GraphServiceError.of(
                graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED,
                f"The function {called.group()} is not supported" if called else str(e),
                hints=[
                    "Only the SPARQL 1.1 built-ins and the XSD casts (xsd:integer(…), xsd:dateTime(…)…) are available."
                ],
            ) from e
        if isinstance(result, ox.QuerySolutions):
            return graph_enums_pb2.SELECT, [v.value for v in result.variables]
        if isinstance(result, ox.QueryBoolean):
            return graph_enums_pb2.ASK, []
        return (graph_enums_pb2.DESCRIBE if cls.DESCRIBE.search(cls.stripped(text)) else graph_enums_pb2.CONSTRUCT), []

    @classmethod
    def gate_form(cls, gate: graph_messages_pb2.GateDefinition) -> None:
        """Check that a custom gate is a SELECT or ASK matching its pass rule, focused when declared LOCAL or PATH.

        A LOCAL SELECT gate (declared, or unspecified and naming ``$focus``) projects ``?focus`` in its outer
        SELECT, ``SELECT *`` counting when ``?focus`` is in scope in the WHERE: a batch run ties a row to a node by
        that column only. An ASK gate has no projection and is exempt.

        Args:
            gate: The gate definition.

        Raises:
            DefinitionInvalidError: ``GATE_DEFINITION_INVALID``.
            QueryRefusedError: ``UNKNOWN_PREFIX`` for an undeclared prefix, the message led by the gate id;
                ``QUERY_REJECTED`` for SPARQL nested too deep, as the service sends it.
        """
        if not gate.sparql:
            msg = f"gate {gate.gate_id} has no sparql"
            raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, msg)
        expanded = cls.PLACEHOLDER.sub("<urn:dk:placeholder>", gate.sparql)
        cls.nesting(cls.LEXEMES.sub(" ", cls.normalize(expanded)))
        try:
            form, projected = cls.form(expanded)
        except (QueryRefusedError, DefinitionInvalidError) as e:
            if e.reason == graph_enums_pb2.UNKNOWN_PREFIX:
                raise QueryRefusedError(e.reason, f"{gate.gate_id}: {e.message}", hints=e.hints) from e
            raise DefinitionInvalidError(
                graph_enums_pb2.GATE_DEFINITION_INVALID, f"gate {gate.gate_id}: {e.message}"
            ) from e
        ok = {
            graph_enums_pb2.EMPTY: form == graph_enums_pb2.SELECT,
            graph_enums_pb2.ASK_FALSE: form == graph_enums_pb2.ASK,
            graph_enums_pb2.ASK_TRUE: form == graph_enums_pb2.ASK,
        }.get(gate.pass_when, False)
        if not ok:
            rule = graph_enums_pb2.GatePassRule.Name(gate.pass_when)
            msg = f"gate {gate.gate_id}: pass_when {rule} does not fit the query form"
            raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, msg)
        try:
            GraphChecks.cost_guard(expanded)
        except QueryRefusedError as e:
            # TODO(validate): GRAPH-COST-GUARD-GATE a gate the service refuses as too costly is refused at definition
            logger.info("[VALIDATE GRAPH-COST-GUARD-GATE] gate %s refused: %s", gate.gate_id, e.message)
            msg = f"{gate.gate_id}: the query is too costly to run on every write: {e.message}"
            raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, msg) from e
        if gate.scope_class in {graph_enums_pb2.LOCAL, graph_enums_pb2.PATH} and not re.search(
            r"[?$]focus\b", cls.stripped(gate.sparql)
        ):
            scope = graph_enums_pb2.GateScopeClass.Name(gate.scope_class)
            # TODO(validate): GRAPH-GATE-FOCUS-REQUIRED a declared LOCAL / PATH gate with no $focus is refused
            logger.info("[VALIDATE GRAPH-GATE-FOCUS-REQUIRED] %s gate %s refused: no $focus", scope, gate.gate_id)
            msg = f"{gate.gate_id}: a {scope} gate binds $focus to the node it checks"
            raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, msg)
        if (
            form == graph_enums_pb2.SELECT
            and "focus" not in projected
            and (
                gate.scope_class == graph_enums_pb2.LOCAL
                or (not gate.scope_class and re.search(r"[?$]focus\b", cls.stripped(gate.sparql)))
            )
        ):
            # TODO(validate): GRAPH-GATE-FOCUS-REQUIRED a LOCAL SELECT gate that does not project ?focus is refused
            logger.info(
                "[VALIDATE GRAPH-GATE-FOCUS-REQUIRED] LOCAL gate %s refused: ?focus not projected", gate.gate_id
            )
            msg = f"{gate.gate_id}: a LOCAL gate projects ?focus"
            raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, msg)
