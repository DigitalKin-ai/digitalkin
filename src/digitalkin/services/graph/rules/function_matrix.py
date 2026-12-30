"""Matrix of the SPARQL functions a gate may use, and the registration check built on it.

A gate runs on the local engine (pyoxigraph, ``DefaultGraph``) and on the Oxigraph server of the graph service, so a
verdict must never depend on the engine. Every function, aggregate, cast and construct is listed once with the
support of each engine and a runnable ``ASK`` that must answer true on pyoxigraph. A gate that calls a function
missing from either engine, or one whose value changes between two runs, is refused with
``QUERY_FUNCTION_UNSUPPORTED``.

Time: ``NOW()`` is accepted. Before a gate runs, the engine replaces every call, at any depth (subqueries and
``EXISTS`` included), by the ``xsd:dateTime`` literal of ``GateReport.evaluated_at``, so a verdict replays identically.
A variable (``$now``) would not do: a substituted variable is not seen inside a subquery. A query or a view has no
receipt time: ``NOW()`` stays refused there (``allow_now=False``). ``RAND``, ``UUID``,
``STRUUID`` and ``BNODE`` stay refused.
"""

import functools
import re
from dataclasses import dataclass
from typing import ClassVar

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.services.graph.errors import DefinitionInvalidError


@dataclass(frozen=True, slots=True)
class SparqlFunction:
    """One row of the function matrix.

    Attributes:
        name: The keyword (``STRLEN``) or, for a cast, the full IRI of the function.
        kind: ``function``, ``aggregate``, ``cast``, ``extension``, ``operator`` or ``construct``.
        ask: A query answering true on pyoxigraph when ``pyoxigraph`` is true, and failing to run when false.
        pyoxigraph: Supported by the local engine (checked by the test of the row).
        server: Allowed on the Oxigraph server. Only standard SPARQL 1.1 is allowed: an engine extension is not
            guaranteed there, so it is refused (not verified against a running server).
        deterministic: False when two evaluations may differ (refused in a gate).
        data: N-Triples loaded in the default graph before ``ask``.
    """

    name: str
    kind: str
    ask: str
    pyoxigraph: bool = True
    server: bool = True
    deterministic: bool = True
    data: str = ""


class FunctionMatrix:
    """The function matrix and the check that refuses a gate using a function outside it."""

    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    PREFIXES: ClassVar[str] = (
        "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> "
    )
    STRUCTURAL: ClassVar[frozenset[str]] = frozenset([
        "FILTER",
        "IN",
        "NOT",
        "VALUES",
        "HAVING",
        "BIND",
        "ASC",
        "DESC",
        "AS",
        "SELECT",
        "DISTINCT",
        "REDUCED",
        "BY",
        "WHERE",
        "ORDER",
        "GROUP",
        "UNION",
        "OPTIONAL",
        "MINUS",
        "GRAPH",
        "EXISTS",
        "LIMIT",
        "OFFSET",
        "ASK",
        "SEPARATOR",
    ])
    TOKEN: ClassVar[re.Pattern[str]] = re.compile(
        r"""(?P<skip>\#[^\r\n]*|\"\"\"(?:[^"\\]|\\.|"(?!""))*\"\"\"|'''(?:[^'\\]|\\.|'(?!''))*'''"""
        r"""|"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'|[?$]\w+)"""
        r"""|(?P<iri><[^<>"{}|^`\\\s]*>)|(?P<pname>(?P<pfx>[A-Za-z][\w.-]*)?:(?P<loc>[\w.%-]*))|(?P<word>[A-Za-z_]\w*)"""
    )
    CALL: ClassVar[re.Pattern[str]] = re.compile(r"\s*\(")
    DECLARED: ClassVar[re.Pattern[str]] = re.compile(r"PREFIX\s+([\w.-]*):\s*<([^>]*)>", re.IGNORECASE)

    @classmethod
    @functools.cache
    def entries(cls) -> tuple[SparqlFunction, ...]:
        """Build the matrix once.

        Returns:
            Every row, functions first, then aggregates, casts, extensions, operators and constructs.
        """
        p = cls.PREFIXES
        rows: list[SparqlFunction] = []
        for name, test, deterministic in (
            ("BOUND", "BIND(1 AS ?x) FILTER(BOUND(?x) && !BOUND(?u))", True),
            ("IF", "FILTER(IF(true, 1, 2) = 1)", True),
            ("COALESCE", "FILTER(COALESCE(?u, 3) = 3)", True),
            ("SAMETERM", "FILTER(sameTerm(1, 1) && !sameTerm(1, 1.0))", True),
            ("ISIRI", "FILTER(isIRI(<urn:a>) && !isIRI(1))", True),
            ("ISURI", "FILTER(isURI(<urn:a>))", True),
            ("ISLITERAL", "FILTER(isLITERAL(1) && !isLITERAL(<urn:a>))", True),
            ("ISNUMERIC", 'FILTER(isNUMERIC(1) && !isNUMERIC("1"))', True),
            ("STR", 'FILTER(STR(<urn:a>) = "urn:a")', True),
            ("LANG", 'FILTER(LANG("a"@en) = "en")', True),
            ("DATATYPE", "FILTER(DATATYPE(1) = xsd:integer)", True),
            ("IRI", 'FILTER(IRI("urn:a") = <urn:a>)', True),
            ("URI", 'FILTER(URI("urn:a") = <urn:a>)', True),
            ("BNODE", "FILTER(isBLANK(BNODE()))", False),
            ("RAND", "FILTER(RAND() >= 0 && RAND() < 1)", False),
            ("ABS", "FILTER(ABS(-2) = 2)", True),
            ("CEIL", "FILTER(CEIL(1.2) = 2)", True),
            ("FLOOR", "FILTER(FLOOR(1.8) = 1)", True),
            ("ROUND", "FILTER(ROUND(1.5) = 2)", True),
            ("CONCAT", 'FILTER(CONCAT("a", "b") = "ab")', True),
            ("STRLEN", 'FILTER(STRLEN("abc") = 3)', True),
            ("UCASE", 'FILTER(UCASE("a") = "A")', True),
            ("LCASE", 'FILTER(LCASE("A") = "a")', True),
            ("ENCODE_FOR_URI", 'FILTER(ENCODE_FOR_URI("a b") = "a%20b")', True),
            ("CONTAINS", 'FILTER(CONTAINS("abc", "b"))', True),
            ("STRSTARTS", 'FILTER(STRSTARTS("abc", "a"))', True),
            ("STRENDS", 'FILTER(STRENDS("abc", "c"))', True),
            ("STRBEFORE", 'FILTER(STRBEFORE("abc", "b") = "a")', True),
            ("STRAFTER", 'FILTER(STRAFTER("abc", "b") = "c")', True),
            ("YEAR", 'FILTER(YEAR("2020-01-02T03:04:05Z"^^xsd:dateTime) = 2020)', True),
            ("MONTH", 'FILTER(MONTH("2020-01-02T03:04:05Z"^^xsd:dateTime) = 1)', True),
            ("DAY", 'FILTER(DAY("2020-01-02T03:04:05Z"^^xsd:dateTime) = 2)', True),
            ("HOURS", 'FILTER(HOURS("2020-01-02T03:04:05Z"^^xsd:dateTime) = 3)', True),
            ("MINUTES", 'FILTER(MINUTES("2020-01-02T03:04:05Z"^^xsd:dateTime) = 4)', True),
            ("SECONDS", 'FILTER(SECONDS("2020-01-02T03:04:05Z"^^xsd:dateTime) = 5)', True),
            (
                "TIMEZONE",
                'FILTER(TIMEZONE("2020-01-02T03:04:05Z"^^xsd:dateTime) = "PT0S"^^xsd:dayTimeDuration)',
                True,
            ),
            ("TZ", 'FILTER(TZ("2020-01-02T03:04:05Z"^^xsd:dateTime) = "Z")', True),
            ("NOW", "BIND(NOW() AS ?n) FILTER(DATATYPE(?n) = xsd:dateTime)", True),
            ("UUID", "FILTER(isIRI(UUID()))", False),
            ("STRUUID", "FILTER(STRLEN(STRUUID()) = 36)", False),
            ("MD5", 'FILTER(MD5("a") = "0cc175b9c0f1b6a831c399e269772661")', True),
            ("SHA1", 'FILTER(SHA1("a") = "86f7e437faa5a7fce15d1ddcb9eaeaea377667b8")', True),
            (
                "SHA256",
                'FILTER(SHA256("a") = "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb")',
                True,
            ),
            ("SHA384", 'FILTER(STRLEN(SHA384("a")) = 96)', True),
            ("SHA512", 'FILTER(STRLEN(SHA512("a")) = 128)', True),
            ("STRLANG", 'FILTER(sameTerm(STRLANG("a", "en"), "a"@en))', True),
            ("STRDT", 'FILTER(sameTerm(STRDT("1", xsd:integer), 1))', True),
            ("SUBSTR", 'FILTER(SUBSTR("abc", 2) = "bc" && SUBSTR("abc", 2, 1) = "b")', True),
            ("REPLACE", 'FILTER(REPLACE("abc", "b", "x") = "axc")', True),
            ("REGEX", 'FILTER(REGEX("abc", "B", "i") && !REGEX("abc", "^b"))', True),
            ("LANGMATCHES", 'FILTER(LANGMATCHES("en-US", "en") && !LANGMATCHES("fr", "en"))', True),
        ):
            rows.append(SparqlFunction(name, "function", f"{p}ASK {{ {test} }}", deterministic=deterministic))
        rows.insert(
            6,
            SparqlFunction(
                "ISBLANK",
                "function",
                f"{p}ASK {{ <urn:a> <urn:p> ?b FILTER(isBLANK(?b) && !isBLANK(<urn:a>)) }}",
                data="<urn:a> <urn:p> _:b .\n",
            ),
        )
        for name, test in (
            ("COUNT", "?r = 3"),
            ("SUM", "?r = 6"),
            ("MIN", "?r = 1"),
            ("MAX", "?r = 3"),
            ("AVG", "?r = 2"),
            ("SAMPLE", "isLITERAL(?r)"),
            ("GROUP_CONCAT", 'STRLEN(?r) = 5 && CONTAINS(?r, ",")'),
        ):
            arg = '?x; separator=","' if name == "GROUP_CONCAT" else "?x"
            values = '"1" "2" "3"' if name == "GROUP_CONCAT" else "1 2 3"
            ask = f"ASK {{ {{ SELECT ({name}({arg}) AS ?r) WHERE {{ VALUES ?x {{ {values} }} }} }} FILTER({test}) }}"
            rows.append(SparqlFunction(name, "aggregate", p + ask))
        for local, test in (
            ("integer", '1 = xsd:integer("1")'),
            ("decimal", '1.5 = xsd:decimal("1.5")'),
            ("float", '1.5 = xsd:float("1.5")'),
            ("double", '1.5e0 = xsd:double("1.5")'),
            ("boolean", 'true = xsd:boolean("true")'),
            ("string", '"1" = xsd:string(1)'),
            ("dateTime", '"2020-01-02T03:04:05Z"^^xsd:dateTime = xsd:dateTime("2020-01-02T03:04:05Z")'),
        ):
            rows.append(SparqlFunction(cls.XSD + local, "cast", f"{p}ASK {{ FILTER({test}) }}"))
        for local, test in (
            ("date", '"2020-01-02"^^xsd:date = xsd:date("2020-01-02")'),
            ("time", '"03:04:05"^^xsd:time = xsd:time("03:04:05")'),
            ("duration", '"P1D"^^xsd:duration = xsd:duration("P1D")'),
            ("dayTimeDuration", '"P1D"^^xsd:dayTimeDuration = xsd:dayTimeDuration("P1D")'),
            ("yearMonthDuration", '"P1Y"^^xsd:yearMonthDuration = xsd:yearMonthDuration("P1Y")'),
        ):
            rows.append(SparqlFunction(cls.XSD + local, "extension", f"{p}ASK {{ FILTER({test}) }}", server=False))
        rows.append(
            SparqlFunction(
                cls.XSD + "long", "extension", f'{p}ASK {{ FILTER(1 = xsd:long("1")) }}', pyoxigraph=False, server=False
            )
        )
        triple = "TRIPLE(<urn:s>, <urn:p>, <urn:o>)"
        for name, test in (
            ("TRIPLE", f"isTRIPLE({triple})"),
            ("ISTRIPLE", f"isTRIPLE({triple}) && !isTRIPLE(1)"),
            ("SUBJECT", f"SUBJECT({triple}) = <urn:s>"),
            ("PREDICATE", f"PREDICATE({triple}) = <urn:p>"),
            ("OBJECT", f"OBJECT({triple}) = <urn:o>"),
            ("HASLANG", 'hasLANG("a"@en) && !hasLANG("a")'),
            ("LANGDIR", 'LANGDIR("a") = ""'),
            ("ADJUST", 'isLITERAL(ADJUST("2020-01-02T03:04:05Z"^^xsd:dateTime, "PT1H"^^xsd:dayTimeDuration))'),
        ):
            rows.append(SparqlFunction(name, "extension", f"{p}ASK {{ FILTER({test}) }}", server=False))
        for name, test in (
            ("+", "1 + 1 = 2"),
            ("-", "2 - 1 = 1"),
            ("*", "2 * 2 = 4"),
            ("/", "4 / 2 = 2"),
            ("=", "1 = 1"),
            ("!=", "1 != 2"),
            ("<", "1 < 2"),
            (">", "2 > 1"),
            ("<=", "1 <= 1"),
            (">=", "1 >= 1"),
            ("!", "!false"),
            ("&&", "true && true"),
            ("||", "false || true"),
        ):
            rows.append(SparqlFunction(name, "operator", f"{p}ASK {{ FILTER({test}) }}"))
        chain = "<urn:a> <urn:p> <urn:b> .\n<urn:b> <urn:p> <urn:c> .\n<urn:c> <urn:q> <urn:a> .\n"
        for name, body, data in (
            ("PATH /", "<urn:a> <urn:p>/<urn:p> <urn:c>", chain),
            ("PATH |", "<urn:a> <urn:p>|<urn:q> <urn:b>", chain),
            ("PATH ^", "<urn:b> ^<urn:p> <urn:a>", chain),
            ("PATH *", "<urn:a> <urn:p>* <urn:c>", chain),
            ("PATH +", "<urn:a> <urn:p>+ <urn:c> FILTER NOT EXISTS { <urn:a> <urn:p>+ <urn:a> }", chain),
            ("PATH ?", "<urn:a> <urn:p>? <urn:a>", chain),
            ("PATH !", "<urn:a> !<urn:q> <urn:b>", chain),
            ("OPTIONAL", "<urn:a> <urn:p> ?b OPTIONAL { ?b <urn:nope> ?c } FILTER(!BOUND(?c))", chain),
            ("UNION", "{ <urn:a> <urn:p> ?x } UNION { <urn:a> <urn:nope> ?x }", chain),
            ("MINUS", "<urn:a> <urn:p> ?x MINUS { ?x <urn:q> ?y }", chain),
            ("EXISTS", "<urn:a> <urn:p> ?x FILTER EXISTS { ?x <urn:p> ?y }", chain),
            ("NOT EXISTS", "<urn:b> <urn:p> ?x FILTER NOT EXISTS { ?x <urn:p> ?y }", chain),
            ("VALUES", "VALUES ?x { <urn:a> } ?x <urn:p> <urn:b>", chain),
            ("BIND", "BIND(1 + 1 AS ?x) FILTER(?x = 2)", ""),
            ("SUBQUERY", "{ SELECT ?x WHERE { ?x <urn:p> <urn:b> } LIMIT 1 }", chain),
            (
                "GROUP BY HAVING",
                (
                    "{ SELECT ?p (COUNT(*) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?p HAVING (COUNT(*) > 1) } "
                    "FILTER(?p = <urn:p>)"
                ),
                chain,
            ),
            ("FILTER", "FILTER(true)", ""),
            ("IN", "FILTER(2 IN (1, 2) && 3 NOT IN (1, 2))", ""),
        ):
            rows.append(SparqlFunction(name, "construct", f"{p}ASK {{ {body} }}", data=data))
        return tuple(rows)

    @classmethod
    @functools.cache
    def by_call(cls) -> dict[str, SparqlFunction]:
        """Index the callable rows by their upper-case keyword or full IRI.

        Returns:
            The rows a query can call.
        """
        return {
            f.name if f.name.startswith("http") else f.name.upper(): f
            for f in cls.entries()
            if f.kind in {"function", "aggregate", "cast", "extension"}
        }

    @classmethod
    def calls(cls, sparql: str) -> list[str]:
        """List the functions a query calls (keywords upper-cased, IRIs expanded), strings and comments skipped.

        Args:
            sparql: The query text.

        Returns:
            The called names in order, with repeats.
        """
        prefixes = dict(cls.DECLARED.findall(sparql))
        found: list[str] = []
        for m in cls.TOKEN.finditer(sparql):
            kind = m.lastgroup
            if kind == "skip" or not cls.CALL.match(sparql, m.end()):
                continue
            if kind == "word":
                if (word := m.group("word").upper()) not in cls.STRUCTURAL:
                    found.append(word)
            elif kind == "iri":
                found.append(m.group("iri")[1:-1])
            elif kind == "pname":
                found.append(prefixes.get(m.group("pfx") or "", "?") + m.group("loc"))
        return found

    @classmethod
    def check(cls, sparql: str, *, allow_now: bool = True) -> None:
        """Refuse a query that calls a function missing from an engine or whose value is not reproducible.

        Args:
            sparql: The gate query.
            allow_now: Accept ``NOW()`` (a gate: the engine replaces it by ``evaluated_at``). A query or a view has
                no receipt time, so it passes ``False``.

        Raises:
            DefinitionInvalidError: ``QUERY_FUNCTION_UNSUPPORTED`` naming every offending function.
        """
        index = cls.by_call()
        problems: list[str] = []
        for name in dict.fromkeys(cls.calls(sparql)):
            entry = index.get(name)
            short = name.replace(cls.XSD, "xsd:")
            if entry is None:
                problems.append(f"{short}: not a SPARQL 1.1 function (unknown function)")
            elif not entry.deterministic or (name == "NOW" and not allow_now):
                problems.append(f"{short}: not reproducible (its value differs between runs)")
            elif not entry.pyoxigraph or not entry.server:
                missing = "pyoxigraph" if not entry.pyoxigraph else "the Oxigraph server"
                problems.append(f"{short}: not guaranteed by {missing}")
        if problems:
            raise DefinitionInvalidError(
                graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED,
                "gate uses functions outside the function matrix: " + "; ".join(problems),
            )

    @classmethod
    def markdown(cls) -> str:
        """Render the matrix as a markdown table.

        Returns:
            One row per entry: name, kind, local engine, server, reproducible.
        """
        mark = {True: "yes", False: "no"}
        lines = ["| Name | Kind | pyoxigraph | Oxigraph server | Reproducible |", "|---|---|---|---|---|"]
        lines += [
            f"| `{f.name.replace(cls.XSD, 'xsd:')}` | {f.kind} | {mark[f.pyoxigraph]} | {mark[f.server]} "
            f"| {mark[f.deterministic]} |"
            for f in cls.entries()
        ]
        return "\n".join(lines) + "\n"
