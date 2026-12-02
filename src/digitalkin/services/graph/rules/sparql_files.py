"""Rules and reads written as ``.sparql`` files: header format, validation, and the gate / query messages built from it.

A file is a comment header followed by one SPARQL query. The header lines are ``# @tag value``; a header line that is
not a tag is free prose. The header ends at the first line that is neither blank nor a ``#`` comment.

====================  ==========================================================================================
Tag                   Meaning
====================  ==========================================================================================
``@id``               Required. Gate id ``^[A-Z0-9][A-Z0-9_-]*(:[A-Za-z0-9_.-]+)?$``; query / view id
                      ``^[A-Za-z][A-Za-z0-9_.-]*$``.
``@version``          Required. Recorded in every verdict (gate) or on the query.
``@kind``             Required. ``gate``, ``query`` or ``view``; must match the folder (``gates/``, ``queries/``,
                      ``views/``).
``@message``          Required. What the rule protects or what the read answers (one line, 2048 characters).
``@severity``         Gate only. ``refuse`` (blocking, default) or ``warn``.
``@class``            Gate only. ``local`` (default; the query uses ``$focus``), ``path`` or ``global`` (no
                      ``$focus``).
``@stages``           Gate only. One or more of ``schema``, ``edit``, ``import``, ``audit`` (space-separated, each
                      once): the stages the gate runs at. Absent = every stage, but ``audit`` only for a ``global``
                      gate (it reads the whole graph): list ``edit`` to check it on every write.
``@code``             Gate only, required. Stable machine code (``^[A-Z][A-Z0-9_]*$``), written in front of the
                      message in the gate description (``CODE: message``).
``@param``            Query and view, repeatable. ``@param name kind [datatype] [required]`` with ``kind`` one of
                      ``iri``, ``literal``, ``term``; ``datatype`` (literal only) is ``xsd:name`` or ``<iri>``
                      (default ``xsd:string``). The value is bound to ``$name``, never interpolated.
``@budget_ms``        Optional, 1..30000.
``@max_rows``         Optional. Gate: offending rows reported (1..50). View: row limit of the rendering
                      (1..99999, default 1000). Not allowed on a query.
====================  ==========================================================================================

A gate passes when its SELECT returns no row; ``$focus`` is bound by the engine. A view is a query plus the template
``views/<id>.template.md`` (see ``views.py``).
"""

import re
from dataclasses import dataclass, replace
from enum import Enum
from pathlib import Path
from typing import ClassVar

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.exceptions import DigitalKinError
from digitalkin.logger import logger
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.embedded.binder import SparqlBinder
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql
from digitalkin.services.graph.errors import DefinitionInvalidError, QueryRefusedError
from digitalkin.services.graph.rules.function_matrix import FunctionMatrix
from digitalkin.services.graph.rules.gate_factory import GateFactory, RuleOptions


class Problem(Enum):
    """The format mistakes a rule file, a template or a suite line can contain."""

    FOLDER_MISSING = "FOLDER_MISSING"
    EMPTY_FOLDER = "EMPTY_FOLDER"
    UNEXPECTED_FILE = "UNEXPECTED_FILE"
    NO_HEADER = "NO_HEADER"
    UNKNOWN_TAG = "UNKNOWN_TAG"
    DUPLICATE_TAG = "DUPLICATE_TAG"
    MISSING_TAG = "MISSING_TAG"
    EMPTY_TAG = "EMPTY_TAG"
    TAG_AFTER_HEADER = "TAG_AFTER_HEADER"
    TAG_NOT_ALLOWED = "TAG_NOT_ALLOWED"
    BAD_ID = "BAD_ID"
    BAD_KIND = "BAD_KIND"
    KIND_FOLDER_MISMATCH = "KIND_FOLDER_MISMATCH"
    BAD_SEVERITY = "BAD_SEVERITY"
    BAD_CLASS = "BAD_CLASS"
    BAD_CODE = "BAD_CODE"
    BAD_STAGE = "BAD_STAGE"
    DUPLICATE_STAGE = "DUPLICATE_STAGE"
    BAD_NUMBER = "BAD_NUMBER"
    BAD_PARAM = "BAD_PARAM"
    DUPLICATE_PARAM = "DUPLICATE_PARAM"
    PARAM_NOT_IN_QUERY = "PARAM_NOT_IN_QUERY"
    EMPTY_QUERY = "EMPTY_QUERY"
    TOO_LARGE = "TOO_LARGE"
    TOO_MANY = "TOO_MANY"
    DUPLICATE_ID = "DUPLICATE_ID"
    SPARQL_INVALID = "SPARQL_INVALID"
    FUNCTION_REFUSED = "FUNCTION_REFUSED"
    FOCUS_CLASS_MISMATCH = "FOCUS_CLASS_MISMATCH"
    VIEW_NOT_SELECT = "VIEW_NOT_SELECT"
    VIEW_NO_ORDER_BY = "VIEW_NO_ORDER_BY"
    VIEW_RESERVED_VARIABLE = "VIEW_RESERVED_VARIABLE"
    VIEW_NO_TEMPLATE = "VIEW_NO_TEMPLATE"
    TEMPLATE_ORPHAN = "TEMPLATE_ORPHAN"
    TEMPLATE_SYNTAX = "TEMPLATE_SYNTAX"
    TEMPLATE_UNKNOWN_VARIABLE = "TEMPLATE_UNKNOWN_VARIABLE"
    SUITE_SYNTAX = "SUITE_SYNTAX"
    SUITE_BAD_PATCH = "SUITE_BAD_PATCH"


class SparqlFileError(DigitalKinError, ValueError):
    """A rule file, template or suite line is malformed.

    Attributes:
        problem: Which mistake.
        path: The file.
        line: 1-based line of the mistake (0 = the file or folder as a whole).
        detail: The explanation, without the location.
    """

    def __init__(self, problem: Problem, path: Path | str, line: int, detail: str) -> None:
        """Build the error.

        Args:
            problem: Which mistake.
            path: The file.
            line: 1-based line of the mistake (0 = whole file).
            detail: The explanation.
        """
        self.problem = problem
        self.path = Path(path)
        self.line = line
        self.detail = detail
        where = f"{path}:{line}" if line else f"{path}"
        super().__init__(f"{where}: {problem.value}: {detail}")


@dataclass(frozen=True, slots=True)
class ParamSpec:
    """One ``@param`` line.

    Attributes:
        name: The SPARQL variable (without the sigil).
        kind: ``iri``, ``literal`` or ``term``.
        datatype: Full datatype IRI of a literal (empty = ``xsd:string``).
        required: The caller must bind it.
    """

    name: str
    kind: str
    datatype: str = ""
    required: bool = False


@dataclass(frozen=True, slots=True)
class SparqlFile:
    """A validated rule file.

    Attributes:
        path: The file.
        kind: ``gate``, ``query`` or ``view``.
        id: The ``@id``.
        version: The ``@version``.
        message: The ``@message``.
        sparql: The query text (header removed).
        severity: ``refuse`` or ``warn`` (gate).
        scope: ``local``, ``path`` or ``global`` (gate).
        code: The ``@code`` (gate).
        stages: The ``GateStage`` numbers of ``@stages``, ascending (gate; empty = every stage, a global gate's audit).
        params: The ``@param`` lines.
        budget_ms: The ``@budget_ms`` (0 = absent).
        max_rows: The ``@max_rows`` (0 = absent).
        variables: The SELECT variables (view and SELECT query).
    """

    path: Path
    kind: str
    id: str
    version: str
    message: str
    sparql: str
    severity: str = "refuse"
    scope: str = "local"
    code: str = ""
    stages: tuple[int, ...] = ()
    params: tuple[ParamSpec, ...] = ()
    budget_ms: int = 0
    max_rows: int = 0
    variables: tuple[str, ...] = ()

    def to_gate(self) -> graph_messages_pb2.GateDefinition:
        """Build the ``GateDefinition``.

        Returns:
            The gate message (pass when the SELECT is empty).
        """
        return graph_messages_pb2.GateDefinition(
            gate_id=self.id,
            version=self.version,
            sparql=self.sparql,
            pass_when=graph_enums_pb2.EMPTY,
            severity=graph_enums_pb2.WARNING if self.severity == "warn" else graph_enums_pb2.BLOCKING,
            description=f"{self.code}: {self.message}",
            scope_class={
                "local": graph_enums_pb2.LOCAL,
                "path": graph_enums_pb2.PATH,
                "global": graph_enums_pb2.GLOBAL,
            }[self.scope],
            stages=self.stages,  # type: ignore[arg-type]
            max_rows=self.max_rows or None,
            budget_ms=self.budget_ms or None,
        )

    def to_query(self) -> graph_messages_pb2.NamedQuery:
        """Build the ``NamedQuery`` (a view is registered as its query).

        Returns:
            The query message.
        """
        return graph_messages_pb2.NamedQuery(
            query_id=self.id,
            version=self.version,
            sparql=self.sparql,
            description=self.message,
            budget_ms=self.budget_ms or None,
            parameters=[
                graph_messages_pb2.QueryParameter(
                    name=p.name,
                    kind={
                        "iri": graph_enums_pb2.PARAMETER_IRI,
                        "literal": graph_enums_pb2.PARAMETER_LITERAL,
                        "term": graph_enums_pb2.PARAMETER_TERM,
                    }[p.kind],
                    datatype=p.datatype or None,
                    required=p.required,
                )
                for p in self.params
            ],
        )


class SparqlFileReader:
    """Reads and validates one ``.sparql`` file."""

    TAG: ClassVar[re.Pattern[str]] = re.compile(r"^\s*#\s*@(?P<tag>\w+)\b[ \t]*(?P<value>.*?)\s*$")
    GATE_ID: ClassVar[re.Pattern[str]] = re.compile(r"^[A-Z0-9][A-Z0-9_-]*(:[A-Za-z0-9_.-]+)?$")
    QUERY_ID: ClassVar[re.Pattern[str]] = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]*$")
    CODE: ClassVar[re.Pattern[str]] = re.compile(r"^[A-Z][A-Z0-9_]*$")
    NAME: ClassVar[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
    DATATYPE: ClassVar[re.Pattern[str]] = re.compile(r"^(?:xsd:(?P<xsd>\w+)|<(?P<iri>[^<>\s]+)>)$")
    TAGS: ClassVar[dict[str, frozenset[str]]] = {
        "gate": frozenset({
            "id",
            "version",
            "kind",
            "message",
            "severity",
            "class",
            "code",
            "stages",
            "budget_ms",
            "max_rows",
        }),
        "query": frozenset({"id", "version", "kind", "message", "param", "budget_ms"}),
        "view": frozenset({"id", "version", "kind", "message", "param", "budget_ms", "max_rows"}),
    }
    ALL_TAGS: ClassVar[frozenset[str]] = frozenset().union(*TAGS.values())
    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    MAX_BYTES: ClassVar[int] = 16384
    MAX_BUDGET: ClassVar[int] = 30000
    MAX_GATE_ROWS: ClassVar[int] = 50
    MAX_VIEW_ROWS: ClassVar[int] = 99999
    MAX_ID: ClassVar[int] = 128
    MAX_NAME: ClassVar[int] = 64
    DATATYPE_WORDS: ClassVar[int] = 3

    @classmethod
    def read(cls, path: Path, folder_kind: str) -> SparqlFile:
        """Read, validate and describe a file.

        Args:
            path: The ``.sparql`` file.
            folder_kind: The kind its folder stands for (``gate``, ``query`` or ``view``).

        Returns:
            The validated file.

        Raises:
            SparqlFileError: The file is malformed (one error per format mistake).
        """
        lines = path.read_text(encoding="utf-8").splitlines()
        tags, end = cls.header(path, lines)
        kind, ident = cls.identity(path, tags, folder_kind)
        severity = cls.choice(path, tags, "severity", ("refuse", "warn"), Problem.BAD_SEVERITY, "refuse")
        scope = cls.choice(path, tags, "class", ("local", "path", "global"), Problem.BAD_CLASS, "local")
        code = tags["code"][0][1] if "code" in tags else ""
        if code and not cls.CODE.match(code):
            raise SparqlFileError(
                Problem.BAD_CODE, path, tags["code"][0][0], f"@code {code!r} must be UPPER_SNAKE_CASE"
            )
        stages = cls.stages(path, tags)
        budget = cls.number(path, tags, "budget_ms", cls.MAX_BUDGET)
        max_rows = cls.number(path, tags, "max_rows", cls.MAX_GATE_ROWS if kind == "gate" else cls.MAX_VIEW_ROWS)
        sparql = "\n".join(lines[end:]).strip()
        if not sparql:
            raise SparqlFileError(Problem.EMPTY_QUERY, path, end + 1, "the file has a header but no query")
        params: list[ParamSpec] = []
        for number, value in tags.get("param", []):
            spec = cls.param(path, number, value)
            if any(p.name == spec.name for p in params):
                raise SparqlFileError(Problem.DUPLICATE_PARAM, path, number, f"@param {spec.name} is repeated")
            params.append(spec)
        file = SparqlFile(
            path=path,
            kind=kind,
            id=ident,
            version=tags["version"][0][1],
            message=tags["message"][0][1],
            sparql=sparql,
            severity=severity,
            scope=scope,
            code=code,
            stages=stages,
            params=tuple(params),
            budget_ms=budget,
            max_rows=max_rows,
        )
        return cls.check_sparql(file)

    @classmethod
    def header(cls, path: Path, lines: list[str]) -> tuple[dict[str, list[tuple[int, str]]], int]:
        """Collect the header tags.

        Args:
            path: The file.
            lines: Its lines.

        Returns:
            The tags (tag to ``(line, value)`` entries) and the number of header lines.

        Raises:
            SparqlFileError: Unknown, empty or repeated tag, no header, or a tag after the header.
        """
        tags: dict[str, list[tuple[int, str]]] = {}
        end = 0
        for number, line in enumerate(lines, 1):
            stripped = line.strip()
            if stripped and not stripped.startswith("#"):
                break
            end = number
            found = cls.TAG.match(line)
            if found is None:
                continue
            tag, value = found.group("tag"), found.group("value")
            if tag not in cls.ALL_TAGS:
                msg = f"unknown tag @{tag}; known tags are {', '.join('@' + t for t in sorted(cls.ALL_TAGS))}"
                raise SparqlFileError(Problem.UNKNOWN_TAG, path, number, msg)
            if not value:
                raise SparqlFileError(Problem.EMPTY_TAG, path, number, f"@{tag} has no value")
            if tag in tags and tag != "param":
                msg = f"@{tag} is given twice (first on line {tags[tag][0][0]})"
                raise SparqlFileError(Problem.DUPLICATE_TAG, path, number, msg)
            tags.setdefault(tag, []).append((number, value))
        if not tags:
            msg = "no header; start the file with comment lines such as '# @id MY-RULE' (see sparql_files.py)"
            raise SparqlFileError(Problem.NO_HEADER, path, 1, msg)
        for number, line in enumerate(lines[end:], end + 1):
            found = cls.TAG.match(line)
            if found is not None and found.group("tag") in cls.ALL_TAGS:
                msg = f"@{found.group('tag')} after the header; the header ends at the first line that is not a comment"
                raise SparqlFileError(Problem.TAG_AFTER_HEADER, path, number, msg)
        return tags, end

    @classmethod
    def identity(cls, path: Path, tags: dict[str, list[tuple[int, str]]], folder_kind: str) -> tuple[str, str]:
        """Check the tags every file needs and the ones its kind allows.

        Args:
            path: The file.
            tags: The header tags.
            folder_kind: The kind of the folder holding the file.

        Returns:
            The kind and the id.

        Raises:
            SparqlFileError: A tag is missing, not allowed for the kind, or the kind or id is wrong.
        """
        for tag in ("id", "version", "kind", "message"):
            if tag not in tags:
                raise SparqlFileError(Problem.MISSING_TAG, path, 1, f"missing required tag @{tag}")
        kind = tags["kind"][0][1]
        if kind not in cls.TAGS:
            msg = f"@kind is {kind!r}; expected gate, query or view"
            raise SparqlFileError(Problem.BAD_KIND, path, tags["kind"][0][0], msg)
        if kind != folder_kind:
            msg = f"@kind {kind} in the {'queries' if folder_kind == 'query' else folder_kind + 's'} folder"
            raise SparqlFileError(Problem.KIND_FOLDER_MISMATCH, path, tags["kind"][0][0], msg)
        for tag, entries in tags.items():
            if tag not in cls.TAGS[kind]:
                raise SparqlFileError(
                    Problem.TAG_NOT_ALLOWED, path, entries[0][0], f"@{tag} is not allowed on a {kind}"
                )
        if kind == "gate" and "code" not in tags:
            raise SparqlFileError(Problem.MISSING_TAG, path, 1, "missing required tag @code on a gate")
        ident = tags["id"][0][1]
        if not (cls.GATE_ID if kind == "gate" else cls.QUERY_ID).match(ident) or len(ident) > cls.MAX_ID:
            pattern = (cls.GATE_ID if kind == "gate" else cls.QUERY_ID).pattern
            raise SparqlFileError(Problem.BAD_ID, path, tags["id"][0][0], f"@id {ident!r} does not match {pattern}")
        return kind, ident

    @classmethod
    def choice(
        cls,
        path: Path,
        tags: dict[str, list[tuple[int, str]]],
        tag: str,
        allowed: tuple[str, ...],
        problem: Problem,
        default: str,
    ) -> str:
        """Read a tag restricted to a few words.

        Args:
            path: The file.
            tags: The header tags.
            tag: The tag.
            allowed: The accepted words.
            problem: The problem raised on another word.
            default: The value when the tag is absent.

        Returns:
            The word.

        Raises:
            SparqlFileError: The word is not allowed.
        """
        if tag not in tags:
            return default
        number, value = tags[tag][0]
        if value not in allowed:
            raise SparqlFileError(problem, path, number, f"@{tag} is {value!r}; expected {' or '.join(allowed)}")
        return value

    @classmethod
    def stages(cls, path: Path, tags: dict[str, list[tuple[int, str]]]) -> tuple[int, ...]:
        """Read ``@stages``: ``schema``, ``edit``, ``import`` and ``audit``, each at most once.

        Args:
            path: The file.
            tags: The header tags.

        Returns:
            The ``GateStage`` numbers, ascending (empty when the tag is absent: every stage).

        Raises:
            SparqlFileError: An unknown or repeated stage.
        """
        found: list[int] = []
        if "stages" not in tags:
            return ()
        number, value = tags["stages"][0]
        for word in value.split():
            if word not in {"schema", "edit", "import", "audit"}:
                msg = f"@stages {word!r} is not a stage; expected one or more of schema, edit, import, audit"
                raise SparqlFileError(Problem.BAD_STAGE, path, number, msg)
            stage = graph_enums_pb2.GateStage.Value(f"STAGE_{word.upper()}")
            if stage in found:
                msg = f"@stages {word} is repeated; give each of schema, edit, import, audit once"
                raise SparqlFileError(Problem.DUPLICATE_STAGE, path, number, msg)
            found.append(stage)
        # TODO(validate): SPARQL-FILE-STAGES a gate file with @stages runs only at those stages
        logger.info("[VALIDATE SPARQL-FILE-STAGES] gate file %s runs at stages %s", path, sorted(found))
        return tuple(sorted(found))

    @classmethod
    def number(cls, path: Path, tags: dict[str, list[tuple[int, str]]], tag: str, maximum: int) -> int:
        """Read an integer tag in ``1..maximum``.

        Args:
            path: The file.
            tags: The header tags.
            tag: The tag.
            maximum: The largest accepted value.

        Returns:
            The value, 0 when the tag is absent.

        Raises:
            SparqlFileError: Not an integer in range.
        """
        if tag not in tags:
            return 0
        number, raw = tags[tag][0]
        if not raw.isdigit() or not 1 <= int(raw) <= maximum:
            msg = f"@{tag} is {raw!r}; expected an integer from 1 to {maximum}"
            raise SparqlFileError(Problem.BAD_NUMBER, path, number, msg)
        return int(raw)

    @classmethod
    def param(cls, path: Path, line: int, value: str) -> ParamSpec:
        """Read ``name kind [datatype] [required]``.

        Args:
            path: The file.
            line: Line of the ``@param``.
            value: The text after ``@param``.

        Returns:
            The parameter.

        Raises:
            SparqlFileError: The line does not follow the grammar.
        """
        words = value.split()
        required = words[-1] == "required"
        if required:
            words.pop()
        grammar = "expected '@param name kind [datatype] [required]'"
        if (
            len(words) not in range(2, cls.DATATYPE_WORDS + 1)
            or not cls.NAME.match(words[0])
            or len(words[0]) > cls.MAX_NAME
        ):
            raise SparqlFileError(Problem.BAD_PARAM, path, line, f"@param {value!r}: {grammar}")
        name, kind = words[0], words[1]
        if kind not in {"iri", "literal", "term"}:
            msg = f"@param {name}: kind {kind!r} is not iri, literal or term"
            raise SparqlFileError(Problem.BAD_PARAM, path, line, msg)
        datatype = ""
        if len(words) == cls.DATATYPE_WORDS:
            found = cls.DATATYPE.match(words[2])
            if kind != "literal" or found is None:
                msg = f"@param {name}: a datatype ({words[2]!r}) is only for a literal and is xsd:name or <iri>"
                raise SparqlFileError(Problem.BAD_PARAM, path, line, msg)
            datatype = cls.XSD + found.group("xsd") if found.group("xsd") else found.group("iri")
        return ParamSpec(name=name, kind=kind, datatype=datatype, required=required)

    @classmethod
    def check_sparql(cls, file: SparqlFile) -> SparqlFile:
        """Run the registration checks on the query text.

        Args:
            file: The file as read from its header.

        Returns:
            The file with its SELECT variables filled.

        Raises:
            SparqlFileError: Too large, function outside the matrix, bad form, a ``$focus`` mismatch, a view without
                ``ORDER BY``, a parameter no WHERE reads.
        """
        size = len(file.sparql.encode())
        if size > cls.MAX_BYTES:
            msg = f"the query is {size} bytes, over the 16 KiB limit"
            raise SparqlFileError(Problem.TOO_LARGE, file.path, 0, msg)
        text = EmbeddedSparql.stripped(file.sparql)
        if file.kind == "gate":
            cls.check_focus(file, text)
        try:
            if file.kind == "gate":
                GateFactory(RuleOptions()).check(file.to_gate())
                variables: list[str] = []
            else:
                variables = cls.query_form(file)
        except (DefinitionInvalidError, QueryRefusedError) as e:
            refused = e.reason == graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED
            problem = Problem.FUNCTION_REFUSED if refused else Problem.SPARQL_INVALID
            raise SparqlFileError(problem, file.path, 0, e.message) from e
        read = SparqlBinder.read(SparqlBinder.mask(EmbeddedSparql.normalize(file.sparql))) if file.params else set()
        for spec in file.params:
            if spec.name not in read:
                msg = f"@param {spec.name} is not a variable its WHERE reads"
                raise SparqlFileError(Problem.PARAM_NOT_IN_QUERY, file.path, 0, msg)
            if variables and spec.name not in variables:
                # TODO(validate): GRAPH-NAMED-PARAMETER-RULES a parameter is read by a WHERE, projected or not
                logger.info(
                    "[VALIDATE GRAPH-NAMED-PARAMETER-RULES] %s: @param %s is read but not projected", file.id, spec.name
                )
        if file.kind == "view":
            cls.check_view(file, text, variables)
        return replace(file, variables=tuple(variables))

    @classmethod
    def query_form(cls, file: SparqlFile) -> list[str]:
        """Check a query or view against the function matrix, the read-only guard and the view form.

        Args:
            file: The query or view.

        Returns:
            The SELECT variables (empty for another form).

        Raises:
            SparqlFileError: A view that is not a SELECT.
        """
        FunctionMatrix.check(file.sparql, allow_now=False)
        EmbeddedSparql.guard_query(file.sparql)
        form, variables = EmbeddedSparql.form(file.sparql)
        GraphChecks.query_cost(file.sparql)
        if file.kind == "view" and form != graph_enums_pb2.SELECT:
            raise SparqlFileError(Problem.VIEW_NOT_SELECT, file.path, 0, "a view is a SELECT query")
        return variables

    @classmethod
    def check_focus(cls, file: SparqlFile, text: str) -> None:
        """Check that ``$focus`` is used exactly by the local and path gates (each run binds it to a touched node).

        Args:
            file: The gate.
            text: Its query with comments, IRIs and strings blanked.

        Raises:
            SparqlFileError: ``FOCUS_CLASS_MISMATCH``.
        """
        if (re.search(r"[?$]focus(?!\w)", text) is not None) != (file.scope in {"local", "path"}):
            msg = (
                f"@class {file.scope} needs $focus in the query"
                if file.scope in {"local", "path"}
                else f"@class {file.scope} cannot use $focus (a $focus gate is local or path)"
            )
            raise SparqlFileError(Problem.FOCUS_CLASS_MISMATCH, file.path, 0, msg)

    @classmethod
    def check_view(cls, file: SparqlFile, text: str, variables: list[str]) -> None:
        """Check the view rules: no reserved variable, an explicit ``ORDER BY`` on the outer query.

        Args:
            file: The view.
            text: Its query with comments, IRIs and strings blanked.
            variables: Its SELECT variables.

        Raises:
            SparqlFileError: ``VIEW_RESERVED_VARIABLE`` or ``VIEW_NO_ORDER_BY``.
        """
        if "indent" in variables:
            msg = "the variable ?indent is reserved by the template ({{indent}}); rename it"
            raise SparqlFileError(Problem.VIEW_RESERVED_VARIABLE, file.path, 0, msg)
        top, depth = [], 0
        for ch in text:
            depth += (ch == "{") - (ch == "}")
            if depth == 0 and ch != "}":
                top.append(ch)
        if re.search(r"\bORDER\s+BY\b", "".join(top), re.IGNORECASE) is None:
            msg = "a view needs an explicit ORDER BY (rendering must be deterministic)"
            raise SparqlFileError(Problem.VIEW_NO_ORDER_BY, file.path, 0, msg)
