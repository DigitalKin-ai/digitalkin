"""``.sparql`` rule files: header format, one test per format error, and the messages built from a valid file."""

from pathlib import Path
from typing import ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph.rules import Problem, SparqlFile, SparqlFileError, SparqlFileReader

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Files:
    """A gate, a query and a view file, written in a folder named after their kind and read back."""

    GATE: ClassVar[str] = """# @id G-1
# @version 2
# @kind gate
# @severity warn
# @class local
# @code SOME_CODE
# @message Says what it protects.
SELECT ?focus WHERE { GRAPH {{data}} { $focus ?p ?o . FILTER(false) } }
"""
    QUERY: ClassVar[str] = """# @id by-name
# @version 1
# @kind query
# @message Finds by name.
# @param name literal xsd:integer required
# @param who iri
SELECT ?s ?name ?who WHERE { ?s ?p ?name . ?s ?q ?who }
"""
    VIEW: ClassVar[str] = """# @id v1
# @version 1
# @kind view
# @message A view.
SELECT ?a WHERE { ?s ?p ?a } ORDER BY ?a
"""

    @staticmethod
    def read(tmp_path: Path, text: str, kind: str = "gate") -> SparqlFile:
        """Write ``text`` as ``<kind>s/x.sparql`` and read it as a ``kind`` file."""
        folder = tmp_path / f"{kind}s"
        folder.mkdir(exist_ok=True)
        path = folder / "x.sparql"
        path.write_text(text)
        return SparqlFileReader.read(path, kind)

    @classmethod
    def refused(cls, tmp_path: Path, text: str, kind: str) -> SparqlFileError:
        """The error reading the file raises."""
        with pytest.raises(SparqlFileError) as info:
            cls.read(tmp_path, text, kind)
        return info.value


@pytest.mark.contract
class TestValidFiles:
    def test_a_parameter_a_where_reads_need_not_be_projected(self, tmp_path: Path) -> None:
        file = Files.read(tmp_path, Files.QUERY.replace("?s ?name ?who WHERE", "?s ?name WHERE"), "query")
        assert [p.name for p in file.params] == ["name", "who"]

    def test_a_gate_file_becomes_the_gate_definition_without_its_header(self, tmp_path: Path) -> None:
        gate = Files.read(tmp_path, Files.GATE).to_gate()
        assert gate == graph_messages_pb2.GateDefinition(
            gate_id="G-1",
            version="2",
            sparql="SELECT ?focus WHERE { GRAPH {{data}} { $focus ?p ?o . FILTER(false) } }",
            pass_when=graph_enums_pb2.EMPTY,
            severity=graph_enums_pb2.WARNING,
            description="SOME_CODE: Says what it protects.",
            scope_class=graph_enums_pb2.LOCAL,
        )

    def test_severity_and_class_default_to_refuse_and_local(self, tmp_path: Path) -> None:
        gate = Files.read(
            tmp_path, Files.GATE.replace("# @severity warn\n", "").replace("# @class local\n", "")
        ).to_gate()
        assert (gate.severity, gate.scope_class) == (graph_enums_pb2.BLOCKING, graph_enums_pb2.LOCAL)

    @pytest.mark.parametrize(("budget", "rows"), [(1, 1), (30000, 50)])
    def test_a_global_gate_carries_its_limits_at_both_bounds(self, tmp_path: Path, budget: int, rows: int) -> None:
        text = Files.GATE.replace("local", "global").replace("$focus", "?x").replace("?focus", "?x")
        text = text.replace("# @message", f"# @budget_ms {budget}\n# @max_rows {rows}\n# @message")
        gate = Files.read(tmp_path, text).to_gate()
        assert (gate.scope_class, gate.budget_ms, gate.max_rows) == (graph_enums_pb2.GLOBAL, budget, rows)

    def test_query_parameters_in_header_order(self, tmp_path: Path) -> None:
        query = Files.read(tmp_path, Files.QUERY, "query").to_query()
        assert list(query.parameters) == [
            graph_messages_pb2.QueryParameter(
                name="name",
                kind=graph_enums_pb2.PARAMETER_LITERAL,
                datatype="http://www.w3.org/2001/XMLSchema#integer",
                required=True,
            ),
            graph_messages_pb2.QueryParameter(name="who", kind=graph_enums_pb2.PARAMETER_IRI),
        ]
        assert (query.query_id, query.version) == ("by-name", "1")

    def test_an_iri_datatype_and_a_prose_header_line(self, tmp_path: Path) -> None:
        text = Files.QUERY.replace("xsd:integer", "<urn:dt>").replace("# @message", "# free prose\n# @message")
        assert Files.read(tmp_path, text, "query").params[0].datatype == "urn:dt"

    def test_a_view_collects_its_variables(self, tmp_path: Path) -> None:
        assert Files.read(tmp_path, Files.VIEW, "view").variables == ("a",)

    @pytest.mark.parametrize(("size", "refused"), [(16384, False), (16385, True)])
    def test_a_query_of_sixteen_kib_is_accepted_and_one_byte_more_is_not(
        self, tmp_path: Path, size: int, refused: bool
    ) -> None:
        body = "SELECT ?s ?name ?who WHERE { ?s ?p ?name . ?s ?q ?who } #"
        header = Files.QUERY.split("SELECT")[0]
        text = header + body + "é" * ((size - len(body.encode())) // 2) + "x" * ((size - len(body.encode())) % 2)
        if not refused:
            assert len(Files.read(tmp_path, text, "query").sparql.encode()) == size
            return
        e = Files.refused(tmp_path, text, "query")
        assert (e.problem, e.detail) == (Problem.TOO_LARGE, f"the query is {size} bytes, over the 16 KiB limit")


@pytest.mark.validation
class TestFormatErrors:
    """One case per format mistake: the problem, the line it points at and the message that says what to do."""

    @pytest.mark.parametrize(
        ("problem", "kind", "text", "line", "detail"),
        [
            (
                Problem.NO_HEADER,
                "gate",
                "SELECT ?focus WHERE { $focus ?p ?o }",
                1,
                "no header; start the file with comment lines such as '# @id MY-RULE' (see sparql_files.py)",
            ),
            (
                Problem.UNKNOWN_TAG,
                "gate",
                Files.GATE.replace("@code", "@codes"),
                6,
                (
                    "unknown tag @codes; known tags are @budget_ms, @class, @code, @id, @kind, @max_rows, @message, @param, "
                    "@severity, @stages, @version"
                ),
            ),
            (
                Problem.DUPLICATE_TAG,
                "gate",
                Files.GATE.replace("# @kind gate", "# @kind gate\n# @kind gate"),
                4,
                "@kind is given twice (first on line 3)",
            ),
            (Problem.MISSING_TAG, "gate", Files.GATE.replace("# @version 2\n", ""), 1, "missing required tag @version"),
            (
                Problem.MISSING_TAG,
                "gate",
                Files.GATE.replace("# @code SOME_CODE\n", ""),
                1,
                "missing required tag @code on a gate",
            ),
            (
                Problem.EMPTY_TAG,
                "gate",
                Files.GATE.replace("@message Says what it protects.", "@message"),
                7,
                "@message has no value",
            ),
            (
                Problem.TAG_AFTER_HEADER,
                "gate",
                Files.GATE + "# @id again\n",
                9,
                "@id after the header; the header ends at the first line that is not a comment",
            ),
            (
                Problem.TAG_NOT_ALLOWED,
                "query",
                Files.QUERY.replace("# @message", "# @severity warn\n# @message"),
                4,
                "@severity is not allowed on a query",
            ),
            (
                Problem.TAG_NOT_ALLOWED,
                "gate",
                Files.GATE.replace("# @message", "# @param p iri\n# @message"),
                7,
                "@param is not allowed on a gate",
            ),
            (
                Problem.TAG_NOT_ALLOWED,
                "query",
                Files.QUERY.replace("# @message", "# @max_rows 5\n# @message"),
                4,
                "@max_rows is not allowed on a query",
            ),
            (
                Problem.BAD_ID,
                "gate",
                Files.GATE.replace("G-1", "lower"),
                1,
                "@id 'lower' does not match ^[A-Z0-9][A-Z0-9_-]*(:[A-Za-z0-9_.-]+)?$",
            ),
            (
                Problem.BAD_ID,
                "query",
                Files.QUERY.replace("by-name", "1bad"),
                1,
                "@id '1bad' does not match ^[A-Za-z][A-Za-z0-9_.-]*$",
            ),
            (
                Problem.BAD_KIND,
                "gate",
                Files.GATE.replace("@kind gate", "@kind rule"),
                3,
                "@kind is 'rule'; expected gate, query or view",
            ),
            (Problem.KIND_FOLDER_MISMATCH, "query", Files.GATE, 3, "@kind gate in the queries folder"),
            (
                Problem.BAD_SEVERITY,
                "gate",
                Files.GATE.replace("warn", "block"),
                4,
                "@severity is 'block'; expected refuse or warn",
            ),
            (
                Problem.BAD_CLASS,
                "gate",
                Files.GATE.replace("@class local", "@class wide"),
                5,
                "@class is 'wide'; expected local or path or global",
            ),
            (
                Problem.BAD_CODE,
                "gate",
                Files.GATE.replace("SOME_CODE", "some code"),
                6,
                "@code 'some code' must be UPPER_SNAKE_CASE",
            ),
            (
                Problem.BAD_NUMBER,
                "gate",
                Files.GATE.replace("# @message", "# @budget_ms 0\n# @message"),
                7,
                "@budget_ms is '0'; expected an integer from 1 to 30000",
            ),
            (
                Problem.BAD_NUMBER,
                "gate",
                Files.GATE.replace("# @message", "# @budget_ms 30001\n# @message"),
                7,
                "@budget_ms is '30001'; expected an integer from 1 to 30000",
            ),
            (
                Problem.BAD_NUMBER,
                "gate",
                Files.GATE.replace("# @message", "# @max_rows 51\n# @message"),
                7,
                "@max_rows is '51'; expected an integer from 1 to 50",
            ),
            (
                Problem.BAD_NUMBER,
                "gate",
                Files.GATE.replace("# @message", "# @max_rows -1\n# @message"),
                7,
                "@max_rows is '-1'; expected an integer from 1 to 50",
            ),
            (
                Problem.BAD_PARAM,
                "query",
                Files.QUERY.replace("name literal xsd:integer", "name"),
                5,
                "@param 'name required': expected '@param name kind [datatype] [required]'",
            ),
            (
                Problem.BAD_PARAM,
                "query",
                Files.QUERY.replace("name literal", "name text"),
                5,
                "@param name: kind 'text' is not iri, literal or term",
            ),
            (
                Problem.BAD_PARAM,
                "query",
                Files.QUERY.replace("who iri", "who iri xsd:string"),
                6,
                "@param who: a datatype ('xsd:string') is only for a literal and is xsd:name or <iri>",
            ),
            (
                Problem.BAD_PARAM,
                "query",
                Files.QUERY.replace("xsd:integer", "integer"),
                5,
                "@param name: a datatype ('integer') is only for a literal and is xsd:name or <iri>",
            ),
            (
                Problem.DUPLICATE_PARAM,
                "query",
                Files.QUERY.replace("# @param who iri", "# @param name iri"),
                6,
                "@param name is repeated",
            ),
            (
                Problem.PARAM_NOT_IN_QUERY,
                "query",
                Files.QUERY.replace("?s ?q ?who }", "?s ?q ?other }").replace(" ?who WHERE", " ?other WHERE"),
                0,
                "@param who is not a variable its WHERE reads",
            ),
            (
                Problem.PARAM_NOT_IN_QUERY,
                "query",
                Files.QUERY.replace("?s ?q ?who }", "?s ?q ?other }"),
                0,
                "@param who is not a variable its WHERE reads",
            ),
            (
                Problem.EMPTY_QUERY,
                "query",
                "\n".join(Files.QUERY.splitlines()[:5]),
                6,
                "the file has a header but no query",
            ),
            (
                Problem.SPARQL_INVALID,
                "query",
                Files.QUERY.replace("WHERE", "WHEREVER"),
                0,
                'error at 1:27: expected "{"',
            ),
            (
                Problem.SPARQL_INVALID,
                "gate",
                Files.GATE.replace("SELECT ?focus", "ASK"),
                0,
                "gate G-1: pass_when EMPTY does not fit the query form",
            ),
            (
                Problem.SPARQL_INVALID,
                "gate",
                Files.GATE.replace("SELECT ?focus", "SELECT ?o").replace("$focus ?p ?o", "$focus ?p ?o2"),
                0,
                "G-1: a LOCAL gate projects ?focus",
            ),
            (
                Problem.FUNCTION_REFUSED,
                "gate",
                Files.GATE.replace("FILTER(false)", "FILTER(RAND() > ?o)"),
                0,
                "gate uses functions outside the function matrix: RAND: not reproducible (its value differs between runs)",
            ),
            (
                Problem.FUNCTION_REFUSED,
                "query",
                Files.QUERY.replace("?s ?q ?who", "?s ?q ?who FILTER(RAND() > 0)"),
                0,
                "gate uses functions outside the function matrix: RAND: not reproducible (its value differs between runs)",
            ),
            (
                Problem.FUNCTION_REFUSED,
                "query",
                Files.QUERY.replace("?s ?q ?who", "?s ?q ?who FILTER(?s < NOW())"),
                0,
                "gate uses functions outside the function matrix: NOW: not reproducible (its value differs between runs)",
            ),
            (
                Problem.FOCUS_CLASS_MISMATCH,
                "gate",
                Files.GATE.replace("$focus", "?x").replace("?focus", "?x"),
                0,
                "@class local needs $focus in the query",
            ),
            (
                Problem.FOCUS_CLASS_MISMATCH,
                "gate",
                Files.GATE.replace("@class local", "@class global"),
                0,
                "@class global cannot use $focus (a $focus gate is local or path)",
            ),
            (
                Problem.FOCUS_CLASS_MISMATCH,
                "gate",
                Files.GATE.replace("@class local", "@class path").replace("$focus", "?x").replace("?focus", "?x"),
                0,
                "@class path needs $focus in the query",
            ),
            (
                Problem.VIEW_NOT_SELECT,
                "view",
                Files.VIEW.replace("SELECT ?a WHERE { ?s ?p ?a } ORDER BY ?a", "ASK { ?s ?p ?a }"),
                0,
                "a view is a SELECT query",
            ),
            (
                Problem.VIEW_NO_ORDER_BY,
                "view",
                Files.VIEW.replace(" ORDER BY ?a", ""),
                0,
                "a view needs an explicit ORDER BY (rendering must be deterministic)",
            ),
            (
                Problem.VIEW_NO_ORDER_BY,
                "view",
                Files.VIEW.replace(
                    "SELECT ?a WHERE { ?s ?p ?a } ORDER BY ?a",
                    "SELECT ?a WHERE { { SELECT ?a WHERE { ?s ?p ?a } ORDER BY ?a } }",
                ),
                0,
                "a view needs an explicit ORDER BY (rendering must be deterministic)",
            ),
            (
                Problem.VIEW_RESERVED_VARIABLE,
                "view",
                Files.VIEW.replace("?a", "?indent"),
                0,
                "the variable ?indent is reserved by the template ({{indent}}); rename it",
            ),
        ],
    )
    def test_one_error_per_mistake(
        self, tmp_path: Path, problem: Problem, kind: str, text: str, line: int, detail: str
    ) -> None:
        e = Files.refused(tmp_path, text, kind)
        path = tmp_path / f"{kind}s" / "x.sparql"
        assert (e.problem, e.path, e.line, e.detail) == (problem, path, line, detail)
        assert str(e) == (f"{path}:{line}: {problem.value}: {detail}" if line else f"{path}: {problem.value}: {detail}")


@pytest.mark.validation
class TestStages:
    """``# @stages`` fills ``GateDefinition.stages`` in ascending order; absent means every stage."""

    @staticmethod
    def gate(tmp_path: Path, stages: str) -> SparqlFile:
        return Files.read(tmp_path, Files.GATE.replace("# @code", f"# @stages {stages}\n# @code"))

    def test_absent_means_every_stage(self, tmp_path: Path) -> None:
        file = Files.read(tmp_path, Files.GATE)
        assert (file.stages, list(file.to_gate().stages)) == ((), [])

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("schema", [graph_enums_pb2.STAGE_SCHEMA]),
            ("edit", [graph_enums_pb2.STAGE_EDIT]),
            ("import", [graph_enums_pb2.STAGE_IMPORT]),
            ("audit", [graph_enums_pb2.STAGE_AUDIT]),
            ("edit audit", [graph_enums_pb2.STAGE_EDIT, graph_enums_pb2.STAGE_AUDIT]),
            ("audit   schema import edit", [1, 2, 3, 4]),
        ],
    )
    def test_each_value_and_several_values_are_sorted_ascending(
        self, tmp_path: Path, value: str, expected: list[int]
    ) -> None:
        assert list(self.gate(tmp_path, value).to_gate().stages) == expected

    @pytest.mark.parametrize(
        ("value", "problem", "detail"),
        [
            (
                "Edit",
                Problem.BAD_STAGE,
                "@stages 'Edit' is not a stage; expected one or more of schema, edit, import, audit",
            ),
            (
                "edit write",
                Problem.BAD_STAGE,
                "@stages 'write' is not a stage; expected one or more of schema, edit, import, audit",
            ),
            (
                "audit edit audit",
                Problem.DUPLICATE_STAGE,
                "@stages audit is repeated; give each of schema, edit, import, audit once",
            ),
        ],
    )
    def test_an_unknown_or_repeated_value_is_refused_with_the_allowed_ones(
        self, tmp_path: Path, value: str, problem: Problem, detail: str
    ) -> None:
        e = Files.refused(tmp_path, Files.GATE.replace("# @code", f"# @stages {value}\n# @code"), "gate")
        assert (e.problem, e.line, e.detail) == (problem, 6, detail)

    @pytest.mark.parametrize("kind", ["query", "view"])
    def test_a_query_or_a_view_cannot_carry_stages(self, tmp_path: Path, kind: str) -> None:
        text = (Files.QUERY if kind == "query" else Files.VIEW).replace("# @message", "# @stages edit\n# @message")
        e = Files.refused(tmp_path, text, kind)
        assert (e.problem, e.detail) == (Problem.TAG_NOT_ALLOWED, f"@stages is not allowed on a {kind}")

    def test_the_tag_is_given_once(self, tmp_path: Path) -> None:
        text = Files.GATE.replace("# @code", "# @stages edit\n# @stages audit\n# @code")
        assert Files.refused(tmp_path, text, "gate").problem == Problem.DUPLICATE_TAG
