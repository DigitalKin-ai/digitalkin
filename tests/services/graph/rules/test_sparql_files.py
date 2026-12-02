"""``.sparql`` rule files: header format, one test per format error, and the messages built from a valid file."""

from pathlib import Path

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.services.graph.rules import Problem, SparqlFile, SparqlFileError, SparqlFileReader

GATE = """# @id G-1
# @version 2
# @kind gate
# @severity warn
# @class local
# @code SOME_CODE
# @message Says what it protects.
SELECT ?focus WHERE { GRAPH {{data}} { $focus ?p ?o . FILTER(false) } }
"""
QUERY = """# @id by-name
# @version 1
# @kind query
# @message Finds by name.
# @param name literal xsd:integer required
# @param who iri
SELECT ?s ?name ?who WHERE { ?s ?p ?name . ?s ?q ?who }
"""
VIEW = """# @id v1
# @version 1
# @kind view
# @message A view.
SELECT ?a WHERE { ?s ?p ?a } ORDER BY ?a
"""


class Files:
    """Writes a file in a folder named after its kind and reads it."""

    @staticmethod
    def read(tmp_path: Path, text: str, kind: str = "gate") -> SparqlFile:
        folder = tmp_path / f"{kind}s"
        folder.mkdir(exist_ok=True)
        path = folder / "x.sparql"
        path.write_text(text)
        return SparqlFileReader.read(path, kind)


class TestValidFiles:
    def test_gate_becomes_a_gate_definition(self, tmp_path) -> None:
        gate = Files.read(tmp_path, GATE).to_gate()
        assert gate.gate_id == "G-1"
        assert gate.version == "2"
        assert gate.pass_when == graph_enums_pb2.EMPTY
        assert gate.severity == graph_enums_pb2.WARNING
        assert gate.scope_class == graph_enums_pb2.LOCAL
        assert gate.description == "SOME_CODE: Says what it protects."
        assert gate.sparql.startswith("SELECT ?focus")
        assert "@id" not in gate.sparql

    def test_severity_and_class_default_to_refuse_and_local(self, tmp_path) -> None:
        gate = Files.read(tmp_path, GATE.replace("# @severity warn\n", "").replace("# @class local\n", "")).to_gate()
        assert (gate.severity, gate.scope_class) == (graph_enums_pb2.BLOCKING, graph_enums_pb2.LOCAL)

    def test_global_gate_and_limits(self, tmp_path) -> None:
        text = GATE.replace("local", "global").replace("$focus", "?x").replace("?focus", "?x")
        text = text.replace("# @message", "# @budget_ms 900\n# @max_rows 5\n# @message")
        gate = Files.read(tmp_path, text).to_gate()
        assert (gate.scope_class, gate.budget_ms, gate.max_rows) == (graph_enums_pb2.GLOBAL, 900, 5)

    def test_query_parameters(self, tmp_path) -> None:
        query = Files.read(tmp_path, QUERY, "query").to_query()
        name, who = query.parameters
        assert (name.name, name.kind, name.datatype, name.required) == (
            "name",
            graph_enums_pb2.PARAMETER_LITERAL,
            "http://www.w3.org/2001/XMLSchema#integer",
            True,
        )
        assert (who.kind, who.required, who.HasField("datatype")) == (graph_enums_pb2.PARAMETER_IRI, False, False)

    def test_iri_datatype_and_prose_header_line(self, tmp_path) -> None:
        text = QUERY.replace("xsd:integer", "<urn:dt>").replace("# @message", "# free prose\n# @message")
        assert Files.read(tmp_path, text, "query").params[0].datatype == "urn:dt"

    def test_view_collects_its_variables(self, tmp_path) -> None:
        assert Files.read(tmp_path, VIEW, "view").variables == ("a",)

    def test_order_by_inside_a_subquery_is_not_enough(self, tmp_path) -> None:
        text = VIEW.replace(
            "SELECT ?a WHERE { ?s ?p ?a } ORDER BY ?a",
            "SELECT ?a WHERE { { SELECT ?a WHERE { ?s ?p ?a } ORDER BY ?a } }",
        )
        with pytest.raises(SparqlFileError) as e:
            Files.read(tmp_path, text, "view")
        assert e.value.problem is Problem.VIEW_NO_ORDER_BY


class TestFormatErrors:
    """One case per format mistake: the problem, the line it points at and a message that says what to do."""

    @pytest.mark.parametrize(
        ("problem", "kind", "text", "line", "words"),
        [
            (Problem.NO_HEADER, "gate", "SELECT ?focus WHERE { $focus ?p ?o }", 1, "no header"),
            (Problem.UNKNOWN_TAG, "gate", GATE.replace("@code", "@codes"), 6, "unknown tag @codes"),
            (
                Problem.DUPLICATE_TAG,
                "gate",
                GATE.replace("# @kind gate", "# @kind gate\n# @kind gate"),
                4,
                "given twice",
            ),
            (Problem.MISSING_TAG, "gate", GATE.replace("# @version 2\n", ""), 1, "missing required tag @version"),
            (Problem.MISSING_TAG, "gate", GATE.replace("# @code SOME_CODE\n", ""), 1, "@code"),
            (Problem.EMPTY_TAG, "gate", GATE.replace("@message Says what it protects.", "@message"), 7, "no value"),
            (Problem.TAG_AFTER_HEADER, "gate", GATE + "# @id again\n", 9, "after the header"),
            (
                Problem.TAG_NOT_ALLOWED,
                "query",
                QUERY.replace("# @message", "# @severity warn\n# @message"),
                4,
                "not allowed on a query",
            ),
            (
                Problem.TAG_NOT_ALLOWED,
                "gate",
                GATE.replace("# @message", "# @param p iri\n# @message"),
                7,
                "not allowed on a gate",
            ),
            (
                Problem.TAG_NOT_ALLOWED,
                "query",
                QUERY.replace("# @message", "# @max_rows 5\n# @message"),
                4,
                "@max_rows",
            ),
            (Problem.BAD_ID, "gate", GATE.replace("G-1", "lower"), 1, "does not match"),
            (Problem.BAD_ID, "query", QUERY.replace("by-name", "1bad"), 1, "does not match"),
            (Problem.BAD_KIND, "gate", GATE.replace("@kind gate", "@kind rule"), 3, "expected gate, query or view"),
            (Problem.KIND_FOLDER_MISMATCH, "query", GATE, 3, "@kind gate in the querys folder"),
            (Problem.BAD_SEVERITY, "gate", GATE.replace("warn", "block"), 4, "refuse or warn"),
            (Problem.BAD_CLASS, "gate", GATE.replace("@class local", "@class wide"), 5, "local or path or global"),
            (Problem.BAD_CODE, "gate", GATE.replace("SOME_CODE", "some code"), 6, "UPPER_SNAKE_CASE"),
            (
                Problem.BAD_NUMBER,
                "gate",
                GATE.replace("# @message", "# @budget_ms 0\n# @message"),
                7,
                "integer from 1 to 30000",
            ),
            (Problem.BAD_NUMBER, "gate", GATE.replace("# @message", "# @max_rows 51\n# @message"), 7, "1 to 50"),
            (
                Problem.BAD_PARAM,
                "query",
                QUERY.replace("name literal xsd:integer", "name"),
                5,
                "expected '@param name kind",
            ),
            (Problem.BAD_PARAM, "query", QUERY.replace("name literal", "name text"), 5, "iri, literal or term"),
            (Problem.BAD_PARAM, "query", QUERY.replace("who iri", "who iri xsd:string"), 6, "only for a literal"),
            (Problem.BAD_PARAM, "query", QUERY.replace("xsd:integer", "integer"), 5, "xsd:name or <iri>"),
            (Problem.DUPLICATE_PARAM, "query", QUERY.replace("# @param who iri", "# @param name iri"), 6, "repeated"),
            (
                Problem.PARAM_NOT_IN_QUERY,
                "query",
                QUERY.replace("?s ?q ?who }", "?s ?q ?other }").replace(" ?who WHERE", " ?other WHERE"),
                0,
                "@param who is not a variable",
            ),
            (
                Problem.PARAM_NOT_PROJECTED,
                "query",
                QUERY.replace("?s ?name ?who WHERE", "?s ?name WHERE"),
                0,
                "SELECT projection",
            ),
            (Problem.EMPTY_QUERY, "query", "\n".join(QUERY.splitlines()[:5]), 6, "no query"),
            (Problem.TOO_LARGE, "query", QUERY.replace("SELECT", "SELECT " + "?s " * 8000 + "#", 1), 0, "16 KiB"),
            (Problem.SPARQL_INVALID, "query", QUERY.replace("WHERE", "WHEREVER"), 0, ""),
            (Problem.SPARQL_INVALID, "gate", GATE.replace("SELECT ?focus", "ASK"), 0, "pass_when"),
            (Problem.FUNCTION_REFUSED, "gate", GATE.replace("FILTER(false)", "FILTER(RAND() > ?o)"), 0, "RAND"),
            (
                Problem.FUNCTION_REFUSED,
                "query",
                QUERY.replace("?s ?q ?who", "?s ?q ?who FILTER(RAND() > 0)"),
                0,
                "RAND",
            ),
            (Problem.FUNCTION_REFUSED, "query", QUERY.replace("?s ?q ?who", "?s ?q ?who FILTER(?s < NOW())"), 0, "NOW"),
            (
                Problem.FOCUS_CLASS_MISMATCH,
                "gate",
                GATE.replace("$focus", "?x").replace("?focus", "?x"),
                0,
                "needs $focus",
            ),
            (Problem.FOCUS_CLASS_MISMATCH, "gate", GATE.replace("@class local", "@class global"), 0, "cannot use $focus"),
            (
                Problem.FOCUS_CLASS_MISMATCH,
                "gate",
                GATE.replace("@class local", "@class path").replace("$focus", "?x").replace("?focus", "?x"),
                0,
                "needs $focus",
            ),
            (
                Problem.VIEW_NOT_SELECT,
                "view",
                VIEW.replace("SELECT ?a WHERE { ?s ?p ?a } ORDER BY ?a", "ASK { ?s ?p ?a }"),
                0,
                "SELECT",
            ),
            (Problem.VIEW_NO_ORDER_BY, "view", VIEW.replace(" ORDER BY ?a", ""), 0, "ORDER BY"),
            (Problem.VIEW_RESERVED_VARIABLE, "view", VIEW.replace("?a", "?indent"), 0, "reserved"),
        ],
    )
    def test_one_error_per_mistake(self, tmp_path, problem, kind, text, line, words) -> None:
        with pytest.raises(SparqlFileError) as e:
            Files.read(tmp_path, text, kind)
        assert e.value.problem is problem
        assert e.value.line == line
        assert words in e.value.detail
        assert problem.value in str(e.value)
        assert "x.sparql" in str(e.value)
