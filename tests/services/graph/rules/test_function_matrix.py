"""The function matrix: one test per entry on pyoxigraph, and the registration refusals."""

from pathlib import Path

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules import FunctionMatrix, SparqlFunction


def store_of(entry: SparqlFunction) -> ox.Store:
    store = ox.Store()
    if entry.data:
        store.extend(ox.parse(entry.data.encode(), format=ox.RdfFormat.N_TRIPLES))
    return store


class TestMatrixRows:
    @pytest.mark.parametrize("entry", FunctionMatrix.entries(), ids=lambda e: f"{e.kind}:{e.name.rsplit('#', 1)[-1]}")
    def test_row_matches_pyoxigraph(self, entry: SparqlFunction) -> None:
        if entry.pyoxigraph:
            assert bool(store_of(entry).query(entry.ask)) is True
        else:
            with pytest.raises((SyntaxError, ValueError, RuntimeError)):
                store_of(entry).query(entry.ask)

    def test_names_are_unique(self) -> None:
        names = [(e.kind, e.name) for e in FunctionMatrix.entries()]
        assert len(names) == len(set(names))

    def test_covers_every_sparql_11_builtin(self) -> None:
        wanted = (
            "BOUND IF COALESCE SAMETERM ISIRI ISURI ISBLANK ISLITERAL ISNUMERIC STR LANG DATATYPE IRI URI BNODE RAND ABS "
            "CEIL FLOOR ROUND CONCAT STRLEN UCASE LCASE ENCODE_FOR_URI CONTAINS STRSTARTS STRENDS STRBEFORE STRAFTER YEAR "
            "MONTH DAY HOURS MINUTES SECONDS TIMEZONE TZ NOW UUID STRUUID MD5 SHA1 SHA256 SHA384 SHA512 STRLANG STRDT "
            "SUBSTR REPLACE REGEX LANGMATCHES COUNT SUM MIN MAX AVG SAMPLE GROUP_CONCAT"
        ).split()
        assert set(wanted) <= {e.name for e in FunctionMatrix.entries()}
        constructs = {e.name for e in FunctionMatrix.entries() if e.kind == "construct"}
        assert {"PATH /", "PATH |", "PATH ^", "PATH *", "PATH +", "PATH ?", "MINUS", "VALUES", "BIND", "SUBQUERY", "EXISTS", "NOT EXISTS", "GROUP BY HAVING"} <= constructs

    def test_documentation_is_in_sync(self) -> None:
        doc = Path(__file__).parents[4].joinpath("src/digitalkin/services/graph/rules/FUNCTION_MATRIX.md").read_text()
        assert FunctionMatrix.markdown() in doc


class TestCheck:
    @pytest.mark.parametrize(
        "query",
        [
            "SELECT ?s WHERE { ?s ?p ?o FILTER(STRLEN(STR(?o)) > 1 && REGEX(STR(?o), 'a', 'i')) }",
            "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> SELECT ?s WHERE { ?s ?p ?o FILTER(xsd:integer(STR(?o)) > 1) }",
            "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?s HAVING (COUNT(*) > 1)",
            'SELECT ?s WHERE { ?s ?p "NOW() and UUID()" } # RAND()',
            "SELECT ?s WHERE { ?s <urn:p>+ ?o . FILTER NOT EXISTS { ?o <urn:q> ?x } } ORDER BY ASC(?s)",
        ],
    )
    def test_accepts(self, query: str) -> None:
        FunctionMatrix.check(query)

    @pytest.mark.parametrize(
        ("query", "named"),
        [
            ("SELECT ?s WHERE { BIND(RAND() AS ?s) }", "RAND"),
            ("SELECT ?s WHERE { BIND(UUID() AS ?s) }", "UUID"),
            ("SELECT ?s WHERE { BIND(STRUUID() AS ?s) }", "STRUUID"),
            ("SELECT ?s WHERE { BIND(BNODE() AS ?s) }", "BNODE"),
            ("SELECT ?s WHERE { ?s ?p ?o FILTER(LANGDIR(?o) = 'x') }", "LANGDIR"),
            ("SELECT ?s WHERE { ?s ?p ?o FILTER(isTRIPLE(?o)) }", "ISTRIPLE"),
            ("PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> SELECT ?s WHERE { ?s ?p ?o FILTER(xsd:date(?o) > ?o) }", "xsd:date"),
            ("SELECT ?s WHERE { ?s ?p ?o FILTER(<urn:custom:fn>(?o)) }", "urn:custom:fn"),
            ("SELECT ?s WHERE { ?s ?p ?o FILTER(MADE_UP(?o)) }", "MADE_UP"),
        ],
    )
    def test_refuses_with_reason(self, query: str, named: str) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            FunctionMatrix.check(query)
        assert info.value.reason == graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED
        assert named in info.value.message

    def test_now_is_accepted_in_a_gate_even_in_a_subquery(self) -> None:
        FunctionMatrix.check("SELECT ?s WHERE { { SELECT ?s WHERE { ?s <urn:expires> ?t FILTER(?t < NOW()) } } }")

    def test_now_is_refused_where_there_is_no_receipt_time(self) -> None:
        with pytest.raises(DefinitionInvalidError, match="NOW"):
            FunctionMatrix.check("SELECT ?s WHERE { ?s <urn:expires> ?t FILTER(?t < NOW()) }", allow_now=False)

    def test_now_variable_is_an_ordinary_variable(self) -> None:
        FunctionMatrix.check("SELECT ?s ?now WHERE { ?s <urn:expires> ?t FILTER(?t < $now) }")

    def test_all_offenders_are_listed(self) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            FunctionMatrix.check("SELECT ?s WHERE { BIND(UUID() AS ?a) BIND(RAND() AS ?b) }")
        assert "UUID" in info.value.message and "RAND" in info.value.message
