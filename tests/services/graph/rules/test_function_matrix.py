"""The function matrix: one test per entry on pyoxigraph, and the registration refusals."""

from pathlib import Path

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules import FunctionMatrix, SparqlFunction

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Rows:
    """Runs a matrix row on pyoxigraph."""

    @staticmethod
    def store(entry: SparqlFunction) -> ox.Store:
        """A store holding the N-Triples data of the row."""
        store = ox.Store()
        if entry.data:
            store.extend(ox.parse(entry.data.encode(), format=ox.RdfFormat.N_TRIPLES))
        return store


@pytest.mark.contract
class TestMatrixRows:
    @pytest.mark.parametrize("entry", FunctionMatrix.entries(), ids=lambda e: f"{e.kind}:{e.name.rsplit('#', 1)[-1]}")
    def test_row_matches_pyoxigraph(self, entry: SparqlFunction) -> None:
        if entry.pyoxigraph:
            assert bool(Rows.store(entry).query(entry.ask)) is True
        else:
            with pytest.raises((SyntaxError, ValueError, RuntimeError)):
                Rows.store(entry).query(entry.ask)

    def test_names_are_unique(self) -> None:
        names = [(e.kind, e.name) for e in FunctionMatrix.entries()]
        assert len(names) == len(set(names))

    def test_covers_every_sparql_11_builtin_and_construct(self) -> None:
        wanted = [
            "BOUND",
            "IF",
            "COALESCE",
            "SAMETERM",
            "ISIRI",
            "ISURI",
            "ISBLANK",
            "ISLITERAL",
            "ISNUMERIC",
            "STR",
            "LANG",
            "DATATYPE",
            "IRI",
            "URI",
            "BNODE",
            "RAND",
            "ABS",
            "CEIL",
            "FLOOR",
            "ROUND",
            "CONCAT",
            "STRLEN",
            "UCASE",
            "LCASE",
            "ENCODE_FOR_URI",
            "CONTAINS",
            "STRSTARTS",
            "STRENDS",
            "STRBEFORE",
            "STRAFTER",
            "YEAR",
            "MONTH",
            "DAY",
            "HOURS",
            "MINUTES",
            "SECONDS",
            "TIMEZONE",
            "TZ",
            "NOW",
            "UUID",
            "STRUUID",
            "MD5",
            "SHA1",
            "SHA256",
            "SHA384",
            "SHA512",
            "STRLANG",
            "STRDT",
            "SUBSTR",
            "REPLACE",
            "REGEX",
            "LANGMATCHES",
            "COUNT",
            "SUM",
            "MIN",
            "MAX",
            "AVG",
            "SAMPLE",
            "GROUP_CONCAT",
        ]
        assert set(wanted) - {e.name for e in FunctionMatrix.entries()} == set()
        constructs = {e.name for e in FunctionMatrix.entries() if e.kind == "construct"}
        assert {
            "PATH /", "PATH |", "PATH ^", "PATH *", "PATH +", "PATH ?", "MINUS", "VALUES", "BIND", "SUBQUERY", "EXISTS",
            "NOT EXISTS", "GROUP BY HAVING",
        } - constructs == set()  # fmt: skip

    def test_random_functions_are_not_reproducible_and_now_is_since_it_reads_the_receipt(self) -> None:
        index = FunctionMatrix.by_call()
        assert {n: index[n].deterministic for n in ("RAND", "UUID", "STRUUID", "BNODE", "NOW", "STRLEN")} == {
            "RAND": False,
            "UUID": False,
            "STRUUID": False,
            "BNODE": False,
            "NOW": True,
            "STRLEN": True,
        }

    def test_documentation_is_in_sync(self) -> None:
        doc = Path(__file__).parents[4].joinpath("src/digitalkin/services/graph/rules/FUNCTION_MATRIX.md").read_text()
        assert FunctionMatrix.markdown() in doc


@pytest.mark.validation
class TestCheck:
    @pytest.mark.parametrize(
        ("query", "calls"),
        [
            (
                "SELECT ?s WHERE { ?s ?p ?o FILTER(STRLEN(STR(?o)) > 1 && REGEX(STR(?o), 'a', 'i')) }",
                ["STRLEN", "STR", "REGEX", "STR"],
            ),
            (
                "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> SELECT ?s WHERE { ?s ?p ?o FILTER(xsd:integer(STR(?o)) > 1) }",
                ["http://www.w3.org/2001/XMLSchema#integer", "STR"],
            ),
            ("SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o } GROUP BY ?s HAVING (COUNT(*) > 1)", ["COUNT", "COUNT"]),
            ('SELECT ?s WHERE { ?s ?p "NOW() and UUID()" } # RAND()', []),
            ("SELECT ?s WHERE { ?s <urn:p>+ ?o . FILTER NOT EXISTS { ?o <urn:q> ?x } } ORDER BY ASC(?s)", []),
            ("SELECT ?s WHERE { ?s <urn:rand> ?o . ?s <http://example.org/uuid> ?u }", []),
            ("SELECT ?s WHERE { ?s ?p ?o FILTER(lcase(str(?o)) = 'x') }", ["LCASE", "STR"]),
        ],
    )
    def test_accepted_queries_call_only_matrix_functions_and_strings_comments_iris_are_skipped(
        self, query: str, calls: list[str]
    ) -> None:
        assert FunctionMatrix.calls(query) == calls
        assert FunctionMatrix.check(query) is None

    @pytest.mark.parametrize(
        ("query", "problem"),
        [
            ("SELECT ?s WHERE { BIND(RAND() AS ?s) }", "RAND: not reproducible (its value differs between runs)"),
            ("SELECT ?s WHERE { BIND(UUID() AS ?s) }", "UUID: not reproducible (its value differs between runs)"),
            ("SELECT ?s WHERE { BIND(STRUUID() AS ?s) }", "STRUUID: not reproducible (its value differs between runs)"),
            ("SELECT ?s WHERE { BIND(bnode() AS ?s) }", "BNODE: not reproducible (its value differs between runs)"),
            (
                "SELECT ?s WHERE { ?s ?p ?o FILTER(LANGDIR(?o) = 'x') }",
                "LANGDIR: not guaranteed by the Oxigraph server",
            ),
            ("SELECT ?s WHERE { ?s ?p ?o FILTER(isTRIPLE(?o)) }", "ISTRIPLE: not guaranteed by the Oxigraph server"),
            (
                "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> SELECT ?s WHERE { ?s ?p ?o FILTER(xsd:date(?o) > ?o) }",
                "xsd:date: not guaranteed by the Oxigraph server",
            ),
            (
                "SELECT ?s WHERE { ?s ?p ?o FILTER(<urn:custom:fn>(?o)) }",
                "urn:custom:fn: not a SPARQL 1.1 function (unknown function)",
            ),
            (
                "SELECT ?s WHERE { ?s ?p ?o FILTER(MADE_UP(?o)) }",
                "MADE_UP: not a SPARQL 1.1 function (unknown function)",
            ),
        ],
    )
    def test_refuses_naming_the_function_and_why(self, query: str, problem: str) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            FunctionMatrix.check(query)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED,
            f"gate uses functions outside the function matrix: {problem}",
        )

    def test_now_is_accepted_in_a_gate_even_in_a_subquery(self) -> None:
        query = "SELECT ?s WHERE { { SELECT ?s WHERE { ?s <urn:expires> ?t FILTER(?t < NOW()) } } }"
        assert FunctionMatrix.calls(query) == ["NOW"]
        assert FunctionMatrix.check(query) is None

    def test_now_is_refused_where_there_is_no_receipt_time(self) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            FunctionMatrix.check("SELECT ?s WHERE { ?s <urn:expires> ?t FILTER(?t < NOW()) }", allow_now=False)
        assert info.value.message == (
            "gate uses functions outside the function matrix: NOW: not reproducible (its value differs between runs)"
        )

    def test_now_variable_is_an_ordinary_variable(self) -> None:
        query = "SELECT ?s ?now WHERE { ?s <urn:expires> ?t FILTER(?t < $now) }"
        assert FunctionMatrix.calls(query) == []
        assert FunctionMatrix.check(query, allow_now=False) is None

    def test_every_offender_is_listed_once_in_query_order(self) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            FunctionMatrix.check("SELECT ?s WHERE { BIND(UUID() AS ?a) BIND(RAND() AS ?b) BIND(rand() AS ?c) }")
        assert info.value.message == (
            "gate uses functions outside the function matrix: UUID: not reproducible (its value differs between runs); "
            "RAND: not reproducible (its value differs between runs)"
        )
