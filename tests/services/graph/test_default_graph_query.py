"""DefaultGraph reads and transfers: Query over named graphs and GraphFilter, caps, paging, named queries, import/export."""

import gzip
import hashlib
import json
import logging
from collections.abc import AsyncIterator
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.graph.v1.graph_enums_pb2 import ORGANIZATIONS, USERS
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import (
    DatasetTooLargeError,
    GateViolationError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphPermissionError,
    GraphStrategy,
    GraphUnsupportedError,
    IdempotencyKeyReusedError,
    QueryRefusedError,
    RdfDocumentError,
    VersionConflictError,
)
from digitalkin.services.graph.embedded.limits import EmbeddedLimits

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Reads:
    """Query helpers shared by the classes of this file."""

    ALL: ClassVar[str] = "SELECT ?s ?o WHERE { ?s ?p ?o } ORDER BY ?s ?o"
    XSD_INTEGER: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#integer"
    TTL: ClassVar[bytes] = b'@prefix ex: <http://example.org/> .\nex:a ex:p "1" , "2" .\nex:b ex:p ex:a .\n'

    @staticmethod
    async def seed(g: GraphStrategy, graph_id: str = "g", scope: int = USERS, *triples: tuple[str, str, Any]) -> None:
        """Create a graph holding ``triples``."""
        await g.apply_patch(Build.patch(graph_id, scope, *triples, create_if_missing=True))

    @staticmethod
    async def run(g: GraphStrategy, **kw: Any) -> list[graph_dto_pb2.QueryResponse]:
        """Run a query and drain its frames."""
        return await Build.frames(g.query(graph_dto_pb2.QueryRequest(**kw)))

    @staticmethod
    def readable(*scopes: int, **kw: Any) -> graph_dto_pb2.GraphFilter:
        """A GraphFilter over ``scopes`` (USERS and ORGANIZATIONS when none)."""
        return graph_dto_pb2.GraphFilter(scopes=scopes or [USERS, ORGANIZATIONS], **kw)

    @staticmethod
    def limits(**kw: int) -> graph_messages_pb2.GraphLimits:
        """The default limits with ``kw`` replaced."""
        out = EmbeddedLimits().graph_limits()
        out.MergeFrom(graph_messages_pb2.GraphLimits(**kw))
        return out

    @staticmethod
    def header(**kw: Any) -> graph_dto_pb2.ImportHeader:
        """An ImportHeader: MERGE of Turtle into ``g``, created OPEN when missing."""
        kw.setdefault("mode", graph_enums_pb2.MERGE)
        kw.setdefault("format", graph_enums_pb2.TURTLE)
        kw.setdefault("create_if_missing", True)
        if kw["create_if_missing"]:
            kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
        return graph_dto_pb2.ImportHeader(ref=Build.ref(kw.pop("graph_id", "g")), **kw)

    @staticmethod
    async def export(
        g: GraphStrategy, graph_id: str = "g", **kw: Any
    ) -> tuple[graph_dto_pb2.ExportHeader, bytes, graph_dto_pb2.ExportTrailer]:
        """Export a graph: its header, the joined chunks and its trailer."""
        fs = await Build.frames(g.export_graph(graph_dto_pb2.ExportRequest(ref=Build.ref(graph_id), **kw)))
        return fs[0].header, b"".join(f.chunk.data for f in fs if f.WhichOneof("frame") == "chunk"), fs[-1].trailer


@pytest.mark.contract
class TestQuery:
    """Query over named graphs: frames, forms, encodings, bindings and the closed dataset."""

    async def test_a_select_streams_header_solutions_trailer(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        await Reads.seed(alice, "b", USERS, ("s2", "p", 2))
        fs = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("b", "a"))
        assert [f.WhichOneof("frame") for f in fs] == ["header", "solutions", "trailer"]
        header = Build.valid(fs[0].header)
        assert (header.form, list(header.variables), header.ontology_included) == (
            graph_enums_pb2.SELECT,
            ["s", "o"],
            False,
        )
        assert [(r.ref.graph_id, r.version, r.past_version, r.responsible_user_id) for r in header.graphs_read] == [
            ("b", 1, False, "users:alice"),
            ("a", 1, False, "users:alice"),
        ]
        assert [r.graph_iri for r in header.graphs_read] == ["urn:dk:" + r.graph_uid for r in header.graphs_read]
        assert Build.rows(fs) == [[EX + "s1", EX + "1"], [EX + "s2", "2"]]
        (row,) = [r for r in fs[1].solutions.rows if r.values[1].HasField("literal")]
        assert (row.values[1].literal.lexical, row.values[1].literal.datatype) == ("2", Reads.XSD_INTEGER)
        trailer = fs[2].trailer
        assert (trailer.row_count, trailer.truncated, trailer.truncated_by, trailer.next_page_token) == (
            2,
            False,
            graph_enums_pb2.NOT_TRUNCATED,
            "",
        )

    async def test_the_graph_iri_tells_which_graph_a_row_comes_from(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        await Reads.seed(alice, "b", USERS, ("s2", "p", "2"))
        fs = await Reads.run(
            alice, sparql="SELECT ?g ?s WHERE { GRAPH ?g { ?s ?p ?o } } ORDER BY ?s", graphs=Build.named("a", "b")
        )
        by_iri = {r.graph_iri: r.ref.graph_id for r in fs[0].header.graphs_read}
        assert [(by_iri[g], s) for g, s in Build.rows(fs)] == [("a", EX + "s1"), ("b", EX + "s2")]

    async def test_the_dataset_is_the_named_graphs_only(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        await Reads.seed(alice, "b", USERS, ("s2", "p", "2"))
        fs = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("b"))
        assert (Build.rows(fs), [r.ref.graph_id for r in fs[0].header.graphs_read]) == ([[EX + "s2", EX + "2"]], ["b"])

    async def test_ask_and_construct_forms(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "x"), ("s1", "n", 7))
        ask = await Reads.run(alice, sparql="ASK { ?s <http://example.org/n> 7 }", graphs=Build.named("a"))
        assert [f.WhichOneof("frame") for f in ask] == ["header", "boolean", "trailer"]
        assert (ask[0].header.form, list(ask[0].header.variables), ask[1].boolean) == (graph_enums_pb2.ASK, [], True)
        no = await Reads.run(alice, sparql="ASK { ?s <http://example.org/n> 8 }", graphs=Build.named("a"))
        assert no[1].boolean is False
        construct = await Reads.run(
            alice,
            sparql="CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }",
            graphs=Build.named("a"),
            construct_format=graph_enums_pb2.N_TRIPLES,
        )
        assert construct[0].header.form == graph_enums_pb2.CONSTRUCT
        assert sorted(construct[1].chunk.data.decode().splitlines()) == [
            f'<{EX}s1> <{EX}n> "7"^^<{Reads.XSD_INTEGER}> .',
            f"<{EX}s1> <{EX}p> <{EX}x> .",
        ]

    async def test_json_and_tsv_result_documents(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "x"), ("s1", "n", 7))
        sparql = "SELECT ?s ?o WHERE { ?s ?p ?o } ORDER BY ?o"
        js = await Reads.run(alice, sparql=sparql, graphs=Build.named("a"), encoding=graph_enums_pb2.SPARQL_JSON)
        assert json.loads(js[1].chunk.data) == {
            "head": {"vars": ["s", "o"]},
            "results": {
                "bindings": [
                    {"s": {"type": "uri", "value": EX + "s1"}, "o": {"type": "uri", "value": EX + "x"}},
                    {
                        "s": {"type": "uri", "value": EX + "s1"},
                        "o": {"type": "literal", "value": "7", "datatype": Reads.XSD_INTEGER},
                    },
                ]
            },
        }
        tsv = await Reads.run(alice, sparql=sparql, graphs=Build.named("a"), encoding=graph_enums_pb2.SPARQL_TSV)
        assert tsv[1].chunk.data.decode() == f"?s\t?o\n<{EX}s1>\t<{EX}x>\n<{EX}s1>\t7\n"

    async def test_result_documents_are_written_as_the_service_writes_them(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "x"))
        sparql = (
            'SELECT ?a ?b ?c ?d ?e ?f WHERE { BIND("x" AS ?a) BIND("y"@en AS ?b) BIND(-12 AS ?c) BIND(1.5 AS ?d) '
            'BIND(true AS ?e) BIND("2026-01-01"^^<http://www.w3.org/2001/XMLSchema#date> AS ?f) }'
        )
        tsv = await Reads.run(alice, sparql=sparql, graphs=Build.named("a"), encoding=graph_enums_pb2.SPARQL_TSV)
        assert tsv[1].chunk.data.decode().splitlines()[1] == (
            '"x"\t"y"@en\t-12\t1.5\ttrue\t"2026-01-01"^^<http://www.w3.org/2001/XMLSchema#date>'
        )
        js = await Reads.run(alice, sparql=sparql, graphs=Build.named("a"), encoding=graph_enums_pb2.SPARQL_JSON)
        assert (
            js[1]
            .chunk.data.decode()
            .startswith(
                '{"head":{"vars":["a","b","c","d","e","f"]},"results":{"bindings":[{"a":{"type":"literal","value":"x"},'
                '"b":{"type":"literal","value":"y","xml:lang":"en"},'
            )
        )

    async def test_bindings_are_bound_never_interpolated(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"), ("s2", "p", "2"))
        sparql = "SELECT ?s ?o WHERE { ?s ?p ?o }"
        ok = graph_messages_pb2.Binding(name="s", value=Build.term("s2"))
        assert Build.rows(await Reads.run(alice, sparql=sparql, graphs=Build.named("a"), bindings=[ok])) == [
            [EX + "s2", EX + "2"]
        ]
        evil = graph_messages_pb2.Binding(name="s", value=Build.literal('x" } UNION { ?s ?p ?o'))
        assert Build.rows(await Reads.run(alice, sparql=sparql, graphs=Build.named("a"), bindings=[evil])) == []

    async def test_check_only_describes_without_running(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        fs = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a"), check_only=True)
        assert [f.WhichOneof("frame") for f in fs] == ["header", "trailer"]
        assert (list(fs[0].header.variables), fs[1].trailer.row_count) == (["s", "o"], 0)

    async def test_a_syntax_error_is_query_syntax(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(QueryRefusedError) as e:
            await Reads.run(alice, sparql="SELEC * WHERE", graphs=Build.named("a"))
        assert e.value.reason_name == "QUERY_SYNTAX"

    async def test_an_unknown_graph_is_not_found(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(GraphNotFoundError) as e:
            await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a", "nope"))
        assert (e.value.reason_name, e.value.ref) == ("GRAPH_NOT_FOUND", Build.ref("nope"))

    async def test_the_ontology_joins_the_dataset_on_request(self, alice) -> None:
        sha = await Build.pin(alice)
        await Build.create(alice, "a", schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        classes = "SELECT ?c WHERE { ?c a <http://www.w3.org/2002/07/owl#Class> }"
        fs = await Reads.run(alice, sparql=classes, graphs=Build.named("a"), include_ontology=True)
        assert (fs[0].header.ontology_included, Build.rows(fs)) == (True, [[EX + "Thing"]])
        bare = await Reads.run(alice, sparql=classes, graphs=Build.named("a"))
        assert (bare[0].header.ontology_included, Build.rows(bare)) == (False, [])

    async def test_non_ascii_literals_match_and_return_verbatim(self, alice) -> None:
        await Build.create(alice, "a")
        await alice.apply_patch(
            Build.ops(
                "a", graph_messages_pb2.PatchOperation(add=Build.triple("s", "name", Build.literal("Ærø 東京 ✓")))
            )
        )
        fs = await Reads.run(alice, sparql='SELECT ?s WHERE { ?s ?p "Ærø 東京 ✓" }', graphs=Build.named("a"))
        assert Build.rows(fs) == [[EX + "s"]]


@pytest.mark.security
class TestSparqlGuard:
    """A query reads its dataset only: FROM, SERVICE and update verbs are refused, keywords in data are fine."""

    @pytest.mark.parametrize(
        ("sparql", "keyword"),
        [
            ("SELECT * FROM <urn:x> WHERE { ?s ?p ?o }", "FROM"),
            ("SELECT * FROM NAMED <urn:x> WHERE { GRAPH ?g { ?s ?p ?o } }", "FROM"),
            ("SELECT * WHERE { SERVICE <http://x/> { ?s ?p ?o } }", "SERVICE"),
            (f"INSERT DATA {{ <{EX}a> <{EX}p> 1 }}", "INSERT"),
            ("LOAD <http://x/>", "LOAD"),
            ("select * where { service <http://x/> { ?s ?p ?o } }", "SERVICE"),
        ],
        ids=["from", "from-named", "service", "insert", "load", "lowercase"],
    )
    async def test_a_query_leaving_its_dataset_is_rejected(self, alice, sparql, keyword) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(QueryRefusedError) as e:
            await Reads.run(alice, sparql=sparql, graphs=Build.named("a"))
        assert (e.value.reason_name, e.value.message) == (
            "QUERY_REJECTED",
            f"{keyword} is not allowed: the dataset is closed and queries are read-only",
        )

    async def test_service_and_load_refusals_are_logged(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        for sparql in ("SELECT * WHERE { SERVICE <http://x/> { ?s ?p ?o } }", "LOAD <http://x/>"):
            with pytest.raises(QueryRefusedError) as e:
                await Reads.run(alice, sparql=sparql, graphs=Build.named("a"))
            assert e.value.reason_name == "QUERY_REJECTED"
        assert Build.logged(caplog, "GRAPH-SPARQL-GUARD") == [
            "[VALIDATE GRAPH-SPARQL-GUARD] query refused: SERVICE",
            "[VALIDATE GRAPH-SPARQL-GUARD] query refused: LOAD",
        ]

    async def test_a_keyword_hidden_after_a_carriage_return_is_still_refused(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(QueryRefusedError) as e:
            await Reads.run(
                alice, sparql="SELECT * WHERE { # comment\rSERVICE <http://x/> { ?s ?p ?o } }", graphs=Build.named("a")
            )
        assert e.value.reason_name == "QUERY_REJECTED"
        assert Build.logged(caplog, "GRAPH-SPARQL-GUARD") == [
            "[VALIDATE GRAPH-SPARQL-GUARD] query line terminators normalized before the guard",
            "[VALIDATE GRAPH-SPARQL-GUARD] query refused: SERVICE",
        ]

    async def test_keywords_inside_strings_iris_and_comments_are_data(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "from", '"SERVICE INSERT"'))
        sparql = f'SELECT ?s WHERE {{ ?s <{EX}from> "SERVICE INSERT" }} # FROM <urn:x>'  # ruff: ignore[hardcoded-sql-expression]
        assert Build.rows(await Reads.run(alice, sparql=sparql, graphs=Build.named("a"))) == [[EX + "s1"]]


@pytest.mark.validation
class TestQueryRequestRules:
    """The proto rules of QueryRequest: a dataset, at least one scope, a bounded SPARQL text."""

    async def test_a_filter_needs_a_scope(self, alice) -> None:
        with pytest.raises(GraphInvalidRequestError) as e:
            await Reads.run(alice, sparql=Reads.ALL, readable=graph_dto_pb2.GraphFilter())
        assert str(e.value) == "invalid QueryRequest: readable.scopes: must contain at least 1 item(s)"

    async def test_the_sparql_text_holds_16384_characters(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        base = "SELECT ?s WHERE { ?s ?p ?o } #"
        longest = base + "é" * (16384 - len(base))
        assert Build.rows(await Reads.run(alice, sparql=longest, graphs=Build.named("a"))) == [[EX + "s1"]]
        with pytest.raises(GraphInvalidRequestError) as e:
            await Reads.run(alice, sparql=longest + "é", graphs=Build.named("a"))
        assert str(e.value) == "invalid QueryRequest: sparql: must be at most 16384 characters"

    async def test_at_version_zero_is_refused(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(GraphInvalidRequestError) as e:
            await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a", at=0))
        assert str(e.value) == "invalid QueryRequest: graphs.graphs.at_version: must be greater than or equal to 1"

    async def test_a_named_query_parameter_is_given_once(self, alice) -> None:
        twice = [graph_messages_pb2.Binding(name="s", value=Build.term(v)) for v in ("s1", "s2")]
        with pytest.raises(GraphInvalidRequestError) as e:
            await Build.frames(
                alice.run_named_query(
                    graph_dto_pb2.RunNamedQueryRequest(
                        query_set_sha256="0" * 64, query_id="q", graphs=Build.named("a"), parameters=twice
                    )
                )
            )
        assert str(e.value) == (
            "invalid RunNamedQueryRequest: run_named_query.unique_parameters: each parameter name must be unique"
        )


@pytest.mark.lifecycle
class TestAtVersion:
    """at_version reads a past version inside the retention window."""

    async def test_a_past_version_is_read_and_flagged(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        await alice.apply_patch(Build.patch("a", USERS, ("s2", "p", "2")))
        old = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a", at=1))
        assert Build.rows(old) == [[EX + "s1", EX + "1"]]
        read = old[0].header.graphs_read[0]
        assert (read.version, read.past_version) == (1, True)
        head = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a", at=2))
        assert (head[0].header.graphs_read[0].past_version, Build.rows(head)) == (
            False,
            [[EX + "s1", EX + "1"], [EX + "s2", EX + "2"]],
        )

    async def test_a_version_older_than_versions_retained_is_still_read(self, db) -> None:
        g = make(db, limits=Reads.limits(versions_retained=2))
        for value in ("1", "2", "3"):
            await g.apply_patch(Build.patch("a", USERS, ("s", "p", value), create_if_missing=True))
        oldest = await Reads.run(g, sparql=Reads.ALL, graphs=Build.named("a", at=1))
        assert Build.rows(oldest) == [[EX + "s", EX + "1"]]

    async def test_a_version_not_reached_yet_conflicts(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(VersionConflictError) as e:
            await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a", at=2))
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 2, 1)
        assert Build.logged(caplog, "GRAPH-VERSION-AHEAD-CONFLICT") == [
            "[VALIDATE GRAPH-VERSION-AHEAD-CONFLICT] version 2 asked, head is 1"
        ]

    async def test_a_named_query_at_a_version_not_reached_yet_conflicts(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        registered = await alice.register_queries(
            graph_dto_pb2.RegisterQueriesRequest(
                queries=[graph_messages_pb2.NamedQuery(query_id="q", sparql="SELECT ?s ?o WHERE { ?s ?p ?o }")]
            )
        )
        with pytest.raises(VersionConflictError) as e:
            await Build.frames(
                alice.run_named_query(
                    graph_dto_pb2.RunNamedQueryRequest(
                        query_set_sha256=registered.query_set_sha256, query_id="q", graphs=Build.named("a", at=5)
                    )
                )
            )
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 5, 1)

    async def test_an_export_at_a_version_not_reached_yet_conflicts(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(VersionConflictError) as e:
            await Reads.export(alice, "a", version=3, format=graph_enums_pb2.N_TRIPLES)
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 3, 1)

    async def test_a_diff_to_a_version_not_reached_yet_conflicts(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(VersionConflictError) as e:
            await Build.frames(
                alice.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=Build.ref("a"), from_version=1, to_version=4))
            )
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 4, 1)

    async def test_a_restore_to_a_version_not_reached_yet_conflicts(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(VersionConflictError) as e:
            await alice.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=Build.ref("a"), target_version=2, expected_version=1)
            )
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 2, 1)


@pytest.mark.security
class TestGraphFilter:
    """GraphFilter reads every graph the caller can read in its scopes, the same set ListGraphs shows."""

    async def test_reads_every_readable_graph_of_the_scopes(self, alice, bob) -> None:
        await Reads.seed(alice, "mine", USERS, ("s1", "p", "1"))
        await Reads.seed(alice, "org", ORGANIZATIONS, ("s2", "p", "2"))
        await Reads.seed(bob, "bobs", USERS, ("s3", "p", "3"))
        fs = await Reads.run(alice, sparql=Reads.ALL, readable=Reads.readable())
        assert Build.rows(fs) == [[EX + "s1", EX + "1"], [EX + "s2", EX + "2"]]
        assert sorted(r.ref.graph_id for r in fs[0].header.graphs_read) == ["mine", "org"]
        only_org = await Reads.run(alice, sparql=Reads.ALL, readable=Reads.readable(ORGANIZATIONS))
        assert Build.rows(only_org) == [[EX + "s2", EX + "2"]]

    async def test_another_users_internal_graph_is_read_a_private_one_never(self, alice, bob, mallory) -> None:
        await Build.create(alice, "open", visibility=common_enums_pb2.INTERNAL)
        await alice.apply_patch(Build.patch("open", USERS, ("s1", "p", "1")))
        await Reads.seed(alice, "secret", USERS, ("s9", "p", "9"))
        fs = await Reads.run(bob, sparql=Reads.ALL, readable=Reads.readable(USERS))
        assert Build.rows(fs) == [[EX + "s1", EX + "1"]]
        assert [(r.ref.graph_id, r.responsible_user_id) for r in fs[0].header.graphs_read] == [("open", "users:alice")]
        outside = await Reads.run(mallory, sparql=Reads.ALL, readable=Reads.readable(USERS))
        assert (Build.rows(outside), list(outside[0].header.graphs_read)) == ([], [])

    async def test_uids_prefix_and_responsible_narrow_the_filter(self, alice) -> None:
        await Reads.seed(alice, "keep-1", USERS, ("s1", "p", "1"))
        await Reads.seed(alice, "keep-2", USERS, ("s2", "p", "2"))
        await Reads.seed(alice, "other", USERS, ("s3", "p", "3"))
        by_prefix = await Reads.run(alice, sparql=Reads.ALL, readable=Reads.readable(USERS, graph_id_prefix="keep-"))
        assert Build.rows(by_prefix) == [[EX + "s1", EX + "1"], [EX + "s2", EX + "2"]]
        uid = (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest(graph_id_prefix="other"))).graphs[0].graph_uid
        by_uid = await Reads.run(alice, sparql=Reads.ALL, readable=Reads.readable(USERS, graph_uids=[uid]))
        assert Build.rows(by_uid) == [[EX + "s3", EX + "3"]]
        nobody = await Reads.run(
            alice, sparql=Reads.ALL, readable=Reads.readable(USERS, responsible_user_ids=["users:nobody"])
        )
        assert Build.rows(nobody) == []

    async def test_the_graph_map_and_the_filter_select_the_same_graphs(self, alice, bob) -> None:
        await Build.create(alice, "open", visibility=common_enums_pb2.INTERNAL)
        await Reads.seed(alice, "secret", USERS, ("s9", "p", "9"))
        await Reads.seed(bob, "own", USERS, ("s8", "p", "8"))
        listed = sorted(
            (g.ref.graph_id, g.graph_uid)
            for g in (await bob.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[USERS]))).graphs
        )
        fs = await Reads.run(bob, sparql=Reads.ALL, readable=Reads.readable(USERS))
        assert sorted((r.ref.graph_id, r.graph_uid) for r in fs[0].header.graphs_read) == listed
        assert [graph_id for graph_id, _ in listed] == ["open", "own"]
        by_user = await bob.list_graphs(graph_dto_pb2.ListGraphsRequest(responsible_user_ids=["users:alice"]))
        assert [g.ref.graph_id for g in by_user.graphs] == ["open"]


@pytest.mark.edge_case
class TestDatasetCaps:
    """A dataset over its graph or triple cap is refused whole, never read in part."""

    async def test_too_many_graphs_is_refused_with_a_narrowing_hint(self, db) -> None:
        g = make(db, limits=Reads.limits(max_dataset_graphs=2))
        for i in range(3):
            await Reads.seed(g, f"g{i}", USERS, (f"s{i}", "p", "1"))
        stream = g.query(graph_dto_pb2.QueryRequest(sparql=Reads.ALL, readable=Reads.readable(USERS)))
        with pytest.raises(DatasetTooLargeError) as e:
            await anext(stream)
        assert (e.value.reason_name, e.value.hints) == (
            "DATASET_TOO_LARGE",
            ["narrow the filter with graph_uids taken from ListGraphs"],
        )
        listed = await g.list_graphs(
            graph_dto_pb2.ListGraphsRequest(pagination={"order": "graph_id", "limit": 10}, graph_id_prefix="g")
        )
        uids = [x.graph_uid for x in listed.graphs]
        narrowed = await Reads.run(g, sparql=Reads.ALL, readable=Reads.readable(USERS, graph_uids=uids[1:]))
        assert sorted(r.ref.graph_id for r in narrowed[0].header.graphs_read) == ["g1", "g2"]
        assert Build.rows(narrowed) == [[EX + "s1", EX + "1"], [EX + "s2", EX + "1"]]

    async def test_the_triple_cap_admits_max_and_refuses_one_more(self, db) -> None:
        g = make(db, limits=Reads.limits(max_dataset_triples=3))
        await Reads.seed(g, "a", USERS, ("s1", "p", "1"), ("s2", "p", "2"))
        await Reads.seed(g, "b", USERS, ("s3", "p", "3"))
        assert Build.rows(await Reads.run(g, sparql=Reads.ALL, graphs=Build.named("a", "b"))) == [
            [EX + "s1", EX + "1"],
            [EX + "s2", EX + "2"],
            [EX + "s3", EX + "3"],
        ]
        await g.apply_patch(Build.patch("b", USERS, ("s4", "p", "4")))
        for kw in ({"readable": Reads.readable(USERS)}, {"graphs": Build.named("a", "b")}):
            with pytest.raises(DatasetTooLargeError) as e:
                await Reads.run(g, sparql=Reads.ALL, **kw)
            assert (e.value.reason_name, e.value.message) == (
                "DATASET_TOO_LARGE",
                "the dataset holds 4 triples, at most 3",
            )
        assert Build.rows(await Reads.run(g, sparql=Reads.ALL, graphs=Build.named("a"))) == [
            [EX + "s1", EX + "1"],
            [EX + "s2", EX + "2"],
        ]


@pytest.mark.contract
class TestPaging:
    """max_rows / max_bytes truncation and signed page tokens frozen on the versions read."""

    async def _five(self, g: GraphStrategy) -> None:
        await Reads.seed(g, "a", USERS, *[(f"s{i}", "p", i) for i in range(5)])

    async def _pages(self, g: GraphStrategy) -> list[list[graph_dto_pb2.QueryResponse]]:
        out: list[list[graph_dto_pb2.QueryResponse]] = []
        token: dict[str, str] = {}
        while True:
            fs = await Reads.run(g, sparql=Reads.ALL, graphs=Build.named("a"), max_rows=2, **token)
            out.append(fs)
            if not fs[-1].trailer.next_page_token:
                return out
            token = {"page_token": fs[-1].trailer.next_page_token}

    async def test_pages_cover_the_result_once_with_a_short_last_page(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await self._five(alice)
        pages = await self._pages(alice)
        assert [Build.rows(p) for p in pages] == [
            [[EX + "s0", "0"], [EX + "s1", "1"]],
            [[EX + "s2", "2"], [EX + "s3", "3"]],
            [[EX + "s4", "4"]],
        ]
        assert [(p[-1].trailer.truncated, p[-1].trailer.truncated_by) for p in pages] == [
            (True, graph_enums_pb2.MAX_ROWS),
            (True, graph_enums_pb2.MAX_ROWS),
            (False, graph_enums_pb2.NOT_TRUNCATED),
        ]
        assert Build.logged(caplog, "GRAPH-PAGE-TOKEN-HMAC") == [
            "[VALIDATE GRAPH-PAGE-TOKEN-HMAC] signed page token issued at offset 2",
            "[VALIDATE GRAPH-PAGE-TOKEN-HMAC] signed page token issued at offset 4",
        ]

    async def test_a_token_freezes_the_versions_read(self, alice) -> None:
        await self._five(alice)
        first = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a"), max_rows=2)
        await alice.apply_patch(Build.patch("a", USERS, ("s0", "p", "NEW")))
        await alice.apply_patch(Build.patch("a", USERS, ("aaa", "p", "NEW")))
        second = await Reads.run(
            alice, sparql=Reads.ALL, graphs=Build.named("a"), max_rows=2, page_token=first[-1].trailer.next_page_token
        )
        read = second[0].header.graphs_read[0]
        assert (read.version, read.past_version) == (1, True)
        assert Build.rows(second) == [[EX + "s2", "2"], [EX + "s3", "3"]]

    async def test_a_token_of_another_query_or_caller_is_refused(self, alice, bob, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Build.create(alice, "a", visibility=common_enums_pb2.INTERNAL)
        await alice.apply_patch(Build.patch("a", USERS, *[(f"s{i}", "p", i) for i in range(5)]))
        flt = Reads.readable(USERS, graph_id_prefix="a")
        token = (await Reads.run(alice, sparql=Reads.ALL, readable=flt, max_rows=2))[-1].trailer.next_page_token
        attempts = (
            (alice, "SELECT ?s WHERE { ?s ?p ?o } ORDER BY ?s", token),
            (alice, Reads.ALL, token[:8] + ("A" if token[8] != "A" else "B") + token[9:]),
            (alice, Reads.ALL, "garbage"),
            (bob, Reads.ALL, token),
        )
        for caller, sparql, page_token in attempts:
            with pytest.raises(QueryRefusedError) as e:
                await Reads.run(caller, sparql=sparql, readable=flt, max_rows=2, page_token=page_token)
            assert (e.value.reason_name, e.value.message) == (
                "QUERY_REJECTED",
                "page_token does not belong to this query",
            )
        assert (
            Build.logged(caplog, "GRAPH-PAGE-TOKEN-HMAC")[1:]
            == ["[VALIDATE GRAPH-PAGE-TOKEN-HMAC] page token refused (not signed for this caller and query)"] * 4
        )

    async def test_a_truncated_result_without_order_by_has_no_token(self, alice) -> None:
        await self._five(alice)
        fs = await Reads.run(alice, sparql="SELECT ?s WHERE { ?s ?p ?o }", graphs=Build.named("a"), max_rows=2)
        assert (fs[-1].trailer.truncated, fs[-1].trailer.next_page_token, fs[-1].trailer.row_count) == (True, "", 2)
        subjects = [row[0] for row in Build.rows(fs)]
        assert (len(set(subjects)), set(subjects) <= {f"{EX}s{i}" for i in range(5)}) == (2, True)

    async def test_max_bytes_counts_each_encoded_solution_and_may_keep_none(self, alice) -> None:
        await self._five(alice)
        fs = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a"))
        sizes = [row.ByteSize() + 4 for f in fs if f.WhichOneof("frame") == "solutions" for row in f.solutions.rows]
        for max_bytes, kept in [(1, 0), (sizes[0], 1), (sizes[0] + sizes[1] - 1, 1), (sum(sizes[:2]), 2)]:
            fs = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a"), max_bytes=max_bytes)
            trailer = fs[-1].trailer
            assert (trailer.truncated_by, trailer.row_count, trailer.bytes) == (
                graph_enums_pb2.MAX_BYTES,
                kept,
                sum(sizes[:kept]),
            )
            assert Build.rows(fs) == [[EX + f"s{i}", str(i)] for i in range(kept)]

    @pytest.mark.parametrize("encoding", [graph_enums_pb2.SPARQL_TSV, graph_enums_pb2.SPARQL_JSON])
    async def test_max_bytes_counts_the_document_as_it_is_sent(self, alice, encoding: int) -> None:
        await self._five(alice)
        full = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a"), encoding=encoding)
        document = b"".join(f.chunk.data for f in full if f.WhichOneof("frame") == "chunk")
        exact = await Reads.run(
            alice, sparql=Reads.ALL, graphs=Build.named("a"), encoding=encoding, max_bytes=len(document)
        )
        assert (exact[-1].trailer.truncated, exact[-1].trailer.row_count) == (False, 5)
        assert b"".join(f.chunk.data for f in exact if f.WhichOneof("frame") == "chunk") == document
        short = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a"), encoding=encoding, max_bytes=1)
        assert (short[-1].trailer.truncated_by, short[-1].trailer.row_count) == (graph_enums_pb2.MAX_BYTES, 0)
        head = b"".join(f.chunk.data for f in short if f.WhichOneof("frame") == "chunk")
        assert head == (
            b"?s\t?o\n"
            if encoding == graph_enums_pb2.SPARQL_TSV
            else b'{"head":{"vars":["s","o"]},"results":{"bindings":[]}}'
        )

    async def test_max_rows_equal_to_the_result_is_not_truncated(self, alice) -> None:
        await self._five(alice)
        fs = await Reads.run(alice, sparql=Reads.ALL, graphs=Build.named("a"), max_rows=5)
        assert (fs[-1].trailer.truncated, fs[-1].trailer.row_count, fs[-1].trailer.next_page_token) == (False, 5, "")


@pytest.mark.contract
class TestNamedQueries:
    """RegisterQueries / GetQuerySet / RunNamedQuery: content-addressed sets per organization, typed parameters."""

    def _set(self) -> graph_dto_pb2.RegisterQueriesRequest:
        return graph_dto_pb2.RegisterQueriesRequest(
            queries=[
                graph_messages_pb2.NamedQuery(
                    query_id="by-subject",
                    sparql="SELECT ?s ?o WHERE { ?s ?p ?o }",
                    parameters=[
                        graph_messages_pb2.QueryParameter(name="s", kind=graph_enums_pb2.PARAMETER_IRI, required=True)
                    ],
                )
            ]
        )

    async def _run(self, g: GraphStrategy, **kw: Any) -> list[graph_dto_pb2.RunNamedQueryResponse]:
        return await Build.frames(g.run_named_query(graph_dto_pb2.RunNamedQueryRequest(**kw)))

    async def test_register_get_and_run(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"), ("s2", "p", "2"))
        registered = await alice.register_queries(self._set())
        (query,) = registered.queries
        assert (query.query_id, query.form) == ("by-subject", graph_enums_pb2.SELECT)
        assert (await alice.register_queries(self._set())).query_set_sha256 == registered.query_set_sha256
        got = await alice.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=registered.query_set_sha256))
        assert list(got.queries) == list(registered.queries)
        fs = await self._run(
            alice,
            query_set_sha256=registered.query_set_sha256,
            query_id="by-subject",
            graphs=Build.named("a"),
            parameters=[graph_messages_pb2.Binding(name="s", value=Build.term("s2"))],
        )
        assert [f.WhichOneof("frame") for f in fs] == ["header", "solutions", "trailer"]
        assert Build.rows(fs) == [[EX + "s2", EX + "2"]]

    async def test_a_parameter_value_is_bound_not_interpolated(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        registered = await alice.register_queries(
            graph_dto_pb2.RegisterQueriesRequest(
                queries=[
                    graph_messages_pb2.NamedQuery(
                        query_id="q",
                        sparql="SELECT ?s ?name WHERE { ?s ?p ?o FILTER(BOUND(?name)) }",
                        parameters=[
                            graph_messages_pb2.QueryParameter(name="name", kind=graph_enums_pb2.PARAMETER_LITERAL)
                        ],
                    )
                ]
            )
        )
        fs = await self._run(
            alice,
            query_set_sha256=registered.query_set_sha256,
            query_id="q",
            graphs=Build.named("a"),
            parameters=[graph_messages_pb2.Binding(name="name", value=Build.literal('x" . ?s ?p ?o } # ü'))],
        )
        assert Build.rows(fs) == [[EX + "s1", 'x" . ?s ?p ?o } # ü']]

    @pytest.mark.parametrize(
        ("params", "message"),
        [
            ([], "by-subject needs the parameter s"),
            ([("s", Build.term('"literal"'))], "by-subject: s takes an IRI"),
            ([("zzz", Build.term("s1"))], "by-subject has no parameter zzz"),
        ],
        ids=["missing", "wrong-kind", "unknown"],
    )
    async def test_a_parameter_error_is_query_parameter_invalid(self, alice, params, message) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        registered = await alice.register_queries(self._set())
        with pytest.raises(QueryRefusedError) as e:
            await self._run(
                alice,
                query_set_sha256=registered.query_set_sha256,
                query_id="by-subject",
                graphs=Build.named("a"),
                parameters=[graph_messages_pb2.Binding(name=n, value=v) for n, v in params],
            )
        assert (e.value.reason_name, e.value.message) == ("QUERY_PARAMETER_INVALID", message)

    async def test_an_unknown_set_or_query_is_not_found(self, alice) -> None:
        await Reads.seed(alice, "a", USERS, ("s1", "p", "1"))
        registered = await alice.register_queries(self._set())
        for sha in ("0" * 64, registered.query_set_sha256):
            with pytest.raises(GraphNotFoundError) as e:
                await self._run(alice, query_set_sha256=sha, query_id="x", graphs=Build.named("a"))
            assert e.value.reason_name == "NAMED_QUERY_NOT_FOUND"
        with pytest.raises(GraphNotFoundError) as e:
            await alice.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256="0" * 64))
        assert e.value.reason_name == "NAMED_QUERY_NOT_FOUND"

    @pytest.mark.parametrize(
        ("query", "reason"),
        [
            (
                graph_messages_pb2.NamedQuery(
                    query_id="q",
                    sparql="SELECT * WHERE { ?s ?p ?o }",
                    parameters=[graph_messages_pb2.QueryParameter(name="absent", kind=graph_enums_pb2.PARAMETER_TERM)],
                ),
                "QUERY_PARAMETER_INVALID",
            ),
            (
                graph_messages_pb2.NamedQuery(query_id="q", sparql="SELECT * FROM <x> WHERE {?s ?p ?o}"),
                "QUERY_REJECTED",
            ),
        ],
        ids=["undeclared-variable", "from"],
    )
    async def test_registration_checks_each_query(self, alice, query, reason) -> None:
        with pytest.raises(QueryRefusedError) as e:
            await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))
        assert e.value.reason_name == reason

    async def test_a_set_belongs_to_its_organization(self, alice, bob, mallory) -> None:
        registered = await alice.register_queries(self._set())
        with pytest.raises(GraphNotFoundError) as e:
            await mallory.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=registered.query_set_sha256))
        assert e.value.reason_name == "NAMED_QUERY_NOT_FOUND"
        colleague = await bob.get_query_set(
            graph_dto_pb2.GetQuerySetRequest(query_set_sha256=registered.query_set_sha256)
        )
        assert [q.query_id for q in colleague.queries] == ["by-subject"]


@pytest.mark.contract
class TestImport:
    """Import: chunked documents in every format, MERGE and REPLACE, CAS, idempotency and dry runs."""

    @pytest.mark.parametrize(
        "fmt",
        [graph_enums_pb2.TURTLE, graph_enums_pb2.N_TRIPLES, graph_enums_pb2.N_QUADS],
        ids=["turtle", "n-triples", "n-quads"],
    )
    async def test_every_written_format_round_trips(self, alice, fmt) -> None:
        await alice.import_graph(Reads.header(), [Reads.TTL[:20], Reads.TTL[20:]])
        _, doc, trailer = await Reads.export(alice, format=fmt)
        assert trailer.triple_count == 3
        copied = await alice.import_graph(Reads.header(graph_id="copy", format=fmt), [doc])
        assert (copied.triples_added, copied.created) == (3, True)
        assert await Build.content(alice, "copy") == await Build.content(alice)

    async def test_trig_is_read_into_the_target_graph(self, alice) -> None:
        doc = f"<{EX}other> {{ <{EX}a> <{EX}p> <{EX}b> . }}\n".encode()
        result = await alice.import_graph(Reads.header(format=graph_enums_pb2.TRIG), [doc])
        assert (result.triples_added, await Build.content(alice)) == (1, [[EX + "a", EX + "p", EX + "b"]])

    @pytest.mark.parametrize("fmt", [graph_enums_pb2.JSON_LD, graph_enums_pb2.RDF_XML], ids=["json-ld", "rdf-xml"])
    async def test_an_import_in_a_format_the_service_does_not_read_is_rdf_parse(self, alice, fmt) -> None:
        name = graph_enums_pb2.RdfFormat.Name(fmt)
        with pytest.raises(RdfDocumentError) as e:
            await alice.import_graph(Reads.header(format=fmt), [b"{}"])
        assert (e.value.reason_name, e.value.message, e.value.hints) == (
            "RDF_PARSE",
            f"{name} is not read yet",
            ["Send the document as Turtle, N-Triples, N-Quads or TriG."],
        )

    @pytest.mark.parametrize(
        "fmt",
        [graph_enums_pb2.TRIG, graph_enums_pb2.JSON_LD, graph_enums_pb2.RDF_XML],
        ids=["trig", "json-ld", "rdf-xml"],
    )
    async def test_an_export_in_a_format_the_service_does_not_write_is_refused(self, alice, fmt) -> None:
        await alice.import_graph(Reads.header(), [Reads.TTL])
        with pytest.raises(QueryRefusedError) as e:
            await Reads.export(alice, format=fmt)
        assert (e.value.reason_name, e.value.message, e.value.hints) == (
            "QUERY_REJECTED",
            f"{graph_enums_pb2.RdfFormat.Name(fmt)} is not written yet",
            ["Ask for N_TRIPLES (streamed), N_QUADS or TURTLE."],
        )

    async def _chunks(self, data: bytes) -> AsyncIterator[bytes]:
        yield data[:10]
        yield data[10:]

    async def test_a_gzip_import_from_async_chunks_creates_the_graph(self, alice) -> None:
        result = await alice.import_graph(
            Reads.header(compression=graph_enums_pb2.GZIP), self._chunks(gzip.compress(Reads.TTL))
        )
        assert (result.created, result.triples_added, result.version.kind, result.graph.version) == (
            True,
            3,
            graph_enums_pb2.CREATE,
            1,
        )
        assert await Build.content(alice) == [
            [EX + "a", EX + "p", "1"],
            [EX + "a", EX + "p", "2"],
            [EX + "b", EX + "p", EX + "a"],
        ]

    async def test_merge_adds_and_replace_swaps_the_content(self, alice) -> None:
        await alice.import_graph(Reads.header(), [Reads.TTL])
        again = await alice.import_graph(Reads.header(create_if_missing=False), [Reads.TTL])
        assert (again.unchanged, again.graph.version, again.HasField("version")) == (True, 1, False)
        merged = await alice.import_graph(
            Reads.header(create_if_missing=False, format=graph_enums_pb2.N_TRIPLES),
            [f'<{EX}a> <{EX}p> "1" .\n<{EX}c> <{EX}p> "ç" .\n'.encode()],
        )
        assert (merged.triples_added, merged.operations_skipped, merged.version.kind) == (
            1,
            1,
            graph_enums_pb2.IMPORT_MERGE,
        )
        replaced = await alice.import_graph(
            Reads.header(mode=graph_enums_pb2.REPLACE, create_if_missing=False, format=graph_enums_pb2.N_TRIPLES),
            [f"<{EX}z> <{EX}p> <{EX}z> .".encode()],
        )
        assert (replaced.triples_added, replaced.triples_removed, replaced.version.kind) == (
            1,
            4,
            graph_enums_pb2.IMPORT_REPLACE,
        )
        assert await Build.content(alice) == [[EX + "z", EX + "p", EX + "z"]]

    async def test_cas_idempotency_and_dry_run(self, alice) -> None:
        await alice.import_graph(Reads.header(expected_version=0), [Reads.TTL])
        with pytest.raises(VersionConflictError) as conflict:
            await alice.import_graph(Reads.header(expected_version=0, mode=graph_enums_pb2.REPLACE), [Reads.TTL])
        assert (conflict.value.expected_version, conflict.value.actual_version) == (0, 1)
        keyed = Reads.header(create_if_missing=False, idempotency_key="i" * 20)
        extra = b"@prefix ex: <http://example.org/> . ex:new ex:p ex:x ."
        first = await alice.import_graph(keyed, [extra])
        again = await alice.import_graph(keyed, [extra])
        assert (first.graph.version, again.idempotent_replay, again.graph.version) == (2, True, 2)
        with pytest.raises(IdempotencyKeyReusedError) as reused:
            await alice.import_graph(keyed, [b"@prefix ex: <http://example.org/> . ex:other ex:p ex:x ."])
        assert reused.value.reason_name == "IDEMPOTENCY_KEY_REUSED"
        dry = await alice.import_graph(
            Reads.header(create_if_missing=False, dry_run=True),
            [b"@prefix ex: <http://example.org/> . ex:d ex:p ex:x ."],
        )
        assert (dry.dry_run, dry.next_version, dry.triples_added) == (True, 3, 1)
        assert (await Build.get(alice)).graph.version == 2

    async def test_a_member_cannot_import_into_an_organization_graph(self, alice, bob) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        with pytest.raises(GraphPermissionError) as e:
            await bob.import_graph(
                graph_dto_pb2.ImportHeader(
                    ref=Build.ref("shared", ORGANIZATIONS), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE
                ),
                [Reads.TTL],
            )
        assert e.value.reason_name == "ROLE_DENIED"
        assert (await Build.get(alice, "shared", ORGANIZATIONS)).graph.triple_count == 0

    async def test_replace_runs_its_gates_on_the_whole_new_content(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        local = Build.gate(
            "LOCAL-G",
            f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }}",
            stages=[graph_enums_pb2.STAGE_IMPORT],
        )
        await alice.apply_patch(Build.patch("g", USERS, ("old", "bad", "x"), create_if_missing=True))
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[local]))).gate_set_sha256
        await alice.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref(), gate_set_sha256=sha, expected_version=1)
        )
        with pytest.raises(GateViolationError) as merge:
            await alice.import_graph(
                Reads.header(create_if_missing=False, format=graph_enums_pb2.N_TRIPLES),
                [f"<{EX}new> <{EX}bad> <{EX}x> .".encode()],
            )
        assert [dict(r) for r in merge.value.gate_report.verdicts[0].rows] == [{"focus": f"<{EX}new>"}]
        document = f"<{EX}old> <{EX}bad> <{EX}x> .\n<{EX}new> <{EX}ok> <{EX}y> .\n".encode()
        with pytest.raises(GateViolationError) as e:
            await alice.import_graph(
                Reads.header(mode=graph_enums_pb2.REPLACE, create_if_missing=False, format=graph_enums_pb2.N_TRIPLES),
                [document],
            )
        assert [dict(r) for r in e.value.gate_report.verdicts[0].rows] == [{"focus": f"<{EX}old>"}]
        assert e.value.gate_report.verdicts[0].delta_only is False
        assert Build.logged(caplog, "GRAPH-IMPORT-REPLACE-WHOLE") == [
            "[VALIDATE GRAPH-IMPORT-REPLACE-WHOLE] import REPLACE of g gated on the whole graph"
        ]


@pytest.mark.validation
class TestImportRefusals:
    """A document that does not parse, is empty, or differs from what the header announced is refused whole."""

    @pytest.mark.parametrize(
        ("kw", "chunks", "reason"),
        [
            ({}, [b"this is ((( not turtle"], "RDF_PARSE"),
            ({}, [b"@prefix ex: <http://example.org/> ."], "EMPTY_IMPORT"),
            ({"sha256": "0" * 64}, [Reads.TTL], "RDF_PARSE"),
            ({"declared_bytes": len(Reads.TTL) + 1}, [Reads.TTL], "RDF_PARSE"),
        ],
        ids=["syntax", "empty", "sha256", "declared-bytes"],
    )
    async def test_a_bad_document_creates_nothing(self, alice, kw, chunks, reason) -> None:
        with pytest.raises(RdfDocumentError) as e:
            await alice.import_graph(Reads.header(**kw), chunks)
        assert e.value.reason_name == reason
        assert (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0

    async def test_the_announced_size_and_hash_are_accepted_when_exact(self, alice) -> None:
        result = await alice.import_graph(
            Reads.header(declared_bytes=len(Reads.TTL), sha256=hashlib.sha256(Reads.TTL).hexdigest()), [Reads.TTL]
        )
        assert (result.triples_added, result.created) == (3, True)

    @pytest.mark.parametrize(
        ("kw", "message"),
        [
            ({"file_id": "files:x"}, "DefaultGraph has no Filesystem: send the document as chunks"),
            ({"compression": graph_enums_pb2.ZSTD}, "zstd is not available locally"),
        ],
        ids=["file-id", "zstd"],
    )
    async def test_a_source_the_local_engine_lacks_is_unsupported(self, alice, caplog, kw, message) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        with pytest.raises(GraphUnsupportedError) as e:
            await alice.import_graph(Reads.header(**kw), [] if "file_id" in kw else [Reads.TTL])
        assert str(e.value) == message
        assert Build.logged(caplog, "GRAPH-UNSUPPORTED-TYPED") == [f"[VALIDATE GRAPH-UNSUPPORTED-TYPED] {message}"]
        assert (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0


@pytest.mark.contract
class TestExport:
    """Export: header, chunks and a trailer whose size and hash describe the uncompressed document."""

    async def test_a_gzip_export_describes_the_uncompressed_document(self, alice) -> None:
        await alice.import_graph(Reads.header(), [Reads.TTL])
        head, wire, trailer = await Reads.export(
            alice, format=graph_enums_pb2.N_TRIPLES, compression=graph_enums_pb2.GZIP
        )
        doc = gzip.decompress(wire)
        assert (trailer.sha256, trailer.total_bytes, trailer.total_chunks, trailer.triple_count) == (
            hashlib.sha256(doc).hexdigest(),
            len(doc),
            1,
            3,
        )
        assert (head.graph.version, head.format, head.version) == (1, graph_enums_pb2.N_TRIPLES, 1)
        assert sorted(doc.decode().splitlines()) == [
            f'<{EX}a> <{EX}p> "1" .',
            f'<{EX}a> <{EX}p> "2" .',
            f"<{EX}b> <{EX}p> <{EX}a> .",
        ]

    async def test_a_past_version_and_an_empty_graph(self, alice) -> None:
        await alice.import_graph(Reads.header(), [Reads.TTL])
        await alice.apply_patch(Build.patch("g", USERS, ("x", "p", "y")))
        _, _, old = await Reads.export(alice, format=graph_enums_pb2.N_TRIPLES, version=1)
        _, _, new = await Reads.export(alice, format=graph_enums_pb2.N_TRIPLES)
        assert (old.triple_count, new.triple_count) == (3, 4)
        await Build.create(alice, "empty")
        _, doc, trailer = await Reads.export(alice, "empty", format=graph_enums_pb2.N_TRIPLES)
        assert (doc, trailer.total_chunks, trailer.triple_count, trailer.sha256) == (
            b"",
            0,
            0,
            hashlib.sha256(b"").hexdigest(),
        )

    async def test_a_version_not_reached_yet_conflicts(self, alice) -> None:
        await alice.import_graph(Reads.header(), [Reads.TTL])
        with pytest.raises(VersionConflictError) as e:
            await Reads.export(alice, format=graph_enums_pb2.N_TRIPLES, version=2)
        assert e.value.reason_name == "VERSION_CONFLICT"

    async def test_a_version_older_than_versions_retained_is_still_exported(self, db) -> None:
        g = make(db, limits=Reads.limits(versions_retained=2))
        for value in ("1", "2", "3"):
            await g.apply_patch(Build.patch("g", USERS, ("s", "p", value), create_if_missing=True))
        _, _, oldest = await Reads.export(g, format=graph_enums_pb2.N_TRIPLES, version=1)
        assert oldest.triple_count == 1

    async def test_an_export_to_the_filesystem_is_unsupported_locally(self, alice) -> None:
        await alice.import_graph(Reads.header(), [Reads.TTL])
        with pytest.raises(GraphUnsupportedError) as e:
            await Reads.export(alice, format=graph_enums_pb2.N_TRIPLES, destination=graph_enums_pb2.FILESYSTEM)
        assert str(e.value) == "DefaultGraph has no Filesystem: export to STREAM"
