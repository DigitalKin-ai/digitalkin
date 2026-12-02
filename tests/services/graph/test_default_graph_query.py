"""DefaultGraph reads: Query over named graphs and GraphFilter, caps, paging, named queries, import/export."""

import gzip
import hashlib
import json

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import (
    DatasetTooLargeError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    IdempotencyKeyReusedError,
    QueryRefusedError,
    RdfDocumentError,
    VersionConflictError,
)
from digitalkin.services.graph.canonical import GraphCanonicalizer

USERS = graph_enums_pb2.USERS
ORGS = graph_enums_pb2.ORGANIZATIONS
ALL = "SELECT ?s ?o WHERE { ?s ?p ?o } ORDER BY ?s ?o"


def named(*ids, scope=USERS, at=None) -> graph_dto_pb2.DatasetGraphs:
    graphs = []
    for i in ids:
        dg = graph_messages_pb2.DatasetGraph(ref=Build.ref(i, scope))
        if at is not None:
            dg.at_version = at
        graphs.append(dg)
    return graph_dto_pb2.DatasetGraphs(graphs=graphs)


def readable(*scopes, **kw) -> graph_dto_pb2.GraphFilter:
    return graph_dto_pb2.GraphFilter(scopes=scopes or [USERS, ORGS], **kw)


async def frames(g, **kw):
    return [f async for f in g.query(graph_dto_pb2.QueryRequest(**kw))]


def rows(fs) -> list[list[str]]:
    out = []
    for f in fs:
        if f.WhichOneof("frame") == "solutions":
            for r in f.solutions.rows:
                out.append([t.iri or t.literal.lexical for t in r.values])
    return out


async def seed(g, graph_id="g", scope=USERS, *triples):
    await g.apply_patch(Build.patch(graph_id, scope, *triples, create_if_missing=True))


class TestQuery:
    async def test_select_frames_over_named_graphs(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        await seed(alice, "b", USERS, ("s2", "p", "2"))
        fs = await frames(alice, sparql=ALL, graphs=named("a", "b"))
        assert [f.WhichOneof("frame") for f in fs] == ["header", "solutions", "trailer"]
        assert fs[0].header.form == graph_enums_pb2.SELECT
        assert list(fs[0].header.variables) == ["s", "o"]
        assert [(r.version, r.past_version) for r in fs[0].header.graphs_read] == [(1, False), (1, False)]
        assert rows(fs) == [[EX + "s1", EX + "1"], [EX + "s2", EX + "2"]]
        assert fs[2].trailer.row_count == 2
        assert not fs[2].trailer.truncated

    async def test_graph_iri_tells_which_graph_a_row_comes_from(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        await seed(alice, "b", USERS, ("s2", "p", "2"))
        fs = await frames(alice, sparql="SELECT ?g ?s WHERE { GRAPH ?g { ?s ?p ?o } } ORDER BY ?s", graphs=named("a", "b"))
        by_iri = {r.graph_iri: r.ref.graph_id for r in fs[0].header.graphs_read}
        assert [by_iri[g] for g, _ in rows(fs)] == ["a", "b"]

    async def test_dataset_is_closed(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        await seed(alice, "b", USERS, ("s2", "p", "2"))
        assert rows(await frames(alice, sparql=ALL, graphs=named("a"))) == [[EX + "s1", EX + "1"]]

    async def test_ask_construct_and_encodings(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "x"))
        ask = await frames(alice, sparql="ASK { ?s ?p ?o }", graphs=named("a"))
        assert ask[1].boolean is True
        construct = await frames(
            alice,
            sparql="CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }",
            graphs=named("a"),
            construct_format=graph_enums_pb2.N_TRIPLES,
        )
        assert construct[0].header.form == graph_enums_pb2.CONSTRUCT
        assert f"<{EX}s1> <{EX}p> <{EX}x> .".encode() in construct[1].chunk.data
        js = await frames(alice, sparql=ALL, graphs=named("a"), encoding=graph_enums_pb2.SPARQL_JSON)
        assert json.loads(js[1].chunk.data)["results"]["bindings"][0]["s"] == {"type": "uri", "value": EX + "s1"}
        tsv = await frames(alice, sparql=ALL, graphs=named("a"), encoding=graph_enums_pb2.SPARQL_TSV)
        assert tsv[1].chunk.data.startswith(b"?s\t?o\n")

    async def test_bindings_are_bound_never_interpolated(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"), ("s2", "p", "2"))
        sparql = "SELECT ?s ?o WHERE { ?s ?p ?o }"
        ok = graph_messages_pb2.Binding(name="s", value=Build.term("s2"))
        assert rows(await frames(alice, sparql=sparql, graphs=named("a"), bindings=[ok])) == [[EX + "s2", EX + "2"]]
        evil = graph_messages_pb2.Binding(
            name="s", value=graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical='x" } UNION { ?s ?p ?o'))
        )
        assert rows(await frames(alice, sparql=sparql, graphs=named("a"), bindings=[evil])) == []

    async def test_check_only_does_not_run(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        fs = await frames(alice, sparql=ALL, graphs=named("a"), check_only=True)
        assert [f.WhichOneof("frame") for f in fs] == ["header", "trailer"]
        assert fs[1].trailer.row_count == 0

    @pytest.mark.parametrize(
        ("sparql", "reason"),
        [
            ("SELECT * FROM <urn:x> WHERE { ?s ?p ?o }", graph_enums_pb2.QUERY_REJECTED),
            ("SELECT * WHERE { SERVICE <http://x/> { ?s ?p ?o } }", graph_enums_pb2.QUERY_REJECTED),
            (f"INSERT DATA {{ <{EX}a> <{EX}p> 1 }}", graph_enums_pb2.QUERY_REJECTED),
            ("LOAD <http://x/>", graph_enums_pb2.QUERY_REJECTED),
            ("SELEC * WHERE", graph_enums_pb2.QUERY_SYNTAX),
        ],
    )
    async def test_refused_queries(self, alice, sparql, reason) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        with pytest.raises(QueryRefusedError) as e:
            await frames(alice, sparql=sparql, graphs=named("a"))
        assert e.value.reason == reason

    async def test_keywords_inside_strings_and_iris_are_fine(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        q = f'SELECT ?s WHERE {{ ?s <{EX}from> "SERVICE INSERT" }}'
        assert await frames(alice, sparql=q, graphs=named("a"))

    async def test_unknown_graph(self, alice) -> None:
        with pytest.raises(GraphNotFoundError):
            await frames(alice, sparql=ALL, graphs=named("nope"))

    async def test_at_version(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        await alice.apply_patch(Build.patch("a", USERS, ("s2", "p", "2")))
        old = await frames(alice, sparql=ALL, graphs=named("a", at=1))
        assert rows(old) == [[EX + "s1", EX + "1"]]
        assert (old[0].header.graphs_read[0].version, old[0].header.graphs_read[0].past_version) == (1, True)
        with pytest.raises(Exception) as e:  # noqa: PT011
            await frames(alice, sparql=ALL, graphs=named("a", at=9))
        assert e.value.reason == graph_enums_pb2.VERSION_NOT_RESTORABLE

    async def test_ontology_included_for_strict_graph(self, alice) -> None:
        import pyoxigraph as ox


        doc = f"<{EX}Thing> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://www.w3.org/2002/07/owl#Class> .".encode()
        sha = GraphCanonicalizer.digest({q.triple for q in ox.parse(doc, format=ox.RdfFormat.N_TRIPLES)})
        await alice.pin_ontology(graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc))
        await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref("a"), schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        )
        fs = await frames(alice, sparql="SELECT ?c WHERE { ?c a <http://www.w3.org/2002/07/owl#Class> }", graphs=named("a"), include_ontology=True)
        assert fs[0].header.ontology_included
        assert rows(fs) == [[EX + "Thing"]]
        assert rows(await frames(alice, sparql="SELECT ?c WHERE { ?c a <http://www.w3.org/2002/07/owl#Class> }", graphs=named("a"))) == []


class TestGraphFilter:
    async def test_reads_every_readable_graph_of_the_scopes(self, alice, bob) -> None:
        await seed(alice, "mine", USERS, ("s1", "p", "1"))
        await seed(alice, "org", ORGS, ("s2", "p", "2"))
        await seed(bob, "bobs", USERS, ("s3", "p", "3"))
        fs = await frames(alice, sparql=ALL, readable=readable())
        assert rows(fs) == [[EX + "s1", EX + "1"], [EX + "s2", EX + "2"]]
        assert {r.ref.graph_id for r in fs[0].header.graphs_read} == {"mine", "org"}
        only_org = await frames(alice, sparql=ALL, readable=readable(ORGS))
        assert rows(only_org) == [[EX + "s2", EX + "2"]]

    async def test_other_users_internal_graph_is_readable_private_is_not(self, alice, bob) -> None:
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("open"), visibility=common_enums_pb2.INTERNAL, schema_mode=graph_enums_pb2.OPEN))
        await alice.apply_patch(Build.patch("open", USERS, ("s1", "p", "1")))
        await seed(alice, "secret", USERS, ("s9", "p", "9"))
        fs = await frames(bob, sparql=ALL, readable=readable(USERS))
        assert rows(fs) == [[EX + "s1", EX + "1"]]
        assert fs[0].header.graphs_read[0].responsible_user_id == "users:alice"

    async def test_uids_prefix_and_responsible_narrow(self, alice) -> None:
        await seed(alice, "keep-1", USERS, ("s1", "p", "1"))
        await seed(alice, "keep-2", USERS, ("s2", "p", "2"))
        await seed(alice, "other", USERS, ("s3", "p", "3"))
        assert len(rows(await frames(alice, sparql=ALL, readable=readable(USERS, graph_id_prefix="keep-")))) == 2
        uid = (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest(graph_id_prefix="other"))).graphs[0].graph_uid
        assert rows(await frames(alice, sparql=ALL, readable=readable(USERS, graph_uids=[uid]))) == [[EX + "s3", EX + "3"]]
        assert rows(await frames(alice, sparql=ALL, readable=readable(USERS, responsible_user_ids=["users:nobody"]))) == []

    async def test_at_least_one_scope(self, alice) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await frames(alice, sparql=ALL, readable=graph_dto_pb2.GraphFilter())

    async def test_too_many_graphs_is_refused_never_partial(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_dataset_graphs=2))
        for i in range(3):
            await seed(g, f"g{i}", USERS, (f"s{i}", "p", "1"))
        got: list = []
        with pytest.raises(DatasetTooLargeError) as e:
            async for f in g.query(graph_dto_pb2.QueryRequest(sparql=ALL, readable=readable(USERS))):
                got.append(f)
        assert e.value.reason == graph_enums_pb2.DATASET_TOO_LARGE
        assert got == []
        assert e.value.hints
        uid = (await g.list_graphs(graph_dto_pb2.ListGraphsRequest(graph_id_prefix="g0"))).graphs[0].graph_uid
        assert rows(await frames(g, sparql=ALL, readable=readable(USERS, graph_uids=[uid])))  # narrowing works

    async def test_too_many_triples_is_refused(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_dataset_triples=3))
        await seed(g, "a", USERS, ("s1", "p", "1"), ("s2", "p", "2"))
        await seed(g, "b", USERS, ("s3", "p", "3"), ("s4", "p", "4"))
        with pytest.raises(DatasetTooLargeError):
            await frames(g, sparql=ALL, readable=readable(USERS))
        with pytest.raises(DatasetTooLargeError):
            await frames(g, sparql=ALL, graphs=named("a", "b"))
        assert rows(await frames(g, sparql=ALL, graphs=named("a")))

    async def test_graph_map_matches_filter(self, alice, bob) -> None:
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("open"), visibility=common_enums_pb2.INTERNAL, schema_mode=graph_enums_pb2.OPEN))
        await seed(alice, "secret", USERS, ("s9", "p", "9"))
        listed = {g.graph_uid for g in (await bob.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[USERS]))).graphs}
        queried = {r.graph_uid for r in (await frames(bob, sparql=ALL, readable=readable(USERS)))[0].header.graphs_read}
        assert listed == queried
        by_user = await bob.list_graphs(graph_dto_pb2.ListGraphsRequest(responsible_user_ids=["users:alice"]))
        assert by_user.pagination.total_count == 1


class TestPaging:
    async def _five(self, alice) -> None:
        await seed(alice, "a", USERS, *[(f"s{i}", "p", i) for i in range(5)])

    async def _pages(self, alice, **kw):
        out, token = [], None
        while True:
            req = graph_dto_pb2.QueryRequest(sparql=ALL, graphs=named("a"), max_rows=2, **kw)
            if token:
                req.page_token = token
            fs = [f async for f in alice.query(req)]
            out.append(fs)
            token = fs[-1].trailer.next_page_token or None
            if token is None:
                return out

    async def test_pages_cover_the_result_once(self, alice) -> None:
        await self._five(alice)
        pages = await self._pages(alice)
        assert [len(rows(p)) for p in pages] == [2, 2, 1]
        assert pages[0][-1].trailer.truncated
        assert pages[0][-1].trailer.truncated_by == graph_enums_pb2.MAX_ROWS
        assert not pages[-1][-1].trailer.truncated
        assert sum((rows(p) for p in pages), []) == rows(await frames(alice, sparql=ALL, graphs=named("a")))

    async def test_token_freezes_versions(self, alice) -> None:
        await self._five(alice)
        first = [f async for f in alice.query(graph_dto_pb2.QueryRequest(sparql=ALL, graphs=named("a"), max_rows=2))]
        token = first[-1].trailer.next_page_token
        await alice.apply_patch(Build.patch("a", USERS, ("s0", "p", "NEW")))  # head moves on
        await alice.apply_patch(Build.patch("a", USERS, ("aaa", "p", "NEW")))
        second = [f async for f in alice.query(graph_dto_pb2.QueryRequest(sparql=ALL, graphs=named("a"), max_rows=2, page_token=token))]
        read = second[0].header.graphs_read[0]
        assert (read.version, read.past_version) == (1, True)
        assert rows(second) == [[EX + "s2", "2"], [EX + "s3", "3"]]

    async def test_token_of_another_query_is_refused(self, alice) -> None:
        await self._five(alice)
        first = [f async for f in alice.query(graph_dto_pb2.QueryRequest(sparql=ALL, graphs=named("a"), max_rows=2))]
        token = first[-1].trailer.next_page_token
        with pytest.raises(QueryRefusedError):
            await frames(alice, sparql="SELECT ?s WHERE { ?s ?p ?o } ORDER BY ?s", graphs=named("a"), page_token=token)
        with pytest.raises(QueryRefusedError):
            await frames(alice, sparql=ALL, graphs=named("a"), page_token="garbage")

    async def test_truncated_without_order_by_has_no_token(self, alice) -> None:
        await self._five(alice)
        fs = await frames(alice, sparql="SELECT ?s WHERE { ?s ?p ?o }", graphs=named("a"), max_rows=2)
        assert fs[-1].trailer.truncated
        assert not fs[-1].trailer.next_page_token

    async def test_max_bytes(self, alice) -> None:
        await self._five(alice)
        fs = await frames(alice, sparql=ALL, graphs=named("a"), max_bytes=1)
        assert fs[-1].trailer.truncated_by == graph_enums_pb2.MAX_BYTES
        assert len(rows(fs)) == 1


class TestNamedQueries:
    def _set(self, **kw):
        q = graph_messages_pb2.NamedQuery(
            query_id="by-subject",
            sparql="SELECT ?s ?o WHERE { ?s ?p ?o }",
            parameters=[graph_messages_pb2.QueryParameter(name="s", kind=graph_enums_pb2.PARAMETER_IRI, required=True)],
            **kw,
        )
        return graph_dto_pb2.RegisterQueriesRequest(queries=[q])

    async def test_register_get_run(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"), ("s2", "p", "2"))
        qs = await alice.register_queries(self._set())
        assert qs.queries[0].form == graph_enums_pb2.SELECT
        assert qs.queries[0].sparql_sha256
        assert (await alice.register_queries(self._set())).query_set_sha256 == qs.query_set_sha256  # content-addressed
        got = await alice.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=qs.query_set_sha256))
        assert [q.query_id for q in got.queries] == ["by-subject"]
        req = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=qs.query_set_sha256,
            query_id="by-subject",
            graphs=named("a"),
            parameters=[graph_messages_pb2.Binding(name="s", value=Build.term("s2"))],
        )
        fs = [f async for f in alice.run_named_query(req)]
        assert isinstance(fs[0], graph_dto_pb2.RunNamedQueryResponse)
        assert rows(fs) == [[EX + "s2", EX + "2"]]

    async def test_parameter_value_is_bound_not_interpolated(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        qs = await alice.register_queries(
            graph_dto_pb2.RegisterQueriesRequest(
                queries=[
                    graph_messages_pb2.NamedQuery(
                        query_id="q",
                        sparql="SELECT ?s ?name WHERE { ?s ?p ?o }",
                        parameters=[graph_messages_pb2.QueryParameter(name="name", kind=graph_enums_pb2.PARAMETER_LITERAL)],
                    )
                ]
            )
        )
        evil = graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical='x" . ?s ?p ?o } #'))
        req = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=qs.query_set_sha256,
            query_id="q",
            graphs=named("a"),
            parameters=[graph_messages_pb2.Binding(name="name", value=evil)],
        )
        fs = [f async for f in alice.run_named_query(req)]
        assert rows(fs) == [[EX + "s1", 'x" . ?s ?p ?o } #']]  # the value came back verbatim as one literal

    async def test_parameter_errors(self, alice) -> None:
        await seed(alice, "a", USERS, ("s1", "p", "1"))
        qs = await alice.register_queries(self._set())
        base = {"query_set_sha256": qs.query_set_sha256, "query_id": "by-subject", "graphs": named("a")}

        async def run(*params):
            return [f async for f in alice.run_named_query(graph_dto_pb2.RunNamedQueryRequest(parameters=list(params), **base))]

        for params in (
            [],  # missing required
            [graph_messages_pb2.Binding(name="s", value=Build.term('"literal"'))],  # IRI expected
            [graph_messages_pb2.Binding(name="zzz", value=Build.term("s1"))],  # unknown
        ):
            with pytest.raises(QueryRefusedError) as e:
                await run(*params)
            assert e.value.reason == graph_enums_pb2.QUERY_PARAMETER_INVALID

    async def test_unknown_set_and_query(self, alice) -> None:
        qs = await alice.register_queries(self._set())
        for sha, qid in (("0" * 64, "x"), (qs.query_set_sha256, "x")):
            with pytest.raises(GraphNotFoundError) as e:
                async for _ in alice.run_named_query(
                    graph_dto_pb2.RunNamedQueryRequest(query_set_sha256=sha, query_id=qid, graphs=named("a"))
                ):
                    pass
            assert e.value.reason == graph_enums_pb2.NAMED_QUERY_NOT_FOUND
        with pytest.raises(GraphNotFoundError):
            await alice.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256="0" * 64))

    async def test_registration_checks(self, alice) -> None:
        bad_param = graph_dto_pb2.RegisterQueriesRequest(
            queries=[
                graph_messages_pb2.NamedQuery(
                    query_id="q",
                    sparql="SELECT * WHERE { ?s ?p ?o }",
                    parameters=[graph_messages_pb2.QueryParameter(name="absent", kind=graph_enums_pb2.PARAMETER_TERM)],
                )
            ]
        )
        with pytest.raises(QueryRefusedError):
            await alice.register_queries(bad_param)
        with pytest.raises(QueryRefusedError):
            await alice.register_queries(
                graph_dto_pb2.RegisterQueriesRequest(queries=[graph_messages_pb2.NamedQuery(query_id="q", sparql="SELECT * FROM <x> WHERE {?s ?p ?o}")])
            )

    async def test_sets_are_per_organization(self, alice, mallory) -> None:
        qs = await alice.register_queries(self._set())
        with pytest.raises(GraphNotFoundError):
            await mallory.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=qs.query_set_sha256))


async def export(g, graph_id="g", **kw):
    fs = [f async for f in g.export_graph(graph_dto_pb2.ExportRequest(ref=Build.ref(graph_id), **kw))]
    return fs[0].header, b"".join(f.chunk.data for f in fs if f.WhichOneof("frame") == "chunk"), fs[-1].trailer


def header(**kw) -> graph_dto_pb2.ImportHeader:
    kw.setdefault("mode", graph_enums_pb2.MERGE)
    kw.setdefault("format", graph_enums_pb2.TURTLE)
    kw.setdefault("create_if_missing", True)
    if kw["create_if_missing"]:
        kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
    return graph_dto_pb2.ImportHeader(ref=Build.ref(kw.pop("graph_id", "g")), **kw)


TTL = b"""@prefix ex: <http://example.org/> .
ex:a ex:p "1" , "2" .
ex:b ex:p ex:a .
"""


class TestImportExport:
    @pytest.mark.parametrize("fmt", [graph_enums_pb2.TURTLE, graph_enums_pb2.N_TRIPLES, graph_enums_pb2.N_QUADS, graph_enums_pb2.TRIG, graph_enums_pb2.RDF_XML])
    async def test_roundtrip_formats(self, alice, fmt) -> None:
        await alice.import_graph(header(), [TTL[:20], TTL[20:]])
        _, doc, trailer = await export(alice, format=fmt)
        assert trailer.triple_count == 3
        await alice.import_graph(header(graph_id="copy", format=fmt), [doc])
        assert (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref("copy")))).graph.triple_count == 3

    async def test_import_result_gzip_and_async_chunks(self, alice) -> None:
        async def chunks():
            yield gzip.compress(TTL)

        result = await alice.import_graph(header(compression=graph_enums_pb2.GZIP), chunks())
        assert result.created
        assert result.triples_added == 3
        assert result.version.kind == graph_enums_pb2.CREATE

    async def test_export_gzip_header_and_trailer(self, alice) -> None:
        await alice.import_graph(header(), [TTL])
        head, wire, trailer = await export(alice, format=graph_enums_pb2.N_TRIPLES, compression=graph_enums_pb2.GZIP)
        doc = gzip.decompress(wire)
        assert trailer.sha256 == hashlib.sha256(doc).hexdigest()
        assert trailer.total_bytes == len(doc)
        assert trailer.total_chunks == 1
        assert head.graph.version == 1

    async def test_export_past_version_and_empty_graph(self, alice) -> None:
        await alice.import_graph(header(), [TTL])
        await alice.apply_patch(Build.patch("g", USERS, ("x", "p", "y")))
        _, _, old = await export(alice, format=graph_enums_pb2.N_TRIPLES, version=1)
        _, _, new = await export(alice, format=graph_enums_pb2.N_TRIPLES)
        assert (old.triple_count, new.triple_count) == (3, 4)
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("empty"), schema_mode=graph_enums_pb2.OPEN))
        _, doc, trailer = await export(alice, "empty", format=graph_enums_pb2.N_TRIPLES)
        assert (doc, trailer.total_chunks) == (b"", 0)

    async def test_merge_replace_and_unchanged(self, alice) -> None:
        await alice.import_graph(header(), [TTL])
        again = await alice.import_graph(header(create_if_missing=False), [TTL])
        assert again.unchanged
        replaced = await alice.import_graph(
            header(mode=graph_enums_pb2.REPLACE, create_if_missing=False, format=graph_enums_pb2.N_TRIPLES),
            [f"<{EX}z> <{EX}p> <{EX}z> .".encode()],
        )
        assert (replaced.triples_added, replaced.triples_removed) == (1, 3)
        assert replaced.version.kind == graph_enums_pb2.IMPORT_REPLACE

    async def test_import_errors(self, alice) -> None:
        with pytest.raises(RdfDocumentError) as e:
            await alice.import_graph(header(), [b"this is ((( not turtle"])
        assert e.value.reason == graph_enums_pb2.RDF_PARSE
        with pytest.raises(RdfDocumentError) as e:
            await alice.import_graph(header(), [b"@prefix ex: <http://example.org/> ."])
        assert e.value.reason == graph_enums_pb2.EMPTY_IMPORT
        with pytest.raises(RdfDocumentError):
            await alice.import_graph(header(sha256="0" * 64), [TTL])
        with pytest.raises(NotImplementedError):
            await alice.import_graph(header(file_id="files:x"), [])
        assert (await alice.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0  # nothing created

    async def test_import_cas_idempotency_and_dry_run(self, alice) -> None:
        await alice.import_graph(header(expected_version=0), [TTL])
        with pytest.raises(VersionConflictError):
            await alice.import_graph(header(expected_version=0, mode=graph_enums_pb2.REPLACE), [TTL])
        h = header(create_if_missing=False, idempotency_key="i" * 20)
        extra = b"@prefix ex: <http://example.org/> . ex:new ex:p ex:x ."
        first = await alice.import_graph(h, [extra])
        assert (await alice.import_graph(h, [extra])).idempotent_replay
        assert first.graph.version == 2
        with pytest.raises(IdempotencyKeyReusedError):
            await alice.import_graph(h, [b"@prefix ex: <http://example.org/> . ex:other ex:p ex:x ."])
        dry = await alice.import_graph(header(create_if_missing=False, dry_run=True), [b"@prefix ex: <http://example.org/> . ex:d ex:p ex:x ."])
        assert dry.dry_run
        assert (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))).graph.version == 2

    async def test_viewer_cannot_import(self, alice, bob) -> None:
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("shared", ORGS), schema_mode=graph_enums_pb2.OPEN))
        with pytest.raises(Exception) as e:  # noqa: PT011
            await bob.import_graph(graph_dto_pb2.ImportHeader(ref=Build.ref("shared", ORGS), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE), [TTL])
        assert e.value.reason == graph_enums_pb2.ACTION_DENIED
