"""SPARQL updates are applied as per-operation deltas on the live store, never on a copy of the graph.

The oracle is pyoxigraph's own ``Store.update`` on a private copy built by the test (the engine may not copy).
"""

from typing import Any

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import EmbeddedGraphDb, GraphInvalidRequestError, GraphServiceError, QueryRefusedError
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql

P = f"PREFIX ex: <{EX}> "
BASE = f"""
<{EX}a> <{EX}p> 1 . <{EX}a> <{EX}q> "x" . <{EX}b> <{EX}p> 2 . <{EX}c> <{EX}p> 3 .
<{EX}c> <{EX}q> "z" . <{EX}d> <{EX}r> <{EX}a> .
"""


class Oracle:
    """What pyoxigraph's own update makes of a graph, and what the local engine makes of it."""

    @staticmethod
    def expected(update: str) -> set[ox.Triple]:
        copy = ox.Store()
        copy.extend(ox.parse(BASE.encode(), format=ox.RdfFormat.TURTLE))
        copy.update(update)
        return {q.triple for q in copy.quads_for_pattern(None, None, None, ox.DefaultGraph())}

    @staticmethod
    def triples(db: EmbeddedGraphDb) -> set[ox.Triple]:
        rec = next(iter(db.graphs.values()))
        return {q.triple for q in db.store.quads_for_pattern(None, None, None, ox.NamedNode(rec.iri))}

    @classmethod
    async def seeded(cls, db: EmbeddedGraphDb) -> Any:
        graph = make(db)
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.TURTLE,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
        )
        await graph.import_graph(header, [BASE.encode()])
        return graph

    @staticmethod
    def spy_on_stores(monkeypatch: pytest.MonkeyPatch) -> list[ox.Store]:
        """Record every store the engine builds from now on (the empty ones that only parse a query are fine)."""
        made: list[ox.Store] = []
        real = ox.Store

        def spy(*args: Any, **kwargs: Any) -> ox.Store:
            made.append(real(*args, **kwargs))
            return made[-1]

        monkeypatch.setattr(ox, "Store", spy)
        return made

    @staticmethod
    def request(update: str) -> graph_dto_pb2.ApplyPatchRequest:
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update)
        )


UPDATES = {
    "insert data": P + "INSERT DATA { ex:e ex:p 5 . ex:e ex:q 'y' }",
    "insert data already there": P + "INSERT DATA { ex:a ex:p 1 }",
    "delete data": P + "DELETE DATA { ex:a ex:p 1 }",
    "delete data absent": P + "DELETE DATA { ex:zz ex:p 1 }",
    "delete where": P + "DELETE WHERE { ?s ex:p ?o }",
    "delete where nothing": P + "DELETE WHERE { ?s ex:none ?o }",
    "delete insert where": P + "DELETE { ?s ex:p ?o } INSERT { ?s ex:r ?o } WHERE { ?s ex:p ?o }",
    "insert where already there": P + "INSERT { ?s ex:p ?o } WHERE { ?s ex:p ?o }",
    "delete where insert same triple": P + "DELETE { ?s ex:p ?o } INSERT { ?s ex:p ?o } WHERE { ?s ex:p ?o }",
    "delete only where": P + "DELETE { ?s ex:q ?o } WHERE { ?s ex:q ?o }",
    "insert only where with filter": P + "INSERT { ?s ex:big true } WHERE { ?s ex:p ?o FILTER(?o > 1) }",
    "optional": P + "DELETE { ?s ex:q ?q } INSERT { ?s ex:q ?o } WHERE { ?s ex:p ?o OPTIONAL { ?s ex:q ?q } }",
    "filter not exists": P + "INSERT { ?s ex:lonely true } WHERE { ?s ex:p ?o FILTER NOT EXISTS { ?s ex:q ?x } }",
    "filter exists delete": P + "DELETE { ?s ex:p ?o } WHERE { ?s ex:p ?o FILTER EXISTS { ?s ex:q ?x } }",
    "subselect aggregate": P
    + "INSERT { ex:total ex:count ?n } WHERE { SELECT (COUNT(?s) AS ?n) WHERE { ?s ex:p ?o } }",
    "bind and values": P
    + "INSERT { ?s ex:tag ?t } WHERE { VALUES ?s { ex:a ex:b } BIND(CONCAT('t-', STR(?s)) AS ?t) }",
    "blank node in an insert template": P + "INSERT { ?s ex:link [ ex:v ?o ] } WHERE { ?s ex:p ?o }",
    "blank node in insert data": P + "INSERT DATA { _:b ex:p 1 . _:b ex:q 2 . ex:a ex:friend _:b }",
    "multi op": P + "INSERT DATA { ex:x ex:p 9 } ; INSERT DATA { ex:y ex:p 8 }",
    "multi op with a dependency": P
    + "INSERT DATA { ex:x ex:p 9 } ; DELETE { ?s ex:p ?o } INSERT { ?s ex:done ?o } WHERE { ?s ex:p ?o } ; "
    "DELETE WHERE { ?s ex:done 9 }",
    "multi op deleting what an earlier op inserted": P + "INSERT DATA { ex:x ex:p 9 } ; DELETE DATA { ex:x ex:p 9 }",
    "multi op re-inserting what an earlier op deleted": P + "DELETE DATA { ex:a ex:p 1 } ; INSERT DATA { ex:a ex:p 1 }",
    "multi op reading a blank node": P
    + "INSERT DATA { _:b ex:p 77 } ; DELETE { ?s ex:p 77 } INSERT { ?s ex:seen true } WHERE { ?s ex:p 77 }",
    "prefixes read by every operation": "PREFIX f: <http://f.example/> "
    + P
    + "INSERT DATA { ex:m ex:p 1 } ; INSERT DATA { f:n ex:p 2 } ; INSERT { ?s f:seen ?o } WHERE { ?s ex:p ?o }",
    "base iri": f"BASE <{EX}> INSERT DATA {{ <m> <p> <n> }} ; INSERT DATA {{ <n> <p> <o> }}",
    "separators inside strings, iris, comments and groups": P
    + "INSERT DATA { ex:s ex:p 'a;b{c}' . <http://e.example/x;y> ex:p 1 } # ; { \n ; "
    'INSERT { ?s ex:note "a;b" } WHERE { ?s ex:p ?o FILTER(?o = 1) } ;',
    "trailing separator": P + "INSERT DATA { ex:t ex:p 1 } ;",
    "prologue only": P,
    "comments only": "# nothing here",
    "lowercase keywords": P + "insert data { ex:l ex:p 1 } ; delete where { ?s ex:q ?o }",
}


class TestEquivalentToTheEngineUpdate:
    @pytest.mark.parametrize("update", UPDATES.values(), ids=UPDATES.keys())
    async def test_the_graph_after_the_update_is_the_one_pyoxigraph_computes(self, db, update: str) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        result = await graph.apply_patch(Oracle.request(update))
        after, expected = Oracle.triples(db), Oracle.expected(update)
        assert GraphCanonicalizer.digest(after) == GraphCanonicalizer.digest(expected)
        assert len(after) == len(expected)
        assert result.graph.triple_count == len(expected)
        assert result.triples_added == len(after - before) or any(isinstance(t.object, ox.BlankNode) for t in after)
        assert result.unchanged == (GraphCanonicalizer.digest(before) == GraphCanonicalizer.digest(expected))

    async def test_the_receipt_counts_the_net_delta(self, db) -> None:
        graph = await Oracle.seeded(db)
        update = P + "INSERT DATA { ex:x ex:p 9 } ; DELETE DATA { ex:x ex:p 9 } ; DELETE DATA { ex:a ex:p 1 }"
        result = await graph.apply_patch(Oracle.request(update))
        assert (result.triples_added, result.triples_removed) == (0, 1)

    async def test_the_update_creates_a_graph(self, db) -> None:
        graph = make(db)
        request = Oracle.request(P + "INSERT DATA { ex:a ex:p 1 } ; INSERT { ?s ex:q 2 } WHERE { ?s ex:p 1 }")
        request.create_if_missing = True
        request.schema_mode = graph_enums_pb2.OPEN
        result = await graph.apply_patch(request)
        assert result.created
        assert (result.triples_added, result.graph.triple_count) == (2, 2)

    async def test_a_dry_run_leaves_the_store_as_it_was(self, db) -> None:
        graph = await Oracle.seeded(db)
        rec = next(iter(db.graphs.values()))
        before = Oracle.triples(db)
        request = Oracle.request(P + "INSERT DATA { ex:x ex:p 9 } ; DELETE WHERE { ?s ex:p ?o }")
        request.dry_run = True
        result = await graph.apply_patch(request)
        assert result.triples_removed == 3
        assert Oracle.triples(db) == before
        assert rec.version == 1


class TestRefusals:
    @pytest.mark.parametrize(
        "update",
        [
            "CREATE GRAPH <urn:x>",
            "DROP GRAPH <urn:x>",
            "DROP DEFAULT",
            "CLEAR DEFAULT",
            "CLEAR ALL",
            "ADD DEFAULT TO <urn:x>",
            "MOVE DEFAULT TO <urn:x>",
            "COPY DEFAULT TO <urn:x>",
            "LOAD <urn:x>",
            "WITH <urn:x> DELETE { ?s ?p ?o } WHERE { ?s ?p ?o }",
            "INSERT { ?s ?p ?o } USING <urn:x> WHERE { ?s ?p ?o }",
            "INSERT DATA { GRAPH <urn:x> { <urn:a> <urn:p> 1 } }",
            "INSERT { ?s ?p ?o } WHERE { SERVICE <http://x.example/> { ?s ?p ?o } }",
            "INSERT DATA { <urn:a> <urn:p> 1 } ; DROP DEFAULT",
        ],
    )
    async def test_graph_management_is_rejected_with_the_keyword(self, db, update: str) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        with pytest.raises(QueryRefusedError) as info:
            await graph.apply_patch(Oracle.request(update))
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED
        assert "not allowed" in info.value.message
        assert Oracle.triples(db) == before

    @pytest.mark.parametrize(
        "update",
        [
            "INSERT DATA {",
            "INSERT DATA { <urn:a> <urn:p> 1 } }",
            "INSERT DATA { <urn:a> <urn:p> }",
            "INSERT DATA { <urn:a> <urn:p> 1 } trailing",
            "INSERT DATA { <urn:a> <urn:p> ?x }",
            "DELETE DATA { _:b <urn:p> 1 }",
            "DELETE { _:b <urn:p> 1 } WHERE { ?s ?p ?o }",
            "DELETE WHERE { [] <urn:p> 1 }",
            "SELECT * WHERE { ?s ?p ?o }",
            "INSERT { ?s <urn:p> ?o }",
            "INSERT DATA { <urn:a> <urn:p> 1 } ;; INSERT DATA { <urn:b> <urn:p> 1 }",
            "; INSERT DATA { <urn:b> <urn:p> 1 }",
            "INSERT DATA { <urn:a> <urn:p> 1 } ; PREFIX f: <urn:f:> INSERT DATA { f:b <urn:p> 1 }",
            "INSERT DATA { <urn:a> <urn:p> 1 } ; INSERT DATA {",
            "INSERT DATA { <urn:a> <urn:p> 1 } ; INSERT { ?s ?p ?o } WHERE { ?s ?p",
        ],
    )
    async def test_a_malformed_update_is_a_syntax_error_and_changes_nothing(self, db, update: str) -> None:
        graph = await Oracle.seeded(db)
        rec = next(iter(db.graphs.values()))
        before = Oracle.triples(db)
        with pytest.raises(GraphServiceError) as info:
            await graph.apply_patch(Oracle.request(update))
        assert info.value.reason == graph_enums_pb2.QUERY_SYNTAX
        assert Oracle.triples(db) == before
        assert rec.version == 1

    async def test_an_update_refused_in_its_second_operation_takes_the_first_back(self, db) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        update = P + "INSERT DATA { ex:x ex:p 9 } ; INSERT { ?s ex:p ?o } WHERE { ?s ex:p ?o FILTER( }"
        with pytest.raises(GraphServiceError) as info:
            await graph.apply_patch(Oracle.request(update))
        assert info.value.reason == graph_enums_pb2.QUERY_SYNTAX
        assert Oracle.triples(db) == before

    async def test_rdf_star_in_an_insert_is_refused(self, db) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        with pytest.raises(GraphInvalidRequestError):
            await graph.apply_patch(Oracle.request(P + "INSERT { << ?s ex:p ?o >> ex:by ex:me } WHERE { ?s ex:p ?o }"))
        assert Oracle.triples(db) == before


class TestSplitter:
    @pytest.mark.parametrize(
        ("update", "operations"),
        [
            ("INSERT DATA { <urn:a> <urn:p> 'x;y' } ; INSERT DATA { <urn:b> <urn:p> 1 }", 2),
            ("INSERT DATA { <urn:a> <urn:p> 1 } # ; INSERT DATA { <urn:b> <urn:p> 1 }", 1),
            ("INSERT { ?s <urn:p> ?o } WHERE { ?s ?p ?o ; <urn:q> ( 1 ) }", 1),
            ("INSERT DATA { <urn:a;b> <urn:p> 1 } ;\n\n ", 1),
            ("", 0),
        ],
    )
    def test_operations_are_cut_at_the_top_level_semicolon_only(self, update: str, operations: int) -> None:
        assert len(EmbeddedSparql.update_steps(update)) == operations

    def test_every_query_carries_the_prologue_read_so_far(self) -> None:
        steps = EmbeddedSparql.update_steps(
            "PREFIX a: <urn:a:> BASE <urn:b:> INSERT DATA { a:x a:p <o> } ; DELETE DATA { a:x a:p <o> }"
        )
        assert [bool(d) for d, _ in steps] == [False, True]
        assert steps[0][1].startswith("PREFIX a: <urn:a:> BASE <urn:b:>")  # type: ignore[union-attr]
        assert steps[1][0].startswith("PREFIX a: <urn:a:> BASE <urn:b:>")  # type: ignore[union-attr]


class TestNoSecondCopy:
    @pytest.mark.parametrize(
        "update",
        [
            P + "INSERT DATA { ex:x ex:p 9 }",
            P + "DELETE { ?s ex:p ?o } INSERT { ?s ex:r ?o } WHERE { ?s ex:p ?o }",
            P + "INSERT DATA { ex:x ex:p 9 } ; DELETE WHERE { ?s ex:p 1 }",
        ],
    )
    async def test_an_update_never_builds_a_store(self, db, monkeypatch, update: str) -> None:
        graph = await Oracle.seeded(db)

        made = Oracle.spy_on_stores(monkeypatch)
        result = await graph.apply_patch(Oracle.request(update))
        assert not result.unchanged
        assert all(len(s) == 0 for s in made)  # a parse-only store is empty: nothing copied the graph

    async def test_a_gated_patch_a_restore_and_a_replace_import_never_build_a_store(self, db, monkeypatch) -> None:
        graph = await Oracle.seeded(db)
        original = Oracle.expected("")
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO-BAD",
            sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s <http://example.org/bad> ?o } }",
            pass_when=graph_enums_pb2.EMPTY,
        )

        made = Oracle.spy_on_stores(monkeypatch)
        gated = Build.patch("g", graph_enums_pb2.USERS, ("n", "p", "1"))
        gated.call_gates.append(gate)
        await graph.apply_patch(gated)
        await graph.apply_patch(Oracle.request(P + "DELETE WHERE { ?s ex:q ?o }"))
        await graph.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=1, expected_version=3)
        )
        assert Oracle.triples(db) == original
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(), mode=graph_enums_pb2.REPLACE, format=graph_enums_pb2.N_TRIPLES
        )
        replaced = await graph.import_graph(header, [f"<{EX}k> <{EX}p> <{EX}l> .\n".encode()])
        assert (replaced.triples_added, replaced.triples_removed) == (1, 6)
        dropped = await graph.drop_graph(
            graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=replaced.version.version)
        )
        assert dropped.purge_pending
        assert len(db.store) == 0
        assert all(len(s) == 0 for s in made)
