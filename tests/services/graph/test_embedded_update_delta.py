"""SPARQL updates are applied as per-operation deltas on the live store, never on a copy of the graph.

The oracle is pyoxigraph's own ``Store.update`` on a private copy built by the test (the engine may not copy).
"""

import logging
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import EmbeddedGraphDb, GraphInvalidRequestError, QueryRefusedError
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Oracle:
    """What pyoxigraph's own update makes of a graph, and what the local engine makes of it."""

    P: ClassVar[str] = f"PREFIX ex: <{EX}> "
    BASE: ClassVar[str] = f"""
<{EX}a> <{EX}p> 1 . <{EX}a> <{EX}q> "x" . <{EX}b> <{EX}p> 2 . <{EX}c> <{EX}p> 3 .
<{EX}c> <{EX}q> "z" . <{EX}d> <{EX}r> <{EX}a> .
"""
    UPDATES: ClassVar[dict[str, str]] = {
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
        "bind and values": (
            "INSERT { ?s <http://example.org/tag> ?t } "
            "WHERE { VALUES ?s { <http://example.org/a> <http://example.org/b> } BIND(CONCAT('t-', STR(?s)) AS ?t) }"
        ),
        "blank node in an insert template": P + "INSERT { ?s ex:link [ ex:v ?o ] } WHERE { ?s ex:p ?o }",
        "blank node in insert data": P + "INSERT DATA { _:b ex:p 1 . _:b ex:q 2 . ex:a ex:friend _:b }",
        "multi op": P + "INSERT DATA { ex:x ex:p 9 } ; INSERT DATA { ex:y ex:p 8 }",
        "multi op with a dependency": P
        + "DELETE { ?s ex:p ?o } INSERT { ?s ex:done ?o } WHERE { ?s ex:p ?o } ; INSERT DATA { ex:x ex:p 9 } ; "
        "DELETE DATA { ex:a ex:done 1 }",
        "multi op deleting what an earlier op inserted": P
        + "INSERT DATA { ex:x ex:p 9 } ; DELETE DATA { ex:x ex:p 9 }",
        "multi op re-inserting what an earlier op deleted": P
        + "DELETE DATA { ex:a ex:p 1 } ; INSERT DATA { ex:a ex:p 1 }",
        "multi op inserting a blank node after a where": P
        + "DELETE { ?s ex:p 1 } INSERT { ?s ex:seen [ ex:v 1 ] } WHERE { ?s ex:p 1 } ; INSERT DATA { _:b ex:p 77 }",
        "prefixes read by every operation": "PREFIX f: <http://f.example/> "
        + P
        + "INSERT { ?s f:seen ?o } WHERE { ?s ex:p ?o } ; INSERT DATA { ex:m ex:p 1 } ; INSERT DATA { f:n ex:p 2 }",
        "base iri": f"BASE <{EX}> INSERT DATA {{ <m> <p> <n> }} ; INSERT DATA {{ <n> <p> <o> }}",
        "separators inside strings, iris, comments and groups": P
        + 'INSERT { ?s ex:note "a;b" } WHERE { ?s ex:p ?o FILTER(?o = 1) } # ; { \n ; '
        "INSERT DATA { ex:s ex:p 'a;b{c}' . <http://e.example/x;y> ex:p 1 } ;",
        "trailing separator": P + "INSERT DATA { ex:t ex:p 1 } ;",
        "prologue only": P,
        "comments only": "# nothing here",
        "lowercase keywords": P + "delete where { ?s ex:q ?o } ; insert data { ex:l ex:p 1 }",
        "non-ascii literal and iri": P + "INSERT DATA { ex:é ex:p 'naïve — 東京' }",
    }

    @staticmethod
    def expected(update: str) -> set[ox.Triple]:
        """The graph pyoxigraph's own update makes of ``BASE``.

        Args:
            update: The update.

        Returns:
            Its triples.
        """
        copy = ox.Store()
        copy.extend(ox.parse(Oracle.BASE.encode(), format=ox.RdfFormat.TURTLE))
        copy.update(update)
        return {q.triple for q in copy.quads_for_pattern(None, None, None, ox.DefaultGraph())}

    @staticmethod
    def triples(db: EmbeddedGraphDb) -> set[ox.Triple]:
        """The triples the engine holds for the only graph of ``db``.

        Args:
            db: The state.

        Returns:
            Its triples.
        """
        rec = next(iter(db.graphs.values()))
        return {q.triple for q in db.store.quads_for_pattern(None, None, None, ox.NamedNode(rec.iri))}

    @classmethod
    async def seeded(cls, db: EmbeddedGraphDb) -> Any:
        """Import ``BASE`` into alice's graph ``g`` (version 1).

        Args:
            db: The state.

        Returns:
            Alice's strategy.
        """
        graph = make(db)
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.TURTLE,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
        )
        await graph.import_graph(header, [cls.BASE.encode()])
        return graph

    @staticmethod
    def spy_on_stores(monkeypatch: pytest.MonkeyPatch) -> list[ox.Store]:
        """Record every store the engine builds from now on (the empty ones that only parse a query are fine).

        Args:
            monkeypatch: Undoes the spy after the test.

        Returns:
            The stores built, filled as they are built.
        """
        made: list[ox.Store] = []
        real = ox.Store

        def spy(*args: Any, **kwargs: Any) -> ox.Store:
            made.append(real(*args, **kwargs))
            return made[-1]

        monkeypatch.setattr(ox, "Store", spy)
        return made

    @staticmethod
    def request(update: str) -> graph_dto_pb2.ApplyPatchRequest:
        """A patch of ``g`` carrying a SPARQL update.

        Args:
            update: The update.

        Returns:
            The request.
        """
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update)
        )

    @staticmethod
    def lines(caplog: pytest.LogCaptureFixture, ident: str) -> list[str]:
        """The ``[VALIDATE <ident>]`` messages of the ``digitalkin`` logger, in order.

        Args:
            caplog: The capture fixture.
            ident: The validation id.

        Returns:
            The messages.
        """
        return [r.getMessage() for r in caplog.records if r.getMessage().startswith(f"[VALIDATE {ident}]")]


@pytest.mark.contract
class TestEquivalentToTheEngineUpdate:
    @pytest.mark.parametrize("update", Oracle.UPDATES.values(), ids=Oracle.UPDATES.keys())
    async def test_the_graph_after_the_update_is_the_one_pyoxigraph_computes(self, db, update: str) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        result = await graph.apply_patch(Oracle.request(update))
        after, expected = Oracle.triples(db), Oracle.expected(update)
        changed = GraphCanonicalizer.digest(before) != GraphCanonicalizer.digest(expected)
        assert GraphCanonicalizer.digest(after) == GraphCanonicalizer.digest(expected)
        assert (len(after), result.graph.triple_count) == (len(expected), len(expected))
        assert (result.triples_added, result.triples_removed) == (len(after - before), len(before - after))
        assert result.unchanged is not changed
        assert (result.HasField("version"), result.graph.version) == (changed, 2 if changed else 1)

    async def test_the_receipt_counts_the_net_delta(self, db, logs: pytest.LogCaptureFixture) -> None:
        graph = await Oracle.seeded(db)
        update = Oracle.P + "INSERT DATA { ex:x ex:p 9 } ; DELETE DATA { ex:x ex:p 9 } ; DELETE DATA { ex:a ex:p 1 }"
        with logs.at_level(logging.INFO, logger="digitalkin"):
            result = await graph.apply_patch(Oracle.request(update))
        assert (result.triples_added, result.triples_removed, result.version.version) == (0, 1, 2)
        assert (result.version.triples_added, result.version.triples_removed) == (0, 1)
        assert Oracle.lines(logs, "GRAPH-UPDATE-DELTA") == [
            "[VALIDATE GRAPH-UPDATE-DELTA] update applied as 3 template delta step(s)"
        ]

    async def test_the_update_creates_a_graph(self, db) -> None:
        graph = make(db)
        request = Oracle.request(Oracle.P + "INSERT { ex:a ex:q 2 } WHERE {} ; INSERT DATA { ex:a ex:p 1 }")
        request.create_if_missing = True
        request.schema_mode = graph_enums_pb2.OPEN
        result = await graph.apply_patch(request)
        assert (result.created, result.triples_added, result.graph.triple_count) == (True, 2, 2)
        integer = ox.NamedNode("http://www.w3.org/2001/XMLSchema#integer")
        assert Oracle.triples(db) == {
            ox.Triple(ox.NamedNode(EX + "a"), ox.NamedNode(EX + "p"), ox.Literal("1", datatype=integer)),
            ox.Triple(ox.NamedNode(EX + "a"), ox.NamedNode(EX + "q"), ox.Literal("2", datatype=integer)),
        }

    async def test_a_dry_run_leaves_the_store_as_it_was(self, db) -> None:
        graph = await Oracle.seeded(db)
        rec = next(iter(db.graphs.values()))
        before = Oracle.triples(db)
        request = Oracle.request(Oracle.P + "DELETE WHERE { ?s ex:p ?o } ; INSERT DATA { ex:x ex:p 9 }")
        request.dry_run = True
        result = await graph.apply_patch(request)
        assert (result.dry_run, result.triples_added, result.triples_removed) == (True, 1, 3)
        assert (result.HasField("version"), result.next_version) == (False, 2)
        assert Oracle.triples(db) == before
        assert rec.version == 1


@pytest.mark.security
class TestForbiddenKeywords:
    @pytest.mark.parametrize(
        ("update", "keyword"),
        [
            ("CREATE GRAPH <urn:x>", "CREATE"),
            ("DROP GRAPH <urn:x>", "DROP"),
            ("DROP DEFAULT", "DROP"),
            ("CLEAR DEFAULT", "CLEAR"),
            ("CLEAR ALL", "CLEAR"),
            ("ADD DEFAULT TO <urn:x>", "ADD"),
            ("MOVE DEFAULT TO <urn:x>", "MOVE"),
            ("COPY DEFAULT TO <urn:x>", "COPY"),
            ("LOAD <urn:x>", "LOAD"),
            ("WITH <urn:x> DELETE { ?s ?p ?o } WHERE { ?s ?p ?o }", "WITH"),
            ("INSERT { ?s ?p ?o } USING <urn:x> WHERE { ?s ?p ?o }", "USING"),
            ("INSERT DATA { GRAPH <urn:x> { <urn:a> <urn:p> 1 } }", "GRAPH"),
            ("INSERT { ?s <urn:copy> ?o } WHERE { GRAPH ?g { ?s ?p ?o } }", "GRAPH"),
            ("INSERT { ?s ?p ?o } WHERE { SERVICE <http://x.example/> { ?s ?p ?o } }", "SERVICE"),
            ("INSERT DATA { <urn:a> <urn:p> 1 } ; DROP DEFAULT", "DROP"),
            ("insert data { <urn:a> <urn:p> 1 } ; clear all", "CLEAR"),
        ],
    )
    async def test_graph_management_and_foreign_graphs_are_rejected_with_the_keyword(
        self, db, logs: pytest.LogCaptureFixture, update: str, keyword: str
    ) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await graph.apply_patch(Oracle.request(update))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_REJECTED,
            f"{keyword} is not allowed in a patch update",
        )
        assert Oracle.lines(logs, "GRAPH-UPDATE-DELTA") == [f"[VALIDATE GRAPH-UPDATE-DELTA] update refused: {keyword}"]
        assert Oracle.triples(db) == before

    async def test_a_lone_carriage_return_cannot_hide_a_keyword_behind_a_comment(
        self, db, logs: pytest.LogCaptureFixture
    ) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await graph.apply_patch(Oracle.request("# x\rLOAD <http://x.example/>"))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_REJECTED,
            "LOAD is not allowed in a patch update",
        )
        assert Oracle.lines(logs, "GRAPH-SPARQL-GUARD") == [
            "[VALIDATE GRAPH-SPARQL-GUARD] update line terminators normalized before the guard"
        ]
        assert Oracle.lines(logs, "GRAPH-UPDATE-DELTA") == ["[VALIDATE GRAPH-UPDATE-DELTA] update refused: LOAD"]
        assert Oracle.triples(db) == before

    @pytest.mark.parametrize(
        "update",
        [
            "INSERT DATA { <urn:a> <urn:p> 'GRAPH LOAD DROP' }",
            "INSERT DATA { <urn:a/SERVICE> <urn:p> 1 }",
            "INSERT DATA { <urn:a> <urn:p> 1 } # CLEAR ALL",
            "INSERT { ?s <urn:graph> ?o } WHERE { ?s <urn:p> ?o }",
        ],
    )
    async def test_a_keyword_inside_a_string_an_iri_or_a_comment_is_not_one(self, db, update: str) -> None:
        graph = await Oracle.seeded(db)
        result = await graph.apply_patch(Oracle.request(update))
        assert Oracle.triples(db) == Oracle.expected(update)
        assert result.graph.triple_count == len(Oracle.expected(update))


@pytest.mark.validation
class TestMalformedUpdates:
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
        with pytest.raises(QueryRefusedError) as info:
            await graph.apply_patch(Oracle.request(update))
        assert info.value.reason == graph_enums_pb2.QUERY_SYNTAX
        assert Oracle.triples(db) == before
        assert (rec.version, rec.triple_count) == (1, 6)

    async def test_an_update_refused_in_its_second_operation_takes_the_first_back(self, db) -> None:
        graph = await Oracle.seeded(db)
        rec = next(iter(db.graphs.values()))
        before = Oracle.triples(db)
        update = Oracle.P + "INSERT DATA { ex:x ex:p 9 } ; INSERT DATA { ex:y ex:p ?o }"
        with pytest.raises(QueryRefusedError) as info:
            await graph.apply_patch(Oracle.request(update))
        assert info.value.reason == graph_enums_pb2.QUERY_SYNTAX
        assert Oracle.triples(db) == before
        assert (rec.version, rec.triple_count, db.org_triples[rec.organization_id]) == (1, 6, 6)

    async def test_rdf_star_in_an_insert_is_refused(self, db) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        with pytest.raises(GraphInvalidRequestError, match=r"^RDF-star quoted triples are not supported$"):
            await graph.apply_patch(
                Oracle.request(Oracle.P + "INSERT { << ?s ex:p ?o >> ex:by ex:me } WHERE { ?s ex:p ?o }")
            )
        assert Oracle.triples(db) == before

    @pytest.mark.parametrize(
        "update",
        [
            Oracle.P + "INSERT DATA { ex:x ex:p 9 } ; DELETE WHERE { ?s ex:p 1 }",
            Oracle.P + "DELETE WHERE { ?s ex:q ?o } ; INSERT { ?s ex:r ?o } WHERE { ?s ex:p ?o }",
        ],
        ids=["after data", "after a where"],
    )
    async def test_a_where_operation_after_another_one_is_refused(
        self, db, update: str, logs: pytest.LogCaptureFixture
    ) -> None:
        graph = await Oracle.seeded(db)
        before = Oracle.triples(db)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await graph.apply_patch(Oracle.request(update))
        assert (info.value.reason, info.value.message, list(info.value.hints)) == (
            graph_enums_pb2.QUERY_REJECTED,
            "A WHERE operation must come first in its update",
            ["Send it as a patch of its own."],
        )
        assert Oracle.triples(db) == before
        assert Oracle.lines(logs, "GRAPH-UPDATE-WHERE-FIRST") == [
            "[VALIDATE GRAPH-UPDATE-WHERE-FIRST] update refused: a WHERE operation after another one"
        ]


@pytest.mark.unit
class TestSplitter:
    @pytest.mark.parametrize(
        ("update", "steps"),
        [
            (
                "INSERT DATA { <urn:a> <urn:p> 'x;y' } ; INSERT DATA { <urn:b> <urn:p> 1 }",
                [
                    (None, "CONSTRUCT { <urn:a> <urn:p> 'x;y' } WHERE {}", None),
                    (None, " CONSTRUCT { <urn:b> <urn:p> 1 } WHERE {}", None),
                ],
            ),
            (
                "INSERT DATA { <urn:a> <urn:p> 1 } # ; INSERT DATA { <urn:b> <urn:p> 1 }",
                [(None, "CONSTRUCT { <urn:a> <urn:p> 1 } WHERE {}", None)],
            ),
            (
                "INSERT { ?s <urn:p> ?o } WHERE { ?s ?p ?o ; <urn:q> ( 1 ) }",
                [
                    (
                        None,
                        (
                            "CONSTRUCT { ?s <urn:p> ?o } WHERE {VALUES (?s ?o) { (<urn:dk:update-variable:s> "
                            "<urn:dk:update-variable:o>) }}"
                        ),
                        "SELECT * WHERE { ?s ?p ?o ; <urn:q> ( 1 ) }",
                    )
                ],
            ),
            (
                "INSERT DATA { <urn:a;b> <urn:p> 1 } ;\n\n ",
                [(None, "CONSTRUCT { <urn:a;b> <urn:p> 1 } WHERE {}", None)],
            ),
            (
                "DELETE { ?s <urn:p> ?o } INSERT { ?s <urn:r> ?o } WHERE { ?s <urn:p> ?o }",
                [
                    (
                        (
                            "CONSTRUCT { ?s <urn:p> ?o } WHERE {VALUES (?s ?o) { (<urn:dk:update-variable:s> "
                            "<urn:dk:update-variable:o>) }}"
                        ),
                        (
                            "CONSTRUCT { ?s <urn:r> ?o } WHERE {VALUES (?s ?o) { (<urn:dk:update-variable:s> "
                            "<urn:dk:update-variable:o>) }}"
                        ),
                        "SELECT * WHERE { ?s <urn:p> ?o }",
                    )
                ],
            ),
            (
                "DELETE WHERE { ?s <urn:p> ?o }",
                [
                    (
                        (
                            "CONSTRUCT { ?s <urn:p> ?o } WHERE {VALUES (?s ?o) { (<urn:dk:update-variable:s> "
                            "<urn:dk:update-variable:o>) }}"
                        ),
                        None,
                        "SELECT * WHERE { ?s <urn:p> ?o }",
                    )
                ],
            ),
            ("", []),
        ],
    )
    def test_operations_are_cut_at_the_top_level_semicolon_only(
        self, update: str, steps: list[tuple[str | None, str | None, str | None]]
    ) -> None:
        assert EmbeddedSparql.update_steps(update) == steps

    def test_every_query_carries_the_prologue_read_so_far(self) -> None:
        steps = EmbeddedSparql.update_steps(
            "PREFIX a: <urn:a:> BASE <urn:b:> INSERT DATA { a:x a:p <o> } ; DELETE DATA { a:x a:p <o> }"
        )
        assert steps == [
            (None, "PREFIX a: <urn:a:> BASE <urn:b:> CONSTRUCT { a:x a:p <o> } WHERE {}", None),
            ("PREFIX a: <urn:a:> BASE <urn:b:>  CONSTRUCT { a:x a:p <o> } WHERE {}", None, None),
        ]


@pytest.mark.performance
class TestNoSecondCopy:
    @pytest.mark.parametrize(
        "update",
        [
            Oracle.P + "INSERT DATA { ex:x ex:p 9 }",
            Oracle.P + "DELETE { ?s ex:p ?o } INSERT { ?s ex:r ?o } WHERE { ?s ex:p ?o }",
            Oracle.P + "DELETE WHERE { ?s ex:p 1 } ; INSERT DATA { ex:x ex:p 9 }",
        ],
    )
    async def test_an_update_never_builds_a_store_holding_the_graph(self, db, monkeypatch, update: str) -> None:
        graph = await Oracle.seeded(db)
        expected = Oracle.expected(update)
        made = Oracle.spy_on_stores(monkeypatch)
        result = await graph.apply_patch(Oracle.request(update))
        assert result.unchanged is False
        assert Oracle.triples(db) == expected
        assert [len(s) for s in made] == [0] * len(made)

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
        assert (await graph.apply_patch(gated)).version.version == 2
        assert (await graph.apply_patch(Oracle.request(Oracle.P + "DELETE WHERE { ?s ex:q ?o }"))).version.version == 3
        restored = await graph.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=1, expected_version=3)
        )
        assert (restored.version.version, restored.version.kind) == (4, graph_enums_pb2.RESTORE)
        assert Oracle.triples(db) == original
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(), mode=graph_enums_pb2.REPLACE, format=graph_enums_pb2.N_TRIPLES
        )
        replaced = await graph.import_graph(header, [f"<{EX}k> <{EX}p> <{EX}l> .\n".encode()])
        assert (replaced.triples_added, replaced.triples_removed, replaced.version.version) == (1, 6, 5)
        dropped = await graph.drop_graph(
            graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=replaced.version.version)
        )
        assert dropped.purge_pending
        assert len(db.store) == 0
        assert [len(s) for s in made] == [0] * len(made)
