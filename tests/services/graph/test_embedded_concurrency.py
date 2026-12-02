"""Many callers on one ``EmbeddedGraphDb``: one commit wins a race, a retry replays, the event loop keeps running."""

import asyncio
from typing import Any

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build, make

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphServiceError, VersionConflictError

USERS = graph_enums_pb2.USERS
ORGS = graph_enums_pb2.ORGANIZATIONS


async def head(g: DefaultGraph, graph_id: str = "g", scope: int = USERS) -> Any:
    return (await g.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref(graph_id, scope)))).graph


@pytest.mark.concurrency
class TestRaces:
    async def test_parallel_patches_on_one_version_commit_exactly_once(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "0"), create_if_missing=True))
        racers = [alice.apply_patch(Build.patch("g", USERS, (f"s{i}", "p", i), expected_version=1)) for i in range(25)]
        outcomes = await asyncio.gather(*racers, return_exceptions=True)
        wins = [o for o in outcomes if not isinstance(o, BaseException)]
        losers = [o for o in outcomes if isinstance(o, BaseException)]
        assert len(wins) == 1
        assert len(losers) == 24
        assert all(isinstance(e, VersionConflictError) and e.reason == graph_enums_pb2.VERSION_CONFLICT for e in losers)
        assert all((e.expected_version, e.actual_version) == (1, 2) for e in losers if isinstance(e, GraphServiceError))
        info = await head(alice)
        assert (info.version, info.triple_count) == (2, 2)

    async def test_parallel_retries_with_one_key_commit_once_and_replay(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "0"), create_if_missing=True))
        request = Build.patch("g", USERS, ("b", "p", "1"), idempotency_key="k" * 20)
        results = await asyncio.gather(*[alice.apply_patch(request) for _ in range(25)])
        assert sum(not r.idempotent_replay for r in results) == 1
        assert {r.version.version for r in results} == {2}
        assert (await head(alice)).version == 2

    async def test_the_same_key_for_another_request_is_refused_even_in_parallel(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "0"), create_if_missing=True))
        one = Build.patch("g", USERS, ("b", "p", "1"), idempotency_key="k" * 20)
        two = Build.patch("g", USERS, ("c", "p", "2"), idempotency_key="k" * 20)
        outcomes = await asyncio.gather(alice.apply_patch(one), alice.apply_patch(two), return_exceptions=True)
        assert sum(isinstance(o, BaseException) for o in outcomes) == 1
        assert (await head(alice)).version == 2

    async def test_parallel_creates_of_one_graph_make_one_graph(self, db) -> None:
        callers = [make(db, "alice") for _ in range(10)]
        request = graph_dto_pb2.CreateGraphRequest(ref=Build.ref("same"), schema_mode=graph_enums_pb2.OPEN)
        outcomes = await asyncio.gather(*[c.create_graph(request) for c in callers], return_exceptions=True)
        assert sum(not isinstance(o, BaseException) for o in outcomes) == 1
        assert len(db.graphs) == 1
        assert db.scope_graphs[callers[0].user_id, callers[0].organization_id] == 1

    async def test_users_of_one_database_never_see_a_half_written_graph(self, db) -> None:
        writer, reader = make(db, "alice"), make(db, "alice")
        await writer.apply_patch(Build.patch("g", USERS, ("a", "p", "0"), create_if_missing=True))

        async def write() -> None:
            for i in range(30):
                await writer.apply_patch(Build.patch("g", USERS, (f"w{i}", "p", i), (f"x{i}", "p", i)))

        async def read() -> None:
            for _ in range(60):
                info = await head(reader)
                assert info.triple_count == 1 + 2 * (info.version - 1)  # a version holds both triples of its patch

        await asyncio.gather(write(), read())
        assert (await head(reader)).version == 31

    async def test_a_batch_commits_all_its_graphs_or_none_under_load(self, alice) -> None:
        for name in ("a", "b"):
            await alice.apply_patch(Build.patch(name, USERS, ("s", "p", "0"), create_if_missing=True))

        def batch(expected_b: int) -> graph_dto_pb2.ApplyBatchRequest:
            items = [
                graph_dto_pb2.BatchItem(ref=Build.ref("a"), patch=Build.add(("n", "p", "1")), expected_version=1),
                graph_dto_pb2.BatchItem(
                    ref=Build.ref("b"), patch=Build.add(("n", "p", "1")), expected_version=expected_b
                ),
            ]
            return graph_dto_pb2.ApplyBatchRequest(items=items)

        outcomes = await asyncio.gather(*[alice.apply_batch(batch(1)) for _ in range(6)], return_exceptions=True)
        assert sum(not isinstance(o, BaseException) for o in outcomes) == 1
        assert (await head(alice, "a")).version == (await head(alice, "b")).version == 2
        with pytest.raises(VersionConflictError):  # item b is stale: item a, staged first, is taken back
            await alice.apply_batch(batch(1))
        assert (await head(alice, "a")).version == 2
        rows = [
            f
            async for f in alice.query(
                graph_dto_pb2.QueryRequest(
                    sparql="SELECT ?s WHERE { ?s ?p ?o }",
                    graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("a"))]),
                )
            )
        ]
        assert len(rows[1].solutions.rows) == 2  # not three: the refused batch left nothing in the store

    async def test_a_refused_gated_write_leaves_the_store_as_it_was(self, alice) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO-BAD",
            sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s <http://example.org/bad> ?o } }",
            pass_when=graph_enums_pb2.EMPTY,
        )
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "0"), create_if_missing=True))
        request = Build.patch("g", USERS, ("a", "bad", "1"), ("b", "p", "2"))
        request.call_gates.append(gate)
        with pytest.raises(GraphServiceError) as info:
            await alice.apply_patch(request)
        assert info.value.reason == graph_enums_pb2.GATE_VIOLATION
        info_after = await head(alice)
        assert (info_after.version, info_after.triple_count) == (1, 1)
        again = Build.patch(
            "g", USERS, ("a", "bad", "1"), ("b", "p", "2")
        )  # nothing stayed staged: it is all new again
        assert (await alice.apply_patch(again)).triples_added == 2


@pytest.mark.concurrency
class TestEventLoop:
    async def test_a_long_query_does_not_block_the_loop(self, alice) -> None:
        await alice.apply_patch(
            Build.patch("g", USERS, *[(f"s{i}", "p", i) for i in range(500)], create_if_missing=True)
        )
        ticks = 0
        stop = False

        async def ticker() -> None:
            nonlocal ticks
            while not stop:
                await asyncio.sleep(0.002)
                ticks += 1

        task = asyncio.create_task(ticker())
        dataset = graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref())])
        request = graph_dto_pb2.QueryRequest(
            sparql="SELECT * WHERE { ?a ?p ?b . ?c ?p ?d }",
            graphs=dataset,
            max_rows=30_000,
            max_bytes=64 * 1024 * 1024,
            timeout_ms=30_000,
        )
        frames = [f async for f in alice.query(request)]
        stop = True
        await task
        assert frames[-1].trailer.row_count == 30_000
        assert ticks >= 10  # the loop ran while the rows were computed in a worker thread

    async def test_two_strategies_share_one_lock(self, db) -> None:
        a, b = make(db, "alice"), make(db, "bob")
        assert a.db.lock is b.db.lock
        await asyncio.gather(
            a.apply_patch(Build.patch("g", USERS, ("a", "p", "1"), create_if_missing=True)),
            b.apply_patch(Build.patch("g", USERS, ("b", "p", "1"), create_if_missing=True)),
        )
        assert len(db.graphs) == 2

    async def test_an_organization_graph_takes_writers_of_every_member(self, db) -> None:
        admin = make(db, "root", role=common_enums_pb2.ORG_ADMIN)
        members = [make(db, f"u{i}") for i in range(5)]
        await admin.apply_patch(Build.patch("shared", ORGS, ("a", "p", "0"), create_if_missing=True))
        acl = graph_dto_pb2.SetGraphAclRequest(
            ref=Build.ref("shared", ORGS),
            entries=[graph_messages_pb2.AclEntry(role=common_enums_pb2.ORG_MEMBER, action=graph_enums_pb2.EDIT)],
            expected_acl_version=1,
        )
        await admin.set_graph_acl(acl)
        results = await asyncio.gather(*[
            m.apply_patch(Build.patch("shared", ORGS, (f"m{i}", "p", i))) for i, m in enumerate(members)
        ])
        assert sorted(r.version.version for r in results) == [2, 3, 4, 5, 6]
