"""Many callers on one ``EmbeddedGraphDb``: one commit wins a race, a retry replays, the event loop keeps running."""

import asyncio
import logging
import threading
from typing import Any

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import (
    DefaultGraph,
    GateViolationError,
    GraphAlreadyExistsError,
    IdempotencyKeyReusedError,
    VersionConflictError,
)
from digitalkin.services.graph.embedded.gates import EmbeddedGates

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(30)]


class Look:
    """Read what a graph holds."""

    USERS = graph_enums_pb2.USERS
    ORGS = graph_enums_pb2.ORGANIZATIONS

    @staticmethod
    async def head(g: DefaultGraph, graph_id: str = "g", scope: int = USERS) -> graph_messages_pb2.GraphInfo:
        """The ``GraphInfo`` of a graph.

        Args:
            g: The strategy.
            graph_id: The graph.
            scope: Its scope.

        Returns:
            The info.
        """
        return (await g.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref(graph_id, scope)))).graph

    @staticmethod
    async def subjects(g: DefaultGraph, graph_id: str = "g", scope: int = USERS) -> list[str]:
        """The sorted local names of the subjects of a graph.

        Args:
            g: The strategy.
            graph_id: The graph.
            scope: Its scope.

        Returns:
            The names, ``EX`` removed.
        """
        request = graph_dto_pb2.QueryRequest(
            sparql="SELECT ?s WHERE { ?s ?p ?o }",
            graphs=graph_dto_pb2.DatasetGraphs(
                graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref(graph_id, scope))]
            ),
        )
        return sorted([
            r.values[0].iri.removeprefix(EX)
            async for f in g.query(request)
            if f.WhichOneof("frame") == "solutions"
            for r in f.solutions.rows
        ])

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


class Parked:
    """Park the first call of a wrapped engine step in its worker thread until the test opens the gate.

    The wrapper delegates to the real step: it orders events, it decides nothing. ``order`` records whether the event
    loop ran while the step was parked.
    """

    def __init__(self) -> None:
        """Start with the gate closed."""
        self.entered = threading.Event()
        self.gate = threading.Event()
        self.order: list[str] = []

    def park(self) -> None:
        """Signal the entry, wait for the gate, note the release (worker thread)."""
        if not self.entered.is_set():
            self.entered.set()
            self.gate.wait(5)
            self.order.append("step resumed")

    async def loop_ran(self) -> None:
        """Wait for the parked step on the event loop, note that the loop ran, open the gate."""
        assert await asyncio.to_thread(self.entered.wait, 10)
        self.order.append("loop ran")
        self.gate.set()


@pytest.mark.concurrency
class TestRaces:
    async def test_parallel_patches_on_one_version_commit_exactly_once(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", Look.USERS, ("a", "p", "0"), create_if_missing=True))
        racers = [
            alice.apply_patch(Build.patch("g", Look.USERS, (f"s{i}", "p", i), expected_version=1)) for i in range(25)
        ]
        outcomes = await asyncio.gather(*racers, return_exceptions=True)
        wins = [(i, o) for i, o in enumerate(outcomes) if isinstance(o, graph_messages_pb2.WriteResult)]
        losers = [o for o in outcomes if not isinstance(o, graph_messages_pb2.WriteResult)]
        assert len(wins) == 1
        winner, result = wins[0]
        assert (result.version.version, result.triples_added) == (2, 1)
        assert len(losers) == 24
        assert all(type(e) is VersionConflictError for e in losers)
        assert {(e.reason, e.message, e.expected_version, e.actual_version) for e in losers} == {  # type: ignore[union-attr]
            (graph_enums_pb2.VERSION_CONFLICT, "expected version 1, head is 2", 1, 2)
        }
        info = await Look.head(alice)
        assert (info.version, info.triple_count) == (2, 2)
        assert await Look.subjects(alice) == sorted(["a", f"s{winner}"])

    async def test_parallel_creates_of_one_graph_make_one_graph(self, db) -> None:
        callers = [make(db, "alice") for _ in range(10)]
        request = graph_dto_pb2.CreateGraphRequest(ref=Build.ref("same"), schema_mode=graph_enums_pb2.OPEN)
        outcomes = await asyncio.gather(*[c.create_graph(request) for c in callers], return_exceptions=True)
        created = [o for o in outcomes if isinstance(o, graph_dto_pb2.CreateGraphResult)]
        refused = [o for o in outcomes if not isinstance(o, graph_dto_pb2.CreateGraphResult)]
        assert len(created) == 1
        assert {(type(e), e.reason, e.message) for e in refused} == {  # type: ignore[union-attr]
            (GraphAlreadyExistsError, graph_enums_pb2.GRAPH_ALREADY_EXISTS, "graph 'same' already exists")
        }
        assert len(refused) == 9
        assert [r.uid for r in db.graphs.values()] == [created[0].graph.graph_uid]
        assert db.scope_graphs == {("users:alice", "organizations:acme-00000000"): 1}

    async def test_users_of_one_database_never_see_a_half_written_graph(self, db) -> None:
        writer, reader = make(db, "alice"), make(db, "alice")
        await writer.apply_patch(Build.patch("g", Look.USERS, ("a", "p", "0"), create_if_missing=True))
        seen: list[tuple[int, int]] = []
        done = asyncio.Event()

        async def write() -> None:
            for i in range(30):
                await writer.apply_patch(Build.patch("g", Look.USERS, (f"w{i}", "p", i), (f"x{i}", "p", i)))
            done.set()

        async def read() -> None:
            while not done.is_set():
                info = await Look.head(reader)
                seen.append((info.version, info.triple_count))

        await asyncio.gather(write(), read())
        assert seen
        assert all(count == 1 + 2 * (version - 1) for version, count in seen)
        assert (await Look.head(reader)).version == 31

    async def test_a_batch_commits_all_its_graphs_or_none_under_load(self, alice) -> None:
        for name in ("a", "b"):
            await alice.apply_patch(Build.patch(name, Look.USERS, ("s", "p", "0"), create_if_missing=True))

        def batch(subject: str) -> graph_dto_pb2.ApplyBatchRequest:
            items = [
                graph_dto_pb2.BatchItem(ref=Build.ref("a"), patch=Build.add((subject, "p", "1")), expected_version=1),
                graph_dto_pb2.BatchItem(ref=Build.ref("b"), patch=Build.add((subject, "p", "1")), expected_version=1),
            ]
            return graph_dto_pb2.ApplyBatchRequest(items=items)

        outcomes = await asyncio.gather(*[alice.apply_batch(batch(f"n{i}")) for i in range(6)], return_exceptions=True)
        wins = [i for i, o in enumerate(outcomes) if isinstance(o, graph_dto_pb2.BatchResult)]
        assert len(wins) == 1
        assert all(type(o) is VersionConflictError for o in outcomes if not isinstance(o, graph_dto_pb2.BatchResult))
        assert ((await Look.head(alice, "a")).version, (await Look.head(alice, "b")).version) == (2, 2)
        assert await Look.subjects(alice, "a") == await Look.subjects(alice, "b") == sorted(["s", f"n{wins[0]}"])

    async def test_a_stale_second_item_takes_the_staged_first_one_back(self, alice) -> None:
        await alice.apply_patch(Build.patch("a", Look.USERS, ("s", "p", "0"), create_if_missing=True))
        await alice.apply_patch(Build.patch("b", Look.USERS, ("s", "p", "0"), create_if_missing=True))
        await alice.apply_patch(Build.patch("b", Look.USERS, ("t", "p", "0")))
        stale = graph_dto_pb2.ApplyBatchRequest(
            items=[
                graph_dto_pb2.BatchItem(ref=Build.ref("a"), patch=Build.add(("n", "p", "1")), expected_version=1),
                graph_dto_pb2.BatchItem(ref=Build.ref("b"), patch=Build.add(("n", "p", "1")), expected_version=1),
            ]
        )
        with pytest.raises(VersionConflictError) as info:
            await alice.apply_batch(stale)
        assert (info.value.expected_version, info.value.actual_version) == (1, 2)
        assert (await Look.head(alice, "a")).version == 1
        assert await Look.subjects(alice, "a") == ["s"]

    async def test_a_refused_gated_write_leaves_the_store_as_it_was(self, db, alice) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO-BAD",
            sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s <http://example.org/bad> ?o } }",
            pass_when=graph_enums_pb2.EMPTY,
        )
        await alice.apply_patch(Build.patch("g", Look.USERS, ("a", "p", "0"), create_if_missing=True))
        request = Build.patch("g", Look.USERS, ("a", "bad", "1"), ("b", "p", "2"))
        request.call_gates.append(gate)
        with pytest.raises(GateViolationError) as info:
            await alice.apply_patch(request)
        assert [(v.gate_id, v.status, v.row_count) for v in info.value.gate_report.verdicts] == [
            ("NO-BAD", graph_enums_pb2.FAIL, 1)
        ]
        info_after = await Look.head(alice)
        assert (info_after.version, info_after.triple_count, len(db.store)) == (1, 1, 1)
        again = await alice.apply_patch(Build.patch("g", Look.USERS, ("a", "bad", "1"), ("b", "p", "2")))
        assert (again.triples_added, again.version.version) == (2, 2)


@pytest.mark.idempotency
class TestRetriesInParallel:
    async def test_parallel_retries_with_one_key_commit_once_and_replay(
        self, alice, logs: pytest.LogCaptureFixture
    ) -> None:
        await alice.apply_patch(Build.patch("g", Look.USERS, ("a", "p", "0"), create_if_missing=True))
        request = Build.patch("g", Look.USERS, ("b", "p", "1"), idempotency_key="k" * 20)
        with logs.at_level(logging.INFO, logger="digitalkin"):
            results = await asyncio.gather(*[alice.apply_patch(request) for _ in range(25)])
        assert sorted(r.idempotent_replay for r in results) == [False] + [True] * 24
        assert {(r.version.version, r.version.patch_id, r.triples_added) for r in results} == {
            (2, results[0].version.patch_id, 1)
        }
        assert (
            Look.lines(logs, "GRAPH-IDEMPOTENCY-ORG")
            == ["[VALIDATE GRAPH-IDEMPOTENCY-ORG] ApplyPatch replay served under its organization"] * 24
        )
        assert (await Look.head(alice)).version == 2

    async def test_the_same_key_for_another_request_is_refused_even_in_parallel(self, alice) -> None:
        await alice.apply_patch(Build.patch("g", Look.USERS, ("a", "p", "0"), create_if_missing=True))
        one = Build.patch("g", Look.USERS, ("b", "p", "1"), idempotency_key="k" * 20)
        two = Build.patch("g", Look.USERS, ("c", "p", "2"), idempotency_key="k" * 20)
        outcomes = await asyncio.gather(alice.apply_patch(one), alice.apply_patch(two), return_exceptions=True)
        refused = [o for o in outcomes if isinstance(o, BaseException)]
        assert len(refused) == 1
        assert type(refused[0]) is IdempotencyKeyReusedError
        assert (refused[0].reason, refused[0].message) == (  # type: ignore[attr-defined]
            graph_enums_pb2.IDEMPOTENCY_KEY_REUSED,
            "this idempotency key was used with a different request",
        )
        committed = "b" if isinstance(outcomes[0], graph_messages_pb2.WriteResult) else "c"
        assert (await Look.head(alice)).version == 2
        assert await Look.subjects(alice) == ["a", committed]


@pytest.mark.concurrency
class TestEventLoop:
    async def test_a_query_evaluates_off_the_event_loop(self, alice, monkeypatch) -> None:
        await alice.apply_patch(
            Build.patch("g", Look.USERS, *[(f"s{i}", "p", i) for i in range(5)], create_if_missing=True)
        )
        parked = Parked()
        real = DefaultGraph._execute

        def execute(graph: DefaultGraph, store: ox.Store, ds: Any, sparql: str, substitutions: Any) -> Any:
            parked.park()
            return real(store, ds, sparql, substitutions)

        monkeypatch.setattr(DefaultGraph, "_execute", execute)
        reader = asyncio.create_task(Look.subjects(alice))
        await parked.loop_ran()
        assert await reader == sorted(f"s{i}" for i in range(5))
        assert parked.order == ["loop ran", "step resumed"]

    async def test_a_gated_write_is_checked_off_the_event_loop(self, alice, monkeypatch) -> None:
        await alice.apply_patch(Build.patch("g", Look.USERS, ("a", "p", "0"), create_if_missing=True))
        parked = Parked()
        real = EmbeddedGates.evaluate

        def evaluate(*args: Any, **kwargs: Any) -> graph_messages_pb2.GateReport:
            parked.park()
            return real(*args, **kwargs)

        monkeypatch.setattr(EmbeddedGates, "evaluate", staticmethod(evaluate))
        request = Build.patch("g", Look.USERS, ("b", "p", "1"))
        request.call_gates.append(
            graph_messages_pb2.GateDefinition(
                gate_id="ANY", sparql="SELECT ?s WHERE { ?s <urn:never> ?o }", pass_when=graph_enums_pb2.EMPTY
            )
        )
        writer = asyncio.create_task(alice.apply_patch(request))
        await parked.loop_ran()
        result = await writer
        assert (result.version.version, result.gate_report.passed) == (2, True)
        assert parked.order == ["loop ran", "step resumed"]

    async def test_two_strategies_on_one_db_share_its_lock_and_its_graphs(self, db) -> None:
        a, b = make(db, "alice"), make(db, "bob")
        assert a.db.lock is b.db.lock is db.lock
        made = await asyncio.gather(
            a.apply_patch(Build.patch("g", Look.USERS, ("a", "p", "1"), create_if_missing=True)),
            b.apply_patch(Build.patch("g", Look.USERS, ("b", "p", "1"), create_if_missing=True)),
        )
        assert sorted((r.context_id, r.graph_id, r.responsible) for r in db.graphs.values()) == [
            ("users:alice", "g", "users:alice"),
            ("users:bob", "g", "users:bob"),
        ]
        assert made[0].graph.graph_uid != made[1].graph.graph_uid
        assert (await Look.subjects(a), await Look.subjects(b)) == (["a"], ["b"])

    async def test_an_organization_graph_takes_writers_of_every_member(self, db) -> None:
        admin = make(db, "root", role=common_enums_pb2.ORG_ADMIN)
        members = [make(db, f"u{i}") for i in range(5)]
        await admin.apply_patch(Build.patch("shared", Look.ORGS, ("a", "p", "0"), create_if_missing=True))
        acl = graph_dto_pb2.SetGraphAclRequest(
            ref=Build.ref("shared", Look.ORGS),
            entries=[graph_messages_pb2.AclEntry(role=common_enums_pb2.ORG_MEMBER, action=graph_enums_pb2.EDIT)],
            expected_acl_version=1,
        )
        await admin.set_graph_acl(acl)
        results = await asyncio.gather(*[
            m.apply_patch(Build.patch("shared", Look.ORGS, (f"m{i}", "p", i))) for i, m in enumerate(members)
        ])
        assert sorted(r.version.version for r in results) == [2, 3, 4, 5, 6]
        assert sorted(r.version.author_user_id for r in results) == [f"users:u{i}" for i in range(5)]
        info = await Look.head(admin, "shared", Look.ORGS)
        assert (info.version, info.triple_count) == (6, 6)
        assert await Look.subjects(admin, "shared", Look.ORGS) == sorted(["a"] + [f"m{i}" for i in range(5)])
