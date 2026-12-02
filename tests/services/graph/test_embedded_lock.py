"""A query holds the db lock only to resolve its dataset: a query past its deadline blocks nothing.

Covers the lock-free engine step, the staging epoch that keeps it from reading a delta a write takes back, and the
bound on engine threads left behind by queries that went past their deadline.
"""

import asyncio
import threading
import time
from typing import Any

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build, make

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphServiceError, GraphTransportError
from digitalkin.services.graph.embedded.gates import EmbeddedGates

USERS = graph_enums_pb2.USERS
CROSS = "SELECT (COUNT(*) AS ?n) WHERE { ?a ?p ?b . ?c ?p ?d . ?e ?p ?f }"
ROWS = "SELECT ?s WHERE { ?s ?p ?o }"


class Probe:
    """Builders and clocks shared by the tests."""

    @staticmethod
    async def seed(g: DefaultGraph, count: int = 150) -> None:
        await g.apply_patch(Build.patch("g", USERS, *[(f"s{i}", "p", i) for i in range(count)], create_if_missing=True))

    @staticmethod
    async def ask(g: DefaultGraph, sparql: str, timeout_ms: int = 5000) -> list[Any]:
        request = graph_dto_pb2.QueryRequest(
            sparql=sparql,
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref())]),
            timeout_ms=timeout_ms,
        )
        return [f async for f in g.query(request)]

    @staticmethod
    async def settled(db: EmbeddedGraphDb, seconds: float = 20) -> None:
        """Wait until every engine evaluation that went past its deadline has returned."""
        end = time.monotonic() + seconds
        while db.overdue and time.monotonic() < end:
            await asyncio.sleep(0.02)
        assert db.overdue == 0


@pytest.mark.concurrency
class TestAQueryPastItsDeadlineHoldsNoLock:
    async def test_a_cross_product_past_its_deadline_blocks_neither_a_write_nor_a_read(self, db, alice) -> None:
        await Probe.seed(alice)
        with pytest.raises(GraphServiceError) as info:
            await Probe.ask(alice, CROSS, timeout_ms=100)
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        assert db.overdue == 1  # the engine is still computing the 3.4 million rows
        started = time.perf_counter()
        written = await alice.apply_patch(Build.patch("g", USERS, ("late", "p", 1)))
        write_ms = (time.perf_counter() - started) * 1000
        started = time.perf_counter()
        info_after = (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))).graph
        read_ms = (time.perf_counter() - started) * 1000
        assert written.triples_added == 1
        assert info_after.triple_count == 151
        assert write_ms < 300, f"the write waited {write_ms:.0f} ms behind a query past its deadline"
        assert read_ms < 300, f"GetGraph waited {read_ms:.0f} ms behind a query past its deadline"
        await Probe.settled(db)

    async def test_a_blocked_engine_blocks_neither_a_write_nor_a_read_and_frees_its_thread_when_it_returns(
        self, db, alice, monkeypatch
    ) -> None:
        await Probe.seed(alice, 5)
        release, entered = threading.Event(), threading.Event()
        real = DefaultGraph._execute

        def stuck(self: Any, store: Any, ds: Any, sparql: str, subst: Any) -> Any:
            entered.set()
            release.wait(20)
            return real(store, ds, sparql, subst)

        monkeypatch.setattr(DefaultGraph, "_execute", stuck)
        with pytest.raises(GraphServiceError) as info:
            await Probe.ask(alice, ROWS, timeout_ms=50)
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        assert entered.is_set()
        assert db.overdue == 1
        for i in range(5):  # nothing waits for the stuck evaluation
            started = time.perf_counter()
            await alice.apply_patch(Build.patch("g", USERS, (f"w{i}", "p", i)))
            await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))
            await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref()))
            assert time.perf_counter() - started < 0.3
        release.set()
        await Probe.settled(db)

    async def test_a_cancelled_caller_leaves_a_running_evaluation_counted(self, db, alice, monkeypatch) -> None:
        await Probe.seed(alice, 5)
        release, entered = threading.Event(), threading.Event()

        def stuck(self: Any, store: Any, ds: Any, sparql: str, subst: Any) -> Any:
            entered.set()
            release.wait(20)
            raise RuntimeError

        monkeypatch.setattr(DefaultGraph, "_execute", stuck)
        task = asyncio.create_task(Probe.ask(alice, ROWS))
        while not entered.is_set():
            await asyncio.sleep(0.005)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert db.overdue == 1
        release.set()
        await Probe.settled(db)


@pytest.mark.concurrency
class TestEngineSlots:
    async def test_once_every_slot_holds_a_query_past_its_deadline_a_new_one_waits_for_its_own_deadline(
        self, alice_slots, monkeypatch
    ) -> None:
        db, g = alice_slots
        await Probe.seed(g, 5)
        release = threading.Event()
        real = DefaultGraph._execute

        def stuck(self: Any, store: Any, ds: Any, sparql: str, subst: Any) -> Any:
            if not release.is_set():
                release.wait(20)
            return real(store, ds, sparql, subst)

        monkeypatch.setattr(DefaultGraph, "_execute", stuck)
        for _ in range(2):
            with pytest.raises(GraphServiceError) as info:
                await Probe.ask(g, ROWS, timeout_ms=50)
            assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        assert db.overdue == 2
        with pytest.raises(GraphServiceError) as info:
            await Probe.ask(g, ROWS, timeout_ms=100)  # queued behind the held slots, gives up at its deadline
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        await g.apply_patch(Build.patch("g", USERS, ("w", "p", 1)))  # the writes still run
        release.set()
        await Probe.settled(db)
        rows = await Probe.ask(g, ROWS)  # the slots are free again
        assert rows[-1].trailer.row_count == 6

    async def test_more_queries_than_slots_all_run_when_none_is_overdue(self, alice_slots) -> None:
        db, g = alice_slots
        db.org_places = 100  # one organization asks for every place here
        await Probe.seed(g, 20)
        results = await asyncio.gather(*[Probe.ask(g, ROWS) for _ in range(12)])
        assert [r[-1].trailer.row_count for r in results] == [20] * 12
        assert db.overdue == 0

    async def test_a_query_waiting_for_a_thread_gives_up_at_its_deadline_and_is_not_counted(
        self, alice_slots, monkeypatch
    ) -> None:
        db, g = alice_slots
        await Probe.seed(g, 5)
        release = threading.Event()
        real = DefaultGraph._execute

        def slow(self: Any, store: Any, ds: Any, sparql: str, subst: Any) -> Any:
            release.wait(20)
            return real(store, ds, sparql, subst)

        monkeypatch.setattr(DefaultGraph, "_execute", slow)
        holders = [asyncio.create_task(Probe.ask(g, ROWS, timeout_ms=3000)) for _ in range(2)]
        await asyncio.sleep(0.2)
        with pytest.raises(GraphServiceError) as info:
            await Probe.ask(g, ROWS, timeout_ms=100)  # no free engine thread: it queues, then times out
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        assert db.overdue == 0
        release.set()
        assert all(r[-1].trailer.row_count == 5 for r in await asyncio.gather(*holders))


@pytest.fixture
def alice_slots() -> tuple[EmbeddedGraphDb, DefaultGraph]:
    db = EmbeddedGraphDb(engine_slots=2)
    return db, make(db)


@pytest.mark.concurrency
class TestNoDirtyRead:
    async def test_a_query_that_started_while_a_write_was_staged_then_discarded_runs_again(
        self, db, alice, monkeypatch
    ) -> None:
        """The write stages ``dirty`` for its gate, the gate refuses it; the reader must never report ``dirty``."""
        await Probe.seed(alice, 3)
        resolved, staged, queried = threading.Event(), threading.Event(), threading.Event()
        real_execute, real_evaluate = DefaultGraph._execute, EmbeddedGates.evaluate
        attempts: list[int] = []

        def execute(self: Any, store: Any, ds: Any, sparql: str, subst: Any) -> Any:
            attempts.append(1)
            if len(attempts) == 1:
                resolved.set()  # the lock is free again: the write may now stage
                assert staged.wait(10)
            result = real_execute(store, ds, sparql, subst)
            queried.set()
            return result

        def evaluate(*args: Any, **kwargs: Any) -> Any:
            staged.set()  # the delta is in the live store now
            assert queried.wait(10)  # the reader evaluated while it was there
            return real_evaluate(*args, **kwargs)

        monkeypatch.setattr(DefaultGraph, "_execute", execute)
        monkeypatch.setattr(EmbeddedGates, "evaluate", staticmethod(evaluate))
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO-DIRTY",
            sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s <http://example.org/p> 777 } }",
            pass_when=graph_enums_pb2.EMPTY,
        )
        write = Build.patch("g", USERS, ("dirty", "p", 777))
        write.call_gates.append(gate)

        async def refused_write() -> None:
            while not resolved.is_set():
                await asyncio.sleep(0.002)
            with pytest.raises(GraphServiceError) as info:
                await alice.apply_patch(write)
            assert info.value.reason == graph_enums_pb2.GATE_VIOLATION

        frames, _ = await asyncio.gather(Probe.ask(alice, ROWS), refused_write())
        rows = [r.values[0].iri for f in frames if f.WhichOneof("frame") == "solutions" for r in f.solutions.rows]
        assert sorted(rows) == [f"http://example.org/s{i}" for i in range(3)]
        assert len(attempts) == 2  # the first evaluation overlapped the staging: it was resolved and run again
        assert len(db.store) == 3

    async def test_a_query_overlapping_a_staging_twice_is_refused_as_retryable(self, db, alice, monkeypatch) -> None:
        await Probe.seed(alice, 3)
        real = DefaultGraph._execute
        rec = next(iter(db.graphs.values()))

        def overlapped(self: Any, store: Any, ds: Any, sparql: str, subst: Any) -> Any:
            rec.epoch += 1  # a write staged on the graph while the query started
            return real(store, ds, sparql, subst)

        monkeypatch.setattr(DefaultGraph, "_execute", overlapped)
        with pytest.raises(GraphTransportError) as info:
            await Probe.ask(alice, ROWS)
        assert (info.value.code, info.value.retryable) == ("UNAVAILABLE", True)

    async def test_a_past_version_is_read_from_a_private_store_and_needs_no_retry(self, db, alice, monkeypatch) -> None:
        await Probe.seed(alice, 3)
        await alice.apply_patch(Build.patch("g", USERS, ("later", "p", 1)))
        rec = next(iter(db.graphs.values()))
        real = DefaultGraph._execute

        def overlapped(self: Any, store: Any, ds: Any, sparql: str, subst: Any) -> Any:
            rec.epoch += 1  # a staging of the live graph does not touch the private store
            return real(store, ds, sparql, subst)

        monkeypatch.setattr(DefaultGraph, "_execute", overlapped)
        request = graph_dto_pb2.QueryRequest(
            sparql=ROWS,
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref(), at_version=1)]),
        )
        frames = [f async for f in alice.query(request)]
        assert frames[-1].trailer.row_count == 3

    async def test_readers_never_see_half_of_a_write(self, db) -> None:
        """Each patch swaps a pair of triples (remove, then add): every count a reader gets is the pair."""
        writer, reader = make(db), make(db)
        await writer.apply_patch(Build.patch("g", USERS, ("a0", "p", 0), ("b0", "p", 0), create_if_missing=True))
        counts: list[int] = []
        done = False

        async def write() -> None:
            nonlocal done
            for i in range(1, 60):
                swap = graph_messages_pb2.PatchBody(
                    operations=[
                        graph_messages_pb2.PatchOperation(remove=Build.triple(f"a{i - 1}", "p", i - 1)),
                        graph_messages_pb2.PatchOperation(remove=Build.triple(f"b{i - 1}", "p", i - 1)),
                        *Build.add((f"a{i}", "p", i), (f"b{i}", "p", i)).operations,
                    ]
                )
                await writer.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=swap))
            done = True

        async def read() -> None:
            while not done:
                try:
                    frames = await Probe.ask(reader, "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }")
                except GraphTransportError as e:  # two overlaps in a row: refused, never wrong
                    assert e.retryable
                    continue
                counts.append(int(frames[1].solutions.rows[0].values[0].literal.lexical))

        await asyncio.gather(write(), *[read() for _ in range(3)])
        assert counts
        assert set(counts) == {2}


class TestStagingEpoch:
    async def test_every_stage_and_take_back_bumps_the_epoch_of_its_graph_only(self, db, alice) -> None:
        await Probe.seed(alice, 2)
        await alice.apply_patch(Build.patch("other", USERS, ("a", "p", 1), create_if_missing=True))
        names = {rec.graph_id: rec for rec in db.graphs.values()}
        before = {name: rec.epoch for name, rec in names.items()}
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO", sparql="SELECT ?s WHERE { ?s <http://example.org/p> 9 }", pass_when=graph_enums_pb2.EMPTY
        )
        refused = Build.patch("g", USERS, ("x", "p", 9))
        refused.call_gates.append(gate)
        with pytest.raises(GraphServiceError):
            await alice.apply_patch(refused)
        assert names["g"].epoch == before["g"] + 2  # staged, then taken back
        assert names["other"].epoch == before["other"]
