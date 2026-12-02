"""A query holds the db lock only to resolve its dataset: a query past its deadline blocks nothing.

Covers the lock-free engine step, the staging epoch that keeps it from reading a delta a write takes back, and the
slots held by queries past their deadline. Interleavings are forced: the engine's ``_execute`` and the gates'
``evaluate`` are wrapped to wait at a gate and then delegate to the real code; the event loop's clock and the db
clock move only when a test moves them.
"""

import asyncio
import logging
import threading
from typing import Any

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build, make

from digitalkin.services.graph import (
    DefaultGraph,
    EmbeddedGraphDb,
    GateViolationError,
    GraphTransportError,
    QueryRefusedError,
)
from digitalkin.services.graph.embedded.db import EngineSlot
from digitalkin.services.graph.embedded.gates import EmbeddedGates

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(30)]


class Probe:
    """Builders shared by the tests."""

    ROWS = "SELECT ?s WHERE { ?s ?p ?o }"
    USERS = graph_enums_pb2.USERS

    @staticmethod
    async def seed(g: DefaultGraph, count: int, graph_id: str = "g") -> None:
        """Create a graph of ``count`` triples ``s<i> p <i>``.

        Args:
            g: The strategy.
            count: Triples.
            graph_id: The graph.
        """
        await g.apply_patch(
            Build.patch(graph_id, Probe.USERS, *[(f"s{i}", "p", i) for i in range(count)], create_if_missing=True)
        )

    @staticmethod
    def request(sparql: str, *, timeout_ms: int = 5000, at_version: int | None = None) -> graph_dto_pb2.QueryRequest:
        """A query over the graph ``g``.

        Args:
            sparql: The query.
            timeout_ms: Its deadline.
            at_version: A past version to read.

        Returns:
            The request.
        """
        dg = graph_messages_pb2.DatasetGraph(ref=Build.ref())
        if at_version is not None:
            dg.at_version = at_version
        return graph_dto_pb2.QueryRequest(
            sparql=sparql, graphs=graph_dto_pb2.DatasetGraphs(graphs=[dg]), timeout_ms=timeout_ms
        )

    @staticmethod
    async def ask(g: DefaultGraph, sparql: str = ROWS, **kw: Any) -> list[Any]:
        """Run a query over ``g`` and collect its frames.

        Args:
            g: The strategy.
            sparql: The query.
            **kw: ``timeout_ms`` / ``at_version``.

        Returns:
            The frames.
        """
        return [f async for f in g.query(Probe.request(sparql, **kw))]

    @staticmethod
    def subjects(frames: list[Any]) -> list[str]:
        """The sorted ``?s`` IRIs of a SELECT.

        Args:
            frames: The frames.

        Returns:
            The IRIs.
        """
        return sorted(r.values[0].iri for f in frames if f.WhichOneof("frame") == "solutions" for r in f.solutions.rows)

    @staticmethod
    def iris(count: int) -> list[str]:
        """The sorted subjects ``s0..s<count-1>``.

        Args:
            count: How many.

        Returns:
            The IRIs.
        """
        return sorted(f"http://example.org/s{i}" for i in range(count))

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


class FrozenClock:
    """A db clock that never moves: the per-row deadline never passes on its own."""

    def __call__(self) -> float:
        """Read the clock.

        Returns:
            Always 0.
        """
        return 0.0


class LoopClock:
    """The running event loop's clock, moved by hand: a deadline passes only when the test advances it."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Freeze the clock of the running loop.

        Args:
            monkeypatch: Restores the loop's own clock after the test.
        """
        loop = asyncio.get_running_loop()
        self.now = loop.time()
        monkeypatch.setattr(loop, "time", self.read)

    def read(self) -> float:
        """Read the clock.

        Returns:
            The current loop time.
        """
        return self.now

    async def advance(self, seconds: float) -> None:
        """Move the clock and give the loop a few turns to fire the timers that fell due.

        Args:
            seconds: How far to move.
        """
        self.now += seconds
        for _ in range(3):
            await asyncio.sleep(0)


class TrackedDb(EmbeddedGraphDb):
    """The real db, counting the queries it queued and the engine threads that returned."""

    def __post_init__(self) -> None:
        """Build the engine threads and the counters."""
        super().__post_init__()
        self.returned = threading.Semaphore(0)
        self.queued = threading.Semaphore(0)

    def admit(self, slot: EngineSlot) -> bool:
        """Admit, counting a query that has to wait.

        Args:
            slot: The query's admission state.

        Returns:
            What the real admission returns.
        """
        taken = super().admit(slot)
        if not taken:
            self.queued.release()
        return taken

    def release(self, slot: EngineSlot) -> None:
        """Free the slot, then count the return.

        Args:
            slot: The finished query.
        """
        super().release(slot)
        self.returned.release()

    @staticmethod
    async def wait(counter: threading.Semaphore, count: int = 1) -> None:
        """Wait until a counter was bumped ``count`` more times.

        Args:
            counter: ``returned`` or ``queued``.
            count: Bumps to wait for.
        """
        for _ in range(count):
            assert await asyncio.to_thread(counter.acquire, timeout=10)


class StuckEngine:
    """Every evaluation waits at a gate, then runs the real ``_execute`` (an interleaving, not a fake)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Wrap ``DefaultGraph._execute``.

        Args:
            monkeypatch: Undoes the wrap after the test.
        """
        self.gate = threading.Event()
        self.entries = threading.Semaphore(0)
        self.calls: list[str] = []
        real = DefaultGraph._execute

        def execute(graph: DefaultGraph, store: ox.Store, ds: Any, sparql: str, substitutions: Any) -> Any:
            self.calls.append(sparql)
            self.entries.release()
            self.gate.wait(20)
            return real(store, ds, sparql, substitutions)

        monkeypatch.setattr(DefaultGraph, "_execute", execute)

    async def entered(self, count: int = 1) -> None:
        """Wait until ``count`` more evaluations reached the gate.

        Args:
            count: Evaluations to wait for.
        """
        for _ in range(count):
            assert await asyncio.to_thread(self.entries.acquire, timeout=10)


class Overlap:
    """Make refused writes stage their delta while a reader evaluates (both delegate to the real code).

    Attempt ``k`` of the reader waits, right after its dataset was resolved, until write ``k`` staged its delta; the
    gates of write ``k`` then wait until the reader evaluated. Later attempts and writes run untouched.
    """

    GATE = graph_messages_pb2.GateDefinition(
        gate_id="NO-DIRTY",
        sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s <http://example.org/p> 777 } }",
        pass_when=graph_enums_pb2.EMPTY,
    )

    def __init__(self, monkeypatch: pytest.MonkeyPatch, overlaps: int) -> None:
        """Wrap ``DefaultGraph._execute`` and ``EmbeddedGates.evaluate``.

        Args:
            monkeypatch: Undoes the wraps after the test.
            overlaps: How many attempts of the reader overlap a staging.
        """
        self.resolved = [threading.Event() for _ in range(overlaps)]
        staged = [threading.Event() for _ in range(overlaps)]
        queried = [threading.Event() for _ in range(overlaps)]
        self.attempts: list[str] = []
        writes: list[int] = []
        real_execute, real_evaluate = DefaultGraph._execute, EmbeddedGates.evaluate

        def execute(graph: DefaultGraph, store: ox.Store, ds: Any, sparql: str, substitutions: Any) -> Any:
            k = len(self.attempts)
            self.attempts.append(sparql)
            if k < overlaps:
                self.resolved[k].set()
                assert staged[k].wait(10)
            result = real_execute(store, ds, sparql, substitutions)
            if k < overlaps:
                queried[k].set()
            return result

        def evaluate(*args: Any, **kwargs: Any) -> graph_messages_pb2.GateReport:
            k = len(writes)
            writes.append(k)
            if k < overlaps:
                staged[k].set()
                assert queried[k].wait(10)
            return real_evaluate(*args, **kwargs)

        monkeypatch.setattr(DefaultGraph, "_execute", execute)
        monkeypatch.setattr(EmbeddedGates, "evaluate", staticmethod(evaluate))

    @classmethod
    def dirty_write(cls) -> graph_dto_pb2.ApplyPatchRequest:
        """A write whose gate refuses the triple it stages.

        Returns:
            The request.
        """
        write = Build.patch("g", Probe.USERS, ("dirty", "p", 777))
        write.call_gates.append(cls.GATE)
        return write

    async def refused_write(self, g: DefaultGraph, k: int) -> None:
        """Once attempt ``k`` of the reader resolved its dataset, send a write its gate refuses.

        Args:
            g: The writer.
            k: The attempt to overlap.
        """
        assert await asyncio.to_thread(self.resolved[k].wait, 10)
        with pytest.raises(GateViolationError) as info:
            await g.apply_patch(self.dirty_write())
        assert info.value.reason == graph_enums_pb2.GATE_VIOLATION


@pytest.mark.concurrency
class TestAQueryHoldsNoLockWhileItEvaluates:
    async def test_an_evaluation_held_at_the_engine_blocks_neither_writes_nor_reads(self, monkeypatch) -> None:
        g = make(EmbeddedGraphDb(clock=FrozenClock()))
        await Probe.seed(g, 5)
        await Probe.seed(g, 1, "other")
        stuck = StuckEngine(monkeypatch)
        try:
            reader = asyncio.create_task(Probe.ask(g))
            await stuck.entered()
            written = await g.apply_patch(Build.patch("other", Probe.USERS, ("w", "p", 1)))
            details = await g.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))
            versions = await g.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref()))
            assert (written.version.version, written.triples_added) == (2, 1)
            assert (details.graph.version, details.graph.triple_count) == (1, 5)
            assert [v.version for v in versions.versions] == [1]
            assert not reader.done()
        finally:
            stuck.gate.set()
        assert Probe.subjects(await reader) == Probe.iris(5)
        assert stuck.calls == [Probe.ROWS]

    async def test_a_query_past_its_deadline_keeps_its_slot_and_blocks_nothing(
        self, monkeypatch, logs: pytest.LogCaptureFixture
    ) -> None:
        loop_clock = LoopClock(monkeypatch)
        db = TrackedDb(clock=FrozenClock())
        g = make(db)
        await Probe.seed(g, 5)
        stuck = StuckEngine(monkeypatch)
        try:
            reader = asyncio.create_task(Probe.ask(g, timeout_ms=1000))
            await stuck.entered()
            with logs.at_level(logging.INFO, logger="digitalkin"):
                await loop_clock.advance(1.0)
                with pytest.raises(QueryRefusedError) as info:
                    await reader
            assert (info.value.reason, info.value.message) == (
                graph_enums_pb2.QUERY_TIMEOUT,
                "the query exceeded its deadline",
            )
            assert Probe.lines(logs, "GRAPH-QUERY-SLOTS") == [
                "[VALIDATE GRAPH-QUERY-SLOTS] slot held past the deadline for 300 s"
            ]
            assert Probe.lines(logs, "GRAPH-QUERY-DEADLINE") == [
                "[VALIDATE GRAPH-QUERY-DEADLINE] _query_run exceeded its deadline"
            ]
            assert (db.running, db.overdue) == (1, 1)
            written = await g.apply_patch(Build.patch("g", Probe.USERS, ("late", "p", 1)))
            details = await g.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))
            assert (written.version.version, details.graph.triple_count) == (2, 6)
        finally:
            stuck.gate.set()
        await TrackedDb.wait(db.returned)
        assert (db.running, db.overdue, db.places) == (0, 0, {})

    async def test_a_cancelled_caller_leaves_its_evaluation_counted_until_it_returns(self, monkeypatch) -> None:
        db = TrackedDb(clock=FrozenClock())
        g = make(db)
        await Probe.seed(g, 5)
        stuck = StuckEngine(monkeypatch)
        try:
            reader = asyncio.create_task(Probe.ask(g))
            await stuck.entered()
            reader.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reader
            assert (db.running, db.overdue) == (1, 1)
        finally:
            stuck.gate.set()
        await TrackedDb.wait(db.returned)
        assert (db.running, db.overdue, db.places) == (0, 0, {})


@pytest.mark.concurrency
class TestEngineSlots:
    async def test_once_every_slot_holds_a_query_past_its_deadline_a_new_one_waits_for_its_own_deadline(
        self, monkeypatch
    ) -> None:
        loop_clock = LoopClock(monkeypatch)
        db = TrackedDb(engine_slots=2, clock=FrozenClock())
        g = make(db)
        await Probe.seed(g, 5)
        stuck = StuckEngine(monkeypatch)
        try:
            for _ in range(2):
                reader = asyncio.create_task(Probe.ask(g, timeout_ms=1000))
                await stuck.entered()
                await loop_clock.advance(1.0)
                with pytest.raises(QueryRefusedError):
                    await reader
            assert (db.running, db.overdue) == (2, 2)
            queued = asyncio.create_task(Probe.ask(g, timeout_ms=1000))
            await TrackedDb.wait(db.queued)
            await loop_clock.advance(1.0)
            with pytest.raises(QueryRefusedError) as info:
                await queued
            assert (info.value.reason, info.value.message) == (
                graph_enums_pb2.QUERY_TIMEOUT,
                "the query exceeded its deadline waiting for an engine slot",
            )
            assert (db.running, db.overdue, len(db.waiters)) == (2, 2, 0)
            written = await g.apply_patch(Build.patch("g", Probe.USERS, ("w", "p", 1)))
            assert written.version.version == 2
        finally:
            stuck.gate.set()
        await TrackedDb.wait(db.returned, 2)
        assert (db.running, db.overdue) == (0, 0)
        frames = await Probe.ask(g)
        assert frames[-1].trailer.row_count == 6
        assert len(stuck.calls) == 3

    async def test_more_queries_than_slots_all_run_when_none_is_overdue(self) -> None:
        db = EmbeddedGraphDb(engine_slots=2, org_places=100)
        g = make(db)
        await Probe.seed(g, 20)
        results = await asyncio.gather(*[Probe.ask(g) for _ in range(12)])
        assert [Probe.subjects(r) for r in results] == [Probe.iris(20)] * 12
        assert (db.running, db.overdue, len(db.waiters)) == (0, 0, 0)

    async def test_a_query_waiting_for_a_slot_gives_up_at_its_deadline_and_is_not_counted(self, monkeypatch) -> None:
        loop_clock = LoopClock(monkeypatch)
        db = TrackedDb(engine_slots=2, clock=FrozenClock())
        g = make(db)
        await Probe.seed(g, 5)
        stuck = StuckEngine(monkeypatch)
        try:
            holders = [asyncio.create_task(Probe.ask(g, timeout_ms=30_000)) for _ in range(2)]
            await stuck.entered(2)
            queued = asyncio.create_task(Probe.ask(g, timeout_ms=1000))
            await TrackedDb.wait(db.queued)
            await loop_clock.advance(1.0)
            with pytest.raises(QueryRefusedError) as info:
                await queued
            assert info.value.message == "the query exceeded its deadline waiting for an engine slot"
            assert (db.running, db.overdue, len(db.waiters)) == (2, 0, 0)
            assert not any(h.done() for h in holders)
        finally:
            stuck.gate.set()
        assert [Probe.subjects(r) for r in await asyncio.gather(*holders)] == [Probe.iris(5)] * 2
        assert len(stuck.calls) == 2


@pytest.mark.concurrency
class TestNoDirtyRead:
    async def test_a_query_that_overlapped_a_staging_runs_again_and_never_reports_it(
        self, monkeypatch, logs: pytest.LogCaptureFixture
    ) -> None:
        db = EmbeddedGraphDb()
        g = make(db)
        await Probe.seed(g, 3)
        overlap = Overlap(monkeypatch, 1)
        with logs.at_level(logging.INFO, logger="digitalkin"):
            reader = asyncio.create_task(Probe.ask(g))
            await overlap.refused_write(g, 0)
            frames = await reader
        assert Probe.subjects(frames) == Probe.iris(3)
        assert overlap.attempts == [Probe.ROWS, Probe.ROWS]
        assert Probe.lines(logs, "GRAPH-QUERY-UNLOCKED") == [
            "[VALIDATE GRAPH-QUERY-UNLOCKED] a write was staging on the dataset: attempt 1 discarded"
        ]
        assert len(db.store) == 3

    async def test_a_query_overlapping_a_staging_twice_is_refused_as_retryable(
        self, monkeypatch, logs: pytest.LogCaptureFixture
    ) -> None:
        db = EmbeddedGraphDb()
        g = make(db)
        await Probe.seed(g, 3)
        overlap = Overlap(monkeypatch, 2)
        with logs.at_level(logging.INFO, logger="digitalkin"):
            reader = asyncio.create_task(Probe.ask(g))
            await overlap.refused_write(g, 0)
            await overlap.refused_write(g, 1)
            with pytest.raises(GraphTransportError) as info:
                await reader
        assert (info.value.code, info.value.reason, info.value.retryable, str(info.value)) == (
            "UNAVAILABLE",
            "",
            True,
            "UNAVAILABLE: a write was staging on the graph while the query started",
        )
        assert len(overlap.attempts) == 2
        assert Probe.lines(logs, "GRAPH-QUERY-UNLOCKED") == [
            "[VALIDATE GRAPH-QUERY-UNLOCKED] a write was staging on the dataset: attempt 1 discarded",
            "[VALIDATE GRAPH-QUERY-UNLOCKED] a write was staging on the dataset: attempt 2 discarded",
        ]
        assert len(db.store) == 3

    async def test_a_past_version_is_read_from_a_private_store_and_needs_no_retry(
        self, monkeypatch, logs: pytest.LogCaptureFixture
    ) -> None:
        db = EmbeddedGraphDb()
        g = make(db)
        await Probe.seed(g, 3)
        await g.apply_patch(Build.patch("g", Probe.USERS, ("later", "p", 1)))
        overlap = Overlap(monkeypatch, 1)
        with logs.at_level(logging.INFO, logger="digitalkin"):
            reader = asyncio.create_task(Probe.ask(g, at_version=1))
            await overlap.refused_write(g, 0)
            frames = await reader
        assert Probe.subjects(frames) == Probe.iris(3)
        assert frames[0].header.graphs_read[0].past_version
        assert len(overlap.attempts) == 1
        assert Probe.lines(logs, "GRAPH-QUERY-UNLOCKED") == []

    async def test_readers_never_see_half_of_a_write(self) -> None:
        """Each patch swaps a pair of triples (remove, then add): every count a reader gets is the pair."""
        db = EmbeddedGraphDb()
        writer, reader = make(db), make(db)
        await writer.apply_patch(Build.patch("g", Probe.USERS, ("a0", "p", 0), ("b0", "p", 0), create_if_missing=True))
        counts: list[int] = []
        retried: list[GraphTransportError] = []
        done = asyncio.Event()

        async def write() -> None:
            for i in range(1, 60):
                swap = graph_messages_pb2.PatchBody(
                    operations=[
                        graph_messages_pb2.PatchOperation(remove=Build.triple(f"a{i - 1}", "p", i - 1)),
                        graph_messages_pb2.PatchOperation(remove=Build.triple(f"b{i - 1}", "p", i - 1)),
                        *Build.add((f"a{i}", "p", i), (f"b{i}", "p", i)).operations,
                    ]
                )
                await writer.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=swap))
            done.set()

        async def read() -> None:
            while not done.is_set():
                try:
                    frames = await Probe.ask(reader, "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }")
                except GraphTransportError as e:
                    retried.append(e)
                    continue
                counts.append(int(frames[1].solutions.rows[0].values[0].literal.lexical))

        await asyncio.gather(write(), *[read() for _ in range(3)])
        assert counts
        assert set(counts) == {2}
        assert all((e.code, e.retryable) == ("UNAVAILABLE", True) for e in retried)


@pytest.mark.unit
class TestStagingEpoch:
    GATE = graph_messages_pb2.GateDefinition(
        gate_id="NO", sparql="SELECT ?s WHERE { ?s <http://example.org/p> 9 }", pass_when=graph_enums_pb2.EMPTY
    )

    async def test_every_stage_and_take_back_bumps_the_epoch_of_its_graph_only(self, db, alice) -> None:
        await Probe.seed(alice, 2)
        await Probe.seed(alice, 1, "other")
        names = {rec.graph_id: rec for rec in db.graphs.values()}
        epochs = [(names["g"].epoch, names["other"].epoch)]
        refused = Build.patch("g", Probe.USERS, ("x", "p", 9))
        refused.call_gates.append(self.GATE)
        with pytest.raises(GateViolationError):
            await alice.apply_patch(refused)
        epochs.append((names["g"].epoch, names["other"].epoch))
        passed = Build.patch("g", Probe.USERS, ("y", "p", 8))
        passed.call_gates.append(self.GATE)
        await alice.apply_patch(passed)
        epochs.append((names["g"].epoch, names["other"].epoch))
        await alice.apply_patch(Build.patch("g", Probe.USERS, ("z", "p", 7)))
        epochs.append((names["g"].epoch, names["other"].epoch))
        unchanged = await alice.apply_patch(Build.patch("g", Probe.USERS, ("z", "p", 7)))
        epochs.append((names["g"].epoch, names["other"].epoch))
        assert unchanged.unchanged
        first = epochs[0][0]
        assert epochs == [
            (first, epochs[0][1]),
            (first + 2, epochs[0][1]),
            (first + 3, epochs[0][1]),
            (first + 4, epochs[0][1]),
            (first + 4, epochs[0][1]),
        ]
