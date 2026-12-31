"""The local engine admits queries like one shard of the graph back: 8 running, 32 waiting, then SHARD_UNAVAILABLE.

Interleavings are forced, never waited for: an engine body blocks on a gate and counts the threads that entered,
the db counts the threads that returned, the event loop's clock and the db clock move only when a test moves them.
"""

import asyncio
import logging
import threading
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2
from tests.services.graph.conftest import make

from digitalkin.services.graph import EmbeddedGraphDb, GraphTransportError, QueryRefusedError
from digitalkin.services.graph.embedded.db import EngineSlot
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Clock:
    """The db clock (monotonic seconds), moved by hand."""

    def __init__(self) -> None:
        """Start at 1000 s."""
        self.now = 1000.0

    def __call__(self) -> float:
        """Read the clock.

        Returns:
            The current time.
        """
        return self.now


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


class Body:
    """Engine bodies that block until the gate opens, counting the threads that entered."""

    def __init__(self) -> None:
        """Start with the gate closed."""
        self.gate = threading.Event()
        self.ran: list[int] = []
        self.entries = threading.Semaphore(0)

    @staticmethod
    def request(tag: int) -> graph_dto_pb2.QueryRequest:
        """A request that carries a tag.

        Args:
            tag: The number to carry.

        Returns:
            The request.
        """
        return graph_dto_pb2.QueryRequest(max_rows=tag)

    def run(self, request: graph_dto_pb2.QueryRequest) -> int:
        """The body: note the tag of the request, signal the entry, wait for the gate.

        Args:
            request: A request of ``request``.

        Returns:
            The tag, once the gate opens.
        """
        tag = request.max_rows
        self.ran.append(tag)
        self.entries.release()
        self.gate.wait(20)
        return tag

    async def entered(self, count: int = 1) -> None:
        """Wait until ``count`` more threads entered the body.

        Args:
            count: Entries to wait for.
        """
        for _ in range(count):
            assert await asyncio.to_thread(self.entries.acquire, timeout=10)


class TrackedDb(EmbeddedGraphDb):
    """The real db, counting the engine threads that returned."""

    def __post_init__(self) -> None:
        """Build the engine threads and the counter."""
        super().__post_init__()
        self.returned = threading.Semaphore(0)

    def release(self, slot: EngineSlot) -> None:
        """Free the slot, then count the return.

        Args:
            slot: The finished query.
        """
        super().release(slot)
        self.returned.release()

    async def returns(self, count: int = 1) -> None:
        """Wait until ``count`` more engine threads returned.

        Args:
            count: Returns to wait for.
        """
        for _ in range(count):
            assert await asyncio.to_thread(self.returned.acquire, timeout=10)


class GatedPool(ThreadPoolExecutor):
    """Engine threads that start a submitted call only once the gate opens."""

    def __init__(self) -> None:
        """Start with the gate closed."""
        super().__init__(4, thread_name_prefix="gated-engine")
        self.gate = threading.Event()

    def submit(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Future[Any]:
        """Run ``fn`` on a thread once the gate opens.

        Args:
            fn: The call.
            *args: Its arguments.
            **kwargs: Its keyword arguments.

        Returns:
            The future of the call.
        """
        gate = self.gate
        return super().submit(lambda: gate.wait(20) and fn(*args, **kwargs))


class Lines:
    """The lines of the ``digitalkin`` logger, the one of a slot held and the text of a saturated engine."""

    SATURATED = (
        "UNAVAILABLE [SHARD_UNAVAILABLE]: the local graph engine is saturated "
        "(no slot or queue place is left for this organization)"
    )
    HELD = "Query still running after its caller left: its engine slot is freed when it ends, or in 300 s"

    @staticmethod
    def of(caplog: pytest.LogCaptureFixture) -> list[str]:
        """The messages, in order.

        Args:
            caplog: The capture fixture.

        Returns:
            The messages.
        """
        return [r.getMessage() for r in caplog.records if r.name == "digitalkin" and WrittenLog.hides_content(r)]


@pytest.mark.unit
class TestAdmissionState:
    """The admission bookkeeping of ``EmbeddedGraphDb``, driven directly."""

    async def test_slots_then_queue_then_refusal(self, logs: pytest.LogCaptureFixture) -> None:
        db = EmbeddedGraphDb(engine_slots=2, engine_queue=2)
        a, b, c, d, e = (EngineSlot(org=o) for o in "abcde")
        assert [db.admit(a), db.admit(b), db.admit(c), db.admit(d)] == [True, True, False, False]
        assert (db.running, db.places, list(db.waiters)) == (2, {"a": 1, "b": 1}, [c, d])
        assert (a.counted, c.counted) == (True, False)
        with logs.at_level(logging.DEBUG, logger="digitalkin"), pytest.raises(GraphTransportError) as info:
            db.admit(e)
        assert (info.value.code, info.value.reason, info.value.retryable, str(info.value)) == (
            "UNAVAILABLE",
            "SHARD_UNAVAILABLE",
            True,
            Lines.SATURATED,
        )
        assert Lines.of(logs) == [
            "Local graph engine full for organization e: 2 queries running, 2 waiting, 0 of them its own"
        ]
        assert (db.running, db.places, list(db.waiters), e.counted) == (2, {"a": 1, "b": 1}, [c, d], False)

    async def test_a_freed_slot_goes_to_the_oldest_waiter(self) -> None:
        db = EmbeddedGraphDb(engine_slots=2)
        a, b, c, d = (EngineSlot(org=o) for o in "abcd")
        for slot in (a, b, c, d):
            db.admit(slot)
        db.release(a)
        assert (db.running, db.places, list(db.waiters)) == (2, {"b": 1, "c": 1}, [d])
        assert (a.done, a.counted, c.counted) == (True, False, True)
        await asyncio.sleep(0)
        assert c.granted is not None
        assert c.granted.done()
        assert d.granted is not None
        assert not d.granted.done()

    async def test_a_waiter_that_leaves_as_it_is_granted_hands_the_slot_on(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        a, b, c = (EngineSlot(org=o) for o in "abc")
        for slot in (a, b, c):
            db.admit(slot)
        db.release(a)
        db.abort(b)
        assert (db.running, db.places, list(db.waiters)) == (1, {"c": 1}, [])
        assert (b.counted, c.counted) == (False, True)

    async def test_a_queued_waiter_that_leaves_gives_up_its_place_only(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        a, b, c = (EngineSlot(org=o) for o in "abc")
        for slot in (a, b, c):
            db.admit(slot)
        db.abort(b)
        assert (db.running, db.places, list(db.waiters)) == (1, {"a": 1}, [c])

    async def test_a_waiter_whose_loop_is_gone_is_skipped(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        a, b, c = (EngineSlot(org=o) for o in "abc")
        for slot in (a, b, c):
            db.admit(slot)
        gone = asyncio.new_event_loop()
        gone.close()
        b.loop = gone
        db.release(a)
        assert (db.running, db.places, list(db.waiters)) == (1, {"c": 1}, [])
        assert (b.counted, c.counted) == (False, True)

    async def test_hold_of_a_body_that_never_started_abandons_it_and_frees_the_slot(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        a = EngineSlot(org="a")
        db.admit(a)
        db.hold(a)
        assert (a.abandoned, a.counted, db.running, db.places, db.overdue) == (True, False, 0, {}, 0)

    async def test_hold_of_a_running_body_keeps_the_slot_for_exactly_the_hold(
        self, logs: pytest.LogCaptureFixture
    ) -> None:
        clock = Clock()
        db = EmbeddedGraphDb(engine_slots=1, clock=clock)
        a = EngineSlot(org="a", started=True)
        db.admit(a)
        with logs.at_level(logging.DEBUG, logger="digitalkin"):
            db.hold(a)
        assert Lines.of(logs) == [Lines.HELD]
        assert (a.hold_until, db.held, db.running) == (1300.0, [a], 1)
        clock.now = 1299.999
        db.reap()
        assert (db.overdue, db.running, db.places) == (1, 1, {"a": 1})
        clock.now = 1300.0
        db.reap()
        assert (db.overdue, db.running, db.places, a.counted) == (0, 0, {}, False)
        db.release(a)
        assert (db.running, db.places, a.done) == (0, {}, True)

    async def test_the_return_of_a_held_body_frees_its_slot_once(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1, clock=Clock())
        a, b = EngineSlot(org="a", started=True), EngineSlot(org="b")
        db.admit(a)
        db.admit(b)
        db.hold(a)
        db.release(a)
        assert (db.overdue, db.running, db.places, b.counted) == (0, 1, {"b": 1}, True)
        db.release(a)
        assert (db.running, db.places) == (1, {"b": 1})

    async def test_hold_of_a_finished_body_does_nothing(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        a = EngineSlot(org="a", started=True)
        db.admit(a)
        db.release(a)
        db.hold(a)
        assert (db.overdue, db.running, a.abandoned) == (0, 0, False)


@pytest.mark.concurrency
class TestAdmission:
    async def test_8_running_and_32_waiting_are_accepted_and_the_41st_is_refused_retryable(self) -> None:
        db = EmbeddedGraphDb()
        graphs = [make(db, org=f"org{n}") for n in range(21)]
        body = Body()
        try:
            tasks = [
                asyncio.create_task(graphs[i // 2]._offload(body.run, Body.request(i), engine=True)) for i in range(40)
            ]
            await asyncio.sleep(0)
            assert (db.running, len(db.waiters)) == (8, 32)
            await body.entered(8)
            assert sorted(body.ran) == list(range(8))
            with pytest.raises(GraphTransportError) as info:
                await graphs[20]._offload(body.run, Body.request(40), engine=True)
            assert (info.value.code, info.value.reason, info.value.retryable, str(info.value)) == (
                "UNAVAILABLE",
                "SHARD_UNAVAILABLE",
                True,
                Lines.SATURATED,
            )
            assert "organizations:org20-00000000" not in db.places
        finally:
            body.gate.set()
        assert sorted(await asyncio.gather(*tasks)) == list(range(40))
        assert (db.running, len(db.waiters), db.places) == (0, 0, {})
        assert 40 not in body.ran

    async def test_a_queued_query_gives_up_at_its_own_deadline_not_before(self, monkeypatch) -> None:
        clock = LoopClock(monkeypatch)
        db = EmbeddedGraphDb(engine_slots=1)
        body = Body()
        try:
            holder = asyncio.create_task(make(db)._offload(body.run, Body.request(0), engine=True))
            queued = asyncio.create_task(
                make(db, org="other")._offload(body.run, Body.request(1), within=5.0, engine=True)
            )
            await asyncio.sleep(0)
            assert (db.running, len(db.waiters)) == (1, 1)
            await clock.advance(4.0)
            assert not queued.done()
            await clock.advance(1.0)
            with pytest.raises(QueryRefusedError) as info:
                await queued
            assert (info.value.reason, info.value.message) == (
                graph_enums_pb2.QUERY_TIMEOUT,
                "the query exceeded its deadline waiting for an engine slot",
            )
            assert (db.running, len(db.waiters)) == (1, 0)
        finally:
            body.gate.set()
        assert await holder == 0
        assert body.ran == [0]

    async def test_waiting_queries_run_in_arrival_order(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        body = Body()
        graphs = [make(db, org=f"org{n}") for n in range(4)]
        try:
            tasks = [
                asyncio.create_task(g._offload(body.run, Body.request(i), engine=True)) for i, g in enumerate(graphs)
            ]
            await asyncio.sleep(0)
            assert [w.org for w in db.waiters] == [f"organizations:org{n}-00000000" for n in (1, 2, 3)]
        finally:
            body.gate.set()
        assert await asyncio.gather(*tasks) == [0, 1, 2, 3]
        assert body.ran == [0, 1, 2, 3]


@pytest.mark.concurrency
class TestOverdueHold:
    async def test_a_slot_past_the_deadline_is_held_then_counts_as_free_after_exactly_300_s(
        self, monkeypatch, logs: pytest.LogCaptureFixture
    ) -> None:
        loop_clock, clock = LoopClock(monkeypatch), Clock()
        db = TrackedDb(engine_slots=1, clock=clock)
        stuck, quick = Body(), Body()
        quick.gate.set()
        try:
            task = asyncio.create_task(make(db)._offload(stuck.run, Body.request(0), within=5.0, engine=True))
            await stuck.entered()
            with logs.at_level(logging.DEBUG, logger="digitalkin"):
                await loop_clock.advance(5.0)
                with pytest.raises(QueryRefusedError) as info:
                    await task
            assert (info.value.reason, info.value.message) == (
                graph_enums_pb2.QUERY_TIMEOUT,
                "the query exceeded its deadline",
            )
            assert Lines.of(logs) == [
                Lines.HELD,
                f"Query not completed: [QUERY_TIMEOUT] ({Body.request(0).ByteSize()} bytes)",
            ]
            assert (db.running, db.overdue) == (1, 1)
            waiting = asyncio.create_task(make(db, org="other")._offload(quick.run, Body.request(1), engine=True))
            await asyncio.sleep(0)
            assert len(db.waiters) == 1
            clock.now += 299
            db.reap()
            await asyncio.sleep(0)
            assert not waiting.done()
            assert db.overdue == 1
            clock.now += 1
            db.reap()
            assert await waiting == 1
            await db.returns()
            assert (db.overdue, db.running, db.places) == (0, 0, {})
        finally:
            stuck.gate.set()
        await db.returns()
        assert (db.running, db.places) == (0, {})

    async def test_the_slot_is_freed_as_soon_as_the_thread_returns(self, monkeypatch) -> None:
        loop_clock = LoopClock(monkeypatch)
        db = TrackedDb(engine_slots=1, clock=Clock())
        stuck, quick = Body(), Body()
        quick.gate.set()
        try:
            task = asyncio.create_task(make(db)._offload(stuck.run, Body.request(0), within=5.0, engine=True))
            await stuck.entered()
            await loop_clock.advance(5.0)
            with pytest.raises(QueryRefusedError):
                await task
            waiting = asyncio.create_task(make(db, org="other")._offload(quick.run, Body.request(1), engine=True))
            await asyncio.sleep(0)
            assert len(db.waiters) == 1
        finally:
            stuck.gate.set()
        await db.returns()
        assert await waiting == 1
        await db.returns()
        assert (db.running, db.overdue, db.places) == (0, 0, {})

    async def test_a_cancelled_caller_keeps_the_slot_while_the_thread_runs(self) -> None:
        db = TrackedDb(engine_slots=1)
        body = Body()
        try:
            task = asyncio.create_task(make(db)._offload(body.run, Body.request(0), engine=True))
            await body.entered()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert (db.running, db.overdue) == (1, 1)
        finally:
            body.gate.set()
        await db.returns()
        assert (db.running, db.overdue, db.places) == (0, 0, {})

    async def test_a_caller_cancelled_before_its_body_started_frees_the_slot_and_the_body_never_runs(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        pool = db.engine = GatedPool()
        body = Body()
        try:
            task = asyncio.create_task(make(db)._offload(body.run, Body.request(0), engine=True))
            await asyncio.sleep(0)
            assert db.running == 1
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert (db.running, db.overdue, db.places) == (0, 0, {})
        finally:
            pool.gate.set()
            body.gate.set()
            await asyncio.to_thread(pool.shutdown, wait=True)
        assert body.ran == []
        assert (db.running, db.places) == (0, {})

    async def test_an_unexpected_failure_of_a_body_is_internal_and_frees_the_slot(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)

        def boom(_: graph_dto_pb2.QueryRequest) -> None:
            raise ZeroDivisionError

        with pytest.raises(GraphTransportError) as info:
            await make(db)._offload(boom, Body.request(0), engine=True)
        assert (info.value.code, info.value.retryable, str(info.value)) == (
            "INTERNAL",
            False,
            "INTERNAL: the local graph engine failed",
        )
        assert type(info.value.__cause__) is ZeroDivisionError
        assert (db.running, db.overdue, db.places) == (0, 0, {})


@pytest.mark.concurrency
class TestPlacesPerOrganization:
    async def test_an_organization_alone_takes_every_slot(self) -> None:
        db = EmbeddedGraphDb()
        g = make(db)
        body = Body()
        try:
            tasks = [asyncio.create_task(g._offload(body.run, Body.request(i), engine=True)) for i in range(8)]
            await asyncio.sleep(0)
            assert (db.running, db.places, len(db.waiters)) == (8, {"organizations:acme-00000000": 8}, 0)
        finally:
            body.gate.set()
        assert sorted(await asyncio.gather(*tasks)) == list(range(8))
        assert db.places == {}

    async def test_with_every_slot_taken_an_organization_holding_3_is_refused_and_another_queues(
        self, logs: pytest.LogCaptureFixture
    ) -> None:
        db = EmbeddedGraphDb()
        acme, other = make(db), make(db, org="other")
        body = Body()
        try:
            tasks = [asyncio.create_task(acme._offload(body.run, Body.request(i), engine=True)) for i in range(8)]
            await asyncio.sleep(0)
            with logs.at_level(logging.DEBUG, logger="digitalkin"), pytest.raises(GraphTransportError) as info:
                await acme._offload(body.run, Body.request(8), engine=True)
            assert (info.value.code, info.value.reason, info.value.retryable) == (
                "UNAVAILABLE",
                "SHARD_UNAVAILABLE",
                True,
            )
            assert Lines.of(logs) == [
                "Local graph engine full for organization organizations:acme-00000000: "
                "8 queries running, 0 waiting, 8 of them its own",
                f"Query not completed: [UNAVAILABLE SHARD_UNAVAILABLE] ({Body.request(8).ByteSize()} bytes)",
            ]
            queued = asyncio.create_task(other._offload(body.run, Body.request(9), engine=True))
            await asyncio.sleep(0)
            assert [w.org for w in db.waiters] == ["organizations:other-00000000"]
        finally:
            body.gate.set()
        assert await queued == 9
        assert sorted(await asyncio.gather(*tasks)) == list(range(8))
        assert 8 not in body.ran

    async def test_an_organization_holding_2_places_queues_and_holding_3_is_refused(self) -> None:
        db = EmbeddedGraphDb(engine_slots=2)
        a, b = make(db, org="a"), make(db, org="b")
        body = Body()
        try:
            tasks = [asyncio.create_task(a._offload(body.run, Body.request(i), engine=True)) for i in range(3)]
            await asyncio.sleep(0)
            assert (db.running, len(db.waiters)) == (2, 1)
            with pytest.raises(GraphTransportError) as info:
                await a._offload(body.run, Body.request(3), engine=True)
            assert info.value.reason == "SHARD_UNAVAILABLE"
            tasks.append(asyncio.create_task(b._offload(body.run, Body.request(4), engine=True)))
            await asyncio.sleep(0)
            assert [w.org for w in db.waiters] == ["organizations:a-00000000", "organizations:b-00000000"]
        finally:
            body.gate.set()
        assert await asyncio.gather(*tasks) == [0, 1, 2, 4]

    async def test_held_overdue_places_count_for_their_organization(self, monkeypatch) -> None:
        loop_clock, clock = LoopClock(monkeypatch), Clock()
        db = TrackedDb(engine_slots=3, clock=clock)
        a, b = make(db, org="a"), make(db, org="b")
        stuck, quick = Body(), Body()
        quick.gate.set()
        try:
            for i in range(3):
                task = asyncio.create_task(a._offload(stuck.run, Body.request(i), within=5.0, engine=True))
                await stuck.entered()
                await loop_clock.advance(5.0)
                with pytest.raises(QueryRefusedError):
                    await task
            assert (db.running, db.overdue, db.places) == (3, 3, {"organizations:a-00000000": 3})
            with pytest.raises(GraphTransportError) as info:
                await a._offload(quick.run, Body.request(3), engine=True)
            assert info.value.reason == "SHARD_UNAVAILABLE"
            waiting = asyncio.create_task(b._offload(quick.run, Body.request(4), engine=True))
            await asyncio.sleep(0)
            assert len(db.waiters) == 1
            clock.now += 300
            db.reap()
            assert await waiting == 4
            await db.returns()
            assert (db.running, db.overdue, db.places) == (0, 0, {})
        finally:
            stuck.gate.set()
        await db.returns(3)
        assert (db.running, db.places) == (0, {})
        assert quick.ran == [4]
