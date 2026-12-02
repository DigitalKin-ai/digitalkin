"""The local engine admits queries like one shard of the graph back: 8 running, 32 waiting, then SHARD_UNAVAILABLE."""

import asyncio
import threading
from collections.abc import Callable

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from tests.services.graph.conftest import make

from digitalkin.services.graph import EmbeddedGraphDb, GraphServiceError, GraphTransportError


class Clock:
    """A clock moved by hand."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Wait:
    """Polling helpers."""

    @staticmethod
    async def until(condition: Callable[[], bool]) -> None:
        for _ in range(1000):
            if condition():
                return
            await asyncio.sleep(0.005)
        pytest.fail("the condition never held")


class Body:
    """A blocking engine body: returns its tag once the gate opens."""

    def __init__(self) -> None:
        self.gate = threading.Event()

    def run(self, tag: int) -> int:
        self.gate.wait(20)
        return tag


@pytest.mark.concurrency
class TestAdmission:
    async def test_8_running_and_32_waiting_are_accepted_and_the_41st_is_refused_retryable(self) -> None:
        db = EmbeddedGraphDb()
        graphs = [make(db, org=f"org{n}") for n in range(21)]  # two places each: under the cap of an organization
        body = Body()
        tasks = [asyncio.create_task(graphs[i // 2]._offload(body.run, i, engine=True)) for i in range(40)]
        await Wait.until(lambda: db.running == 8 and len(db.waiters) == 32)
        with pytest.raises(GraphTransportError) as info:
            await graphs[20]._offload(body.run, 40, engine=True)
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "SHARD_UNAVAILABLE", True)
        body.gate.set()
        assert sorted(await asyncio.gather(*tasks)) == list(range(40))
        assert (db.running, len(db.waiters)) == (0, 0)

    async def test_a_queued_query_gives_up_at_its_own_deadline(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        g = make(db)
        body = Body()
        holder = asyncio.create_task(g._offload(body.run, 0, engine=True))
        await Wait.until(lambda: db.running == 1)
        with pytest.raises(GraphServiceError) as info:
            await make(db, org="other")._offload(body.run, 1, within=0.05, engine=True)
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        assert (db.running, len(db.waiters)) == (1, 0)  # the place in the queue is given up
        body.gate.set()
        assert await holder == 0

    async def test_waiting_queries_run_in_arrival_order(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        g = make(db)
        order: list[int] = []
        body = Body()
        graphs = [make(db, org=f"org{n}") for n in range(4)]

        def work(tag: int) -> int:
            order.append(tag)
            body.gate.wait(20)
            return tag

        first = asyncio.create_task(graphs[0]._offload(work, 0, engine=True))
        await Wait.until(lambda: db.running == 1)
        rest = []
        for i in (1, 2, 3):
            rest.append(asyncio.create_task(graphs[i]._offload(work, i, engine=True)))
            await Wait.until(lambda n=i: len(db.waiters) == n)
        body.gate.set()
        await asyncio.gather(first, *rest)
        assert order == [0, 1, 2, 3]


@pytest.mark.concurrency
class TestOverdueHold:
    async def test_a_slot_past_the_deadline_is_held_then_counts_as_free_after_5_minutes(self) -> None:
        clock = Clock()
        db = EmbeddedGraphDb(engine_slots=1, clock=clock)
        g = make(db)
        stuck, quick = Body(), Body()
        quick.gate.set()
        with pytest.raises(GraphServiceError) as info:
            await g._offload(stuck.run, 0, within=0.05, engine=True)
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        assert (db.running, db.overdue) == (1, 1)  # the thread still runs: the slot stays taken
        waiting = asyncio.create_task(make(db, org="other")._offload(quick.run, 1, engine=True))
        await Wait.until(lambda: len(db.waiters) == 1)
        clock.now += 299
        db.reap()
        assert not waiting.done()
        assert db.overdue == 1
        clock.now += 2  # 301 s after the deadline
        db.reap()
        assert await waiting == 1
        assert db.overdue == 0
        assert db.running == 0
        stuck.gate.set()  # the zombie thread returning later frees nothing twice
        await Wait.until(lambda: db.running == 0)
        assert db.running == 0

    async def test_the_slot_is_freed_as_soon_as_the_thread_returns(self) -> None:
        clock = Clock()
        db = EmbeddedGraphDb(engine_slots=1, clock=clock)
        g = make(db)
        stuck, quick = Body(), Body()
        quick.gate.set()
        with pytest.raises(GraphServiceError):
            await g._offload(stuck.run, 0, within=0.05, engine=True)
        waiting = asyncio.create_task(make(db, org="other")._offload(quick.run, 1, engine=True))
        await Wait.until(lambda: len(db.waiters) == 1)
        stuck.gate.set()  # before the 5 minutes
        assert await waiting == 1
        assert (db.running, db.overdue) == (0, 0)

    async def test_a_cancelled_caller_keeps_the_slot_while_the_thread_runs(self) -> None:
        db = EmbeddedGraphDb(engine_slots=1)
        g = make(db)
        body = Body()
        task = asyncio.create_task(g._offload(body.run, 0, engine=True))
        await Wait.until(lambda: db.running == 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert (db.running, db.overdue) == (1, 1)
        body.gate.set()
        await Wait.until(lambda: db.running == 0)


@pytest.mark.concurrency
class TestPlacesPerOrganization:
    async def test_an_organization_alone_takes_every_slot(self) -> None:
        db = EmbeddedGraphDb()
        g = make(db)
        body = Body()
        tasks = [asyncio.create_task(g._offload(body.run, i, engine=True)) for i in range(8)]
        await Wait.until(lambda: db.running == 8)
        assert db.places == {"organizations:acme-00000000": 8}
        body.gate.set()
        assert sorted(await asyncio.gather(*tasks)) == list(range(8))
        assert db.places == {}

    async def test_with_every_slot_taken_an_organization_holding_3_is_refused_and_another_queues(self) -> None:
        db = EmbeddedGraphDb()
        acme, other = make(db), make(db, org="other")
        body = Body()
        tasks = [asyncio.create_task(acme._offload(body.run, i, engine=True)) for i in range(8)]
        await Wait.until(lambda: db.running == 8)
        with pytest.raises(GraphTransportError) as info:
            await acme._offload(body.run, 8, engine=True)
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "SHARD_UNAVAILABLE", True)
        queued = asyncio.create_task(other._offload(body.run, 9, engine=True))
        await Wait.until(lambda: len(db.waiters) == 1)
        body.gate.set()
        assert await queued == 9
        assert sorted(await asyncio.gather(*tasks)) == list(range(8))

    async def test_an_organization_under_the_cap_queues(self) -> None:
        db = EmbeddedGraphDb(engine_slots=2)
        a, b = make(db, org="a"), make(db, org="b")
        body = Body()
        first = [asyncio.create_task(a._offload(body.run, i, engine=True)) for i in range(2)]
        await Wait.until(lambda: db.running == 2)
        queued = [asyncio.create_task(a._offload(body.run, 2, engine=True))]  # a holds 2: under 3, it waits
        await Wait.until(lambda: len(db.waiters) == 1)
        with pytest.raises(GraphTransportError):  # now it holds 3 (2 running + 1 queued)
            await a._offload(body.run, 3, engine=True)
        queued.append(asyncio.create_task(b._offload(body.run, 4, engine=True)))
        await Wait.until(lambda: len(db.waiters) == 2)
        body.gate.set()
        assert sorted(await asyncio.gather(*first, *queued)) == [0, 1, 2, 4]

    async def test_held_overdue_places_count_for_their_organization(self) -> None:
        clock = Clock()
        db = EmbeddedGraphDb(engine_slots=3, clock=clock)
        a, b = make(db, org="a"), make(db, org="b")
        stuck = [Body() for _ in range(3)]
        for i, body in enumerate(stuck):
            with pytest.raises(GraphServiceError):
                await a._offload(body.run, i, within=0.02, engine=True)
        assert (db.running, db.overdue, db.places) == (3, 3, {"organizations:a-00000000": 3})
        with pytest.raises(GraphTransportError):  # every slot is held by a's overdue threads: a is at its cap
            await a._offload(Body().run, 3, engine=True)
        quick = Body()
        quick.gate.set()
        waiting = asyncio.create_task(b._offload(quick.run, 4, engine=True))
        await Wait.until(lambda: len(db.waiters) == 1)
        clock.now += 301
        db.reap()
        assert await waiting == 4
        assert db.places == {}
        for body in stuck:
            body.gate.set()
        await Wait.until(lambda: db.running == 0)
