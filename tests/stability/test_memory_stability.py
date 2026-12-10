"""Soak: nothing accumulates in the process or in Redis as tasks come and go.

Sixty tasks of mixed outcome (completed, failed, cancelled before start) run through one
real pipeline on real Redis. Afterwards every per-task structure the SDK keeps must be back
to empty — job manager, gateway registry, signal listener, asyncio tasks, live objects — and
Redis must hold only expiring keys over a bounded number of connections.

(The previous version looped raw fakeredis commands and measured RSS: no SDK code ran.)
"""

from __future__ import annotations

import asyncio
import gc
import logging
from typing import TYPE_CHECKING

import pytest

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.core.task_manager.task_session import TaskSession
from tests.integration.redis._sdk_stack import MISSION_ID, Consumer, RealRedis, RtModule, SdkStack, Wire

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [
    pytest.mark.stability,
    pytest.mark.integration,
    pytest.mark.comp_core,
    pytest.mark.timeout(120),
]


@pytest.fixture
async def redis_client(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RedisClient]:
    # Every stream being read parks one blocking connection: the pool must exceed the concurrent tasks.
    async with RealRedis.client(monkeypatch, pool_size=400) as client:
        yield client


@pytest.fixture(autouse=True)
def _no_log_records() -> Iterator[None]:
    """Count only what the SDK itself retains.

    Log capture keeps every record, so the traceback of each logged module failure pins the frames
    of that task (its session and module) until the test ends.
    """
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(logging.NOTSET)


class _Probe:
    @staticmethod
    def live(kind: type) -> int:
        """Instances of ``kind`` still reachable after a full collection."""
        gc.collect()
        return sum(1 for obj in gc.get_objects() if isinstance(obj, kind))

    @staticmethod
    def task_names() -> set[str]:
        return {task.get_name() for task in asyncio.all_tasks() if not task.done()}

    @staticmethod
    async def connections(redis_client: RedisClient) -> int:
        return len(await redis_client._client.client_list())


class _Soak:
    OUTCOMES = ("completed", "failed", "cancelled-before-start")

    @classmethod
    async def one(cls, stack: SdkStack, number: int) -> list[str]:
        """Run task ``number`` to its end; returns what its consumer was pushed."""
        task_id = f"soak:{number}"
        outcome = cls.OUTCOMES[number % 3]
        query = {"root": {"protocol": "rt_emit", "count": 3, "fail": "boom" if outcome == "failed" else ""}}
        if outcome == "cancelled-before-start":
            await stack.cancel(task_id, mission_id=MISSION_ID)
        async with Consumer.serving(query) as consumer:
            await stack.run_to_end(task_id, consumer)
        return consumer.protocols()


@pytest.mark.stability
class TestNothingAccumulatesAcrossTasks:
    async def test_sixty_tasks_leave_every_per_task_structure_empty(self, redis_client: RedisClient) -> None:
        expected = {
            "completed": ["stream.start", "rt_chunk", "rt_chunk", "rt_chunk", "stream.end"],
            "failed": ["stream.start", "rt_chunk", "rt_chunk", "rt_chunk", "MODULE_FAILED", "stream.end"],
            "cancelled-before-start": ["stream.start", "stream.cancelled", "stream.end"],
        }
        async with SdkStack.running(redis_client) as stack:
            listener = SharedRedisListener.singleton_or_none()
            assert listener is not None
            for number in range(6):  # warm-up: pools, caches and lazily created tasks reach steady state
                await _Soak.one(stack, number)
            await asyncio.sleep(0.2)
            tasks_before = _Probe.task_names()
            connections_before = await _Probe.connections(redis_client)

            pushed = [await _Soak.one(stack, number) for number in range(6, 66)]
            await asyncio.sleep(0.2)

            assert pushed == [expected[_Soak.OUTCOMES[number % 3]] for number in range(6, 66)]
            assert stack.job_manager.tasks == {}
            assert stack.job_manager.tasks_sessions == {}
            assert stack.job_manager._task_manager._active_slots == 0
            assert stack.gateway._registry.active_count == 0
            assert stack.gateway._m2m._entries == {}
            assert (listener._task_refs, listener._task_sessions, listener._last_seen) == ({}, {}, {})
            # Two of three tasks reached the task manager; each registered with the listener exactly once.
            assert listener._counters["subscribed"] == 44
            assert listener._counters["restarts"] == 0
            assert _Probe.task_names() == tasks_before
            assert await _Probe.connections(redis_client) <= connections_before
            assert _Probe.live(TaskSession) == 0
            assert _Probe.live(RtModule) == 0

            ttls = await Wire.ttls(redis_client)

        # Two keys per task (stream, claim) plus a tombstone for each early cancel; all expire.
        assert len(ttls) == 66 * 2 + 22
        assert min(ttls.values()) > 0

    @pytest.mark.concurrency
    async def test_thirty_concurrent_tasks_release_every_slot_and_session(self, redis_client: RedisClient) -> None:
        async with SdkStack.running(redis_client) as stack:
            results = await asyncio.gather(*[_Soak.one(stack, number) for number in range(30)])
            await asyncio.sleep(0.2)

            assert [protocols[-1] for protocols in results] == ["stream.end"] * 30
            assert [protocols.count("rt_chunk") for protocols in results] == [3, 3, 0] * 10
            assert stack.job_manager.tasks_sessions == {}
            assert stack.job_manager._task_manager._active_slots == 0
            assert stack.gateway._registry.active_count == 0
            assert _Probe.live(TaskSession) == 0
            ttls = await Wire.ttls(redis_client)

        assert len(ttls) == 30 * 2 + 10
        assert min(ttls.values()) > 0
