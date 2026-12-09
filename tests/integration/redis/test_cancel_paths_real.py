"""Cancel paths end to end against real Redis.

Contract (``docs/gateway_protocol.md`` Cancelling, ``CLAUDE.md`` Signal Flow): a cancelled
task's stream ends with ``stream.cancelled`` then ``stream.end`` — exactly one of each;
repeated cancels are no-ops; a cancel sent before ``StartStream`` binds a task started by the
same mission (or any task when it carried no mission) and that task never runs; a foreign
mission's cancel changes nothing; a server shutdown cancels live tasks with reason
``shutdown``. Every stream ends with exactly one ``stream.end``, no exceptions.

``SendSignal`` → Lua → pub/sub → ``SharedRedisListener`` → ``TaskExecutor`` →
``TaskSession`` → ``BaseModule.stop()`` → ``ModuleRunner`` → Redis → dial-back: all real.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, Any

import pytest

from tests.integration.redis._sdk_stack import MISSION_ID, SETUP_ID, Consumer, RtGate, SdkStack, Wire

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(30)]


class _Seen:
    @staticmethod
    def frames(consumer: Consumer) -> list[str]:
        """Protocols pushed to the consumer, with the reason appended to ``stream.cancelled``."""
        return [
            f"{protocol}:{data['root']['reason']}" if protocol == "stream.cancelled" else protocol
            for _, protocol, data in consumer.frames
        ]


@pytest.mark.e2e
class TestCancelBeforeStart:
    @pytest.mark.parametrize("cancel_mission", [MISSION_ID, ""], ids=["same-mission", "mission-less"])
    async def test_a_binding_tombstone_ends_the_task_before_the_module_is_built(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch, cancel_mission: str
    ) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 3}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            built: list[str] = []
            real_preload = stack.job_manager.preload_instance

            async def _preload(*args: Any, **kwargs: Any) -> Any:
                built.append(kwargs["job_id"])
                return await real_preload(*args, **kwargs)

            monkeypatch.setattr(stack.job_manager, "preload_instance", _preload)
            early = await stack.cancel("pre", mission_id=cancel_mission)
            await stack.run_to_end("pre", consumer)
            entries = await Wire.entries(redis_client, "pre")
            slots = stack.job_manager._task_manager._active_slots

        assert early.success is False  # no claim yet: reported, but the tombstone binds
        assert _Seen.frames(consumer) == ["stream.start", "stream.cancelled:signal_service_cancel", "stream.end"]
        assert consumer.seqs() == [1, 2, 3]
        assert [(seq, protocol) for seq, protocol, _ in entries] == [
            ("0", "stream.start"),
            ("1", "stream.cancelled"),
            (None, "<eos>"),
        ]
        assert stack.setup.resolved == [(SETUP_ID, MISSION_ID)]
        assert built == []  # the tombstone is read before any module instance is built
        assert slots == 0

    @pytest.mark.security
    async def test_another_missions_early_cancel_does_not_stop_the_task(self, redis_client: RedisClient) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 2}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            await stack.cancel("pre-foreign", mission_id="missions:intruder")
            await stack.run_to_end("pre-foreign", consumer)

            assert await redis_client.exists("cancel:pre-foreign") == 0
        assert _Seen.frames(consumer) == ["stream.start", "rt_chunk", "rt_chunk", "stream.end"]


@pytest.mark.e2e
class TestCancelMidRun:
    async def test_only_the_cancelled_task_stops_and_its_slot_is_released(self, redis_client: RedisClient) -> None:
        """Three tasks run; the middle one is cancelled. Ids extend one another on purpose."""
        query = {"root": {"protocol": "rt_emit", "count": 2, "hold": True, "tail": 1}}
        async with (
            SdkStack.running(redis_client) as stack,
            Consumer.serving(query) as first,
            Consumer.serving(query) as middle,
            Consumer.serving(query) as last,
        ):
            consumers = {"mid": first, "mid:1": middle, "mid:12": last}
            for task_id, consumer in consumers.items():
                assert (await stack.start_stream(task_id, consumer.address)).accepted is True
            for consumer in consumers.values():
                await consumer.wait_frames(3)
            await asyncio.sleep(0.1)
            assert stack.job_manager._task_manager._active_slots == 3

            resp = await stack.cancel("mid:1", mission_id=MISSION_ID)
            await asyncio.wait_for(middle.done.wait(), 5)
            await stack.wait_idle("mid:1")
            await asyncio.sleep(0.2)

            assert (resp.success, resp.task_id) == (True, "mid:1")
            assert (first.done.is_set(), last.done.is_set()) == (False, False)
            assert stack.job_manager._task_manager._active_slots == 2
            assert set(stack.job_manager.tasks_sessions) == {"mid", "mid:12"}

            RtGate.release.set()
            await asyncio.wait_for(first.done.wait(), 5)
            await asyncio.wait_for(last.done.wait(), 5)
            await stack.wait_idle("mid")
            await stack.wait_idle("mid:12")
            entries = await Wire.entries(redis_client, "mid:1")
            slots = stack.job_manager._task_manager._active_slots

        assert _Seen.frames(middle) == [
            "stream.start",
            "rt_chunk",
            "rt_chunk",
            "stream.cancelled:signal_service_cancel",
            "stream.end",
        ]
        assert [(seq, protocol) for seq, protocol, _ in entries] == [
            ("0", "stream.start"),
            ("1", "rt_chunk"),
            ("2", "rt_chunk"),
            ("3", "stream.cancelled"),
            (None, "<eos>"),
        ]
        for untouched in (first, last):
            assert _Seen.frames(untouched) == ["stream.start", "rt_chunk", "rt_chunk", "rt_chunk", "stream.end"]
        assert slots == 0

    @pytest.mark.idempotency
    async def test_repeated_cancels_produce_one_cancelled_and_one_end(self, redis_client: RedisClient) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 4}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("again", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)

            burst = await asyncio.gather(*[stack.cancel("again", mission_id=MISSION_ID) for _ in range(5)])
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle("again")
            # The task is over; its claim is still there, so a late cancel is accepted and changes nothing.
            late = await stack.cancel("again", mission_id=MISSION_ID)
            await asyncio.sleep(0.3)
            entries = await Wire.entries(redis_client, "again")

        assert [r.success for r in burst] == [True] * 5
        assert late.success is True
        assert _Seen.frames(consumer) == [
            "stream.start",
            "rt_chunk",
            "stream.cancelled:signal_service_cancel",
            "stream.end",
        ]
        assert [protocol for _, protocol, _ in entries] == ["stream.start", "rt_chunk", "stream.cancelled", "<eos>"]

    @pytest.mark.security
    async def test_a_foreign_missions_cancel_is_refused_and_the_task_finishes(self, redis_client: RedisClient) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 2}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("owned", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)

            refused = await stack.cancel("owned", mission_id="missions:intruder")
            await asyncio.sleep(0.3)
            still_running = "owned" in stack.job_manager.tasks_sessions
            tombstone = await redis_client.exists("cancel:owned")
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)

        assert (refused.success, refused.task_id) == (False, "owned")
        assert (still_running, tombstone) == (True, 0)
        assert _Seen.frames(consumer) == ["stream.start", "rt_chunk", "rt_chunk", "rt_chunk", "stream.end"]


@pytest.mark.lifecycle
class TestCancelDuringStop:
    async def test_a_cancel_landing_while_the_module_stops_still_ends_the_stream(
        self, redis_client: RedisClient
    ) -> None:
        """The run is over and ``stop()`` is in ``cleanup()`` when the user cancels."""
        query = {"root": {"protocol": "rt_emit", "count": 2}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            RtGate.block_cleanup = True
            assert (await stack.start_stream("stopping", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.cleanup_entered.wait(), 5)

            resp = await stack.cancel("stopping", mission_id=MISSION_ID)
            await asyncio.sleep(0.3)
            RtGate.cleanup_release.set()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(consumer.done.wait(), 2)
            entries = await Wire.entries(redis_client, "stopping")

        assert resp.success is True
        protocols = [protocol for _, protocol, _ in entries]
        assert protocols[:3] == ["stream.start", "rt_chunk", "rt_chunk"]
        assert protocols[-1] == "<eos>"
        assert protocols.count("<eos>") == 1
        assert consumer.protocols()[-1] == "stream.end"


@pytest.mark.lifecycle
class TestServerShutdown:
    async def test_job_manager_stop_cancels_live_tasks_with_reason_shutdown(self, redis_client: RedisClient) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 3}}
        async with (
            SdkStack.running(redis_client) as stack,
            Consumer.serving(query) as one,
            Consumer.serving(query) as two,
        ):
            assert (await stack.start_stream("down:1", one.address)).accepted is True
            assert (await stack.start_stream("down:2", two.address)).accepted is True
            await one.wait_frames(2)
            await two.wait_frames(2)
            await asyncio.sleep(0.1)

            await stack.job_manager.stop()
            await asyncio.wait_for(one.done.wait(), 5)
            await asyncio.wait_for(two.done.wait(), 5)

            assert stack.job_manager.tasks_sessions == {}
            assert stack.job_manager._task_manager._active_slots == 0
            ttls = await Wire.ttls(redis_client)

        for consumer in (one, two):
            assert _Seen.frames(consumer) == ["stream.start", "rt_chunk", "stream.cancelled:shutdown", "stream.end"]
        assert all(ttl > 0 for ttl in ttls.values())
        assert {key for key in ttls if key.startswith("task:") and key.endswith(":stream")} == {
            "task:down:1:stream",
            "task:down:2:stream",
        }
