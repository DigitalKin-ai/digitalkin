"""``RedisTaskManager`` and the ``SharedRedisListener`` it shares, against real Redis.

Contract (class docstrings): one listener per key however many task managers exist, kept
alive while at least one of them is open; ``send_signal`` publishes on ``signal_ch:{id}``
and the listener of whichever process runs the task turns ``cancel``/``stop`` into a hard
cancel that only differs by the recorded reason; any other action is audit-only.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.services.task_manager.redis_task_manager import RedisTaskManager
from tests.integration.redis._sdk_stack import Consumer, RtGate, SdkStack

if TYPE_CHECKING:
    from collections.abc import Iterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(20)]


@pytest.fixture(autouse=True)
def _no_listener_left_over() -> Iterator[None]:
    SdkStack.reset_singletons()
    yield
    SdkStack.reset_singletons()


@pytest.mark.lifecycle
class TestSharedListenerRefcount:
    async def test_listener_lives_until_the_last_manager_closes(self, redis_client: RedisClient) -> None:
        first = RedisTaskManager(redis_client)
        second = RedisTaskManager(redis_client)
        listener = SharedRedisListener.singleton_or_none()
        assert listener is not None
        assert first._listener is second._listener is listener
        await listener.start()
        await listener.start()  # idempotent: still one server-side subscription
        seen: list[tuple[str, str]] = []

        async def _invalidated(scope: str, setup_id: str) -> None:  # ruff: ignore[unused-async]
            seen.append((scope, setup_id))

        listener.set_cache_invalidator(_invalidated)
        assert await redis_client._client.pubsub_numpat() == 1

        await first.close()

        # One manager left: the subscription is intact and still dispatches.
        assert SharedRedisListener.singleton_or_none() is listener
        assert await redis_client._client.pubsub_numpat() == 1
        await second.send_signal("_global_", {"action": "invalidate_setup", "setup_id": "setups:kept"})
        for _ in range(100):
            if seen:
                break
            await asyncio.sleep(0.02)
        assert seen == [("SETUP", "setups:kept")]

        await second.close()

        assert SharedRedisListener.singleton_or_none() is None
        assert listener._listen_task is None
        assert await redis_client._client.pubsub_numpat() == 0

    async def test_one_listener_per_key_and_the_singleton_lookup_refuses_two(self, redis_client: RedisClient) -> None:
        primary = RedisTaskManager(redis_client, "redis://a")
        other = RedisTaskManager(redis_client, "redis://b")
        try:
            assert primary._listener is not other._listener
            with pytest.raises(RuntimeError, match=r"Multiple SharedRedisListener instances \(2\)"):
                SharedRedisListener.singleton_or_none()

            await other.close()
            assert SharedRedisListener.singleton_or_none() is primary._listener

            await SharedRedisListener.release("redis://never-created")  # unknown key: nothing to drop
            assert SharedRedisListener.singleton_or_none() is primary._listener
        finally:
            await primary.close()
        assert SharedRedisListener._instances == {}


@pytest.mark.wire
class TestSendSignalOnTheWire:
    async def test_payload_is_json_on_the_tasks_channel_only(self, redis_client: RedisClient) -> None:
        manager = RedisTaskManager(redis_client)
        pubsub = redis_client.pubsub()
        await pubsub.psubscribe("signal_ch:*")
        await pubsub.get_message(timeout=1.0)
        stamp = dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc)
        data: dict[str, Any] = {"action": "stop", "task_id": "wire:1", "sent_at": stamp, "attempt": 2}
        try:
            returned = await manager.send_signal("wire:1", data)
            messages = []
            while (msg := await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.3)) is not None:
                messages.append((msg["channel"], json.loads(msg["data"])))
        finally:
            await pubsub.aclose()
            await manager.close()

        assert returned is data
        assert messages == [
            (
                b"signal_ch:wire:1",
                {"action": "stop", "task_id": "wire:1", "sent_at": "2026-01-02 03:04:05+00:00", "attempt": 2},
            )
        ]


@pytest.mark.e2e
class TestSignalReachesTheRunningTask:
    """Sender (``RedisTaskManager``) → Redis → listener → ``TaskExecutor`` → module ``stop()``."""

    @pytest.mark.parametrize(
        ("action", "ending"),
        [
            ("cancel", ["stream.cancelled:signal_service_cancel", "stream.end"]),
            ("stop", ["stream.cancelled:signal_service_stop", "stream.end"]),
            # Not a cancel: audit-only, the task runs to its normal end.
            ("pause", ["rt_chunk", "rt_chunk", "stream.end"]),
            ("", ["rt_chunk", "rt_chunk", "stream.end"]),
        ],
    )
    async def test_action_decides_how_the_stream_ends(
        self, redis_client: RedisClient, action: str, ending: list[str]
    ) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 2}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("sig", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            # Signals for other tasks, sent first, must not touch this one.
            await stack.job_manager._redis_task_manager.send_signal("sig2", {"action": "cancel", "task_id": "sig2"})
            await stack.job_manager._redis_task_manager.send_signal("si", {"action": "cancel", "task_id": "si"})
            await stack.job_manager._redis_task_manager.send_signal("sig", {"action": action, "task_id": "sig"})
            await asyncio.sleep(0.3)
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle("sig")

        tail = [
            f"{protocol}:{data['root']['reason']}" if protocol == "stream.cancelled" else protocol
            for _, protocol, data in consumer.frames[2:]
        ]
        assert consumer.protocols()[:2] == ["stream.start", "rt_chunk"]
        assert tail == ending
