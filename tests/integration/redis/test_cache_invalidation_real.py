"""Cross-process cache invalidation through real Redis pub/sub.

Contract (``docs/gateway_protocol.md`` SendSignal / Cache invalidation): ``invalidate`` runs
the local cache handler with the ``CacheScope`` name and the caller's ``x-setup-id``, then
fans out on ``signal_ch:_global_`` so every *other* process's listener runs its invalidator
with the same pair; the sending process skips its own broadcast (no double invalidation).

Sender and receiver are the production ``GatewayServicer.SendSignal`` and
``SharedRedisListener``. A second process is modelled the only way one test process can:
the bytes the gateway really published are relayed while the listener carries another
``PROCESS_ID``.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING

import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_enums_pb2

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from tests.integration.redis._sdk_stack import Consumer, RtGate, SdkStack

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(30)]


class _Calls:
    """An invalidator that records what it was asked to drop."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    async def __call__(self, scope: str, setup_id: str) -> None:
        self.calls.append((scope, setup_id))

    async def wait(self, count: int) -> None:
        for _ in range(100):
            if len(self.calls) >= count:
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.1)


@pytest.mark.parity
class TestFanOutBetweenProcesses:
    @pytest.mark.parametrize("scope", ["ALL", "CHANNELS", "MODELS", "SETUP", "TOOLS", "SHARED"])
    async def test_sender_invalidates_once_locally_and_a_peer_gets_the_same_scope_and_setup(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch, scope: str
    ) -> None:
        local, own_listener, peer = _Calls(), _Calls(), _Calls()
        tap = redis_client.pubsub()
        await tap.subscribe("signal_ch:_global_")
        await tap.get_message(timeout=1.0)
        peer_listener = SharedRedisListener(redis_client)  # the other process's listener: its own dedup state
        peer_listener.set_cache_invalidator(peer)
        before_ns = time.time_ns()
        try:
            async with SdkStack.running(redis_client, cache_handler=local) as stack:
                listener = SharedRedisListener.singleton_or_none()
                assert listener is not None
                listener.set_cache_invalidator(own_listener)

                resp = await stack.invalidate(gateway_enums_pb2.CacheScope.Value(scope), setup_id="setups:target")
                raw = (await tap.get_message(ignore_subscribe_messages=True, timeout=2.0))["data"]
                await asyncio.sleep(0.3)

                # In the sending process: the handler ran once, its own broadcast was skipped.
                assert (resp.success, resp.task_id) == (True, "")
                assert local.calls == [(scope, "setups:target")]
                assert own_listener.calls == []
                assert listener._counters["invalidated"] == 0

                # In any other process the very same bytes run the invalidator, once.
                monkeypatch.setattr(SharedRedisListener, "PROCESS_ID", "another-process")
                await peer_listener.start()
                await redis_client.publish("signal_ch:_global_", raw)
                await peer.wait(1)
                assert peer.calls == [(scope, "setups:target")]
                assert own_listener.calls == []
                assert local.calls == [(scope, "setups:target")]
        finally:
            await peer_listener.close()
            await tap.aclose()

        payload = json.loads(raw)
        assert {k: v for k, v in payload.items() if k not in {"published_at_ns", "origin"}} == {
            "action": f"invalidate_{scope.lower()}",
            "setup_id": "setups:target",
        }
        assert before_ns <= payload["published_at_ns"] <= time.time_ns()
        assert payload["origin"] != "another-process"

    async def test_an_invalidation_never_touches_a_running_task(self, redis_client: RedisClient) -> None:
        """``signal_ch:_global_`` is not a task: a broadcast, even one shaped like a cancel, cancels nothing."""
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 1}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("_global_x", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            assert (await stack.invalidate(gateway_enums_pb2.CacheScope.ALL)).success is True
            await redis_client.publish("signal_ch:_global_", json.dumps({"action": "cancel", "task_id": "_global_x"}))
            await asyncio.sleep(0.3)
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)

        assert consumer.protocols() == ["stream.start", "rt_chunk", "rt_chunk", "stream.end"]


@pytest.mark.wire
class TestBroadcastsFromPeers:
    async def test_each_broadcast_runs_the_invalidator_once_in_order(self, redis_client: RedisClient) -> None:
        SdkStack.reset_singletons()
        listener = SharedRedisListener(redis_client)
        peer = _Calls()
        listener.set_cache_invalidator(peer)
        await listener.start()
        broadcasts = [
            {"action": "invalidate_tools", "setup_id": "setups:a", "published_at_ns": 1, "origin": "p1"},
            {"action": "invalidate_setup", "setup_id": "setups:b", "published_at_ns": 2, "origin": "p1"},
            # A redelivered message (same bytes) is one invalidation, not two.
            {"action": "invalidate_setup", "setup_id": "setups:b", "published_at_ns": 2, "origin": "p1"},
            # The same request made again later is a new one.
            {"action": "invalidate_setup", "setup_id": "setups:b", "published_at_ns": 3, "origin": "p1"},
            # No origin (an older peer) and no setup_id (a process-wide scope) are both served.
            {"action": "invalidate_all", "published_at_ns": 4},
            # Our own broadcast coming back is skipped.
            {"action": "invalidate_tools", "setup_id": "setups:a", "origin": SharedRedisListener.PROCESS_ID},
            # Not an invalidation: ignored on the global channel.
            {"action": "refresh", "setup_id": "setups:a", "origin": "p1"},
        ]
        try:
            for broadcast in broadcasts:
                await redis_client.publish("signal_ch:_global_", json.dumps(broadcast))
            await peer.wait(4)
        finally:
            await listener.close()

        assert peer.calls == [("TOOLS", "setups:a"), ("SETUP", "setups:b"), ("SETUP", "setups:b"), ("ALL", "")]
        assert listener._counters["deduped"] == 1
        assert listener._counters["invalidated"] == 4

    async def test_a_broadcast_with_no_invalidator_registered_is_counted_and_harmless(
        self, redis_client: RedisClient
    ) -> None:
        SdkStack.reset_singletons()
        listener = SharedRedisListener(redis_client)
        await listener.start()
        late = _Calls()
        try:
            await redis_client.publish(
                "signal_ch:_global_", json.dumps({"action": "invalidate_models", "origin": "p1", "published_at_ns": 1})
            )
            for _ in range(100):
                if listener._counters["invalidated"]:
                    break
                await asyncio.sleep(0.02)
            listener.set_cache_invalidator(late)
            await redis_client.publish(
                "signal_ch:_global_", json.dumps({"action": "invalidate_models", "origin": "p1", "published_at_ns": 2})
            )
            await late.wait(1)
        finally:
            await listener.close()

        assert listener._counters["invalidated"] == 2
        assert listener._counters["restarts"] == 0
        assert late.calls == [("MODELS", "")]
