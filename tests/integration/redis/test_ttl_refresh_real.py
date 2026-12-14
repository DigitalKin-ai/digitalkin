"""Sliding stream and claim TTLs of a running task, against real Redis.

Contract (``docs/gateway_protocol.md`` Buffer and recovery, ``docs/changelog/1.0.7.md``): every
output re-arms ``task:{id}:stream`` (``redis_stream_initial_ttl``) and ``idem:{id}``
(``idem_ttl``); ``stream.end`` cuts both to ``redis_stream_ttl`` and nothing extends them
afterwards; a claim that was released or expired is never brought back by an output.

The producer is the real module running under the real job manager; the test only moves the
clock by shortening TTLs in Redis.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

from tests.integration.redis._sdk_stack import (
    MISSION_ID,
    Consumer,
    Knobs,
    RtChunk,
    RtGate,
    RtOutputModel,
    SdkStack,
    Wire,
)

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(20)]


@pytest.mark.lifecycle
class TestSlidingTtl:
    async def test_an_output_rearms_a_near_expired_stream_and_claim_then_eos_cuts_both(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        query = {"root": {"protocol": "rt_emit", "count": 2, "hold": True, "tail": 1}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            RtGate.block_cleanup = True
            assert (await stack.start_stream("slide", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            await redis_client.expire("task:slide:stream", 3)
            await redis_client.expire("idem:slide", 4)

            RtGate.release.set()  # one more output, then the module parks in cleanup, before stream.end
            await asyncio.wait_for(RtGate.cleanup_entered.wait(), 5)
            rearmed = await Wire.ttls(redis_client)

            RtGate.cleanup_release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle("slide")
            final = await Wire.ttls(redis_client)

        assert Knobs.armed(rearmed["task:slide:stream"], Knobs.INITIAL)
        assert Knobs.armed(rearmed["idem:slide"], Knobs.IDEM)
        assert Knobs.armed(final["task:slide:stream"], Knobs.FINAL)
        assert Knobs.armed(final["idem:slide"], Knobs.FINAL)
        assert consumer.indexes() == [0, 1, 2]

    async def test_an_output_after_eos_is_dropped_and_extends_nothing(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A stray background send after ``stream.end`` is not stored after it, nor pushes the retention back.

        ``stream.end`` is the "**Last** entry on every stream" (``docs/gateway_protocol.md``).
        """
        Knobs.distinct_ttls(monkeypatch)
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("late", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            send = stack.job_manager.tasks_sessions["late"].module.context.callbacks.send_message
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle("late")
            await redis_client.expire("task:late:stream", 5)
            await redis_client.expire("idem:late", 6)

            await send(RtOutputModel(root=RtChunk(index=99)))
            await send(RtOutputModel(root=RtChunk(index=100)))

            entries = await Wire.entries(redis_client, "late")
            ttls = await Wire.ttls(redis_client)

        assert [(seq, p) for seq, p, _ in entries] == [
            ("0", "stream.start"),
            ("1", "rt_chunk"),
            (None, "<eos>"),
        ]
        assert 0 < ttls["task:late:stream"] <= 5
        assert 0 < ttls["idem:late"] <= 6

    @pytest.mark.idempotency
    async def test_a_released_claim_is_not_resurrected_by_later_outputs(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """EXPIRE on a missing key is a no-op: neither an output nor ``stream.end`` recreates ``idem``."""
        Knobs.distinct_ttls(monkeypatch)
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 3}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("gone", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            assert await redis_client.delete("idem:gone") == 1
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle("gone")
            ttls = await Wire.ttls(redis_client)

        assert consumer.indexes() == [0, 1, 2, 3]
        assert set(ttls) == {"task:gone:stream"}
        assert Knobs.armed(ttls["task:gone:stream"], Knobs.FINAL)


@pytest.mark.regression
class TestLongTaskStaysCancellable:
    """A task outliving the original claim TTL still answers ``SendSignal`` — the claim slides with the output."""

    @pytest.mark.parametrize(
        ("query", "silence_s"),
        [
            ({"root": {"protocol": "rt_emit", "count": 8, "gap_s": 0.3, "hold": True}}, 0.0),
            ({"root": {"protocol": "rt_emit", "count": 1, "hold": True}}, 2.4),
        ],
        ids=["emitting-for-2.4s", "silent-for-2.4s-kept-alive-by-heartbeats"],
    )
    async def test_cancel_succeeds_after_the_original_claim_ttl_has_lapsed(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch, query: dict, silence_s: float
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_REDIS_IDEM_TTL", "1")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL", "1")
        monkeypatch.setenv("DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S", "0.2")
        Knobs.reload()
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("long", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 10)
            await asyncio.sleep(silence_s)  # either way the task is now more than twice both 1 s TTLs old

            alive = await Wire.ttls(redis_client)
            resp = await stack.cancel("long", mission_id=MISSION_ID)
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle("long")

        assert set(alive) == {"task:long:stream", "idem:long"}
        assert resp.success is True
        domain = [p for p in consumer.protocols() if p != "stream.heartbeat"]
        assert domain == ["stream.start", *["rt_chunk"] * query["root"]["count"], "stream.cancelled", "stream.end"]
