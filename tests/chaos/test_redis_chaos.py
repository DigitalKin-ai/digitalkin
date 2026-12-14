"""Fault injection between the SDK and Redis.

Faults come from an in-process TCP proxy (``_fault_proxy.FaultProxy``) in front of the real
test Redis, so the suite runs wherever the integration suite runs. Each scenario drives the
production classes and checks the documented failure contract
(``docs/gateway_protocol.md``): requests are answered in-band (``accepted=false``,
``success=false``, ``stream.error(REDIS_UNAVAILABLE, fatal)`` then ``stream.end``), every
stream a consumer holds ends with exactly one ``stream.end``, no frame is delivered twice,
no task slot or session leaks, and nothing is left in Redis without a TTL.

Not asserted either way: whether a task that was running through a connection reset
succeeds. The write pool has zero retries by design (a retried ``XADD`` could duplicate a
frame), so its first write on a dropped connection fails the task.
"""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

import pytest

from digitalkin.core.task_manager.redis.proto_streams import ProtoStreamReader
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from tests.chaos._fault_proxy import Chaos, FaultProxy
from tests.integration.redis._sdk_stack import MISSION_ID, Consumer, Knobs, RtGate, SdkStack, Wire

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.chaos, pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(60)]


@pytest.fixture
async def rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[FaultProxy, RedisClient, RedisClient]]:
    monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "3")
    monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S", "3")
    async with Chaos.rig(monkeypatch) as parts:
        yield parts


class _Check:
    @staticmethod
    def terminated_once_without_duplicates(consumer: Consumer) -> None:
        protocols = consumer.protocols()
        assert protocols[0] == "stream.start"
        assert protocols[-1] == "stream.end"
        assert protocols.count("stream.end") == 1
        indexes = consumer.indexes()
        assert indexes == sorted(set(indexes))

    @staticmethod
    def error_codes(consumer: Consumer) -> list[str]:
        return [data["root"]["code"] for _, protocol, data in consumer.frames if protocol == "stream.error"]


@pytest.mark.lifecycle
class TestOutage:
    async def test_requests_during_an_outage_are_answered_in_band_and_write_nothing(
        self, rig: tuple[FaultProxy, RedisClient, RedisClient]
    ) -> None:
        proxy, through, admin = rig
        async with SdkStack.running(through) as stack:
            await Wire.seed(admin, "known", 2)
            await proxy.down()

            started = await stack.start_stream("out-1", "127.0.0.1:50057")
            cancelled = await stack.cancel("known", mission_id=MISSION_ID)
            pulled = await stack.pull("known", from_seq=0)
            sessions = stack.gateway._registry.active_count

            await proxy.up()
            keys = await Wire.ttls(admin)

        assert (started.accepted, started.task_id) == (False, "out-1")
        assert (cancelled.success, cancelled.task_id) == (False, "known")
        assert [(seq, p, d["root"].get("code")) for seq, p, d in pulled] == [
            (0, "stream.error", "REDIS_UNAVAILABLE"),
            (0, "stream.end", None),
        ]
        assert sessions == 0
        # No half-made claim, tombstone or seed survived the outage.
        assert set(keys) == {"task:known:stream"}

    async def test_a_task_caught_by_an_outage_ends_in_band_and_leaks_nothing(
        self, rig: tuple[FaultProxy, RedisClient, RedisClient]
    ) -> None:
        proxy, through, admin = rig
        query = {"root": {"protocol": "rt_emit", "count": 2, "hold": True, "tail": 3}}
        async with SdkStack.running(through) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("caught", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            # Both chunks were written before the hold; wait until the gateway reader has delivered
            # them too, so the outage hits the tail and not a read still in flight.
            await consumer.wait_frames(3)

            await proxy.down()
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 10)
            await stack.wait_idle("caught", timeout=10)
            slots = stack.job_manager._task_manager._active_slots

            await proxy.up()
            stored = await Wire.entries(admin, "caught")
            keys = await Wire.ttls(admin)

        _Check.terminated_once_without_duplicates(consumer)
        assert consumer.protocols() == ["stream.start", "rt_chunk", "rt_chunk", "stream.error", "stream.end"]
        assert _Check.error_codes(consumer) == ["REDIS_UNAVAILABLE"]
        assert slots == 0
        # What reached Redis before the outage is intact; what is left behind expires on its own.
        assert [(seq, p) for seq, p, _ in stored] == [("0", "stream.start"), ("1", "rt_chunk"), ("2", "rt_chunk")]
        assert set(keys) == {"task:caught:stream", "idem:caught"}
        assert all(ttl > 0 for ttl in keys.values())

    async def test_service_resumes_after_the_outage_including_signals(
        self, rig: tuple[FaultProxy, RedisClient, RedisClient]
    ) -> None:
        proxy, through, admin = rig
        query = {"root": {"protocol": "rt_emit", "count": 2, "hold": True, "tail": 2}}
        async with SdkStack.running(through) as stack:
            listener = SharedRedisListener.singleton_or_none()
            assert listener is not None
            await proxy.down()
            await asyncio.sleep(0.4)
            await proxy.up()
            await Chaos.cycle_pools(through)
            for _ in range(200):
                if await admin._client.pubsub_numpat() == 1:
                    break
                await asyncio.sleep(0.05)

            async with Consumer.serving(query) as consumer:
                assert (await stack.start_stream("back", consumer.address)).accepted is True
                await asyncio.wait_for(RtGate.held.wait(), 5)
                resp = await stack.cancel("back", mission_id=MISSION_ID)
                await asyncio.wait_for(consumer.done.wait(), 5)
                await stack.wait_idle("back")
            keys = await Wire.ttls(admin)

        assert listener._counters["restarts"] >= 1
        assert resp.success is True
        assert consumer.protocols() == ["stream.start", "rt_chunk", "rt_chunk", "stream.cancelled", "stream.end"]
        assert consumer.seqs() == [1, 2, 3, 4, 5]
        assert all(ttl > 0 for ttl in keys.values())


@pytest.mark.regression
class TestConnectionReset:
    async def test_a_parked_reader_survives_a_reset_without_losing_or_repeating_an_entry(
        self, rig: tuple[FaultProxy, RedisClient, RedisClient]
    ) -> None:
        """XREAD is an idempotent cursor read: the blocking pool retries it."""
        proxy, through, admin = rig
        await Wire.seed(admin, "reader", 5, eos=False)
        got: list[int] = []

        async def _read() -> None:
            async for struct in ProtoStreamReader("reader", through).read_structs(count=3):
                root = struct.fields["root"].struct_value.fields
                if "index" in root:
                    got.append(int(root["index"].number_value))

        reading = asyncio.create_task(_read())
        for _ in range(100):
            if len(got) == 5:
                break
            await asyncio.sleep(0.02)

        for round_ in range(3):
            assert await proxy.reset_connections() >= 1
            for seq in range(6 + round_ * 4, 10 + round_ * 4):
                payload = {"root": {"protocol": "rt_chunk", "index": seq - 1}}
                await admin.xadd("task:reader:stream", {"pb": Wire.struct(payload), "seq": str(seq)})
            await asyncio.sleep(0.3)
        await admin.xadd("task:reader:stream", {"eos": "true"})
        await asyncio.wait_for(reading, 10)

        assert got == list(range(17))

    async def test_the_listener_resubscribes_and_the_next_cancel_lands(
        self, rig: tuple[FaultProxy, RedisClient, RedisClient]
    ) -> None:
        proxy, through, admin = rig
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 2}}
        async with SdkStack.running(through) as stack:
            listener = SharedRedisListener.singleton_or_none()
            assert listener is not None
            for _ in range(100):
                if await admin._client.pubsub_numpat() == 1:
                    break
                await asyncio.sleep(0.02)
            assert await admin._client.pubsub_numpat() == 1
            await proxy.reset_connections()
            for _ in range(200):
                if listener._counters["restarts"] >= 1 and await admin._client.pubsub_numpat() == 1:
                    break
                await asyncio.sleep(0.05)
            await Chaos.cycle_pools(through)

            async with Consumer.serving(query) as consumer:
                assert (await stack.start_stream("resub", consumer.address)).accepted is True
                await asyncio.wait_for(RtGate.held.wait(), 5)
                # Published by another replica, straight to Redis: only the listener can deliver it.
                await admin.publish(
                    "signal_ch:resub",
                    f'{{"action": "cancel", "task_id": "resub", "published_at_ns": {time.time_ns()}}}',
                )
                await asyncio.wait_for(consumer.done.wait(), 5)

        for _ in range(100):  # the unsubscribe crosses the proxy asynchronously
            if await admin._client.pubsub_numpat() == 0:
                break
            await asyncio.sleep(0.02)
        assert await admin._client.pubsub_numpat() == 0  # no subscription outlives the shutdown
        assert consumer.protocols() == ["stream.start", "rt_chunk", "stream.cancelled", "stream.end"]

    async def test_a_running_task_hit_by_a_reset_still_ends_once_and_leaks_nothing(
        self, rig: tuple[FaultProxy, RedisClient, RedisClient]
    ) -> None:
        proxy, through, admin = rig
        query = {"root": {"protocol": "rt_emit", "count": 3, "hold": True, "tail": 3}}
        async with SdkStack.running(through) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("blip", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)

            assert await proxy.reset_connections() >= 2
            await asyncio.sleep(0.3)
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 10)
            await stack.wait_idle("blip", timeout=10)
            slots = stack.job_manager._task_manager._active_slots
            stored = await Wire.entries(admin, "blip")
            keys = await Wire.ttls(admin)

        _Check.terminated_once_without_duplicates(consumer)
        assert consumer.indexes()[:3] == [0, 1, 2]
        assert slots == 0
        # The durable stream is closed too: a late reader does not wait for the idle guard.
        assert [p for _, p, _ in stored][-1] == "<eos>"
        stored_seqs = [int(seq) for seq, _, _ in stored if seq is not None]
        assert stored_seqs == sorted(set(stored_seqs))
        assert all(ttl > 0 for ttl in keys.values())


@pytest.mark.performance
class TestSlowAndSilentRedis:
    async def test_latency_delays_but_neither_reorders_nor_fails_a_task(
        self, rig: tuple[FaultProxy, RedisClient, RedisClient]
    ) -> None:
        proxy, through, admin = rig
        query = {"root": {"protocol": "rt_emit", "count": 6}}
        async with SdkStack.running(through) as stack, Consumer.serving(query) as consumer:
            proxy.latency_s = 0.15
            started = time.monotonic()
            await stack.run_to_end("slow", consumer)
            elapsed = time.monotonic() - started
            proxy.latency_s = 0.0
            stored = await Wire.entries(admin, "slow")

        assert consumer.protocols() == ["stream.start", *["rt_chunk"] * 6, "stream.end"]
        assert consumer.seqs() == [1, 2, 3, 4, 5, 6, 7, 8]
        assert consumer.indexes() == [0, 1, 2, 3, 4, 5]
        assert [seq for seq, _, _ in stored] == ["0", "1", "2", "3", "4", "5", "6", None]
        assert elapsed >= 6 * 0.15  # every output really paid the round trip

    async def test_a_redis_that_accepts_but_never_answers_is_reported_within_the_socket_timeout(
        self, rig: tuple[FaultProxy, RedisClient, RedisClient], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No call may hang on a silent peer: each returns in-band once the 1 s socket timeout fires."""
        proxy, through, admin = rig
        monkeypatch.setenv("DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT", "0.5")
        Knobs.reload()
        async with SdkStack.running(through) as stack:
            await Wire.seed(admin, "silent", 1)
            proxy.black_hole = True
            started = time.monotonic()

            healthy = await through.verify()
            start = await stack.start_stream("silent-new", "127.0.0.1:50057")
            cancel = await stack.cancel("silent", mission_id=MISSION_ID)
            pulled = await stack.pull("silent", from_seq=0)
            elapsed = time.monotonic() - started
            sessions = stack.gateway._registry.active_count

            proxy.black_hole = False
            await proxy.reset_connections()

        assert healthy is False
        assert (start.accepted, cancel.success) == (False, False)
        assert [(p, d["root"].get("code")) for _, p, d in pulled] == [
            ("stream.error", "REDIS_UNAVAILABLE"),
            ("stream.end", None),
        ]
        assert sessions == 0
        assert elapsed < 8
