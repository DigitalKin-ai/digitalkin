"""TTL stability: every key the SDK writes expires, on time, however many tasks ran.

The retention contract (``docs/gateway_protocol.md``, CLAUDE.md "Every key carries a TTL"):
a live task keeps its stream and claim on a sliding window, the end of stream cuts both to
the post-EOS window, a tombstone lives for the initial window. Checked here at volume and over time on real Redis, through the real pipeline:
no key is ever left persistent, no key outlives its window, and a task that outlives the
sliding window never loses its keys.

(The previous version set and read TTLs on fakeredis by hand: no SDK code ran.)
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

from tests.integration.redis._sdk_stack import MISSION_ID, Consumer, Knobs, RealRedis, RtGate, SdkStack, Wire

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [
    pytest.mark.stability,
    pytest.mark.integration,
    pytest.mark.comp_core,
    pytest.mark.timeout(120),
]


@pytest.fixture
async def redis_client(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RedisClient]:
    async with RealRedis.client(monkeypatch, pool_size=400) as client:
        yield client


class _Windows:
    @staticmethod
    def set(monkeypatch: pytest.MonkeyPatch, *, initial: int, final: int, idem: int) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL", str(initial))
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", str(final))
        monkeypatch.setenv("DIGITALKIN_REDIS_IDEM_TTL", str(idem))
        Knobs.reload()

    @staticmethod
    async def run_mixed(stack: SdkStack, count: int) -> list[list[str]]:
        """``count`` concurrent tasks: completed, failed, cancelled before start, in turn."""

        async def _one(number: int) -> list[str]:
            task_id = f"drift:{number}"
            query = {
                "root": {"protocol": "rt_emit", "count": 2 + number % 4, "fail": "boom" if number % 3 == 1 else ""}
            }
            if number % 3 == 2:
                await stack.cancel(task_id, mission_id=MISSION_ID)
            async with Consumer.serving(query) as consumer:
                await stack.run_to_end(task_id, consumer)
            return consumer.protocols()

        return await asyncio.gather(*[_one(number) for number in range(count)])


@pytest.mark.stability
class TestEveryKeyExpiresOnItsOwnWindow:
    async def test_after_thirty_mixed_tasks_each_key_sits_on_the_window_of_its_kind(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        async with SdkStack.running(redis_client) as stack:
            pushed = await _Windows.run_mixed(stack, 30)
            ttls = await Wire.ttls(redis_client)

        assert [protocols[-1] for protocols in pushed] == ["stream.end"] * 30
        window = {"stream": Knobs.FINAL, "idem": Knobs.FINAL, "cancel": Knobs.INITIAL}
        kinds = {
            key: "cancel" if key.startswith("cancel:") else "idem" if key.startswith("idem:") else key.rsplit(":", 1)[1]
            for key in ttls
        }
        assert sorted(kinds.values()) == sorted(["stream"] * 30 + ["idem"] * 30 + ["cancel"] * 10)
        off_window = {key: ttl for key, ttl in ttls.items() if not Knobs.armed(ttl, window[kinds[key]])}
        assert off_window == {}

    async def test_nothing_persists_once_the_windows_have_lapsed(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """With every window at a second or two, the database empties itself."""
        _Windows.set(monkeypatch, initial=2, final=1, idem=3)
        async with SdkStack.running(redis_client) as stack:
            pushed = await _Windows.run_mixed(stack, 30)
            written = await Wire.ttls(redis_client)
            for _ in range(80):
                if await redis_client._client.dbsize() == 0:
                    break
                await asyncio.sleep(0.05)
            left = await Wire.ttls(redis_client)

        assert [protocols[-1] for protocols in pushed] == ["stream.end"] * 30
        # Tombstones outlive the rest (initial window); they must have been there to make the point.
        assert sum(1 for key in written if key.startswith("cancel:")) == 10
        assert left == {}


@pytest.mark.lifecycle
class TestSlidingWindowOverTime:
    async def test_a_task_five_times_longer_than_the_window_keeps_its_keys_and_never_exceeds_it(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _Windows.set(monkeypatch, initial=2, final=1, idem=2)
        query = {"root": {"protocol": "rt_emit", "count": 20, "gap_s": 0.5, "hold": True}}
        samples: list[tuple[int, int]] = []
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("long", consumer.address)).accepted is True
            while not RtGate.held.is_set():
                samples.append((
                    await redis_client._client.pttl("task:long:stream"),
                    await redis_client._client.pttl("idem:long"),
                ))
                await asyncio.sleep(0.25)
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle("long")
            after = await Wire.ttls(redis_client)

        assert len(samples) >= 30  # ten seconds of task under a two-second window
        # -2 would be a lost key, -1 a persistent one; above 2000 a window that grows.
        assert min(min(pair) for pair in samples) > 1000
        assert max(max(pair) for pair in samples) <= 2000
        assert consumer.indexes() == list(range(20))
        assert set(after) == {"task:long:stream", "idem:long"}
        assert max(after.values()) <= 1
