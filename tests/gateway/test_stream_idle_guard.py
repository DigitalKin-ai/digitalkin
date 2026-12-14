"""Regression: a consumer reading a stream whose producer died without an ``eos`` marker must not hang.

The Redis reader only stops on ``eos``. ``_consume_guarded`` bounds the wait for the *next* entry by
``read_idle_timeout_s`` and then closes the call in-band with ``stream.error(STREAM_IDLE_TIMEOUT)`` +
``stream.end``.
"""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

import pytest

from tests.gateway.gateway_stream_support import FakeServicerContext, Harness, RequestStream

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15), pytest.mark.regression]


@pytest.fixture
async def redis() -> AsyncIterator[RedisClient]:
    client = Harness.redis()
    yield client
    await client.close()


@pytest.mark.edge_case
class TestProducerDiedWithoutEos:
    async def test_retained_frames_are_delivered_then_the_call_ends_on_an_idle_timeout(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The deadline is ``read_idle_timeout_s`` itself: a frame landing at 2.5x of it is never delivered.

        The margin absorbs a loaded run noticing the silence late; a deadline of about twice the setting still fails.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "1")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS", "20")
        await Harness.write_output(redis, "idle-1", 0, {"root": {"protocol": "stream.start", "task_id": "idle-1"}})
        await Harness.write_output(redis, "idle-1", 1, {"root": {"protocol": "text_chunk", "text": "last words"}})
        servicer, _dial = Harness.gateway(redis)

        async def _too_late() -> None:
            await asyncio.sleep(2.5)
            await Harness.write_output(redis, "idle-1", 2, {"root": {"protocol": "text_chunk", "text": "too late"}})

        late = asyncio.create_task(_too_late())
        started = time.monotonic()
        responses = [
            r async for r in servicer.Stream(RequestStream([Harness.stream_request("idle-1")]), FakeServicerContext())
        ]
        elapsed = time.monotonic() - started
        await late

        assert Harness.sentinels(responses) == [
            (1, {"protocol": "stream.start", "task_id": "idle-1"}),
            (2, {"protocol": "text_chunk", "text": "last words"}),
            (
                0,
                {
                    "protocol": "stream.error",
                    "code": "STREAM_IDLE_TIMEOUT",
                    "message": "no stream output or EOS within 1s",
                    "fatal": True,
                },
            ),
            (0, {"protocol": "stream.end"}),
        ]
        assert {r.task_id for r in responses} == {"idle-1"}
        assert 1.0 <= elapsed < 2.5


@pytest.mark.lifecycle
class TestSlowButAliveProducer:
    async def test_the_deadline_is_re_armed_by_every_frame_not_spent_over_the_whole_call(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A producer that writes every 0.25 s for 1.25 s outlives a 0.6 s idle deadline."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "0.6")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS", "20")
        servicer, _dial = Harness.gateway(redis)
        accepted = await servicer.StartStream(
            Harness.start_request("idle-alive"), FakeServicerContext([("x-client-address", "10.0.0.5:50080")])
        )

        async def _produce() -> None:
            for seq in range(1, 6):
                await asyncio.sleep(0.25)
                await Harness.write_output(redis, "idle-alive", seq, {"root": {"protocol": "text_chunk", "n": seq}})
            await asyncio.sleep(0.25)
            await Harness.write_eos(redis, "idle-alive")

        producer = asyncio.create_task(_produce())
        started = time.monotonic()
        responses = [
            r
            async for r in servicer.Stream(
                RequestStream([Harness.stream_request("idle-alive")], hold_open=True), FakeServicerContext()
            )
        ]
        elapsed = time.monotonic() - started
        await producer

        assert accepted.accepted is True
        assert [(seq, root["protocol"], root.get("n")) for seq, root in Harness.sentinels(responses)] == [
            (1, "stream.start", None),
            (2, "text_chunk", 1.0),
            (3, "text_chunk", 2.0),
            (4, "text_chunk", 3.0),
            (5, "text_chunk", 4.0),
            (6, "text_chunk", 5.0),
            (7, "stream.end", None),
        ]
        assert elapsed > 1.2
