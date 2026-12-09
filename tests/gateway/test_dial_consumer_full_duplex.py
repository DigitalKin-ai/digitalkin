"""Dial-back BiDi under load in both directions at once.

Contract: ``docs/gateway_protocol.md`` (Server-initiated dial-back).

- Gateway → consumer: every entry of ``task:{id}:stream`` is pushed exactly once, in order, whatever
  the number of ``XREAD`` batches (50 entries each) it takes; the drain writes no key.
- Consumer → gateway: frames after the query are dropped; they must neither start a second run, nor
  reach Redis, nor stall the pushes.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

from tests.gateway.test_dial_consumer import (
    QUERY,
    SKIP_NO_FAKEREDIS,
    _chunk,
    _dial_stack,
    _keys,
    _Producer,
    _protocol_of,
    _reply,
    _ScriptedConsumer,
    _serving,
    _settled,
    _start,
    _stream_entries,
    _struct,
    _until,
    _wire,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
    from tests.gateway.test_dial_consumer import _FakeRedisClient

pytestmark = [pytest.mark.timeout(30), pytest.mark.comp_gateway, SKIP_NO_FAKEREDIS]


@pytest.fixture
async def stack() -> AsyncIterator[tuple[_FakeRedisClient, Callable[..., GatewayServicer]]]:
    async with _dial_stack() as built:
        yield built


@pytest.mark.concurrency
@pytest.mark.grpc
class TestInterleavedDirections:
    async def test_upstream_frame_per_output_never_stalls_or_duplicates_the_pushes(self, stack) -> None:
        """120 outputs, each answered by a follow-up frame: one run, 120 pushes in order, nothing stored."""
        redis, build = stack
        total = 120
        runner = _Producer(redis, (_Producer.now, range(1, total + 1)))
        gateway = build(runner)

        async def _ping_pong(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(_struct(QUERY))
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    return
                yield _reply(_struct({"root": {"protocol": "agui_stream", "ack": msg.from_seq}}))

        consumer = _ScriptedConsumer(_ping_pong)
        async with _serving(consumer) as address:
            await _start(gateway, "t-duplex", address)
            await _until(_settled(gateway, "t-duplex"))

        frames = consumer.connections[0]
        assert _wire(frames) == [
            (0, "stream.init"),
            (1, "stream.start"),
            *[(i + 1, f"chunk:{i}") for i in range(1, total + 1)],
            (total + 2, "stream.end"),
        ]
        assert [frame.data for frame in frames[2:-1]] == [_chunk(i) for i in range(1, total + 1)]
        assert len(runner.calls) == 1
        entries = await _stream_entries(redis, "t-duplex")
        assert len(entries) == total + 2
        assert await _keys(redis) == {"task:t-duplex:stream", "idem:t-duplex"}

    async def test_upstream_burst_before_any_output_is_dropped_whole(self, stack) -> None:
        """300 follow-ups sent right after the query, while the module is still silent."""
        redis, build = stack
        consumer_done: list[bool] = []
        runner = _Producer(redis, (lambda: bool(consumer_done), [1, 2, 3]))
        gateway = build(runner)

        async def _burst(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(_struct(QUERY))
            for turn in range(300):
                yield _reply(_struct({"root": {"protocol": "agui_stream", "turn": turn, "pad": "x" * 512}}))
            consumer_done.append(True)
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    return

        consumer = _ScriptedConsumer(_burst)
        async with _serving(consumer) as address:
            await _start(gateway, "t-burst", address)
            await _until(_settled(gateway, "t-burst"))

        assert [call["query"] for call in runner.calls] == [_struct(QUERY)]
        assert _wire(consumer.connections[0])[1:] == [
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "chunk:2"),
            (4, "chunk:3"),
            (5, "stream.end"),
        ]
        assert len(await _stream_entries(redis, "t-burst")) == 5


@pytest.mark.edge_case
@pytest.mark.grpc
class TestOutputBatchBoundaries:
    @pytest.mark.parametrize("total", [48, 49, 50, 98, 99, 100, 101, 149])
    async def test_every_output_is_pushed_once_across_xread_batches(self, stack, total: int) -> None:
        """The whole stream is in Redis before the drain starts, so the batches are exact.

        With ``stream.start`` in front, ``total`` = 49 / 99 fill a batch exactly; one more spills over.
        """
        redis, build = stack
        gateway = build(_Producer(redis, eos=False))
        seeded = asyncio.Event()

        async def _late(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            await seeded.wait()
            yield _reply(_struct(QUERY))
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    return

        consumer = _ScriptedConsumer(_late)
        async with _serving(consumer) as address:
            await _start(gateway, "t-batch", address)
            for i in range(1, total + 1):
                await redis.xadd("task:t-batch:stream", {"pb": _chunk(i).SerializeToString(), "seq": str(i)})
            await redis.xadd("task:t-batch:stream", {"eos": b"true"})
            seeded.set()
            await _until(_settled(gateway, "t-batch"))

        assert _wire(consumer.connections[0]) == [
            (0, "stream.init"),
            (1, "stream.start"),
            *[(i + 1, f"chunk:{i}") for i in range(1, total + 1)],
            (total + 2, "stream.end"),
        ]


@pytest.mark.wire
@pytest.mark.grpc
class TestEntriesNoReaderCanUse:
    async def test_unusable_entries_are_skipped_and_everything_else_is_pushed_once_in_order(self, stack) -> None:
        """Entries this SDK's runner never writes: truncated payload, no payload, non-numeric seq, ``eos`` not true.

        None of them ends the stream or breaks the push; only the real EOS marker terminates it.
        """
        redis, build = stack
        gateway = build(_Producer(redis, eos=False))
        seeded = asyncio.Event()
        key = "task:t-foreign:stream"

        async def _late(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            await seeded.wait()
            yield _reply(_struct(QUERY))
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    return

        consumer = _ScriptedConsumer(_late)
        async with _serving(consumer) as address:
            await _start(gateway, "t-foreign", address)
            await redis.xadd(key, {"pb": _chunk(1).SerializeToString(), "seq": "1"})
            await redis.xadd(key, {"pb": _chunk(2).SerializeToString()[:-3], "seq": "2"})
            await redis.xadd(key, {"seq": "3"})
            await redis.xadd(key, {"pb": _chunk(4).SerializeToString(), "seq": "four"})
            await redis.xadd(key, {"pb": _chunk(5).SerializeToString(), "seq": "5", "eos": "false"})
            await redis.xadd(key, {"pb": _chunk(6).SerializeToString(), "seq": "6"})
            await redis.xadd(key, {"eos": b"true"})
            seeded.set()
            await _until(_settled(gateway, "t-foreign"))

        frames = consumer.connections[0]
        assert [ident for _seq, ident in _wire(frames)] == [
            "stream.init",
            "stream.start",
            "chunk:1",
            "chunk:5",
            "chunk:6",
            "stream.end",
        ]
        assert [frame.data for frame in frames[2:5]] == [_chunk(1), _chunk(5), _chunk(6)]
        labels = [seq for seq, _ident in _wire(frames)]
        assert labels == sorted(set(labels))
        assert len(consumer.connections) == 1
