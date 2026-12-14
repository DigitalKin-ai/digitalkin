"""``ProtoStreamReader`` against real Redis streams.

Contract (``read_structs`` docstring): entries are yielded in order until an ``eos=true``
entry; an entry with a malformed ``seq`` or an undecodable/empty ``pb`` is dropped without
ending the stream; ``skip_to_seq`` consumes entries whose stored ``seq <= skip_to_seq``
without yielding them. The reader keeps its position in memory and writes nothing: a
restarted read resumes from the consumer's seq (``skip_to_seq``).

The stream is another process's output: these tests feed it what a peer could write, not
only what this SDK's writer emits.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

from digitalkin.core.task_manager.redis.proto_streams import ProtoStreamReader
from tests.integration.redis._sdk_stack import Wire

if TYPE_CHECKING:
    from google.protobuf import struct_pb2

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(30)]


def _tag(struct: struct_pb2.Struct) -> str:
    return struct.fields["tag"].string_value


def _pb(tag: str) -> bytes:
    return Wire.struct({"tag": tag})


@pytest.mark.wire
class TestEntriesWrittenByAPeer:
    async def test_bad_entries_are_dropped_and_the_stream_keeps_going_until_eos(
        self, redis_client: RedisClient
    ) -> None:
        key = "task:peer:stream"
        ids = [
            await redis_client.xadd(key, fields)
            for fields in (
                {"pb": _pb("a"), "seq": "1"},
                {"pb": _pb("bad-seq"), "seq": "two"},  # malformed seq: dropped, seq tracking unchanged
                {"seq": "2"},  # no payload: consumed, nothing to yield
                {"pb": b"", "seq": "3"},  # empty payload: same
                {"pb": b"\xff\xff\xff", "seq": "4"},  # truncated protobuf: dropped
                {"pb": _pb("no-seq")},  # a frame without seq is still a frame
                {"pb": _pb("after-gap"), "seq": "9"},  # a gap is logged, never fatal
                {"pb": _pb("eos-false"), "seq": "10", "eos": "false"},  # only eos=true terminates
                {"pb": _pb("unknown-field"), "seq": "11", "trace": "abc"},
                {"pb": _pb("terminator-payload"), "seq": "12", "eos": "true"},
                {"pb": _pb("after-eos"), "seq": "13"},
            )
        ]
        reader = ProtoStreamReader("peer", redis_client)

        tags = [_tag(s) async for s in reader.read_structs()]

        assert tags == ["a", "no-seq", "after-gap", "eos-false", "unknown-field"]
        assert reader._last_seq == 11
        # The read stops ON the EOS entry: what a peer wrote after it is never consumed.
        assert reader._last_id == ids[9].decode()
        assert set(await Wire.ttls(redis_client)) == {"task:peer:stream"}

    async def test_reading_one_task_never_returns_a_neighbours_entries(self, redis_client: RedisClient) -> None:
        await redis_client.xadd("task:t:stream", {"pb": _pb("mine"), "seq": "1"})
        await redis_client.xadd("task:t:1:stream", {"pb": _pb("neighbour"), "seq": "1"})
        await redis_client.xadd("task:t:stream", {"eos": "true"})
        await redis_client.xadd("task:t:1:stream", {"eos": "true"})

        assert [_tag(s) async for s in ProtoStreamReader("t", redis_client).read_structs()] == ["mine"]
        assert [_tag(s) async for s in ProtoStreamReader("t:1", redis_client).read_structs()] == ["neighbour"]


@pytest.mark.edge_case
class TestSkipToSeq:
    @pytest.mark.parametrize(
        ("skip_to_seq", "yielded"),
        [
            (None, [0, 1, 2, 3, 4, 5, 6]),
            (-1, [0, 1, 2, 3, 4, 5, 6]),
            (0, [1, 2, 3, 4, 5, 6]),
            (3, [4, 5, 6]),
            (5, [6]),
            (6, []),
            (99, []),
        ],
    )
    async def test_only_entries_past_the_cursor_are_yielded(
        self, redis_client: RedisClient, skip_to_seq: int | None, yielded: list[int]
    ) -> None:
        for seq in range(7):
            await redis_client.xadd("task:skip:stream", {"pb": _pb(str(seq)), "seq": str(seq)})
        eos_id = await redis_client.xadd("task:skip:stream", {"eos": b"true"})
        reader = ProtoStreamReader("skip", redis_client)

        got = [int(_tag(s)) async for s in reader.read_structs(count=2, skip_to_seq=skip_to_seq)]

        assert got == yielded
        # Skipped entries are still consumed: seq tracking and the read position reach the end either way.
        assert reader._last_seq == 6
        assert reader._last_id == eos_id.decode()


@pytest.mark.concurrency
class TestLiveStream:
    async def test_reader_follows_a_writer_across_batches_and_stops_at_eos(self, redis_client: RedisClient) -> None:
        """The reader starts before the stream exists and must neither lose nor repeat an entry."""
        reader = ProtoStreamReader("live", redis_client)

        async def _write() -> None:
            await asyncio.sleep(0.2)
            for seq in range(1, 131):
                await redis_client.xadd("task:live:stream", {"pb": _pb(str(seq)), "seq": str(seq)})
                if seq % 37 == 0:
                    await asyncio.sleep(0.12)  # longer than one XREAD block: several empty reads in between
            await redis_client.xadd("task:live:stream", {"eos": "true"})

        writer = asyncio.create_task(_write())
        got = [int(_tag(s)) async for s in reader.read_structs(count=7)]
        await writer

        assert got == list(range(1, 131))


@pytest.mark.idempotency
class TestRestart:
    async def test_a_restarted_read_resumes_from_the_consumers_seq_and_loses_nothing(
        self, redis_client: RedisClient
    ) -> None:
        for seq in range(1, 11):
            await redis_client.xadd("task:cur:stream", {"pb": _pb(str(seq)), "seq": str(seq)})
        await redis_client.xadd("task:cur:stream", {"eos": "true"})
        stream = ProtoStreamReader("cur", redis_client).read_structs(count=2)
        before_crash = [int(_tag(await anext(stream))) for _ in range(7)]
        await stream.aclose()  # the reader dies after its 7th entry; the consumer holds seq 7

        second = ProtoStreamReader("cur", redis_client)
        after_restart = [int(_tag(s)) async for s in second.read_structs(count=2, skip_to_seq=before_crash[-1])]

        assert before_crash == [1, 2, 3, 4, 5, 6, 7]
        assert after_restart == [8, 9, 10]
        assert set(await Wire.ttls(redis_client)) == {"task:cur:stream"}
