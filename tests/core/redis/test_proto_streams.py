"""``ProtoStreamReader`` over a real ``RedisClient`` (fakeredis socket).

Contract under test (``proto_streams.py`` docstrings, ``docs/gateway_protocol.md`` "Resume semantics"):
entries are yielded in stream order until the ``eos=true`` marker; ``skip_to_seq`` suppresses by the
STORED seq of each entry (not by position) while gap detection still advances; "the read position lives in
this reader only": reading writes nothing to Redis; a poison entry never kills the stream.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any, NoReturn

import pytest

pytest.importorskip("fakeredis")

from google.protobuf import struct_pb2
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from redis.exceptions import ResponseError

from digitalkin.core.task_manager.redis.proto_streams import ProtoStreamReader
from digitalkin.models.settings.gateway import get_gateway_settings
from tests.core.redis.redis_harness import RedisHarness

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(15)]


class StreamSeed:
    """Writes the entries a peer (module runner, gateway, another replica) leaves in the stream."""

    @staticmethod
    def struct(position: int) -> struct_pb2.Struct:
        """Payload that identifies its position and carries values a JSON detour would damage.

        Returns:
            The Struct stored at ``position``.
        """
        s = struct_pb2.Struct()
        s.update({
            "protocol": "chunk",
            "position": position,
            "ratio": 0.1 + position,
            "big": float(2**53 + 2 * position),
            "nested": {"items": [position, "x", None, True]},
        })
        return s

    @staticmethod
    async def entries(
        client: RedisClient, task_id: str, seqs: list[int | str | None], *, eos: bool = True
    ) -> list[bytes]:
        """Append one entry per element of ``seqs`` (``None`` = entry without a seq field), then EOS.

        Returns:
            The entry ids, the EOS id last when written.
        """
        key = f"task:{task_id}:stream"
        ids: list[bytes] = []
        for position, seq in enumerate(seqs):
            fields: dict[str, str | bytes] = {"pb": StreamSeed.struct(position).SerializeToString()}
            if seq is not None:
                fields["seq"] = str(seq)
            ids.append(await client.xadd(key, fields))
        if eos:
            ids.append(await client.xadd(key, {"eos": b"true"}))
        return ids

    @staticmethod
    async def drain(reader: ProtoStreamReader, **kwargs: Any) -> list[int]:
        """Read to EOS.

        Returns:
            The ``position`` of every yielded Struct, in order.
        """
        return [int(s["position"]) async for s in reader.read_structs(**kwargs)]


@pytest.fixture
async def client() -> AsyncGenerator[RedisClient, None]:
    c = RedisHarness.client()
    yield c
    await c.close()


@pytest.mark.unit
class TestReadUntilEos:
    """Order, payload fidelity and the only legal end of the read loop."""

    async def test_yields_the_stored_structs_in_order_across_xread_pages(self, client: RedisClient) -> None:
        await StreamSeed.entries(client, "t1", [1, 2, 3, 4, 5])
        reader = ProtoStreamReader("t1", client)

        got = [s async for s in reader.read_structs(count=2)]

        assert got == [StreamSeed.struct(i) for i in range(5)]
        assert int(got[4]["big"]) == 2**53 + 8
        assert reader._last_seq == 5
        assert await client._client.keys("*") == [b"task:t1:stream"], "reading writes no key"

    async def test_entries_written_after_eos_are_never_delivered(self, client: RedisClient) -> None:
        await StreamSeed.entries(client, "t1", [1, 2])
        await client.xadd("task:t1:stream", {"pb": StreamSeed.struct(9).SerializeToString(), "seq": "3"})

        assert await StreamSeed.drain(ProtoStreamReader("t1", client)) == [0, 1]

    async def test_a_redis_refusing_writes_does_not_end_a_clean_read(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The reader only reads: a write failing (the cursor SET it used to make) never reaches the consumer."""
        await StreamSeed.entries(client, "t1", list(range(1, 151)))
        writes: list[str] = []

        async def refused(name: str, *_args: Any, **_kwargs: Any) -> NoReturn:  # ruff: ignore[unused-async]
            writes.append(name)
            msg = "OOM command not allowed when used memory > 'maxmemory'"
            raise ResponseError(msg)

        monkeypatch.setattr(client, "set", refused)

        assert await StreamSeed.drain(ProtoStreamReader("t1", client)) == list(range(150))
        assert writes == []

    async def test_waits_for_a_slow_producer_and_ends_only_on_eos(self, client: RedisClient) -> None:
        reader = ProtoStreamReader("t1", client)
        got: list[int] = []

        async def consume() -> None:
            got.extend([int(s["position"]) async for s in reader.read_structs()])

        consumer = asyncio.create_task(consume())
        try:
            await asyncio.sleep(0.12)  # several empty XREAD rounds before the first entry
            await StreamSeed.entries(client, "t1", [1, 2], eos=False)
            assert await RedisHarness.until(lambda: got == [] and reader._last_seq == 2)
            await asyncio.sleep(0.12)
            assert not consumer.done(), "a stream cut mid-way (no EOS) must not look like a clean end"
            await client.xadd("task:t1:stream", {"pb": StreamSeed.struct(2).SerializeToString(), "seq": "3"})
            await client.xadd("task:t1:stream", {"eos": b"true"})
            await asyncio.wait_for(consumer, 2)
            assert got == [0, 1, 2]
        finally:
            await RedisHarness.reap(consumer)

    @pytest.mark.parametrize("marker", [b"false", b"TRUE", b"1", b""])
    async def test_only_the_exact_true_marker_ends_the_stream(self, client: RedisClient, marker: bytes) -> None:
        await StreamSeed.entries(client, "t1", [1], eos=False)
        await client.xadd("task:t1:stream", {"eos": marker})
        await client.xadd("task:t1:stream", {"pb": StreamSeed.struct(7).SerializeToString(), "seq": "2"})
        await client.xadd("task:t1:stream", {"eos": b"true"})

        assert await StreamSeed.drain(ProtoStreamReader("t1", client)) == [0, 7]

    async def test_xread_is_driven_by_the_cursor_the_count_and_the_block_setting(
        self, client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS", "23")
        get_gateway_settings.cache_clear()
        ids = await StreamSeed.entries(client, "t1", [1, 2, 3])
        calls: list[tuple[dict[str, Any], int, int]] = []
        real_xread = client.xread

        async def recording_xread(streams: dict[str, Any], *, count: int, block: int) -> list:
            calls.append((dict(streams), count, block))
            return await real_xread(streams, count=count, block=block)

        monkeypatch.setattr(client, "xread", recording_xread)

        assert await StreamSeed.drain(ProtoStreamReader("t1", client), count=2) == [0, 1, 2]
        assert calls == [
            ({"task:t1:stream": "0-0"}, 2, 23),
            ({"task:t1:stream": ids[1].decode()}, 2, 23),
        ]


@pytest.mark.contract
class TestSkipToSeq:
    """``skip_to_seq`` compares the stored seq of each entry, inclusively, and never the position."""

    @pytest.mark.parametrize(
        ("stored", "skip_to_seq", "yielded_positions"),
        [
            pytest.param([0, 1, 2, 3, 4, 5], 3, [4, 5], id="resume-mid-stream"),
            pytest.param([0, 1, 2], None, [0, 1, 2], id="no-skip"),
            pytest.param([0, 1, 2], -1, [0, 1, 2], id="minus-one-replays-seq-0"),
            pytest.param([0, 1, 2], 0, [1, 2], id="zero-hides-only-the-seed-frame"),
            pytest.param([1, 2, 3], 2, [2], id="boundary-is-inclusive"),
            pytest.param([1, 2, 3], 3, [], id="consumer-already-has-everything"),
            pytest.param([1, 2, 3], 99, [], id="cursor-ahead-of-the-stream"),
            pytest.param([5, 6, 7], 2, [0, 1, 2], id="trimmed-head-delivers-oldest-retained"),
            pytest.param([0, 1, 5, 6], 2, [2, 3], id="trim-gap-inside-the-skip-window"),
            pytest.param([1, 3, 2, 3, 4], 2, [1, 3, 4], id="reordered-and-duplicated-by-a-peer"),
            pytest.param([7, 1, 8], 5, [0, 2], id="late-low-seq-is-suppressed-wherever-it-sits"),
        ],
    )
    async def test_suppression_follows_the_stored_seq(
        self, client: RedisClient, stored: list[int], skip_to_seq: int | None, yielded_positions: list[int]
    ) -> None:
        await StreamSeed.entries(client, "t1", list(stored))
        reader = ProtoStreamReader("t1", client)

        assert await StreamSeed.drain(reader, skip_to_seq=skip_to_seq, count=2) == yielded_positions
        assert reader._last_seq == stored[-1], "suppressed entries still advance gap detection"


@pytest.mark.property
class TestSkipToSeqProperty:
    """Whatever a peer stored, the reader yields exactly the entries whose stored seq is past the cursor."""

    @settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(
        stored=st.lists(st.integers(min_value=0, max_value=12), min_size=1, max_size=12),
        skip_to_seq=st.one_of(st.none(), st.integers(min_value=-1, max_value=13)),
        count=st.integers(min_value=1, max_value=5),
    )
    async def test_yield_set_is_the_seq_filter_of_the_stream(
        self, stored: list[int], skip_to_seq: int | None, count: int
    ) -> None:
        client = RedisHarness.client()
        try:
            await StreamSeed.entries(client, "p", list(stored))
            reader = ProtoStreamReader("p", client)

            got = await StreamSeed.drain(reader, skip_to_seq=skip_to_seq, count=count)

            assert got == [i for i, seq in enumerate(stored) if skip_to_seq is None or seq > skip_to_seq]
            assert reader._last_seq == stored[-1]
        finally:
            await client.close()


@pytest.mark.wire
class TestPeerEntries:
    """Entries no SDK writer produces on the happy path: the reader must survive them and say what it dropped."""

    async def test_malformed_seq_is_dropped_with_its_content_and_neighbours_survive(
        self, client: RedisClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        ids = await StreamSeed.entries(client, "t1", [1, "1e3", 2, "", 3])
        reader = ProtoStreamReader("t1", client)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            assert await StreamSeed.drain(reader) == [0, 2, 4]

        # No gap line either: a dropped malformed entry must not move the gap reference.
        assert [(r.getMessage(), r.task_id) for r in caplog.records] == [  # type: ignore[attr-defined]
            (f"Stream entry {ids[1].decode()} dropped: malformed seq '1e3'", "t1"),
            (f"Stream entry {ids[3].decode()} dropped: malformed seq ''", "t1"),
        ]

    async def test_non_utf8_seq_is_dropped_like_any_malformed_seq(
        self, client: RedisClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        key = "task:t1:stream"
        await client.xadd(key, {"pb": StreamSeed.struct(0).SerializeToString(), "seq": "1"})
        await client.xadd(key, {"pb": StreamSeed.struct(1).SerializeToString(), "seq": b"\xff2"})
        await client.xadd(key, {"pb": StreamSeed.struct(2).SerializeToString(), "seq": "2"})
        await client.xadd(key, {"eos": b"true"})

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            assert await StreamSeed.drain(ProtoStreamReader("t1", client)) == [0, 2]

        assert [r.getMessage() for r in caplog.records if "malformed seq" in r.getMessage()] != []

    async def test_entries_without_a_payload_are_skipped_but_still_tracked(self, client: RedisClient) -> None:
        key = "task:t1:stream"
        await client.xadd(key, {"pb": StreamSeed.struct(0).SerializeToString(), "seq": "1"})
        await client.xadd(key, {"seq": "2"})
        await client.xadd(key, {"pb": b"", "seq": "3"})
        await client.xadd(key, {"pb": StreamSeed.struct(3).SerializeToString(), "seq": "4"})
        await client.xadd(key, {"eos": b"true"})
        reader = ProtoStreamReader("t1", client)

        assert await StreamSeed.drain(reader) == [0, 3]
        assert reader._last_seq == 4

    @pytest.mark.parametrize(
        "poison",
        [
            pytest.param(b"\xff\xff\xff\xff", id="garbage"),
            pytest.param(StreamSeed.struct(1).SerializeToString()[:-3], id="truncated"),
        ],
    )
    async def test_corrupt_payload_does_not_end_the_stream(self, client: RedisClient, poison: bytes) -> None:
        key = "task:t1:stream"
        await client.xadd(key, {"pb": StreamSeed.struct(0).SerializeToString(), "seq": "1"})
        await client.xadd(key, {"pb": poison, "seq": "2"})
        await client.xadd(key, {"pb": StreamSeed.struct(2).SerializeToString(), "seq": "3"})
        await client.xadd(key, {"eos": b"true"})

        got = [s async for s in ProtoStreamReader("t1", client).read_structs()]

        assert got == [StreamSeed.struct(0), StreamSeed.struct(2)]

    @pytest.mark.parametrize(
        "poison",
        [
            pytest.param({"pb": b"\xff\xff\xff\xff", "seq": "2"}, id="corrupt-pb"),
            pytest.param({"pb": StreamSeed.struct(1).SerializeToString()[:-3], "seq": "2"}, id="truncated-pb"),
            pytest.param({"pb": b"", "seq": "2"}, id="empty-pb"),
            pytest.param({"seq": "2"}, id="no-pb"),
        ],
    )
    async def test_dropped_entry_is_logged_with_the_entry(
        self, client: RedisClient, caplog: pytest.LogCaptureFixture, poison: dict[str, str | bytes]
    ) -> None:
        key = "task:t1:stream"
        await client.xadd(key, {"pb": StreamSeed.struct(0).SerializeToString(), "seq": "1"})
        poison_id = await client.xadd(key, poison)
        await client.xadd(key, {"eos": b"true"})

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            assert await StreamSeed.drain(ProtoStreamReader("t1", client)) == [0]

        warned = [r for r in caplog.records if r.levelno >= logging.WARNING]
        dropped = [r.getMessage() for r in warned]
        assert len(dropped) == 1
        assert warned[0].task_id == "t1"  # type: ignore[attr-defined]
        assert poison_id.decode() in dropped[0]
        # Identity and size only: the payload is module output.
        assert f" {len(poison.get('pb', b''))} bytes" in dropped[0]
        assert "chunk" not in dropped[0]
        assert "\\x" not in dropped[0]

    async def test_seq_less_fatal_frame_reaches_a_resumed_reader(self, client: RedisClient) -> None:
        ids = await StreamSeed.entries(client, "t1", [1, 2, 3, 4], eos=False)
        fatal = struct_pb2.Struct()
        fatal.update({"protocol": "stream.error", "code": "DIAL_BACK_UNREACHABLE", "fatal": True})
        await client.xadd("task:t1:stream", {"pb": fatal.SerializeToString()})
        await client.xadd("task:t1:stream", {"eos": b"true"})
        reader = ProtoStreamReader("t1", client)

        got = [s async for s in reader.read_structs(skip_to_seq=3)]

        assert len(ids) == 4
        assert got == [StreamSeed.struct(3), fatal]
        assert reader._last_seq >= 4, "the seq reference must not go backwards on a seq-less entry"

    @pytest.mark.parametrize(
        ("stored", "warnings"),
        [
            pytest.param([1, 2, 3], [], id="contiguous"),
            pytest.param([7, 8, 9], [], id="resumed-stream-starts-anywhere"),
            pytest.param([1, 2, 5, 6], ["seq 3 expected, 5 read"], id="trim-gap"),
            pytest.param([1, 2, 2, 3], ["seq 3 expected, 2 read"], id="duplicate"),
            pytest.param([1, 3, 2], ["seq 2 expected, 3 read", "seq 4 expected, 2 read"], id="reordered"),
        ],
    )
    async def test_gap_detection_reports_each_break_of_the_sequence(
        self, client: RedisClient, caplog: pytest.LogCaptureFixture, stored: list[int], warnings: list[str]
    ) -> None:
        await StreamSeed.entries(client, "t1", list(stored))

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            assert await StreamSeed.drain(ProtoStreamReader("t1", client)) == list(range(len(stored)))

        assert [(r.getMessage(), r.task_id) for r in caplog.records] == [  # type: ignore[attr-defined]
            (f"Gap in the stream: {w}", "t1") for w in warnings
        ]


@pytest.mark.edge_case
class TestDefaults:
    """What the gateway gets when it calls ``read_structs`` with its defaults."""

    async def test_defaults_read_fifty_per_xread(self, client: RedisClient, monkeypatch: pytest.MonkeyPatch) -> None:
        await StreamSeed.entries(client, "t1", list(range(1, 151)), eos=False)
        counts: list[int] = []
        real_xread = client.xread

        async def recording_xread(streams: dict[str, Any], *, count: int, block: int) -> list:
            counts.append(count)
            return await real_xread(streams, count=count, block=block)

        monkeypatch.setattr(client, "xread", recording_xread)
        gen = ProtoStreamReader("t1", client).read_structs()
        try:
            for _ in range(101):
                await anext(gen)
            assert counts == [50, 50, 50]
        finally:
            await gen.aclose()
