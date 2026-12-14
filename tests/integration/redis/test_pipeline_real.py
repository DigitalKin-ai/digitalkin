"""``ModuleRunner``'s output writer (``_on_output``) against real Redis.

Contract (``docs/gateway_protocol.md``): outputs are persisted to ``task:{id}:stream`` with a
``seq`` that is monotonic from 1; the stream is bounded by ``redis_stream_maxlen`` (approximate
trimming), and a reader whose cursor predates the oldest retained entry is served from the
oldest available and sees a seq jump.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

from tests.integration.redis._sdk_stack import Consumer, Knobs, RtChunk, RtGate, RtOutputModel, SdkStack, Wire

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(30)]


@pytest.mark.wire
class TestStoredFrame:
    async def test_each_output_is_one_entry_holding_the_dumped_model_and_its_seq(
        self, redis_client: RedisClient
    ) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 3, "pad": 70_000}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            await stack.run_to_end("frame", consumer)
            raw = await redis_client._client.xrange("task:frame:stream")
            entries = await Wire.entries(redis_client, "frame")

        assert [sorted(fields) for _, fields in raw] == [[b"pb", b"seq"]] * 4 + [[b"eos"]]
        assert [(seq, protocol) for seq, protocol, _ in entries] == [
            ("0", "stream.start"),
            ("1", "rt_chunk"),
            ("2", "rt_chunk"),
            ("3", "rt_chunk"),
            (None, "<eos>"),
        ]
        for index, (_, _, data) in enumerate(entries[1:4]):
            root = dict(data["root"])
            assert root.pop("created_at")
            assert root == {"protocol": "rt_chunk", "index": index, "pad": "x" * 70_000}
            assert data["annotations"] == {}
        # The pushed frames are the stored ones, byte for byte, relabelled seq + 1.
        assert [(seq, data) for seq, _, data in consumer.frames[:4]] == [
            (int(seq) + 1, data) for seq, _, data in entries[:4]
        ]


@pytest.mark.concurrency
class TestSeqOrderUnderConcurrentOutputs:
    async def test_sequential_outputs_are_stored_in_seq_order_without_gap(self, redis_client: RedisClient) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 120}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            await stack.run_to_end("seq", consumer)
            entries = await Wire.entries(redis_client, "seq")

        assert [seq for seq, _, _ in entries[:-1]] == [str(n) for n in range(121)]
        assert consumer.indexes() == list(range(120))
        assert consumer.seqs() == list(range(1, 123))

    async def test_two_concurrent_outputs_are_stored_in_seq_order(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A handler fans out two sends; the first one's round trip is the slower (network jitter)."""
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("race", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            send = stack.job_manager.tasks_sessions["race"].module.context.callbacks.send_message
            original = redis_client.pipeline
            jitter = [0.15]

            def _pipeline() -> Any:
                pipe = original()
                if jitter:
                    delay = jitter.pop()
                    execute = pipe.execute

                    async def _slow_execute(*args: Any, **kwargs: Any) -> Any:
                        await asyncio.sleep(delay)
                        return await execute(*args, **kwargs)

                    pipe.execute = _slow_execute  # type: ignore[method-assign]
                return pipe

            monkeypatch.setattr(redis_client, "pipeline", _pipeline)
            await asyncio.gather(
                send(RtOutputModel(root=RtChunk(index=10))),
                send(RtOutputModel(root=RtChunk(index=11))),
            )
            monkeypatch.undo()
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle("race")
            entries = await Wire.entries(redis_client, "race")

        stored = [int(seq) for seq, _, _ in entries if seq is not None]
        assert sorted(stored) == [0, 1, 2, 3]
        assert stored == [0, 1, 2, 3]


@pytest.mark.edge_case
class TestStreamIsBounded:
    async def test_stream_is_trimmed_near_maxlen_and_a_stale_cursor_sees_the_seq_jump(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN", "20")
        Knobs.distinct_ttls(monkeypatch)
        query = {"root": {"protocol": "rt_emit", "count": 400}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            await stack.run_to_end("bound", consumer)
            entries = await Wire.entries(redis_client, "bound")
            ttl = await redis_client._client.ttl("task:bound:stream")
            resumed = [m.seq async for m in stack.gateway._consume_from_redis("bound", from_seq=3)]

        stored = [int(seq) for seq, _, _ in entries[:-1]]
        # Approximate trimming drops whole macro-nodes: bounded, never the full 402 entries, newest kept.
        assert 20 <= len(stored) <= 150
        assert stored == list(range(stored[0], 401))
        assert entries[-1][1] == "<eos>"
        assert Knobs.armed(ttl, Knobs.FINAL)
        # The consumer stopped at wire seq 3; what it missed is gone: delivery restarts at the oldest
        # retained entry, labelled off its stored seq, so the jump is visible, and ends one past the last.
        assert stored[0] > 3
        assert resumed == [*[seq + 1 for seq in stored], 402]
