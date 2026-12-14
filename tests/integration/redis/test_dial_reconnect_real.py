"""Resume after a lost consumer, against real Redis and a real dial-back consumer.

Contract (``docs/gateway_protocol.md`` Resume semantics / Buffer and recovery,
``GatewayServicer._dial_consumer`` docstring):

- a consumer that dies mid-stream is re-dialled with ``stream.resume``, answers with its cursor
  and is delivered ``seq > cursor`` only — nothing twice, nothing missing, the module is not re-run;
- ``seq`` is monotonic from 1 across the reconnect;
- a stateful client pulling with ``from_seq = highest_seq`` gets ``seq > from_seq`` only; a
  stateless one (``from_seq = 0``) gets the full replay, every time;
- when the reconnect window lapses the gateway gives up without poisoning the durable stream.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from tests.integration.redis._sdk_stack import SETUP_ID, Consumer, Knobs, RtGate, SdkStack, Wire

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_gateway, pytest.mark.timeout(30)]


@pytest.fixture
def fast_redial(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.05")
    monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.1")
    Knobs.reload()


@pytest.mark.e2e
@pytest.mark.usefixtures("fast_redial")
class TestConsumerDiesMidStream:
    @pytest.mark.parametrize("cut_after", [1, 3, 5], ids=["after-stream.start", "mid-run", "with-the-module-parked"])
    async def test_redial_resumes_past_the_cursor_while_the_module_keeps_running(
        self, redis_client: RedisClient, cut_after: int
    ) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 4, "hold": True, "tail": 3}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query, cut_after=cut_after) as consumer:
            assert (await stack.start_stream("redial", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            for _ in range(200):
                if consumer.handshakes == ["stream.init", "stream.resume"] and len(consumer.frames) >= 5:
                    break
                await asyncio.sleep(0.02)
            before_release = consumer.seqs()
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 10)
            await stack.wait_idle("redial")

        assert consumer.handshakes == ["stream.init", "stream.resume"]
        assert before_release == [1, 2, 3, 4, 5]
        assert consumer.seqs() == [1, 2, 3, 4, 5, 6, 7, 8, 9]
        assert consumer.protocols() == ["stream.start", *["rt_chunk"] * 7, "stream.end"]
        assert consumer.indexes() == [0, 1, 2, 3, 4, 5, 6]
        assert stack.setup.resolved == [(SETUP_ID, "missions:rt")]  # one run, not one per dial

    async def test_redial_after_the_module_already_finished_drains_the_rest_from_redis(
        self, redis_client: RedisClient
    ) -> None:
        query = {"root": {"protocol": "rt_emit", "count": 6}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query, cut_after=2) as consumer:
            await stack.run_to_end("drain", consumer)
            stored = await Wire.entries(redis_client, "drain")

        assert consumer.handshakes == ["stream.init", "stream.resume"]
        assert consumer.seqs() == [1, 2, 3, 4, 5, 6, 7, 8]
        assert consumer.indexes() == [0, 1, 2, 3, 4, 5]
        # The failed first dial left the durable stream alone: no stream.error was injected.
        assert [p for _, p, _ in stored] == ["stream.start", *["rt_chunk"] * 6, "<eos>"]

    async def test_gateway_gives_up_after_the_window_and_leaves_the_stream_replayable(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "0.6")
        Knobs.reload()
        query = {"root": {"protocol": "rt_emit", "count": 3}}
        async with SdkStack.running(redis_client) as stack:
            consumer = Consumer(query, cut_after=2)
            await consumer.start()
            assert (await stack.start_stream("gone", consumer.address)).accepted is True
            await consumer.wait_frames(2)
            await consumer.stop()  # the consumer never comes back

            await stack.wait_idle("gone", timeout=8)
            stored = await Wire.entries(redis_client, "gone")
            replay = await stack.pull("gone", from_seq=0)
            duplicate = await stack.start_stream("gone", consumer.address)

        assert [p for _, p, _ in stored] == ["stream.start", "rt_chunk", "rt_chunk", "rt_chunk", "<eos>"]
        assert [(seq, p) for seq, p, _ in replay] == [
            (1, "stream.start"),
            (2, "rt_chunk"),
            (3, "rt_chunk"),
            (4, "rt_chunk"),
            (5, "stream.end"),
        ]
        # The task ran: its claim outlives the session, so re-issuing StartStream cannot run it again.
        assert duplicate.accepted is False
        assert stack.setup.resolved == [(SETUP_ID, "missions:rt")]


@pytest.mark.edge_case
class TestResumeDrain:
    """``_consume_from_redis`` over a stream holding stored seq 0..6 and EOS."""

    @pytest.mark.parametrize(
        ("cursor", "delivered"),
        [
            (0, [1, 2, 3, 4, 5, 6, 7, 8]),
            (1, [2, 3, 4, 5, 6, 7, 8]),
            (4, [5, 6, 7, 8]),
            (6, [7, 8]),
            (7, [8]),
            # A cursor past the head gets only the terminator, still labelled above the cursor.
            (50, [51]),
        ],
    )
    async def test_only_frames_past_the_cursor_then_the_terminator(
        self, redis_client: RedisClient, cursor: int, delivered: list[int]
    ) -> None:
        await Wire.seed(redis_client, "resume", 6)
        async with SdkStack.running(redis_client) as stack:
            out = [m async for m in stack.gateway._consume_from_redis("resume", from_seq=cursor)]

        assert [m.seq for m in out] == delivered
        indexes = [int(m.data.fields["root"].struct_value.fields["index"].number_value) for m in out[:-1] if m.seq > 1]
        assert indexes == [seq - 2 for seq in delivered[:-1] if seq > 1]
        assert out[-1].data.fields["root"].struct_value.fields["protocol"].string_value == "stream.end"
        assert {m.task_id for m in out} == {"resume"}

    async def test_a_fatal_written_by_the_gateway_reaches_a_resumed_consumer_in_seq_order(
        self, redis_client: RedisClient
    ) -> None:
        await Wire.seed(redis_client, "fatal", 3, eos=False)
        async with SdkStack.running(redis_client) as stack:
            await stack.gateway._emit_fatal_to_redis(
                "fatal", StreamErrorCode.DIAL_BACK_IDLE_TIMEOUT, "no module output", log_extra={}
            )
            out = [m async for m in stack.gateway._consume_from_redis("fatal", from_seq=2)]

        protocols = [m.data.fields["root"].struct_value.fields["protocol"].string_value for m in out]
        assert protocols == ["rt_chunk", "rt_chunk", "stream.error", "stream.end"]
        assert [m.seq for m in out] == [3, 4, 5, 6]


@pytest.mark.contract
class TestClientPull:
    """Client-initiated ``Stream`` on a finished task."""

    async def test_stateless_client_gets_the_full_replay_every_time(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``from_seq=0`` replays the whole stream each time: a read leaves nothing behind in Redis."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "1.0")
        Knobs.reload()
        await Wire.seed(redis_client, "pull", 3)
        async with SdkStack.running(redis_client) as stack:
            first = await stack.pull("pull", from_seq=0)
            assert set(await Wire.ttls(redis_client)) == {"task:pull:stream"}
            second = await stack.pull("pull", from_seq=0)
            missing = await stack.pull("pull2", from_seq=0)

        expected = [(1, "stream.start"), (2, "rt_chunk"), (3, "rt_chunk"), (4, "rt_chunk"), (5, "stream.end")]
        assert [(seq, p) for seq, p, _ in first] == expected
        assert [(seq, p) for seq, p, _ in second] == expected
        # An id that only extends a known one is a different, unknown task.
        assert [(seq, p, d["root"].get("code")) for seq, p, d in missing] == [
            (0, "stream.error", "NOT_FOUND"),
            (0, "stream.end", None),
        ]

    async def test_a_stateful_client_never_gets_a_label_at_or_below_its_from_seq(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Labels alone honour "server delivers ``seq > from_seq`` only".

        A client that drops what it already has must not drop the frames it is sent.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "1.0")
        Knobs.reload()
        await Wire.seed(redis_client, "above", 3)
        async with SdkStack.running(redis_client) as stack:
            frames = await stack.pull("above", from_seq=4)

        labels = [seq for seq, _, _ in frames]
        assert frames[-1][1] == "stream.end"
        assert min(labels) > 4
        assert labels == sorted(set(labels))

    async def test_a_from_seq_past_the_streams_last_seq_is_refused_in_band(self, redis_client: RedisClient) -> None:
        """``from_seq`` above the stream's real last label is rejected as out of range."""
        await Wire.seed(redis_client, "bound", 2)
        async with SdkStack.running(redis_client) as stack:
            past = await stack.pull("bound", from_seq=61)
            at_bound = await stack.pull("bound-unknown", from_seq=60)

        assert [(seq, p, d["root"].get("code"), d["root"].get("message")) for seq, p, d in past] == [
            (0, "stream.error", "INVALID_ARGUMENT", "seq out of range"),
            (0, "stream.end", None, None),
        ]
        # An unknown task has no stream to bound the cursor: it is reported as such.
        assert [(p, d["root"].get("code")) for _, p, d in at_bound] == [
            ("stream.error", "NOT_FOUND"),
            ("stream.end", None),
        ]

    @pytest.mark.parametrize("earlier_full_read", [False, True], ids=["first-read", "after-a-full-read"])
    async def test_stateful_client_gets_only_seq_above_its_from_seq(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch, earlier_full_read: bool
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "1.0")
        Knobs.reload()
        await Wire.seed(redis_client, "stateful", 6)
        async with SdkStack.running(redis_client) as stack:
            if earlier_full_read:
                await stack.pull("stateful", from_seq=0)
            frames = await stack.pull("stateful", from_seq=4)

        assert [(seq, p) for seq, p, _ in frames] == [
            (5, "rt_chunk"),
            (6, "rt_chunk"),
            (7, "rt_chunk"),
            (8, "stream.end"),
        ]
        assert [int(d["root"]["index"]) for _, p, d in frames if p == "rt_chunk"] == [3, 4, 5]
