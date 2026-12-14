"""GatewayServicer over a retained stream: late-consumer replay, ``from_seq`` resume, cancel ownership, wire.

Contract: ``docs/gateway_protocol.md`` — "Resume semantics", "Cancelling", "Errors are NOT aio.AioRpcError".
Frames are stored the way a producer stores them: ``stream.start`` with seq 0, outputs from seq 1, an
``eos`` marker; the wire label of a frame is its stored seq + 1 (``stream.start`` is seq 1).
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, ClassVar

import grpc
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_service_pb2_grpc

from digitalkin.grpc_servers.interceptors.request_ids import RequestContext, RequestIdServerInterceptor
from digitalkin.grpc_servers.interceptors.validation import ValidationServerInterceptor
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from tests.gateway.gateway_stream_support import FakeServicerContext, Harness, RequestStream, SignalTap

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient
    from digitalkin.grpc_servers.gateway_servicer import GatewayServicer

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15)]


@pytest.fixture
async def redis() -> AsyncIterator[RedisClient]:
    client = Harness.redis()
    yield client
    await client.close()


class _Retained:
    """A task's retained output, as its producer persisted it."""

    START: ClassVar[dict[str, Any]] = {
        "root": {"protocol": "stream.start", "task_id": "t", "mission_id": "missions:owner"}
    }
    # Values a JSON hop or a lossy relabel would change: an int above 2**53, floats, null, nesting, unicode,
    # a root-less module failure frame, an empty string and a module-emitted sentinel with annotations.
    OUTPUTS = (
        {"root": {"protocol": "text_chunk", "text": "héllo ✓", "index": 2**53 + 1}},
        {"root": {"protocol": "agui_tool_call_start", "args": [1.5, None, {"deep": [True, "x"]}], "ratio": 0.1}},
        {"code": "RATE_LIMITED", "message": "slow down", "retryable": True},
        {"root": {"protocol": "text_chunk", "text": ""}},
        {"root": {"protocol": "stream.cancelled", "reason": "shutdown"}, "annotations": {"role": "system"}},
    )

    @staticmethod
    async def write(
        redis: RedisClient, task_id: str, stored_seqs: list[int] | None = None, *, eos: bool = True
    ) -> None:
        """Persist the frames whose stored seq is listed (default: all six, ``stream.start`` included)."""
        frames = (_Retained.START, *_Retained.OUTPUTS)
        for seq in range(len(frames)) if stored_seqs is None else stored_seqs:
            await Harness.write_output(redis, task_id, seq, frames[seq] if seq < len(frames) else {"n": seq})
        if eos:
            await Harness.write_eos(redis, task_id)

    @staticmethod
    def frame(stored_seq: int) -> Any:
        frames = (_Retained.START, *_Retained.OUTPUTS)
        return Harness.struct(frames[stored_seq] if stored_seq < len(frames) else {"n": stored_seq})

    @staticmethod
    async def pull(servicer: GatewayServicer, task_id: str, from_seq: int = 0) -> list[Any]:
        request = RequestStream([Harness.stream_request(task_id, from_seq=from_seq)])
        return [r async for r in servicer.Stream(request, FakeServicerContext())]


@pytest.mark.contract
class TestLateConsumerReplay:
    """The session is gone but the stream is retained: a stateless client replays it whole."""

    async def test_full_replay_is_lossless_ordered_and_ends_with_exactly_one_stream_end(
        self, redis: RedisClient
    ) -> None:
        await _Retained.write(redis, "late-1")
        await _Retained.write(redis, "late-other", [0, 1])
        servicer, _dial = Harness.gateway(redis)

        responses = await _Retained.pull(servicer, "late-1")

        assert [(r.seq, r.task_id) for r in responses] == [(seq, "late-1") for seq in range(1, 8)]
        assert [r.data for r in responses[:-1]] == [_Retained.frame(stored) for stored in range(6)]
        assert Harness.sentinels(responses[-1:]) == [(7, {"protocol": "stream.end"})]

    async def test_a_stateless_client_gets_the_whole_stream_again_after_another_reader_finished(
        self, redis: RedisClient
    ) -> None:
        """``from_seq=0`` means full replay: a previous reader leaves no position behind."""
        await _Retained.write(redis, "late-twice")
        servicer, _dial = Harness.gateway(redis)

        first = await _Retained.pull(servicer, "late-twice")
        assert await Harness.keys(redis) == {"task:late-twice:stream"}
        second = await _Retained.pull(servicer, "late-twice")

        assert [(r.seq, r.data) for r in second] == [(r.seq, r.data) for r in first]
        assert len(second) == 7

    async def test_a_stream_that_only_holds_its_terminator_replays_as_a_lone_stream_end(
        self, redis: RedisClient
    ) -> None:
        await Harness.write_eos(redis, "late-empty")
        servicer, _dial = Harness.gateway(redis)

        assert Harness.sentinels(await _Retained.pull(servicer, "late-empty")) == [(1, {"protocol": "stream.end"})]

    async def test_unreadable_entries_are_skipped_without_ending_the_stream(self, redis: RedisClient) -> None:
        """A truncated payload, a payload-less entry and a non-numeric seq cost one frame each, never the stream."""
        key = "task:late-poison:stream"
        await Harness.write_output(redis, "late-poison", 1, _Retained.OUTPUTS[0])
        await redis.xadd(key, {"pb": b"\x0a\xff\xff\xff\xff\x0f", "seq": "2"})
        await redis.xadd(key, {"seq": "3"})
        await redis.xadd(key, {"pb": Harness.struct({"lost": True}).SerializeToString(), "seq": "four"})
        await Harness.write_output(redis, "late-poison", 5, _Retained.OUTPUTS[3])
        await Harness.write_eos(redis, "late-poison")
        servicer, _dial = Harness.gateway(redis)

        responses = await _Retained.pull(servicer, "late-poison")

        assert [r.data for r in responses[:-1]] == [_Retained.frame(1), _Retained.frame(4)]
        assert Harness.sentinels(responses[-1:])[0][1] == {"protocol": "stream.end"}

    @pytest.mark.parametrize("another_reader_finished_first", [False, True], ids=["first-reader", "second-reader"])
    async def test_stateful_reconnect_delivers_only_the_frames_after_from_seq(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, another_reader_finished_first: bool
    ) -> None:
        """Docs: "On reconnect: send ``from_seq = highest_seq``. Server delivers ``seq > from_seq`` only"."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "0.5")
        await _Retained.write(redis, "late-resume")
        servicer, _dial = Harness.gateway(redis)
        if another_reader_finished_first:
            await _Retained.pull(servicer, "late-resume")

        # The client holds seq 1..3 (stream.start and the first two outputs).
        responses = await _Retained.pull(servicer, "late-resume", from_seq=3)

        assert [(r.seq, r.data) for r in responses[:-1]] == [
            (stored + 1, _Retained.frame(stored)) for stored in (3, 4, 5)
        ]
        assert Harness.sentinels(responses[-1:]) == [(7, {"protocol": "stream.end"})]

    async def test_a_trimmed_stream_surfaces_as_a_seq_jump_to_a_stateful_client(self, redis: RedisClient) -> None:
        """Docs: "the server delivers from the oldest available — the client sees a seq jump"."""
        await _Retained.write(redis, "late-trim", [5, 6, 7])
        servicer, _dial = Harness.gateway(redis)

        # The client holds seq 1..2; stored seq 2, 3 and 4 were trimmed away.
        responses = await _Retained.pull(servicer, "late-trim", from_seq=2)

        assert [(r.seq, r.data) for r in responses[:-1]] == [
            (stored + 1, _Retained.frame(stored)) for stored in (5, 6, 7)
        ]
        assert Harness.sentinels(responses[-1:]) == [(9, {"protocol": "stream.end"})]


@pytest.mark.parity
class TestLiveAndLateReconnectAgree:
    """A stateful reconnect gets the same answer whether the task is still registered here or already gone."""

    async def test_a_stateful_reconnect_gets_the_same_frames_on_the_live_and_the_late_path(
        self, redis: RedisClient
    ) -> None:
        """Same labels, same frames on both paths; whether they honour ``from_seq`` is ``TestLiveConsumerResume``."""
        servicer, _dial = Harness.gateway(redis)
        # Live: StartStream seeds stream.start and the session stays registered.
        assert (
            await servicer.StartStream(
                Harness.start_request("agree-live", mission_id="missions:owner"),
                FakeServicerContext([("x-client-address", "10.0.0.5:50080")]),
            )
        ).accepted is True
        await _Retained.write(redis, "agree-live", [1, 2, 3, 4, 5])
        # Late: the same frames, no session left on this gateway.
        await _Retained.write(redis, "agree-late")

        live = await _Retained.pull(servicer, "agree-live", from_seq=3)
        late = await _Retained.pull(servicer, "agree-late", from_seq=3)

        assert servicer._registry.get("agree-live") is None
        assert [r.seq for r in live] == [r.seq for r in late]
        assert all(r.seq > 3 for r in live)
        # stream.start differs by task and timestamp; every frame after it is the same frame.
        assert [r.data for r in live[1:]] == [r.data for r in late[1:]]


@pytest.mark.contract
class TestLiveConsumerResume:
    """Bug #6 on the live path: the task is still registered here when its client reconnects with ``from_seq``."""

    async def test_a_stateful_reconnect_to_a_live_task_gets_only_the_frames_after_from_seq(
        self, redis: RedisClient
    ) -> None:
        """Docs: "On reconnect: send ``from_seq = highest_seq``. Server delivers ``seq > from_seq`` only"."""
        servicer, _dial = Harness.gateway(redis)
        assert (
            await servicer.StartStream(
                Harness.start_request("live-resume"), FakeServicerContext([("x-client-address", "10.0.0.5:50080")])
            )
        ).accepted is True
        await _Retained.write(redis, "live-resume", [1, 2, 3, 4, 5])

        # The client holds seq 1..3 (stream.start and the first two outputs).
        responses = await _Retained.pull(servicer, "live-resume", from_seq=3)

        assert [(r.seq, r.data) for r in responses[:-1]] == [
            (stored + 1, _Retained.frame(stored)) for stored in (3, 4, 5)
        ]
        assert Harness.sentinels(responses[-1:]) == [(7, {"protocol": "stream.end"})]


@pytest.mark.idempotency
class TestResumeDrain:
    """``_consume_from_redis``: the re-dial drain, positioned by the consumer's own cursor."""

    @pytest.mark.parametrize(
        ("stored", "cursor", "delivered", "end_seq"),
        [
            pytest.param([0, 1, 2, 3, 4, 5], 0, [0, 1, 2, 3, 4, 5], 7, id="cursor-0-replays-all"),
            pytest.param([0, 1, 2, 3, 4, 5], 3, [3, 4, 5], 7, id="mid-stream"),
            pytest.param([0, 1, 2, 3, 4, 5], 5, [5], 7, id="one-frame-left"),
            pytest.param([0, 1, 2, 3, 4, 5], 6, [], 7, id="nothing-left-but-the-terminator"),
            pytest.param([0, 1, 2, 7, 8], 2, [2, 7, 8], 10, id="trim-gap-surfaces-as-a-seq-jump"),
            pytest.param([4, 5], 1, [4, 5], 7, id="cursor-predates-the-oldest-retained"),
        ],
    )
    async def test_delivers_seq_above_the_cursor_labelled_by_stored_seq(
        self, redis: RedisClient, stored: list[int], cursor: int, delivered: list[int], end_seq: int
    ) -> None:
        await _Retained.write(redis, "resume-1", stored)
        servicer, _dial = Harness.gateway(redis)

        responses = [r async for r in servicer._consume_from_redis("resume-1", cursor)]

        assert [(r.seq, r.data) for r in responses[:-1]] == [(seq + 1, _Retained.frame(seq)) for seq in delivered]
        assert Harness.sentinels(responses[-1:]) == [(end_seq, {"protocol": "stream.end"})]
        assert {r.task_id for r in responses} == {"resume-1"}

    async def test_a_fatal_written_after_the_outputs_reaches_a_resumed_consumer(self, redis: RedisClient) -> None:
        await _Retained.write(redis, "resume-fatal", [0, 1, 2, 3], eos=False)
        servicer, _dial = Harness.gateway(redis)
        await servicer._emit_fatal_to_redis(
            "resume-fatal", StreamErrorCode.MODULE_RUNTIME_ERROR, "module execution failed", log_extra={}
        )

        # The consumer already holds seq 1..4, i.e. everything written before the failure.
        responses = [r async for r in servicer._consume_from_redis("resume-fatal", 4)]

        assert Harness.sentinels(responses) == [
            (
                5,
                {
                    "protocol": "stream.error",
                    "code": "MODULE_RUNTIME_ERROR",
                    "message": "module execution failed",
                    "fatal": True,
                },
            ),
            (6, {"protocol": "stream.end"}),
        ]

    async def test_seq_never_goes_backwards_when_the_stream_ends_on_a_fatal(self, redis: RedisClient) -> None:
        await _Retained.write(redis, "resume-mono", [0, 1, 2, 3], eos=False)
        servicer, _dial = Harness.gateway(redis)
        await servicer._emit_fatal_to_redis(
            "resume-mono", StreamErrorCode.MODULE_RUNTIME_ERROR, "module execution failed", log_extra={}
        )

        responses = [r async for r in servicer._consume_from_redis("resume-mono", 0)]

        assert [r.seq for r in responses] == [1, 2, 3, 4, 5, 6]

    async def test_a_consumer_resuming_past_the_fatal_does_not_receive_it_again(self, redis: RedisClient) -> None:
        """The error is stored with its seq: a cursor at its label skips it like any frame already delivered."""
        await _Retained.write(redis, "resume-past", [0, 1, 2, 3], eos=False)
        servicer, _dial = Harness.gateway(redis)
        await servicer._emit_fatal_to_redis(
            "resume-past", StreamErrorCode.MODULE_RUNTIME_ERROR, "module execution failed", log_extra={}
        )

        # The consumer already holds 1..5, the error (label 5) included.
        responses = [r async for r in servicer._consume_from_redis("resume-past", 5)]

        assert Harness.sentinels(responses) == [(6, {"protocol": "stream.end"})]


@pytest.mark.security
class TestCancelOwnership:
    """A cancel is tied to the caller's ``x-mission-id``: only the owning mission (or a header-less caller) lands."""

    @staticmethod
    async def _cancel(servicer: GatewayServicer, task_id: str, mission_id: str) -> gateway_dto_pb2.SendSignalResponse:
        # What RequestIdServerInterceptor does with the caller's x-mission-id (see TestGatewayOverTheWire).
        token = RequestContext.bind(mission_id=mission_id)
        try:
            return await servicer.SendSignal(Harness.cancel(task_id), FakeServicerContext())
        finally:
            RequestContext.reset(token)

    @pytest.mark.parametrize(
        "caller",
        [
            pytest.param("missions:intruder", id="another-mission"),
            pytest.param("missions:own", id="prefix-of-the-owner"),
            pytest.param("missions:owner2", id="owner-plus-suffix"),
            pytest.param("Missions:Owner", id="other-case"),
            pytest.param("replica-7", id="the-claim's-instance-part"),
        ],
    )
    async def test_foreign_mission_is_refused_and_leaves_no_tombstone_and_no_signal(
        self, redis: RedisClient, caller: str
    ) -> None:
        await redis.set("idem:own-1", "replica-7|missions:owner", ex=900)
        # The owner already asked for a cancel: a refused intruder must not overwrite or refresh it.
        await redis.set("cancel:own-1", "missions:owner", ex=50)
        servicer, _dial = Harness.gateway(redis)

        async with SignalTap(redis) as signals:
            response = await self._cancel(servicer, "own-1", caller)
            published = await signals.drain()

        assert (response.success, response.task_id) == (False, "own-1")
        assert published == []
        assert await redis.get("cancel:own-1") == b"missions:owner"
        assert 0 < await redis._client.ttl("cancel:own-1") <= 50
        assert await redis.get("idem:own-1") == b"replica-7|missions:owner"

    @pytest.mark.parametrize(
        ("claim", "caller", "success"),
        [
            pytest.param("replica-7|missions:owner", "missions:owner", True, id="owner"),
            pytest.param("replica-7|missions:owner", "", True, id="no-mission-header-is-accepted-unchecked"),
            pytest.param(None, "missions:early", False, id="no-claim-yet-reports-false"),
            pytest.param(None, "", False, id="no-claim-no-mission"),
        ],
    )
    async def test_accepted_cancel_tombstones_the_callers_mission_and_publishes_once(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, claim: str | None, caller: str, success: bool
    ) -> None:
        """Without a claim the answer is ``success=false`` but the tombstone and the signal are still written."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL", "77")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", "33")
        if claim is not None:
            await redis.set("idem:own-2", claim, ex=900)
        # A neighbour task of the same mission must stay untouched.
        await redis.set("idem:own-2b", "replica-7|missions:owner", ex=900)
        servicer, _dial = Harness.gateway(redis)
        before_ns = time.time_ns()

        async with SignalTap(redis) as signals:
            response = await self._cancel(servicer, "own-2", caller)
            published = await signals.drain()

        assert (response.success, response.task_id) == (success, "own-2")
        assert await redis.get("cancel:own-2") == caller.encode()
        assert await redis._client.ttl("cancel:own-2") == 77
        [(channel, payload)] = published
        assert channel == "signal_ch:own-2"
        published_at_ns = payload.pop("published_at_ns")
        assert payload == {"action": "cancel", "task_id": "own-2"}
        assert before_ns <= published_at_ns <= time.time_ns()
        assert await redis.get("cancel:own-2b") is None
        assert await redis._client.ttl("idem:own-2b") > 890


@pytest.mark.grpc
@pytest.mark.wire
class TestGatewayOverTheWire:
    """The gateway behind a real gRPC server and the ModuleServer interceptor chain (request IDs, protovalidate)."""

    @pytest.fixture
    async def wire(self, redis: RedisClient) -> AsyncIterator[Any]:
        servicer, dial = Harness.gateway(redis)
        server = grpc.aio.server(interceptors=[RequestIdServerInterceptor(), ValidationServerInterceptor()])
        gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(servicer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
        stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)
        stub.dial = dial
        try:
            yield stub
        finally:
            await channel.close()
            await servicer.stop()
            await server.stop(grace=0.1)

    async def test_start_stream_reads_the_dial_back_address_from_real_metadata(
        self, wire: Any, redis: RedisClient
    ) -> None:
        response = await wire.StartStream(
            Harness.start_request("wire-start", setup_id="setups:beta", mission_id="missions:m-42"),
            metadata=(("x-mission-id", "missions:m-42"), ("x-client-address", "consumer.internal:50080")),
        )
        await wire.dial.started.wait()

        assert (response.accepted, response.task_id) == (True, "wire-start")
        assert wire.dial.calls == [
            {
                "task_id": "wire-start",
                "mission_id": "missions:m-42",
                "setup_id": "setups:beta",
                "address": "consumer.internal:50080",
            }
        ]
        assert (await redis.get("idem:wire-start")).endswith(b"|missions:m-42")

    @pytest.mark.parametrize(
        ("task_id", "setup_id", "mission_id"),
        [
            pytest.param("", "setups:alpha", "missions:owner", id="task_id-empty"),
            pytest.param("wire bad!", "setups:alpha", "missions:owner", id="task_id-charset"),
            pytest.param("wire-ok", "alpha", "missions:owner", id="setup_id-without-setups-prefix"),
            pytest.param("wire-ok", "setups:alpha", "owner", id="mission_id-without-missions-prefix"),
        ],
    )
    async def test_malformed_ids_are_refused_with_invalid_argument_before_any_claim(
        self, wire: Any, redis: RedisClient, task_id: str, setup_id: str, mission_id: str
    ) -> None:
        """Docs: "Malformed IDs are refused with ``INVALID_ARGUMENT``"."""
        with pytest.raises(grpc.aio.AioRpcError) as exc_info:
            await wire.StartStream(
                Harness.start_request(task_id, setup_id=setup_id, mission_id=mission_id),
                metadata=(("x-client-address", "consumer.internal:50080"),),
            )

        assert exc_info.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert await Harness.keys(redis) == set()
        assert wire.dial.calls == []

    async def test_cancel_ownership_follows_the_x_mission_id_header(self, wire: Any, redis: RedisClient) -> None:
        await redis.set("idem:wire-cancel", "replica-7|missions:owner", ex=900)

        intruder = await wire.SendSignal(
            Harness.cancel("wire-cancel"), metadata=(("x-mission-id", "missions:intruder"),)
        )
        after_intruder = await redis.get("cancel:wire-cancel")
        owner = await wire.SendSignal(Harness.cancel("wire-cancel"), metadata=(("x-mission-id", "missions:owner"),))

        assert (intruder.success, intruder.task_id, after_intruder) == (False, "wire-cancel", None)
        assert (owner.success, owner.task_id) == (True, "wire-cancel")
        assert await redis.get("cancel:wire-cancel") == b"missions:owner"

    async def test_stream_replays_a_retained_stream_losslessly_and_closes_ok(
        self, wire: Any, redis: RedisClient
    ) -> None:
        await _Retained.write(redis, "wire-replay")

        call = wire.Stream(
            RequestStream([Harness.stream_request("wire-replay", data={"root": {"protocol": "agui_stream"}})])
        )
        responses = [r async for r in call]

        assert [(r.seq, r.task_id) for r in responses] == [(seq, "wire-replay") for seq in range(1, 8)]
        assert [r.data for r in responses[:-1]] == [_Retained.frame(stored) for stored in range(6)]
        assert Harness.sentinels(responses[-1:]) == [(7, {"protocol": "stream.end"})]
        assert await call.code() == grpc.StatusCode.OK

    async def test_a_failed_stream_ends_in_band_with_status_ok_not_an_rpc_error(self, wire: Any) -> None:
        """Docs: "Errors are NOT ``aio.AioRpcError``" — ``stream.error``, ``stream.end``, then a clean close."""
        call = wire.Stream(RequestStream([Harness.stream_request("wire-unknown")]))
        responses = [r async for r in call]

        assert Harness.sentinels(responses) == [
            (0, {"protocol": "stream.error", "code": "NOT_FOUND", "message": "task not found", "fatal": True}),
            (0, {"protocol": "stream.end"}),
        ]
        assert await call.code() == grpc.StatusCode.OK

    async def test_associate_task_is_unimplemented_on_the_module_gateway(self, wire: Any) -> None:
        with pytest.raises(grpc.aio.AioRpcError) as exc_info:
            await wire.AssociateTask(gateway_dto_pb2.AssociateTaskRequest(parent_task_id="wire-parent"))

        assert exc_info.value.code() == grpc.StatusCode.UNIMPLEMENTED
        assert exc_info.value.details() == "AssociateTask is served by the backend"
