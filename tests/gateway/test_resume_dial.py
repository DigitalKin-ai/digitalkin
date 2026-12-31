"""Resume: ``from_seq`` on the client-initiated ``Stream`` and the server-side re-dial.

Contract: ``docs/gateway_protocol.md``, "Resume semantics — ``from_seq``" and the ``stream.resume`` row.

- Stateless: ``from_seq = 0`` replays the full stream from ``seq=1``.
- Stateful: the consumer sends ``from_seq = highest_seq``; the server delivers ``seq > from_seq`` only.
- A trimmed stream is delivered from the oldest retained entry and the consumer sees a seq jump.
- Re-dial: the gateway opens with ``stream.resume``; the consumer answers with its cursor in ``seq``;
  the module is never run again, and a failed re-dial leaves the durable stream untouched.
- ``StartStream`` for a task already claimed is refused: reconnection is server-driven.

Wire label of an entry = its stored ``seq`` + 1 (``stream.start`` is stored at 0 and labelled 1).
The consumers and the client are real gRPC peers; Redis is fakeredis, with the real Lua claim.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, NoReturn
from unittest.mock import MagicMock

import grpc.aio
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_messages_pb2, gateway_service_pb2_grpc
from grpc._cython.cygrpc import UsageError
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.stream_session import StreamSession
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.services.communication.grpc_communication import GrpcCommunication
from tests.gateway.test_dial_consumer import (
    QUERY,
    SKIP_NO_FAKEREDIS,
    _chunk,
    _dial_stack,
    _error_of,
    _ident,
    _keys,
    _Producer,
    _protocol_of,
    _refusing_address,
    _reply,
    _ScriptedConsumer,
    _serving,
    _settled,
    _start,
    _stream_entries,
    _stream_errors,
    _stream_idents,
    _struct,
    _until,
    _wire,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterable

    from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
    from tests.gateway.test_dial_consumer import _FakeRedisClient

pytestmark = [pytest.mark.timeout(30), pytest.mark.comp_gateway, SKIP_NO_FAKEREDIS]


@pytest.fixture
async def stack() -> AsyncIterator[tuple[_FakeRedisClient, Callable[..., GatewayServicer]]]:
    async with _dial_stack() as built:
        yield built


@pytest.fixture
def fast_redial(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.05")
    monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.1")


async def _seed(redis: _FakeRedisClient, task_id: str, seqs: Iterable[int], *, eos: bool = True) -> None:
    """Write the entries a producer stored at ``seqs`` (0 is ``stream.start``), then the EOS marker."""
    key = f"task:{task_id}:stream"
    for seq in seqs:
        payload = _struct({"root": {"protocol": "stream.start", "task_id": task_id}}) if seq == 0 else _chunk(seq)
        await redis.xadd(key, {"pb": payload.SerializeToString(), "seq": str(seq)})
    if eos:
        await redis.xadd(key, {"eos": b"true"})


def _labelled(seqs: Iterable[int], end: int) -> list[tuple[int, str]]:
    """Expected wire frames for the entries stored at ``seqs``, then ``stream.end`` labelled ``end``."""
    return [*[(seq + 1, "stream.start" if seq == 0 else f"chunk:{seq}") for seq in seqs], (end, "stream.end")]


async def _attempt(
    gateway: GatewayServicer, task_id: str, address: str, *, resume: bool, replay_if_silent: bool = True
) -> tuple[bool | None, list[str]]:
    """Run one dial attempt for a registered session; a silent resume replays from the start unless told otherwise.

    Returns:
        Its verdict (None: ``stream.end`` delivered, True: re-dial, False: ended for good) and the runner spawns.
    """
    spawned: list[str] = []
    await gateway._registry.register(StreamSession(task_id=task_id))
    verdict = await gateway._run_dial_attempt(
        task_id=task_id,
        mission_id=f"missions:{task_id}",
        setup_id=f"setups:{task_id}",
        address=address,
        resume=resume,
        on_reply=lambda task: task is None or spawned.append("spawned"),
        on_silent=lambda: replay_if_silent,
    )
    return verdict, spawned


async def _pull(address: str, task_id: str, from_seq: int) -> list[Any]:
    """Client-initiated ``Stream``: one first frame, then read every StreamResponse."""
    async with grpc.aio.insecure_channel(address) as channel:
        stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)

        async def _requests() -> AsyncIterator[Any]:
            await asyncio.sleep(0)
            yield gateway_messages_pb2.StreamRequest(task_id=task_id, from_seq=from_seq)

        return [response async for response in stub.Stream(_requests(), timeout=15)]


async def _pull_then_leave(address: str, task_id: str, count: int) -> list[Any]:
    """Client-initiated ``Stream`` with ``from_seq=0`` that cancels its call after ``count`` responses."""
    async with grpc.aio.insecure_channel(address) as channel:
        stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)

        async def _requests() -> AsyncIterator[Any]:
            yield gateway_messages_pb2.StreamRequest(task_id=task_id, from_seq=0)
            await asyncio.sleep(3600)

        call = stub.Stream(_requests(), timeout=15)
        responses: list[Any] = []
        async for response in call:
            responses.append(response)
            if len(responses) == count:
                call.cancel()
                break
        return responses


def _served(responses: Iterable[Any]) -> list[tuple[int, str]]:
    return [(response.seq, _ident(response)) for response in responses]


# ===========================================================================
# StartStream uniqueness
# ===========================================================================


@pytest.mark.idempotency
@pytest.mark.grpc
class TestStartStreamUniqueness:
    async def test_reissue_after_completion_is_refused_and_keeps_the_durable_output(self, stack) -> None:
        """Same replica, session gone: no second run, no second dial, and the stream is not reset."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1, 2]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            first = await _start(gateway, "t-done", address)
            await _until(_settled(gateway, "t-done"))
            before = await _stream_entries(redis, "t-done")

            second = await _start(gateway, "t-done", address)
            await asyncio.sleep(0.3)

            assert len(consumer.connections) == 1
        assert (first.accepted, second.accepted, second.task_id) == (True, False, "t-done")
        assert await _stream_entries(redis, "t-done") == before
        assert len(before) == 4
        assert len(runner.calls) == 1
        assert gateway._registry.get("t-done") is None
        assert await redis.get("idem:t-done") == f"{SharedRedisListener.PROCESS_ID}|missions:t-done".encode()

    @pytest.mark.parametrize(
        "owner",
        ["other-replica|missions:t-taken", f"{SharedRedisListener.PROCESS_ID}|missions:another"],
        ids=["another-replica", "another-mission"],
    )
    async def test_task_claimed_by_someone_else_is_refused_untouched(self, stack, owner: str) -> None:
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        await redis.set("idem:t-taken", owner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            response = await _start(gateway, "t-taken", address)
            await asyncio.sleep(0.2)

        assert response.accepted is False
        assert consumer.connections == []
        assert runner.calls == []
        assert gateway._registry.get("t-taken") is None
        assert await _keys(redis) == {"idem:t-taken"}
        assert await redis.get("idem:t-taken") == owner.encode()

    @pytest.mark.parametrize("claim_expired", [False, True], ids=["claim-held", "claim-expired"])
    async def test_reissue_while_the_dial_is_live_is_refused_and_leaves_it_running(
        self, stack, claim_expired: bool
    ) -> None:
        """The live session refuses on its own: a claim that expired mid-run must not let a second dial in."""
        redis, build = stack
        release = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (release.is_set, [2]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-live", address)
            await _until(lambda: bool(consumer.connections) and len(consumer.connections[0]) == 3)
            session = gateway._registry.get("t-live")
            if claim_expired:
                await redis.delete("idem:t-live")

            second = await _start(gateway, "t-live", address)
            await asyncio.sleep(0.2)

            assert second.accepted is False
            assert gateway._registry.get("t-live") is session
            assert session is not None
            assert session._stop_event.is_set() is False
            # Refused before the claim: an expired one is not taken again by the refused request.
            assert await redis.exists("idem:t-live") == (0 if claim_expired else 1)
            assert await _stream_idents(redis, "t-live") == ["stream.start", "chunk:1"]
            release.set()
            await _until(_settled(gateway, "t-live"))

        # End of the dial: whoever still reads through that session is told to stop.
        assert session._stop_event.is_set() is True
        assert len(consumer.connections) == 1
        assert _wire(consumer.connections[0])[1:] == [
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "chunk:2"),
            (4, "stream.end"),
        ]
        assert len(runner.calls) == 1

    async def test_refused_at_capacity_dials_nothing_and_leaves_the_task_startable_once_a_slot_frees(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``accepted=false`` "means the gateway is at capacity": nothing claimed, seeded or dialed for it."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "1")
        redis, build = stack
        go = asyncio.Event()
        runner = _Producer(redis, (go.is_set, [1]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            busy = await _start(gateway, "t-busy", address)
            await _until(lambda: len(runner.calls) == 1)
            refused = await _start(gateway, "t-later", address)
            await asyncio.sleep(0.2)
            keys_while_full = await _keys(redis)
            go.set()
            await _until(_settled(gateway, "t-busy"))
            later = await _start(gateway, "t-later", address)
            await _until(_settled(gateway, "t-later"))

        assert (busy.accepted, refused.accepted, refused.task_id, later.accepted) == (True, False, "t-later", True)
        assert keys_while_full == {"idem:t-busy", "task:t-busy:stream"}
        assert [frames[0].task_id for frames in consumer.connections] == ["t-busy", "t-later"]
        assert [call["task_id"] for call in runner.calls] == ["t-busy", "t-later"]

    @pytest.mark.chaos
    async def test_seed_lost_to_a_redis_outage_is_refused_and_leaves_the_task_startable(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Claimed and registered, then the seed fails: both are undone, so the same ``task_id`` runs on retry."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]))
        gateway = build(runner)
        real_pipeline = redis.pipeline
        cut = [True]

        class _CutPipeline:
            """A pipeline whose transaction is lost on the wire: nothing it queued is applied."""

            def delete(self, *names: str) -> None:
                pass

            def xadd(self, name: str, fields: dict[str, str | bytes]) -> None:
                pass

            def expire(self, name: str, seconds: int) -> None:
                pass

            def get(self, name: str) -> None:
                pass

            async def execute(self) -> NoReturn:
                msg = "Connection reset by peer"
                raise RedisConnectionError(msg)

        def _pipeline() -> Any:
            if cut:
                cut.clear()
                return _CutPipeline()
            return real_pipeline()

        monkeypatch.setattr(redis, "pipeline", _pipeline)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            refused = await _start(gateway, "t-seed", address)
            await asyncio.sleep(0.2)
            after_refusal = (len(consumer.connections), gateway._registry.get("t-seed"), await _keys(redis))
            retried = await _start(gateway, "t-seed", address)
            await _until(_settled(gateway, "t-seed"))

        assert (refused.accepted, retried.accepted) == (False, True)
        assert after_refusal == (0, None, set())
        assert len(consumer.connections) == 1
        assert _wire(consumer.connections[0])[1:] == [(1, "stream.start"), (2, "chunk:1"), (3, "stream.end")]
        assert len(runner.calls) == 1


# ===========================================================================
# One resume attempt
# ===========================================================================


@pytest.mark.wire
@pytest.mark.grpc
class TestResumeAttempt:
    @pytest.mark.parametrize(
        ("stored", "cursor", "expected"),
        [
            pytest.param(range(7), 0, _labelled(range(7), 8), id="cursor-0-replays-all"),
            pytest.param(range(7), 1, _labelled(range(1, 7), 8), id="after-stream-start"),
            pytest.param(range(7), 4, _labelled([4, 5, 6], 8), id="mid-stream"),
            pytest.param(range(7), 6, _labelled([6], 8), id="one-output-left"),
            pytest.param(range(7), 7, [(8, "stream.end")], id="only-the-end-left"),
            pytest.param([0, 1, 2, 6, 7, 8], 2, _labelled([2, 6, 7, 8], 10), id="gap-after-the-cursor"),
            pytest.param([0, 1, 2, 6, 7, 8], 3, _labelled([6, 7, 8], 10), id="cursor-on-the-gap-edge"),
            pytest.param([5, 6, 7, 8], 2, _labelled([5, 6, 7, 8], 10), id="cursor-older-than-retention"),
        ],
    )
    async def test_delivers_only_seq_above_the_cursor_labelled_from_the_stored_seq(
        self, stack, stored: Iterable[int], cursor: int, expected: list[tuple[int, str]]
    ) -> None:
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        await _seed(redis, "t-resume", stored)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(seq=cursor, task_id="t-resume")))
        async with _serving(consumer) as address:
            verdict, spawned = await _attempt(gateway, "t-resume", address, resume=True)

        frames = consumer.connections[0]
        assert (frames[0].from_seq, frames[0].task_id, _ident(frames[0])) == (0, "t-resume", "stream.resume")
        assert _wire(frames[1:]) == expected
        assert [seq for seq, _ident_ in expected if seq <= cursor] == []
        assert (verdict, spawned, runner.calls) == (None, [], [])

    async def test_resume_left_unanswered_delivers_the_stream_from_its_start(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The backend answers ``stream.resume`` only once it stored an event: its silence means it holds none."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S", "0.3")
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        await _seed(redis, "t-quiet", range(3))
        before = await _stream_entries(redis, "t-quiet")

        async def _reads_without_a_cursor(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    return
            return
            yield  # pragma: no cover

        consumer = _ScriptedConsumer(_reads_without_a_cursor)
        async with _serving(consumer) as address:
            verdict, spawned = await asyncio.wait_for(_attempt(gateway, "t-quiet", address, resume=True), timeout=5)

        assert _wire(consumer.connections[0]) == [(0, "stream.resume"), *_labelled(range(3), 4)]
        assert (verdict, spawned, runner.calls) == (None, [], [])
        assert await _stream_entries(redis, "t-quiet") == before

    async def test_resume_left_unanswered_and_told_to_redial_is_a_cut_that_pushes_nothing(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The backend's init failed or is slow: nothing is pushed, the call is cancelled, the verdict re-dials."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S", "0.3")
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        await _seed(redis, "t-cut", range(3))
        before = await _stream_entries(redis, "t-cut")
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(hold_open=True))
        async with _serving(consumer) as address:
            verdict, spawned = await asyncio.wait_for(
                _attempt(gateway, "t-cut", address, resume=True, replay_if_silent=False), timeout=5
            )

        assert _wire(consumer.connections[0]) == [(0, "stream.resume")]
        assert (verdict, spawned, runner.calls) == (True, [], [])
        assert await _stream_entries(redis, "t-cut") == before

    async def test_cursor_reply_that_also_carries_data_is_still_a_cursor(self, stack) -> None:
        """A non-conforming peer sends a payload with its cursor: it must not be run as a query."""
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        await _seed(redis, "t-noisy", range(7))
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY), seq=5), _reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            _retriable, spawned = await _attempt(gateway, "t-noisy", address, resume=True)

        assert _wire(consumer.connections[0][1:]) == _labelled([5, 6], 8)
        assert (spawned, runner.calls) == ([], [])
        assert await _stream_idents(redis, "t-noisy") == [
            "stream.start",
            *[f"chunk:{i}" for i in range(1, 7)],
            "eos",
        ]

    async def test_resume_follows_a_producer_that_is_still_writing(self, stack) -> None:
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-tail", [0, 1, 2], eos=False)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(seq=2)))
        async with _serving(consumer) as address:
            attempt = asyncio.create_task(_attempt(gateway, "t-tail", address, resume=True))
            await _until(lambda: bool(consumer.connections) and len(consumer.connections[0]) == 2)
            assert _wire(consumer.connections[0][1:]) == [(3, "chunk:2")]
            for seq in (3, 4):
                await redis.xadd("task:t-tail:stream", {"pb": _chunk(seq).SerializeToString(), "seq": str(seq)})
            await redis.xadd("task:t-tail:stream", {"eos": b"true"})
            verdict, _spawned = await asyncio.wait_for(attempt, timeout=10)

        assert _wire(consumer.connections[0][1:]) == _labelled([2, 3, 4], 6)
        assert verdict is None

    @pytest.mark.parametrize(
        ("lost", "cursor", "expected"),
        [
            pytest.param(2, 1, [(2, "chunk:1"), (4, "chunk:3"), (5, "stream.end")], id="lost-entry-mid-stream"),
            pytest.param(3, 3, [(5, "stream.end")], id="lost-entry-is-the-last-one"),
        ],
    )
    async def test_unreadable_entry_is_dropped_and_its_label_stays_a_gap(
        self, stack, lost: int, cursor: int, expected: list[tuple[int, str]]
    ) -> None:
        """A truncated payload must not kill the push; ``next.seq != prev.seq + 1`` tells the consumer of the loss."""
        redis, build = stack
        gateway = build(_Producer(redis))
        for seq in range(4):
            if seq == lost:
                truncated = _chunk(seq).SerializeToString()[:-3]
                await redis.xadd("task:t-poison:stream", {"pb": truncated, "seq": str(seq)})
            else:
                await _seed(redis, "t-poison", [seq], eos=False)
        await redis.xadd("task:t-poison:stream", {"eos": b"true"})
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(seq=cursor)))
        async with _serving(consumer) as address:
            verdict, _spawned = await _attempt(gateway, "t-poison", address, resume=True)

        assert _wire(consumer.connections[0][1:]) == expected
        assert verdict is None

    async def test_cursor_of_a_long_stream_gets_only_seq_above_it(self, stack, monkeypatch: pytest.MonkeyPatch) -> None:
        """``seq`` is an unbounded counter: a real cursor is served once, however far past the retention it is."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN", "3")
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-long", [7, 8, 9, 10])
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(seq=9)))
        async with _serving(consumer) as address:
            await _attempt(gateway, "t-long", address, resume=True)

        assert _wire(consumer.connections[0][1:]) == _labelled([9, 10], 12)

    async def test_cursor_past_the_end_of_the_stream_is_refused_and_the_stream_left_intact(
        self, stack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A resume cursor the stream never issued is no cursor to serve: no push, no re-dial, no write."""
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-past", range(4))
        before = await _stream_entries(redis, "t-past")
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(seq=99)))
        with caplog.at_level("INFO"):
            async with _serving(consumer) as address:
                verdict, spawned = await _attempt(gateway, "t-past", address, resume=True)

        assert _wire(consumer.connections[0][1:]) == []
        assert (verdict, spawned) == (False, [])
        assert await _stream_entries(redis, "t-past") == before
        # The consumer did reply: the refusal is the only line.
        assert [r.getMessage() for r in caplog.records if "esume" in r.getMessage()] == [
            "Resume refused: the consumer's cursor 99 is past the last seq 5"
        ]

    async def test_a_redis_error_reading_the_streams_end_still_serves_the_resume(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A Redis blip on the bound read must not end a resume whose stream is intact: the cursor is served."""
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-blip", range(4))
        real_xrevrange = redis.xrevrange
        failed: list[int | None] = []

        async def _bound_read_blips(name: str, max_id: str = "+", min_id: str = "-", count: int | None = None) -> list:
            if not failed:
                failed.append(count)
                msg = "Connection reset by peer"
                raise RedisConnectionError(msg)
            return await real_xrevrange(name, max_id, min_id, count=count)

        monkeypatch.setattr(redis, "xrevrange", _bound_read_blips)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(seq=2, task_id="t-blip")))
        async with _serving(consumer) as address:
            verdict, spawned = await _attempt(gateway, "t-blip", address, resume=True)

        assert failed == [3], "the blip hit the resume's bound read"
        assert _wire(consumer.connections[0][1:]) == _labelled([2, 3], 5)
        assert (verdict, spawned) == (None, [])

    async def test_an_idle_resume_ends_like_a_fresh_one_and_cancels_the_module(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Nobody re-dials an idle task: the consumer, the stream and the module all end, as on a fresh dial-back.

        A half-closed resume with no end left the Horizon worker's run "streaming" until its reconciler.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S", "1")
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        await _seed(redis, "t-idle", [0, 1, 2], eos=False)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(seq=2, task_id="t-idle")))
        async with _serving(consumer) as address:
            verdict, spawned = await _attempt(gateway, "t-idle", address, resume=True)

        assert [ident for _seq, ident in _wire(consumer.connections[0][1:])] == [
            "chunk:2",
            "stream.error",
            "stream.end",
        ]
        assert _error_of(consumer.connections[0][2])[0] == "DIAL_BACK_IDLE_TIMEOUT"
        assert await _stream_idents(redis, "t-idle") == ["stream.start", "chunk:1", "chunk:2", "stream.error", "eos"]
        assert runner.cancels == [("t-idle", CancellationReason.GRPC_SERVICE_ERROR)]
        assert runner.ended_streams == ["t-idle"]
        assert (verdict, spawned, runner.calls) == (False, [], [])

    @pytest.mark.parametrize(
        ("script", "retriable"),
        [
            pytest.param(None, True, id="unreachable"),
            pytest.param(_ScriptedConsumer.aborting(grpc.StatusCode.UNAVAILABLE, "rebooting"), True, id="rpc-status"),
            pytest.param(_ScriptedConsumer.closing(), False, id="closes-without-cursor"),
        ],
    )
    async def test_failed_resume_never_writes_to_the_durable_stream(self, stack, script, retriable: bool) -> None:
        """A fresh dial that fails writes ``stream.error`` + EOS; a resume must not poison a live stream."""
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        await _seed(redis, "t-intact", [0, 1, 2], eos=False)
        before = await _stream_entries(redis, "t-intact")
        await redis.set("idem:t-intact", "owner|missions:t-intact")

        if script is None:
            with _refusing_address() as address:
                verdict, spawned = await _attempt(gateway, "t-intact", address, resume=True)
        else:
            async with _serving(_ScriptedConsumer(script)) as address:
                verdict, spawned = await _attempt(gateway, "t-intact", address, resume=True)

        assert await _stream_entries(redis, "t-intact") == before
        assert await _keys(redis) == {"task:t-intact:stream", "idem:t-intact"}
        assert (verdict, spawned, runner.calls) == (retriable, [], [])

    async def test_resumed_consumer_receives_a_fatal_written_after_its_cursor(self, stack) -> None:
        """The module failed while the consumer was away: it must get the error, then ``stream.end``, seq rising."""
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-fatal", [0, 1, 2, 3], eos=False)
        await gateway._emit_fatal_to_redis(
            "t-fatal",
            code=StreamErrorCode.MODULE_RUNTIME_ERROR,
            message="boom",
            log_extra={"task_id": "t-fatal", "setup_id": "setups:t-fatal", "mission_id": "missions:t-fatal"},
        )
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(seq=3)))
        async with _serving(consumer) as address:
            await _attempt(gateway, "t-fatal", address, resume=True)

        frames = consumer.connections[0][1:]
        assert _wire(frames) == [(4, "chunk:3"), (5, "stream.error"), (6, "stream.end")]
        assert _error_of(frames[1]) == ("MODULE_RUNTIME_ERROR", "boom", True)

    async def test_cursor_taken_from_a_fresh_dial_resumes_without_duplicates_after_a_trim(self, stack) -> None:
        """The head was trimmed before the first drain; the consumer dies, then resumes from its highest seq."""
        redis, build = stack
        gateway = build(_Producer(redis, eos=False))
        await _seed(redis, "t-trim", [5, 6, 7, 8])
        highest: list[int] = []

        async def _durable(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(seq=max(highest))
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    return

        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY)), die_after=2), _durable)
        async with _serving(consumer) as address:
            await _attempt(gateway, "t-trim", address, resume=False)
            highest.extend(frame.from_seq for frame in consumer.connections[0][1:])
            await _attempt(gateway, "t-trim", address, resume=True)

        first = [_ident(frame) for frame in consumer.connections[0][1:]]
        second = [_ident(frame) for frame in consumer.connections[1][1:]]
        assert first == ["chunk:5", "chunk:6"]
        assert second == ["chunk:7", "chunk:8", "stream.end"]


# ===========================================================================
# Client-initiated Stream: from_seq
# ===========================================================================


@pytest.mark.contract
@pytest.mark.grpc
class TestClientStreamFromSeq:
    async def test_from_seq_zero_replays_the_full_stream_from_seq_one(self, stack) -> None:
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-pull", range(7))
        await _seed(redis, "t-other", [0, 1])
        async with _serving(gateway) as address:
            responses = await _pull(address, "t-pull", 0)

        assert _served(responses) == _labelled(range(7), 8)
        assert {response.task_id for response in responses} == {"t-pull"}
        assert [response.data for response in responses[1:7]] == [_chunk(i) for i in range(1, 7)]

    async def test_stateless_reconnect_replays_everything_whoever_read_the_stream_before(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Stateless: "reconnect with ``from_seq=0``. Expect duplicate delivery".

        The dial-back push and each pull keep no read position: every ``from_seq=0`` pull gets the whole stream again.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "1")
        redis, build = stack
        gateway = build(_Producer(redis, (_Producer.now, [1, 2])))
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as consumer_address:
            await _start(gateway, "t-again", consumer_address)
            await _until(_settled(gateway, "t-again"))
        assert await _keys(redis) == {"task:t-again:stream", "idem:t-again"}

        async with _serving(gateway) as address:
            first = await _pull(address, "t-again", 0)
            second = await _pull(address, "t-again", 0)

        expected = [(1, "stream.start"), (2, "chunk:1"), (3, "chunk:2"), (4, "stream.end")]
        assert _served(first) == expected
        assert _served(second) == expected
        assert [response.data for response in second[1:3]] == [_chunk(1), _chunk(2)]

    async def test_no_frame_is_labelled_at_or_below_from_seq(self, stack) -> None:
        """Whatever it skips, every label is above ``from_seq``: "Server delivers ``seq > from_seq`` only".

        The delivered outputs are a suffix of the stored ones, in order and once each, then ``stream.end``.
        """
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-above", range(7))
        async with _serving(gateway) as address:
            responses = await _pull(address, "t-above", 4)

        labels = [seq for seq, _ident_ in _served(responses)]
        idents = [ident for _seq, ident in _served(responses)]
        stored = ["stream.start", *[f"chunk:{i}" for i in range(1, 7)]]
        assert min(labels) > 4
        assert labels == sorted(set(labels))
        assert idents[-1] == "stream.end"
        assert idents[:-1] == stored[len(stored) - len(idents) + 1 :]

    @pytest.mark.concurrency
    async def test_pull_of_a_task_being_pushed_gets_only_seq_above_from_seq_and_the_push_completes(self, stack) -> None:
        """The pull attaches to the live session while the module is mid-run; both readers reach ``stream.end``."""
        redis, build = stack
        go = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (go.is_set, [2, 3]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as consumer_address, _serving(gateway) as gateway_address:
            await _start(gateway, "t-live-pull", consumer_address)
            await _until(lambda: bool(consumer.connections) and len(consumer.connections[0]) == 3)
            pull = asyncio.create_task(_pull(gateway_address, "t-live-pull", 2))
            await asyncio.sleep(0.2)
            go.set()
            responses = await asyncio.wait_for(pull, timeout=10)
            await _until(_settled(gateway, "t-live-pull"))

        labels = [seq for seq, _ident_ in _served(responses)]
        idents = [ident for _seq, ident in _served(responses)]
        stored = ["stream.start", "chunk:1", "chunk:2", "chunk:3"]
        assert min(labels) > 2
        assert labels == sorted(set(labels))
        assert idents[-1] == "stream.end"
        assert idents[:-1] == stored[len(stored) - len(idents) + 1 :]
        assert _wire(consumer.connections[0])[1:] == [*_labelled(range(4), 5)]
        assert len(runner.calls) == 1

    async def test_stream_left_without_eos_is_served_then_ended_by_the_idle_guard(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The producer died before its EOS: the reader gets what is retained, then a fatal idle error and the end."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "1")
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-dead", range(3), eos=False)
        loop = asyncio.get_running_loop()
        async with _serving(gateway) as address:
            started = loop.time()
            responses = await _pull(address, "t-dead", 0)
            elapsed = loop.time() - started

        assert _served(responses)[:3] == [(1, "stream.start"), (2, "chunk:1"), (3, "chunk:2")]
        assert [_ident(response) for response in responses[3:]] == ["stream.error", "stream.end"]
        assert _error_of(responses[3]) == ("STREAM_IDLE_TIMEOUT", "no stream output or EOS within 1s", True)
        assert 0.9 <= elapsed < 5.0

    @pytest.mark.parametrize("already_read_once", [False, True], ids=["first-reader", "after-a-full-read"])
    async def test_from_seq_delivers_only_seq_above_it(
        self, stack, monkeypatch: pytest.MonkeyPatch, already_read_once: bool
    ) -> None:
        """``from_seq = highest_seq``: "Server delivers ``seq > from_seq`` only", whoever read before."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "0.5")
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-seek", range(7))
        async with _serving(gateway) as address:
            if already_read_once:
                await _pull(address, "t-seek", 0)
            responses = await _pull(address, "t-seek", 4)

        assert _served(responses) == _labelled([4, 5, 6], 8)

    async def test_trimmed_head_is_served_from_the_oldest_entry_with_a_seq_jump(self, stack) -> None:
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-old", [5, 6, 7, 8])
        async with _serving(gateway) as address:
            responses = await _pull(address, "t-old", 0)

        assert _served(responses) == _labelled([5, 6, 7, 8], 10)

    async def test_from_seq_above_the_last_label_is_refused_and_the_last_label_itself_is_not(self, stack) -> None:
        """The stream ends at label 6 (``stream.end``): 7 is a seq the gateway never issued, 6 is served."""
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-limit", range(5))
        before = await _stream_entries(redis, "t-limit")
        async with _serving(gateway) as address:
            refused = await _pull(address, "t-limit", 7)
            at_limit = await _pull(address, "t-limit", 6)

        assert _served(refused) == [(0, "stream.error"), (0, "stream.end")]
        assert _error_of(refused[0]) == ("INVALID_ARGUMENT", "seq out of range", True)
        assert {response.task_id for response in refused} == {"t-limit"}
        assert [_error_of(r) for r in at_limit if _ident(r) == "stream.error"] == []
        assert _ident(at_limit[-1]) == "stream.end"
        assert await _stream_entries(redis, "t-limit") == before

    async def test_high_water_mark_of_a_long_stream_is_served(self, stack, monkeypatch: pytest.MonkeyPatch) -> None:
        """The consumer received seq 9 of a long stream: "send ``from_seq = highest_seq``" must not be refused."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN", "3")
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-long", [7, 8, 9, 10])
        async with _serving(gateway) as address:
            responses = await _pull(address, "t-long", 9)

        assert _served(responses) == _labelled([9, 10], 12)

    @pytest.mark.parametrize("from_seq", [0, 3])
    async def test_unknown_task_is_not_found_and_other_streams_are_not_served(self, stack, from_seq: int) -> None:
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-exists", range(4))
        async with _serving(gateway) as address:
            responses = await _pull(address, "t-exist", from_seq)

        assert _served(responses) == [(0, "stream.error"), (0, "stream.end")]
        assert _error_of(responses[0]) == ("NOT_FOUND", "task not found", True)
        assert {response.task_id for response in responses} == {"t-exist"}
        assert await _keys(redis) == {"task:t-exists:stream"}


@pytest.mark.chaos
@pytest.mark.grpc
class TestClientStreamRedisOutage:
    """A Redis outage reaches the client as ``stream.error`` + ``stream.end``: "Errors are NOT ``aio.AioRpcError``"."""

    async def test_redis_down_on_the_lookup_is_redis_unavailable_not_an_unknown_task(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The stream exists: Redis failing to say so must not tell the client that its task does not exist."""
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-lookup", range(3))
        before = await _stream_entries(redis, "t-lookup")

        async def _xlen_down(name: str) -> NoReturn:
            await asyncio.sleep(0)
            msg = "Connection refused"
            raise RedisConnectionError(msg)

        monkeypatch.setattr(redis, "xlen", _xlen_down)
        async with _serving(gateway) as address:
            responses = await _pull(address, "t-lookup", 0)

        assert _served(responses) == [(0, "stream.error"), (0, "stream.end")]
        assert _error_of(responses[0]) == ("REDIS_UNAVAILABLE", "redis unavailable", True)
        assert {response.task_id for response in responses} == {"t-lookup"}
        assert await _stream_entries(redis, "t-lookup") == before

    async def test_redis_cut_mid_pull_ends_the_call_in_band_after_what_was_read(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The first XREAD succeeds, the next one fails: the client keeps what it got, then the named error."""
        redis, build = stack
        gateway = build(_Producer(redis))
        await _seed(redis, "t-cut", range(3), eos=False)
        real_xread = redis.xread
        reads: list[dict[str, str | bytes]] = []

        async def _xread(streams: dict[str, str | bytes], *, count: int = 50, block: int = 0) -> list:
            reads.append(streams)
            if len(reads) > 1:
                msg = "Connection reset by peer"
                raise RedisConnectionError(msg)
            return await real_xread(streams, count=count, block=block)

        monkeypatch.setattr(redis, "xread", _xread)
        async with _serving(gateway) as address:
            responses = await _pull(address, "t-cut", 0)

        assert _served(responses) == [
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "chunk:2"),
            (0, "stream.error"),
            (0, "stream.end"),
        ]
        # The client reads the error type: redis-py's text can name the Redis host.
        assert _error_of(responses[3]) == (
            "REDIS_UNAVAILABLE",
            "redis unavailable during stream read: ConnectionError",
            True,
        )
        assert len(reads) == 2


# ===========================================================================
# Server-side auto re-dial
# ===========================================================================


class _HorizonWorker(gateway_service_pb2_grpc.GatewayServiceServicer):
    """The Horizon worker's dial-back handler (``apps/worker/src/grpc/services/gateway/index.ts``).

    ``stream.init`` is answered with the query, ``stream.resume`` with the ``seq`` of the last event stored, and not
    at all when none is stored (a null tail). Every event is stored with its ``seq``, never checked against that tail.
    On a connection listed in ``init_fails`` the first frame is lost (``init()`` threw, ``onData`` swallowed it): the
    handshake gets no answer, the frames after it are stored. Connection ``i`` dies (UNAVAILABLE) once it read
    ``die_after[i]`` frames after the handshake.
    """

    def __init__(self, die_after: list[int], *, init_fails: Callable[[int], bool] = lambda _index: False) -> None:
        self._die_after = die_after
        self._init_fails = init_fails
        self.connections: list[list[Any]] = []
        self.stored: list[tuple[int, str]] = []

    async def Stream(self, request_iterator, context) -> Any:
        index = len(self.connections)
        frames: list[Any] = []
        self.connections.append(frames)
        first = await anext(request_iterator)
        frames.append(first)
        if not self._init_fails(index):
            if _protocol_of(first) == "stream.init":
                yield _reply(_struct(QUERY), task_id=first.task_id)
            elif self.stored:
                yield _reply(seq=self.stored[-1][0], task_id=first.task_id)
        limit = self._die_after[index] if index < len(self._die_after) else None
        async for msg in request_iterator:
            frames.append(msg)
            if _protocol_of(msg) == "stream.end":
                return
            if not _ident(msg).startswith("stream."):
                self.stored.append((msg.from_seq, _ident(msg)))
            if limit is not None and len(frames) - 1 >= limit:
                await context.abort(grpc.StatusCode.UNAVAILABLE, "worker pod restarted")


class _DurableConsumer(gateway_service_pb2_grpc.GatewayServiceServicer):
    """Consumer that dies on a schedule and resumes from a cursor ``lag`` frames behind what it read.

    A durable consumer persists its cursor after processing, so the last frame read before a crash
    is not acknowledged: the gateway has to send it again, whatever it believes it delivered.
    """

    def __init__(self, die_after: list[int], *, lag: int = 1, on_death: Callable[[], None] | None = None) -> None:
        self._die_after = die_after
        self._lag = lag
        self._on_death = on_death
        self.connections: list[list[Any]] = []
        self.cursors: list[int] = []
        self.highest = 0

    async def Stream(self, request_iterator, context) -> Any:
        index = len(self.connections)
        frames: list[Any] = []
        self.connections.append(frames)
        first = await anext(request_iterator)
        frames.append(first)
        if _protocol_of(first) == "stream.resume":
            self.cursors.append(max(self.highest - self._lag, 0))
            yield _reply(seq=self.cursors[-1], task_id=first.task_id)
        else:
            yield _reply(_struct(QUERY), task_id=first.task_id)
        limit = self._die_after[index] if index < len(self._die_after) else None
        seen = 0
        async for msg in request_iterator:
            frames.append(msg)
            self.highest = max(self.highest, msg.from_seq)
            seen += 1
            if _protocol_of(msg) == "stream.end":
                return
            if limit is not None and seen >= limit:
                if self._on_death is not None:
                    self._on_death()
                await context.abort(grpc.StatusCode.CANCELLED, "consumer died")


class _SharedAddressConsumer(gateway_service_pb2_grpc.GatewayServiceServicer):
    """One consumer address serving several tasks; it fails the first BiDi of ``drops`` after one frame.

    ``dials`` holds ``(task_id, handshake)`` per BiDi, ``frames`` the pushes each task ended up with.
    """

    def __init__(self, *, drops: str) -> None:
        self._drops = drops
        self.dials: list[tuple[str, str]] = []
        self.frames: dict[str, list[Any]] = {}

    async def Stream(self, request_iterator, context) -> Any:
        first = await anext(request_iterator)
        handshake = _protocol_of(first)
        self.dials.append((first.task_id, handshake))
        resumed = handshake == "stream.resume"
        yield _reply(seq=1, task_id=first.task_id) if resumed else _reply(_struct(QUERY), task_id=first.task_id)
        pushed = self.frames.setdefault(first.task_id, [])
        async for msg in request_iterator:
            pushed.append(msg)
            if first.task_id == self._drops and not resumed:
                await context.abort(grpc.StatusCode.UNAVAILABLE, "this stream was dropped")
            if _protocol_of(msg) == "stream.end":
                return


@pytest.mark.lifecycle
@pytest.mark.grpc
class TestServerSideReconnect:
    async def test_two_deaths_one_run_and_each_redial_starts_right_after_the_reported_cursor(
        self, stack, fast_redial
    ) -> None:
        """The module keeps writing between the deaths; every re-dial resends from the consumer's cursor."""
        redis, build = stack
        consumer = _DurableConsumer([3, 2])
        runner = _Producer(
            redis,
            (_Producer.now, [1, 2]),
            (lambda: len(consumer.connections) >= 2, [3, 4]),
            (lambda: len(consumer.connections) >= 3, [5, 6]),
        )
        gateway = build(runner)
        async with _serving(consumer) as address:
            response = await _start(gateway, "t-redial", address)
            await _until(_settled(gateway, "t-redial"), timeout=15)

        assert response.accepted is True
        assert [_ident(frames[0]) for frames in consumer.connections] == [
            "stream.init",
            "stream.resume",
            "stream.resume",
        ]
        assert consumer.cursors == [2, 3]
        assert _wire(consumer.connections[0][1:]) == [(1, "stream.start"), (2, "chunk:1"), (3, "chunk:2")]
        assert _wire(consumer.connections[1][1:]) == [(3, "chunk:2"), (4, "chunk:3")]
        assert _wire(consumer.connections[2][1:]) == [
            (4, "chunk:3"),
            (5, "chunk:4"),
            (6, "chunk:5"),
            (7, "chunk:6"),
            (8, "stream.end"),
        ]
        assert [(call["task_id"], call["query"]) for call in runner.calls] == [("t-redial", _struct(QUERY))]
        assert await _stream_idents(redis, "t-redial") == [
            "stream.start",
            *[f"chunk:{i}" for i in range(1, 7)],
            "eos",
        ]
        assert await redis.exists("idem:t-redial") == 1

    @pytest.mark.parametrize(
        ("lag", "cursor", "resumed"),
        [
            pytest.param(0, 1, [(2, "chunk:1"), (3, "chunk:2"), (4, "stream.end")], id="stream-start-acknowledged"),
            pytest.param(
                1,
                0,
                [(1, "stream.start"), (2, "chunk:1"), (3, "chunk:2"), (4, "stream.end")],
                id="nothing-acknowledged",
            ),
        ],
    )
    async def test_death_right_after_stream_start_resumes_on_the_first_output(
        self, stack, fast_redial, lag: int, cursor: int, resumed: list[tuple[int, str]]
    ) -> None:
        """The seeded ``stream.start`` is seq 1 on the wire: cursor 1 means "send me the first output", not it again."""
        redis, build = stack
        consumer = _DurableConsumer([1], lag=lag)
        runner = _Producer(redis, (lambda: len(consumer.connections) >= 2, [1, 2]))
        gateway = build(runner)
        async with _serving(consumer) as address:
            await _start(gateway, "t-early", address)
            await _until(_settled(gateway, "t-early"))

        assert _wire(consumer.connections[0][1:]) == [(1, "stream.start")]
        assert consumer.cursors == [cursor]
        assert _wire(consumer.connections[1][1:]) == resumed
        assert len(consumer.connections) == 2
        assert len(runner.calls) == 1

    async def test_redial_starts_at_the_consumers_cursor_not_where_the_gateway_read_to(
        self, stack, fast_redial
    ) -> None:
        """The gateway pushed 125 frames; the consumer only acknowledged seq 55. The gateway keeps no position."""
        redis, build = stack
        gateway = build(_Producer(redis, eos=False))
        total = 130
        seeded = asyncio.Event()
        resumed = asyncio.Event()

        async def _dies_after_125_frames(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            await seeded.wait()
            yield _reply(_struct(QUERY))
            seen = 0
            async for _frame in frames:
                seen += 1
                if seen == 125:
                    await context.abort(grpc.StatusCode.UNAVAILABLE, "consumer died")

        async def _resumes_from_55(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            resumed.set()
            yield _reply(seq=55)
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    return

        consumer = _ScriptedConsumer(_dies_after_125_frames, _resumes_from_55)
        async with _serving(consumer) as address:
            await _start(gateway, "t-ahead", address)
            # Everything is stored before the drain starts, so the XREAD batches are exactly 50 / 50 / 31.
            for i in range(1, total + 1):
                await redis.xadd("task:t-ahead:stream", {"pb": _chunk(i).SerializeToString(), "seq": str(i)})
            seeded.set()
            await resumed.wait()
            await redis.xadd("task:t-ahead:stream", {"eos": b"true"})
            await _until(_settled(gateway, "t-ahead"), timeout=15)

        assert await _keys(redis) == {"task:t-ahead:stream", "idem:t-ahead"}
        assert _wire(consumer.connections[1][1:]) == [
            *[(i + 1, f"chunk:{i}") for i in range(55, total + 1)],
            (total + 2, "stream.end"),
        ]
        assert len(consumer.connections) == 2

    async def test_consumer_that_dies_after_the_whole_finished_stream_was_sent_pulls_it_instead_of_a_redial(
        self, stack, fast_redial
    ) -> None:
        """Re-dial is for a BiDi that dies "before the stream is fully delivered and the module is still producing".

        Here the module is done and every frame, ``stream.end`` included, was sent before the consumer died
        having read two of them. The gateway cannot tell that from a consumer failing after the end, so it does
        not re-dial; the consumer recovers by "opening ``Stream`` BiDi directly", the durable stream being intact.
        """
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1, 2, 3, 4, 5]))
        gateway = build(runner)

        async def _dies_while_the_tail_is_in_flight(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(_struct(QUERY))
            await _until(lambda: runner.done)
            await asyncio.sleep(0.3)
            seen = 0
            async for _frame in frames:
                seen += 1
                if seen == 2:
                    await context.abort(grpc.StatusCode.UNAVAILABLE, "consumer died")

        consumer = _ScriptedConsumer(_dies_while_the_tail_is_in_flight, _ScriptedConsumer.answering(_reply(seq=2)))
        async with _serving(consumer) as address:
            await _start(gateway, "t-tail", address)
            await _until(_settled(gateway, "t-tail"))
            await asyncio.sleep(0.5)

            assert len(consumer.connections) == 1
        assert _wire(consumer.connections[0][1:]) == [(1, "stream.start"), (2, "chunk:1")]
        assert await _stream_idents(redis, "t-tail") == ["stream.start", *[f"chunk:{i}" for i in range(1, 6)], "eos"]
        async with _serving(gateway) as gateway_address:
            pulled = await _pull(gateway_address, "t-tail", 0)
        assert _served(pulled) == _labelled(range(6), 7)
        assert [response.data for response in pulled[1:6]] == [_chunk(i) for i in range(1, 6)]
        assert len(runner.calls) == 1

    async def test_channel_closed_under_a_redial_is_one_failed_attempt_not_the_end_of_the_window(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A re-dial that dies on a closed channel is retried, and never writes its failure to the live stream."""
        redis, build = stack
        consumer = _DurableConsumer([2])
        runner = _Producer(redis, (_Producer.now, [1]), (lambda: len(consumer.connections) >= 2, [2]))
        gateway = build(runner)
        real_dial = GrpcCommunication.dial_consumer_stream
        dials: list[str] = []

        class _ClosedStub:
            def Stream(self, outgoing, *, timeout) -> NoReturn:
                msg = "Channel is closed."
                raise UsageError(msg)

        async def _nothing_to_release() -> None:
            await asyncio.sleep(0)

        def _dial(self, address) -> Any:
            dials.append(address)
            if len(dials) == 2:
                self._channel = MagicMock(_closed=True)
                return _ClosedStub(), _nothing_to_release
            return real_dial(self, address)

        monkeypatch.setattr(GrpcCommunication, "dial_consumer_stream", _dial)
        async with _serving(consumer) as address:
            await _start(gateway, "t-closed", address)
            await _until(_settled(gateway, "t-closed"))

        assert dials == [address] * 3
        assert [_ident(frames[0]) for frames in consumer.connections] == ["stream.init", "stream.resume"]
        assert consumer.cursors == [1]
        assert _wire(consumer.connections[1][1:]) == [(2, "chunk:1"), (3, "chunk:2"), (4, "stream.end")]
        assert await _stream_idents(redis, "t-closed") == ["stream.start", "chunk:1", "chunk:2", "eos"]
        assert len(runner.calls) == 1

    async def test_redial_takes_a_fresh_channel_and_leaves_the_other_push_on_the_evicted_one_alive(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The re-dial of one push evicts the channel it shares with another push, without closing it.

        Two pushes to one consumer share a cached channel; "current holders keep it until they release".
        """
        redis, build = stack
        go = asyncio.Event()
        runner = _Producer(redis, (go.is_set, [1]))
        gateway = build(runner)
        consumer = _SharedAddressConsumer(drops="t-drop")
        real_dial = GrpcCommunication.dial_consumer_stream
        stubs: list[Any] = []

        def _dial(self, address) -> Any:
            stub, release = real_dial(self, address)
            stubs.append(stub)
            return stub, release

        monkeypatch.setattr(GrpcCommunication, "dial_consumer_stream", _dial)
        async with _serving(consumer) as address:
            await _start(gateway, "t-keep", address)
            await _until(lambda: len(consumer.frames.get("t-keep", [])) == 1)
            await _start(gateway, "t-drop", address)
            await _until(lambda: len(consumer.dials) == 3)
            go.set()
            await _until(lambda: _settled(gateway, "t-keep")() and _settled(gateway, "t-drop")())

        # No ("t-keep", "stream.resume"): its BiDi survived the eviction of the channel it was opened on.
        assert consumer.dials == [("t-keep", "stream.init"), ("t-drop", "stream.init"), ("t-drop", "stream.resume")]
        assert len(stubs) == 3
        assert stubs[1] is stubs[0]
        assert stubs[2] is not stubs[0]
        assert _wire(consumer.frames["t-keep"]) == [(1, "stream.start"), (2, "chunk:1"), (3, "stream.end")]
        assert _wire(consumer.frames["t-drop"]) == [(1, "stream.start"), (2, "chunk:1"), (3, "stream.end")]

    async def test_a_client_pull_that_ends_leaves_the_live_dial_back_resumable(self, stack, fast_redial) -> None:
        """A client that pulls the task while it is pushed, then leaves, does not end the push.

        "The two flows coexist on the same gateway". The consumer dies afterwards, the module still producing:
        it is re-dialed.
        """
        redis, build = stack
        consumer = _DurableConsumer([3])
        puller_gone = asyncio.Event()
        runner = _Producer(
            redis,
            (_Producer.now, [1]),
            (puller_gone.is_set, [2]),
            (lambda: len(consumer.connections) >= 2, [3]),
        )
        gateway = build(runner)
        async with _serving(consumer) as consumer_address, _serving(gateway) as gateway_address:
            await _start(gateway, "t-both", consumer_address)
            await _until(lambda: bool(consumer.connections) and len(consumer.connections[0]) == 3)
            pulled = await _pull_then_leave(gateway_address, "t-both", 2)
            await asyncio.sleep(0.3)
            puller_gone.set()
            await _until(_settled(gateway, "t-both"))

        assert _served(pulled) == [(1, "stream.start"), (2, "chunk:1")]
        assert [_ident(frames[0]) for frames in consumer.connections] == ["stream.init", "stream.resume"]
        assert consumer.cursors == [2]
        assert _wire(consumer.connections[1][1:]) == [(3, "chunk:2"), (4, "chunk:3"), (5, "stream.end")]
        assert len(runner.calls) == 1

    async def test_no_redial_once_the_durable_stream_is_gone(self, stack, fast_redial) -> None:
        """Nothing is retained to resume from (the stream expired): the gateway stops instead of dialing again."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), eos=False)
        gateway = build(runner)

        async def _dies_after_the_stream_expired(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(_struct(QUERY))
            async for msg in frames:
                if _ident(msg) == "chunk:1":
                    await redis.delete("task:t-gone:stream")
                    await context.abort(grpc.StatusCode.UNAVAILABLE, "consumer died")

        consumer = _ScriptedConsumer(_dies_after_the_stream_expired, _ScriptedConsumer.answering(_reply(seq=0)))
        async with _serving(consumer) as address:
            await _start(gateway, "t-gone", address)
            await _until(_settled(gateway, "t-gone"))
            await asyncio.sleep(0.4)

            assert len(consumer.connections) == 1
        assert await _keys(redis) == {"idem:t-gone"}

    @pytest.mark.chaos
    async def test_no_redial_when_redis_cannot_tell_whether_the_stream_is_retained(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), eos=False)
        gateway = build(runner)

        async def _xlen_down(name: str) -> NoReturn:
            await asyncio.sleep(0)
            msg = "Connection refused"
            raise RedisConnectionError(msg)

        consumer = _DurableConsumer([2], on_death=lambda: monkeypatch.setattr(redis, "xlen", _xlen_down))
        async with _serving(consumer) as address:
            await _start(gateway, "t-blind", address)
            await _until(_settled(gateway, "t-blind"))
            await asyncio.sleep(0.4)

            assert len(consumer.connections) == 1
        assert await _stream_idents(redis, "t-blind") == ["stream.start", "chunk:1"]
        assert await redis.exists("idem:t-blind") == 1

    async def test_no_redial_once_stream_end_was_delivered(self, stack, fast_redial) -> None:
        """The consumer fails its RPC after reading ``stream.end``: the task is over, not resumable."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1, 2]))
        gateway = build(runner)

        async def _fails_after_end(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(_struct(QUERY))
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    await asyncio.sleep(0.2)
                    await context.abort(grpc.StatusCode.UNKNOWN, "crashed after the end")

        consumer = _ScriptedConsumer(_fails_after_end)
        async with _serving(consumer) as address:
            await _start(gateway, "t-ended", address)
            await _until(_settled(gateway, "t-ended"))
            await asyncio.sleep(0.5)

            assert len(consumer.connections) == 1
        assert _ident(consumer.connections[0][-1]) == "stream.end"
        assert await _stream_idents(redis, "t-ended") == ["stream.start", "chunk:1", "chunk:2", "eos"]

    async def test_no_redial_for_a_stopped_session(self, stack, fast_redial) -> None:
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), eos=False)
        gateway = build(runner)
        consumer = _DurableConsumer([2], on_death=lambda: gateway._registry.get("t-stopped").stop())
        async with _serving(consumer) as address:
            await _start(gateway, "t-stopped", address)
            await _until(_settled(gateway, "t-stopped"))
            await asyncio.sleep(0.5)

            assert len(consumer.connections) == 1
        assert await _stream_idents(redis, "t-stopped") == ["stream.start", "chunk:1"]

    async def test_redial_gives_up_after_the_window_and_leaves_the_stream_resumable(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A consumer that keeps dying is re-dialed for ``window_s``, then the session is dropped, stream intact."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "0.6")
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), eos=False)
        gateway = build(runner)
        consumer = _ScriptedConsumer(
            _ScriptedConsumer.answering(_reply(_struct(QUERY)), die_after=2),
            _ScriptedConsumer.aborting(grpc.StatusCode.UNAVAILABLE, "still rebooting"),
        )
        loop = asyncio.get_running_loop()
        async with _serving(consumer) as address:
            await _start(gateway, "t-window", address)
            await _until(lambda: len(consumer.connections) == 2)
            first_redial = loop.time()
            await _until(_settled(gateway, "t-window"))
            gave_up_after = loop.time() - first_redial
            attempts = len(consumer.connections)
            await asyncio.sleep(0.4)

            assert len(consumer.connections) == attempts
        # 0.6s window, 0.05-0.1s backoff: at least 3 re-dials, at most 0.6 / 0.05 + 1.
        assert 4 <= attempts <= 14
        assert [_ident(frames[0]) for frames in consumer.connections[1:]] == ["stream.resume"] * (attempts - 1)
        assert gave_up_after < 2.0
        assert len(runner.calls) == 1
        assert await _stream_idents(redis, "t-window") == ["stream.start", "chunk:1"]
        assert await redis.exists("idem:t-window") == 1

    async def test_a_resume_the_worker_left_silent_is_re_dialed_and_resumes_past_its_cursor_without_duplicates(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The worker's init fails on the first resume: a replay from the start would store chunks 1-3 twice."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S", "0.3")
        redis, build = stack
        worker = _HorizonWorker([4], init_fails=lambda index: index == 1)
        runner = _Producer(redis, (_Producer.now, [1, 2, 3]), (lambda: len(worker.connections) >= 2, [4, 5]))
        gateway = build(runner)
        with caplog.at_level("WARNING"):
            async with _serving(worker) as address:
                await _start(gateway, "t-init-failed", address)
                await _until(_settled(gateway, "t-init-failed"), timeout=10)

        assert worker.stored == [(i + 1, f"chunk:{i}") for i in range(1, 6)]
        assert [_ident(frames[0]) for frames in worker.connections] == ["stream.init", "stream.resume", "stream.resume"]
        assert _wire(worker.connections[1]) == [(0, "stream.resume")]
        assert _wire(worker.connections[2][1:]) == [(5, "chunk:4"), (6, "chunk:5"), (7, "stream.end")]
        assert (len(runner.calls), runner.cancels) == (1, [])
        assert [r.getMessage() for r in caplog.records if "did not answer the resume" in r.getMessage()] == [
            "Consumer did not answer the resume, attempt 1 of 1: the call is cut and dialed again"
        ]

    async def test_a_worker_that_stored_nothing_gets_the_whole_stream_after_one_silent_re_dial(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A null tail stays silent on every connection: the second silent resume replays from seq 0, nothing lost."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S", "0.3")
        redis, build = stack
        worker = _HorizonWorker([1])
        runner = _Producer(redis, (lambda: len(worker.connections) >= 2, [1, 2]))
        gateway = build(runner)
        async with _serving(worker) as address:
            await _start(gateway, "t-null-tail", address)
            await _until(_settled(gateway, "t-null-tail"), timeout=10)

        assert worker.stored == [(2, "chunk:1"), (3, "chunk:2")]
        assert [_ident(frames[0]) for frames in worker.connections] == ["stream.init", "stream.resume", "stream.resume"]
        assert _wire(worker.connections[1]) == [(0, "stream.resume")]
        assert _wire(worker.connections[2][1:]) == _labelled(range(3), 4)
        assert runner.cancels == []

    async def test_silent_re_dials_never_re_arm_the_reconnect_window(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A worker that never answers again is given up on when the window of the first cut elapses."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S", "0.3")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS", "20")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "0.8")
        redis, build = stack
        worker = _HorizonWorker([2], init_fails=lambda index: index > 0)
        hold = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (hold.is_set, [2]))
        gateway = build(runner)
        with caplog.at_level("INFO"):
            async with _serving(worker) as address:
                await _start(gateway, "t-silent-window", address)
                await _until(_settled(gateway, "t-silent-window"), timeout=10)

        assert len(worker.connections) >= 3
        assert [_wire(frames) for frames in worker.connections[1:]] == [[(0, "stream.resume")]] * (
            len(worker.connections) - 1
        )
        assert runner.cancels == [("t-silent-window", CancellationReason.GRPC_SERVICE_ERROR)]
        messages = [r.getMessage() for r in caplog.records]
        assert not [m for m in messages if "resumed after a cut" in m or "sent from its start" in m]
        assert [m for m in messages if m.startswith("Consumer given up")] == [
            (
                "Consumer given up before the end of the stream (reconnect window of 0.8s elapsed): "
                "the running task is cancelled"
            )
        ]

    async def test_no_silent_re_dial_replays_from_the_start_at_the_first_silence(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS=0`` keeps the earlier behaviour, duplicates included."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S", "0.3")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_SILENT_RESUME_REDIALS", "0")
        redis, build = stack
        worker = _HorizonWorker([4], init_fails=lambda index: index == 1)
        runner = _Producer(redis, (_Producer.now, [1, 2, 3]), (lambda: len(worker.connections) >= 2, [4, 5]))
        gateway = build(runner)
        async with _serving(worker) as address:
            await _start(gateway, "t-no-redial", address)
            await _until(_settled(gateway, "t-no-redial"), timeout=10)

        assert len(worker.connections) == 2
        assert _wire(worker.connections[1][1:]) == _labelled(range(6), 7)
        assert worker.stored == [(i + 1, f"chunk:{i}") for i in [1, 2, 3, 1, 2, 3, 4, 5]]

    async def test_a_consumer_that_came_back_gets_a_whole_window_at_its_next_cut(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``window_s`` bounds one outage: a consumer that answered the resume is re-dialed again at its next cut.

        The consumer dies, is resumed, reads for ~1.5s, then dies again past the 0.8s window: a pod restarting twice
        an hour apart must not lose the task.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "0.8")
        redis, build = stack
        consumer = _DurableConsumer([2, 7])
        runner = _Producer(
            redis,
            (_Producer.now, [1]),
            (lambda: len(consumer.connections) >= 2, range(2, 9)),
            pace_s=0.25,
        )
        gateway = build(runner)
        loop = asyncio.get_running_loop()
        async with _serving(consumer) as address:
            await _start(gateway, "t-back", address)
            await _until(lambda: len(consumer.connections) == 2)
            back_at = loop.time()
            await _until(lambda: len(consumer.connections) == 3)
            second_lasted = loop.time() - back_at
            await _until(_settled(gateway, "t-back"))

        assert second_lasted > 0.8
        assert consumer.cursors == [1, 7]
        assert _wire(consumer.connections[1][1:]) == [(i + 1, f"chunk:{i}") for i in range(1, 8)]
        assert _wire(consumer.connections[2][1:]) == [(8, "chunk:7"), (9, "chunk:8"), (10, "stream.end")]
        assert (len(runner.calls), runner.cancels) == (1, [])

    async def test_dead_attempt_never_fails_the_stream_a_resume_is_serving(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``dial_back_idle_timeout_s`` is the idle bound "on the gateway → consumer Stream BiDi": a dead BiDi has none.

        Idle 1s, re-dial after 0.8s. The module writes again 1.4s after the death: the dead fresh attempt has been
        idle 1s by then, the live resume only ~0.6s. The output must reach the resumed consumer, with no error.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S", "1")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.8")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.8")
        redis, build = stack
        loop = asyncio.get_running_loop()
        died: list[float] = []
        consumer = _DurableConsumer([2], on_death=lambda: died.append(loop.time()))
        runner = _Producer(
            redis,
            (_Producer.now, [1]),
            (lambda: len(consumer.connections) >= 2 and loop.time() >= died[0] + 1.4, [2]),
        )
        gateway = build(runner)
        async with _serving(consumer) as address:
            await _start(gateway, "t-dead-attempt", address)
            await _until(lambda: runner.done and _settled(gateway, "t-dead-attempt")())

        assert await _stream_errors(redis, "t-dead-attempt") == []
        assert await _stream_idents(redis, "t-dead-attempt") == ["stream.start", "chunk:1", "chunk:2", "eos"]
        assert _wire(consumer.connections[1][1:]) == [(2, "chunk:1"), (3, "chunk:2"), (4, "stream.end")]
