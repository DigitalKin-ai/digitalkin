"""Redis keys written by a task, against real Redis.

Contract (``CLAUDE.md`` Integration Points, ``docs/gateway_protocol.md`` Buffer and recovery):
the SDK writes ``task:{id}:stream``, ``idem:{id}`` and ``cancel:{id}``,
and *every key carries a TTL*. The stream slides on ``redis_stream_initial_ttl`` until
``stream.end`` cuts it (and the claim) to ``redis_stream_ttl``. A claim whose execution never
started is released; a fresh claim replaces whatever an earlier attempt left.

Every test drives the production gateway, runner, job manager and module (``_sdk_stack``).
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, ClassVar

import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_messages_pb2
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.task_manager.redis.redis_idempotency import RedisIdempotency
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.models.core.redis import ClaimResult
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from tests.integration.redis._sdk_stack import MISSION_ID, Consumer, Knobs, RpcContext, RtGate, SdkStack, Wire

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_gateway, pytest.mark.timeout(30)]


class Scenario:
    """One whole task per outcome; each returns the protocols the consumer was pushed."""

    BY_NAME: ClassVar[dict[str, Any]]

    @staticmethod
    async def completed(stack: SdkStack, task_id: str) -> list[str]:
        async with Consumer.serving({"root": {"protocol": "rt_emit", "count": 3}}) as consumer:
            await stack.run_to_end(task_id, consumer)
            return consumer.protocols()

    @staticmethod
    async def failed(stack: SdkStack, task_id: str) -> list[str]:
        async with Consumer.serving({"root": {"protocol": "rt_emit", "count": 2, "fail": "boom"}}) as consumer:
            await stack.run_to_end(task_id, consumer)
            return consumer.protocols()

    @staticmethod
    async def cancelled_mid_run(stack: SdkStack, task_id: str) -> list[str]:
        query = {"root": {"protocol": "rt_emit", "count": 2, "hold": True, "tail": 5}}
        async with Consumer.serving(query) as consumer:
            assert (await stack.start_stream(task_id, consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            assert (await stack.cancel(task_id, mission_id=MISSION_ID)).success is True
            await asyncio.wait_for(consumer.done.wait(), 5)
            await stack.wait_idle(task_id)
            return consumer.protocols()

    @staticmethod
    async def cancelled_before_start(stack: SdkStack, task_id: str) -> list[str]:
        assert (await stack.cancel(task_id, mission_id=MISSION_ID)).success is False
        async with Consumer.serving({"root": {"protocol": "rt_emit", "count": 3}}) as consumer:
            await stack.run_to_end(task_id, consumer)
            return consumer.protocols()

    @staticmethod
    async def rejected_input(stack: SdkStack, task_id: str) -> list[str]:
        async with Consumer.serving({"root": {"protocol": "no_such_protocol"}}) as consumer:
            await stack.run_to_end(task_id, consumer)
            return consumer.protocols()


Scenario.BY_NAME = {
    "completed": Scenario.completed,
    "failed": Scenario.failed,
    "cancelled_mid_run": Scenario.cancelled_mid_run,
    "cancelled_before_start": Scenario.cancelled_before_start,
    "rejected_input": Scenario.rejected_input,
}


@pytest.mark.e2e
class TestEveryKeyOfAWholeTaskHasATtl:
    """After a task, whatever its outcome, the database holds only the documented keys, all expiring."""

    @pytest.mark.parametrize(
        ("scenario", "pushed", "keys"),
        [
            (
                "completed",
                ["stream.start", "rt_chunk", "rt_chunk", "rt_chunk", "stream.end"],
                {"task:{t}:stream": Knobs.FINAL, "idem:{t}": Knobs.FINAL},
            ),
            (
                "failed",
                ["stream.start", "rt_chunk", "rt_chunk", "MODULE_FAILED", "stream.end"],
                {"task:{t}:stream": Knobs.FINAL, "idem:{t}": Knobs.FINAL},
            ),
            (
                "cancelled_mid_run",
                ["stream.start", "rt_chunk", "rt_chunk", "stream.cancelled", "stream.end"],
                {
                    "task:{t}:stream": Knobs.FINAL,
                    "idem:{t}": Knobs.FINAL,
                    "cancel:{t}": Knobs.INITIAL,
                },
            ),
            (
                "cancelled_before_start",
                ["stream.start", "stream.cancelled", "stream.end"],
                {
                    "task:{t}:stream": Knobs.FINAL,
                    "idem:{t}": Knobs.FINAL,
                    "cancel:{t}": Knobs.INITIAL,
                },
            ),
            (
                "rejected_input",
                ["stream.start", "stream.error", "stream.end"],
                {"task:{t}:stream": Knobs.FINAL, "idem:{t}": Knobs.FINAL},
            ),
        ],
    )
    async def test_keys_and_ttls_after_the_task(
        self,
        redis_client: RedisClient,
        monkeypatch: pytest.MonkeyPatch,
        scenario: str,
        pushed: list[str],
        keys: dict[str, int],
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        task_id = f"keys-{scenario.replace('_', '-')}"
        async with SdkStack.running(redis_client) as stack:
            assert await Scenario.BY_NAME[scenario](stack, task_id) == pushed
            ttls = await Wire.ttls(redis_client)

        expected = {name.format(t=task_id): bound for name, bound in keys.items()}
        assert set(ttls) == set(expected)
        assert {key: Knobs.armed(ttls[key], bound) for key, bound in expected.items()} == dict.fromkeys(expected, True)

    async def test_keys_while_the_task_is_running(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Mid-run there is no window without a TTL: the stream and the claim are both armed, nothing else exists."""
        Knobs.distinct_ttls(monkeypatch)
        query = {"root": {"protocol": "rt_emit", "count": 4, "hold": True}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("keys-live", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            ttls = await Wire.ttls(redis_client)
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)

        assert set(ttls) == {"task:keys-live:stream", "idem:keys-live"}
        assert Knobs.armed(ttls["task:keys-live:stream"], Knobs.INITIAL)
        assert Knobs.armed(ttls["idem:keys-live"], Knobs.IDEM)

    async def test_late_pull_with_follow_up_input_adds_no_key(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A client pulling a finished task and sending follow-up frames writes no ``task:{id}:input``."""
        Knobs.distinct_ttls(monkeypatch)
        async with SdkStack.running(redis_client) as stack:
            await Scenario.completed(stack, "keys-pull")
            before = set(await Wire.ttls(redis_client))

            async def _requests() -> Any:  # ruff: ignore[unused-async]
                yield gateway_messages_pb2.StreamRequest(task_id="keys-pull", from_seq=0)
                for text in ("first follow-up", "second follow-up"):
                    follow_up = gateway_messages_pb2.StreamRequest(task_id="keys-pull")
                    follow_up.data.update({"q": text})
                    yield follow_up

            seqs = [resp.seq async for resp in stack.gateway.Stream(_requests(), RpcContext())]
            ttls = await Wire.ttls(redis_client)

        assert seqs == [1, 2, 3, 4, 5]
        assert set(ttls) == before == {"task:keys-pull:stream", "idem:keys-pull"}
        assert all(ttl > 0 for ttl in ttls.values())


def _start_request(task_id: str, *, mission_id: str = MISSION_ID, setup_id: str = "setups:s") -> Any:
    return gateway_dto_pb2.StartStreamRequest(task_id=task_id, setup_id=setup_id, mission_id=mission_id)


class _NoDial:
    """Replaces the outbound dial: these tests stop at what ``StartStream`` itself writes."""

    def __init__(self) -> None:
        self.calls: list[dict[str, str]] = []

    async def __call__(self, **kwargs: str) -> None:
        self.calls.append(kwargs)


@pytest.mark.lifecycle
class TestStartStreamSeed:
    """What ``StartStream`` leaves in Redis before the dial."""

    async def test_fresh_claim_replaces_a_stale_stream(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A released failed attempt left ``stream.error`` + EOS: a retry must not replay it."""
        Knobs.distinct_ttls(monkeypatch)
        gateway = GatewayServicer(redis_client=redis_client)
        gateway._dial_consumer = _NoDial()  # type: ignore[method-assign]
        await Wire.seed(redis_client, "seed-a", 2)
        # A neighbour whose id only extends this one must be left alone.
        await Wire.seed(redis_client, "seed-a2", 1)

        resp = await gateway.StartStream(
            _start_request("seed-a", mission_id="missions:m7", setup_id="setups:s7"),
            RpcContext([("x-client-address", "127.0.0.1:50057")]),
        )

        assert (resp.accepted, resp.task_id) == (True, "seed-a")
        (entry,) = await Wire.entries(redis_client, "seed-a")
        seq, protocol, data = entry
        assert (seq, protocol) == ("0", "stream.start")
        assert {k: data["root"][k] for k in ("task_id", "mission_id", "setup_id")} == {
            "task_id": "seed-a",
            "mission_id": "missions:m7",
            "setup_id": "setups:s7",
        }
        ttls = await Wire.ttls(redis_client)
        assert set(ttls) == {"task:seed-a:stream", "idem:seed-a", "task:seed-a2:stream"}
        assert Knobs.armed(ttls["task:seed-a:stream"], Knobs.INITIAL)
        assert Knobs.armed(ttls["idem:seed-a"], Knobs.IDEM)
        assert [p for _, p, _ in await Wire.entries(redis_client, "seed-a2")] == ["stream.start", "rt_chunk", "<eos>"]
        assert gateway._dial_consumer.calls == [
            {"task_id": "seed-a", "mission_id": "missions:m7", "setup_id": "setups:s7", "address": "127.0.0.1:50057"}
        ]

    @pytest.mark.idempotency
    @pytest.mark.parametrize("owner", ["same-process", "other-replica"])
    async def test_refused_duplicate_leaves_the_running_stream_untouched(
        self, redis_client: RedisClient, owner: str
    ) -> None:
        """A duplicate ``StartStream`` is refused before anything is written: the live stream and claim survive."""
        gateway = GatewayServicer(redis_client=redis_client)
        gateway._dial_consumer = _NoDial()  # type: ignore[method-assign]
        instance = SharedRedisListener.PROCESS_ID if owner == "same-process" else "another-replica"
        assert await RedisIdempotency(redis_client).claim("dup", instance, "missions:m") is ClaimResult.CLAIMED
        await redis_client.expire("idem:dup", 40)
        await Wire.seed(redis_client, "dup", 3, eos=False)

        resp = await gateway.StartStream(
            _start_request("dup", mission_id="missions:m"),
            RpcContext([("x-client-address", "127.0.0.1:50057")]),
        )

        assert (resp.accepted, resp.task_id) == (False, "dup")
        assert [s for s, _, _ in await Wire.entries(redis_client, "dup")] == ["0", "1", "2", "3"]
        assert await redis_client.get("idem:dup") == f"{instance}|missions:m".encode()
        assert 0 < await redis_client._client.ttl("idem:dup") <= 40
        assert gateway._dial_consumer.calls == []
        assert gateway._registry.get("dup") is None

    @pytest.mark.security
    @pytest.mark.parametrize(
        ("tombstone", "kept"),
        [("missions:m", True), ("missions:intruder", False), ("", True), ("missions:m2", False), ("missions", False)],
        ids=["own-mission", "foreign-mission", "mission-less", "own-plus-suffix", "own-prefix"],
    )
    async def test_start_keeps_only_a_tombstone_that_binds_it(
        self, redis_client: RedisClient, tombstone: str, kept: bool
    ) -> None:
        """A pre-start cancel binds the task unless another mission sent it; a mission-less one binds."""
        gateway = GatewayServicer(redis_client=redis_client)
        gateway._dial_consumer = _NoDial()  # type: ignore[method-assign]
        await redis_client.set("cancel:tomb", tombstone, ex=60)

        resp = await gateway.StartStream(
            _start_request("tomb", mission_id="missions:m"),
            RpcContext([("x-client-address", "127.0.0.1:50057")]),
        )

        assert resp.accepted is True
        assert await redis_client.get("cancel:tomb") == (tombstone.encode() if kept else None)
        if kept:
            assert 0 < await redis_client._client.ttl("cancel:tomb") <= 60

    @pytest.mark.concurrency
    async def test_owner_cancel_racing_a_foreign_drop_is_kept(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The owner's cancel lands between the tombstone read and the drop: compare-and-delete keeps it."""
        gateway = GatewayServicer(redis_client=redis_client)
        gateway._dial_consumer = _NoDial()  # type: ignore[method-assign]
        await redis_client.set("cancel:race", "missions:intruder", ex=60)
        original_eval = redis_client.eval

        async def _eval(script: str, keys: list[str], args: list[str]) -> Any:
            if keys == ["cancel:race"]:
                await redis_client.set("cancel:race", "missions:m", ex=60)
            return await original_eval(script, keys, args)

        monkeypatch.setattr(redis_client, "eval", _eval)
        resp = await gateway.StartStream(
            _start_request("race", mission_id="missions:m"),
            RpcContext([("x-client-address", "127.0.0.1:50057")]),
        )

        assert resp.accepted is True
        assert await redis_client.get("cancel:race") == b"missions:m"


class _HeldDial(_NoDial):
    """A dial-back still in flight: its session stays registered until ``release`` is set."""

    def __init__(self) -> None:
        super().__init__()
        self.release = asyncio.Event()

    async def __call__(self, **kwargs: str) -> None:
        self.calls.append(kwargs)
        await self.release.wait()


@pytest.mark.regression
class TestRefusedStartLeavesTheTaskStartable:
    """``accepted=false`` after the claim was taken (capacity, failed seed) releases it (``StartStream`` docs)."""

    async def test_a_start_refused_at_capacity_releases_its_claim(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_MAX_STREAMS", "1")
        Knobs.reload()
        gateway = GatewayServicer(redis_client=redis_client)
        dial = _HeldDial()
        gateway._dial_consumer = dial  # type: ignore[method-assign]
        ctx = RpcContext([("x-client-address", "127.0.0.1:50057")])

        try:
            first = await gateway.StartStream(_start_request("cap-a"), ctx)
            refused = await gateway.StartStream(_start_request("cap-b"), ctx)
            keys_while_full = set(await Wire.ttls(redis_client))
            dial.release.set()  # the first task's dial-back ends: its session is dropped
            for _ in range(100):
                if gateway._registry.get("cap-a") is None:
                    break
                await asyncio.sleep(0.01)
            retried = await gateway.StartStream(_start_request("cap-b"), ctx)
            await asyncio.sleep(0)
        finally:
            dial.release.set()
            await gateway._registry.shutdown()

        assert (first.accepted, refused.accepted, retried.accepted) == (True, False, True)
        assert keys_while_full == {"idem:cap-a", "task:cap-a:stream"}
        assert [call["task_id"] for call in dial.calls] == ["cap-a", "cap-b"]

    async def test_a_seed_write_that_fails_releases_the_claim_and_the_session(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Redis drops the connection on the seed round trip: nothing of the attempt may block the retry."""
        gateway = GatewayServicer(redis_client=redis_client)
        dial = _HeldDial()
        gateway._dial_consumer = dial  # type: ignore[method-assign]
        ctx = RpcContext([("x-client-address", "127.0.0.1:50057")])
        real_pipeline = redis_client.pipeline
        lost = [RedisConnectionError("Connection closed by server.")]

        def _pipeline() -> Any:
            pipe = real_pipeline()
            if lost:
                error = lost.pop()

                async def _execute(*_: Any, **__: Any) -> Any:
                    await asyncio.sleep(0)
                    raise error

                pipe.execute = _execute  # type: ignore[method-assign]
            return pipe

        monkeypatch.setattr(redis_client, "pipeline", _pipeline)
        try:
            refused = await gateway.StartStream(_start_request("seedfail"), ctx)
            left = await Wire.ttls(redis_client)
            session = gateway._registry.get("seedfail")
            retried = await gateway.StartStream(_start_request("seedfail"), ctx)
            await asyncio.sleep(0)
        finally:
            dial.release.set()
            await gateway._registry.shutdown()

        assert (refused.accepted, retried.accepted) == (False, True)
        assert left == {}
        assert session is None
        assert [call["task_id"] for call in dial.calls] == ["seedfail"]


@pytest.mark.regression
class TestFailedDial:
    """A claim whose execution never started is released; the failure is in-band."""

    async def test_unreachable_consumer_writes_the_error_and_frees_the_task_for_a_retry(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        async with SdkStack.running(redis_client) as stack:
            dead = Consumer({})
            await dead.start()
            await dead.stop()  # a port that just stopped listening
            assert (await stack.start_stream("nodial", dead.address)).accepted is True
            await stack.wait_idle("nodial")
            for _ in range(100):
                if await redis_client.exists("idem:nodial") == 0:
                    break
                await asyncio.sleep(0.05)

            entries = await Wire.entries(redis_client, "nodial")
            ttls = await Wire.ttls(redis_client)
            pulled = await stack.pull("nodial")

            assert [p for _, p, _ in entries] == ["stream.start", "stream.error", "<eos>"]
            assert entries[1][2]["root"]["code"] == StreamErrorCode.DIAL_BACK_RPC_ERROR.value
            assert entries[1][2]["root"]["fatal"] is True
            assert set(ttls) == {"task:nodial:stream"}
            assert Knobs.armed(ttls["task:nodial:stream"], Knobs.FINAL)
            assert [(seq, p) for seq, p, _ in pulled] == [(1, "stream.start"), (2, "stream.error"), (3, "stream.end")]
            assert stack.setup.resolved == []

            # The retry owns the task again and never replays the failed attempt.
            async with Consumer.serving({"root": {"protocol": "rt_emit", "count": 1}}) as consumer:
                await stack.run_to_end("nodial", consumer)
            assert consumer.protocols() == ["stream.start", "rt_chunk", "stream.end"]
            assert consumer.seqs() == [1, 2, 3]

    async def test_a_consumer_that_closes_without_its_query_gets_no_query_and_the_task_stays_startable(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        async with SdkStack.running(redis_client) as stack:
            async with Consumer.serving({}, silent=True) as mute:
                assert (await stack.start_stream("mute", mute.address)).accepted is True
                await stack.wait_idle("mute")
            for _ in range(100):
                if await redis_client.exists("idem:mute") == 0:
                    break
                await asyncio.sleep(0.05)
            entries = await Wire.entries(redis_client, "mute")
            ttls = await Wire.ttls(redis_client)

        assert mute.handshakes == ["stream.init"]
        assert [p for _, p, _ in entries] == ["stream.start", "stream.error", "<eos>"]
        error = entries[1][2]["root"]
        assert (error["code"], error["fatal"]) == (StreamErrorCode.DIAL_BACK_NO_QUERY.value, True)
        # Never started: the claim is released, only the expiring stream is left to tell what happened.
        assert set(ttls) == {"task:mute:stream"}
        assert Knobs.armed(ttls["task:mute:stream"], Knobs.FINAL)
        assert stack.setup.resolved == []

    async def test_fatal_eos_cuts_both_the_stream_and_the_claim(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        gateway = GatewayServicer(redis_client=redis_client)
        assert await RedisIdempotency(redis_client).claim("fatal", "inst", "missions:m") is ClaimResult.CLAIMED
        await Wire.seed(redis_client, "fatal", 2, eos=False)
        await redis_client.expire("task:fatal:stream", Knobs.INITIAL)

        await gateway._emit_fatal_to_redis("fatal", StreamErrorCode.DIAL_BACK_UNREACHABLE, "unreachable", log_extra={})

        ttls = await Wire.ttls(redis_client)
        assert set(ttls) == {"task:fatal:stream", "idem:fatal"}
        assert Knobs.armed(ttls["task:fatal:stream"], Knobs.FINAL)
        assert Knobs.armed(ttls["idem:fatal"], Knobs.FINAL)
        tail = (await Wire.entries(redis_client, "fatal"))[-2:]
        assert [p for _, p, _ in tail] == ["stream.error", "<eos>"]
        assert tail[0][2]["root"] == {
            "protocol": "stream.error",
            "code": "DIAL_BACK_UNREACHABLE",
            "message": "unreachable",
            "fatal": True,
        }
