"""SendSignal branches, the cancel-before-start tombstone and the gateway's fatal sentinel pair.

Contract: ``docs/gateway_protocol.md`` — "SendSignal", "Cancelling", "The stream.* sentinel namespace".
Cancel ownership (who may cancel what) is in ``test_gateway_servicer_extended.py``.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from agentic_mesh_protocol.gateway.v1 import (
    gateway_dto_pb2,
    gateway_enums_pb2,
    gateway_messages_pb2,
    gateway_service_pb2_grpc,
)
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext, RequestIdServerInterceptor
from digitalkin.grpc_servers.interceptors.validation import ValidationServerInterceptor
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from tests.gateway.gateway_stream_support import FakeServicerContext, Harness, Raising, SignalTap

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


class _Signal:
    SCOPES = ("ALL", "CHANNELS", "MODELS", "SETUP", "TOOLS", "SHARED")

    @staticmethod
    def invalidate(scope: str) -> gateway_dto_pb2.SendSignalRequest:
        return gateway_dto_pb2.SendSignalRequest(
            invalidate=gateway_messages_pb2.InvalidateSignal(scope=gateway_enums_pb2.CacheScope.Value(scope))
        )

    @staticmethod
    async def send(servicer: GatewayServicer, request: Any, **ids: str) -> gateway_dto_pb2.SendSignalResponse:
        """Call SendSignal with the caller's IDs bound, as RequestIdServerInterceptor binds the ``x-*`` headers."""
        token = RequestContext.bind(**ids)
        try:
            return await servicer.SendSignal(request, FakeServicerContext())
        finally:
            RequestContext.reset(token)


class _Handler:
    """A cache handler that records its calls and what was already broadcast when it ran."""

    def __init__(self, tap: SignalTap | None = None, error: Exception | None = None) -> None:
        self.calls: list[tuple[str, str]] = []
        self.broadcast_before: list[Any] = []
        self._tap = tap
        self._error = error

    async def __call__(self, scope: str, setup_id: str) -> None:
        self.calls.append((scope, setup_id))
        if self._tap is not None:
            self.broadcast_before = await self._tap.drain()
        if self._error is not None:
            raise self._error


@pytest.mark.contract
class TestInvalidateSignal:
    @pytest.mark.parametrize("scope", _Signal.SCOPES)
    async def test_scope_reaches_the_local_handler_then_every_replica(self, redis: RedisClient, scope: str) -> None:
        """The handler gets the scope name and the caller's setup; the broadcast is tagged with this process."""
        before_ns = time.time_ns()
        async with SignalTap(redis) as tap:
            handler = _Handler(tap)
            servicer, _dial = Harness.gateway(redis, cache_handler=handler)

            response = await _Signal.send(
                servicer, _Signal.invalidate(scope), setup_id="setups:s-9", mission_id="missions:m"
            )
            published = await tap.drain()

        assert (response.success, response.task_id) == (True, "")
        assert handler.calls == [(scope, "setups:s-9")]
        # Local invalidation is applied before the fan-out.
        assert handler.broadcast_before == []
        [(channel, payload)] = published
        assert channel == "signal_ch:_global_"
        published_at_ns = payload.pop("published_at_ns")
        assert payload == {
            "action": f"invalidate_{scope.lower()}",
            "setup_id": "setups:s-9",
            "origin": SharedRedisListener.PROCESS_ID,
        }
        assert before_ns <= published_at_ns <= time.time_ns()
        assert await Harness.keys(redis) == set()

    async def test_without_x_setup_id_the_setup_is_empty_not_the_tasks_or_missions_id(self, redis: RedisClient) -> None:
        handler = _Handler()
        servicer, _dial = Harness.gateway(redis, cache_handler=handler)

        async with SignalTap(redis) as tap:
            response = await _Signal.send(
                servicer, _Signal.invalidate("TOOLS"), task_id="task-7", mission_id="missions:m"
            )
            published = await tap.drain()

        assert response.success is True
        assert handler.calls == [("TOOLS", "")]
        assert [(channel, payload["action"], payload["setup_id"]) for channel, payload in published] == [
            ("signal_ch:_global_", "invalidate_tools", "")
        ]

    async def test_a_gateway_without_handler_still_broadcasts_to_its_peers(self, redis: RedisClient) -> None:
        servicer, _dial = Harness.gateway(redis, cache_handler=None)

        async with SignalTap(redis) as tap:
            response = await _Signal.send(servicer, _Signal.invalidate("SETUP"), setup_id="setups:s-9")
            published = await tap.drain()

        assert response.success is True
        assert [(channel, payload["action"], payload["setup_id"]) for channel, payload in published] == [
            ("signal_ch:_global_", "invalidate_setup", "setups:s-9")
        ]

    async def test_a_failing_handler_reports_failure_and_broadcasts_nothing(self, redis: RedisClient) -> None:
        handler = _Handler(error=RuntimeError("cache backend exploded"))
        servicer, _dial = Harness.gateway(redis, cache_handler=handler)

        async with SignalTap(redis) as tap:
            response = await _Signal.send(servicer, _Signal.invalidate("TOOLS"), setup_id="setups:s-9")
            published = await tap.drain()

        assert (response.success, response.task_id) == (False, "")
        assert handler.calls == [("TOOLS", "setups:s-9")]
        assert published == []

    async def test_a_failed_fan_out_still_reports_the_local_invalidation(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        handler = _Handler()
        servicer, _dial = Harness.gateway(redis, cache_handler=handler)

        monkeypatch.setattr(redis, "publish", Raising(RedisConnectionError("cannot publish")))

        response = await _Signal.send(servicer, _Signal.invalidate("MODELS"), setup_id="setups:s-9")

        assert response.success is True
        assert handler.calls == [("MODELS", "setups:s-9")]


@pytest.mark.edge_case
class TestSendSignalFailures:
    """A signal that cannot be delivered answers ``success=false`` and changes nothing."""

    @pytest.mark.parametrize("task_id", ["", "bad task id!", "t" * 257], ids=["empty", "charset", "257-chars"])
    async def test_cancel_with_a_malformed_task_id_never_reaches_redis(self, redis: RedisClient, task_id: str) -> None:
        servicer, _dial = Harness.gateway(redis)

        async with SignalTap(redis) as tap:
            response = await _Signal.send(servicer, Harness.cancel(task_id), mission_id="missions:owner")
            published = await tap.drain()

        assert (response.success, response.task_id) == (False, task_id)
        assert published == []
        assert await Harness.keys(redis) == set()

    async def test_a_request_without_signal_is_a_failure_not_a_cancel_of_the_empty_task(
        self, redis: RedisClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The response has no reason field: the log must name the missing signal, not an invalid task_id."""
        handler = _Handler()
        servicer, _dial = Harness.gateway(redis, cache_handler=handler)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            async with SignalTap(redis) as tap:
                response = await _Signal.send(
                    servicer, gateway_dto_pb2.SendSignalRequest(), mission_id="missions:owner"
                )
                published = await tap.drain()

        assert (response.success, response.task_id) == (False, "")
        assert published == []
        assert handler.calls == []
        assert await Harness.keys(redis) == set()
        failures = [r.getMessage() for r in caplog.records if "SendSignal_failed" in r.getMessage()]
        assert failures == ["[gateway] SendSignal_failed: failure=NoSignal task_id="]

    async def test_cancel_reports_failure_when_redis_is_down(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        await redis.set("idem:sig-down", "replica-7|missions:owner", ex=900)
        servicer, _dial = Harness.gateway(redis)

        monkeypatch.setattr(redis, "eval", Raising(RedisConnectionError("connection refused")))

        response = await _Signal.send(servicer, Harness.cancel("sig-down"), mission_id="missions:owner")

        assert (response.success, response.task_id) == (False, "sig-down")
        assert await redis.get("cancel:sig-down") is None


@pytest.mark.grpc
class TestSendSignalOverTheWire:
    """SendSignal behind the ModuleServer interceptor chain (request IDs + protovalidate)."""

    @pytest.fixture
    async def stub(self, redis: RedisClient) -> AsyncIterator[Any]:
        handler = _Handler()
        servicer, _dial = Harness.gateway(redis, cache_handler=handler)
        server = grpc.aio.server(interceptors=[RequestIdServerInterceptor(), ValidationServerInterceptor()])
        gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(servicer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
        stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)
        stub.handler = handler
        try:
            yield stub
        finally:
            await channel.close()
            await server.stop(grace=0.1)

    async def test_setup_id_comes_from_the_x_setup_id_header_not_from_its_neighbours(
        self, stub: Any, redis: RedisClient
    ) -> None:
        async with SignalTap(redis) as tap:
            response = await stub.SendSignal(
                _Signal.invalidate("TOOLS"),
                metadata=(("x-task-id", "task-7"), ("x-mission-id", "missions:m"), ("x-setup-id", "setups:wire")),
            )
            published = await tap.drain()

        assert (response.success, response.task_id) == (True, "")
        assert stub.handler.calls == [("TOOLS", "setups:wire")]
        assert [(channel, payload["action"], payload["setup_id"]) for channel, payload in published] == [
            ("signal_ch:_global_", "invalidate_tools", "setups:wire")
        ]

    @pytest.mark.parametrize(
        "request_",
        [
            pytest.param(_Signal.invalidate("CACHE_SCOPE_UNSPECIFIED"), id="unspecified-scope"),
            pytest.param(gateway_dto_pb2.SendSignalRequest(), id="no-signal"),
            pytest.param(Harness.cancel("bad task id!"), id="cancel-task_id-charset"),
            pytest.param(Harness.cancel(""), id="cancel-task_id-empty"),
        ],
    )
    async def test_an_invalid_request_is_refused_with_invalid_argument_before_the_servicer_runs(
        self, stub: Any, redis: RedisClient, request_: Any
    ) -> None:
        async with SignalTap(redis) as tap:
            with pytest.raises(grpc.aio.AioRpcError) as exc_info:
                await stub.SendSignal(request_, metadata=(("x-setup-id", "setups:wire"),))
            published = await tap.drain()

        assert exc_info.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert stub.handler.calls == []
        assert published == []
        assert await Harness.keys(redis) == set()


@pytest.mark.lifecycle
class TestCancelBeforeStart:
    """A cancel sent before StartStream leaves a tombstone that binds a task of the same mission only."""

    ADDRESS = (("x-client-address", "10.0.0.5:50080"),)

    @pytest.mark.parametrize(
        ("canceller", "kept"),
        [
            pytest.param("missions:owner", True, id="same-mission-binds"),
            pytest.param("", True, id="mission-less-cancel-binds-any-task"),
            pytest.param("missions:intruder", False, id="another-mission-is-dropped"),
            pytest.param("missions:owner2", False, id="longer-mission-id-is-dropped"),
            pytest.param("missions:own", False, id="prefix-of-the-mission-is-dropped"),
            pytest.param("Missions:Owner", False, id="other-case-is-dropped"),
        ],
    )
    async def test_start_stream_keeps_or_drops_the_tombstone_by_its_mission(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, canceller: str, kept: bool
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL", "77")
        servicer, dial = Harness.gateway(redis)
        early = await _Signal.send(servicer, Harness.cancel("early-1"), mission_id=canceller)
        # The same caller also cancelled a task nobody starts here: that tombstone must survive.
        await _Signal.send(servicer, Harness.cancel("early-other"), mission_id=canceller)

        response = await servicer.StartStream(Harness.start_request("early-1"), FakeServicerContext(self.ADDRESS))
        await dial.started.wait()

        assert (early.success, early.task_id) == (False, "early-1")
        # The task starts either way: the ModuleRunner is the one that honours the tombstone.
        assert response.accepted is True
        assert await redis.get("cancel:early-1") == (canceller.encode() if kept else None)
        assert await redis.get("cancel:early-other") == canceller.encode()
        assert [e["data"]["root"]["protocol"] for e in await Harness.entries(redis, "early-1")] == ["stream.start"]

    async def test_a_cancel_the_owner_sends_while_the_foreign_tombstone_is_being_dropped_is_kept(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The drop is a compare-and-delete: it must not erase the owner's cancel that overwrote the value."""
        servicer, _dial = Harness.gateway(redis)
        await _Signal.send(servicer, Harness.cancel("early-race"), mission_id="missions:intruder")
        real_eval = redis.eval
        owner_cancels: list[bool] = []

        async def _owner_cancels_first(script: str, keys: list[str], args: list[str]) -> Any:
            if keys == ["cancel:early-race"]:
                monkeypatch.setattr(redis, "eval", real_eval)
                owner_cancels.append(
                    (await _Signal.send(servicer, Harness.cancel("early-race"), mission_id="missions:owner")).success
                )
            return await real_eval(script, keys, args)

        monkeypatch.setattr(redis, "eval", _owner_cancels_first)

        response = await servicer.StartStream(Harness.start_request("early-race"), FakeServicerContext(self.ADDRESS))

        assert response.accepted is True
        # The claim exists by then, so the owner's cancel is a success.
        assert owner_cancels == [True]
        assert await redis.get("cancel:early-race") == b"missions:owner"


@pytest.mark.unit
class TestFatalClose:
    @pytest.mark.parametrize("code", list(StreamErrorCode), ids=lambda code: code.value)
    async def test_every_code_closes_as_a_fatal_error_then_one_end_both_seq_zero(
        self, redis: RedisClient, code: StreamErrorCode
    ) -> None:
        """``fatal`` defaults to false on the model, so the gateway must set it: only ``fatal=true`` ends a call."""
        servicer, _dial = Harness.gateway(redis)

        frames = [f async for f in servicer._fatal_close("task-fatal", code, "it broke: détail")]

        assert Harness.wire(frames) == [
            (
                0,
                "task-fatal",
                {
                    "root": {
                        "protocol": "stream.error",
                        "code": code.value,
                        "message": "it broke: détail",
                        "fatal": True,
                    }
                },
            ),
            (0, "task-fatal", {"root": {"protocol": "stream.end"}}),
        ]


@pytest.mark.wire
class TestCacheScopeProto:
    def test_cache_scope_numbers_match_the_documented_enum(self) -> None:
        """The scope travels as a number: a renumbered value would invalidate the wrong cache."""
        assert dict(gateway_enums_pb2.CacheScope.items()) == {
            "CACHE_SCOPE_UNSPECIFIED": 0,
            "ALL": 1,
            "CHANNELS": 2,
            "MODELS": 3,
            "SETUP": 4,
            "TOOLS": 5,
            "SHARED": 6,
        }
