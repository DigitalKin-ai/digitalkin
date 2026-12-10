"""What each gateway entry point answers when Redis is really unreachable.

Contract (``docs/gateway_protocol.md``): errors are in-band — ``StartStream`` answers
``accepted=false``, ``SendSignal`` ``success=false``, ``Stream`` ends with
``stream.error(REDIS_UNAVAILABLE, fatal)`` + ``stream.end``; none aborts the RPC. The gateway
refuses to boot (``RedisUnreachableError``) and never prints the Redis password.

A real ``RedisClient`` points at a port nothing listens on, so redis-py's own
``ConnectionError`` path is the one exercised.
"""

from __future__ import annotations

import socket
from typing import TYPE_CHECKING, Any

import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_enums_pb2
from google.protobuf import struct_pb2

from digitalkin.core.exceptions import RedisUnreachableError
from digitalkin.core.task_manager.redis.redis_client import RedisClient
from digitalkin.grpc_servers.stream_session import StreamSession
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from tests.integration.redis._sdk_stack import MISSION_ID, SETUP_ID, RpcContext, SdkStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.integration, pytest.mark.comp_gateway, pytest.mark.timeout(30)]


class _Recorder:
    def __init__(self) -> None:
        self.calls: list[Any] = []

    async def __call__(self, *args: Any, **kwargs: Any) -> None:
        self.calls.append((args, kwargs))


@pytest.fixture
async def dead_stack() -> AsyncIterator[SdkStack]:
    """The real pipeline on a Redis URL nothing listens on (password included, to check it never leaks)."""  # ruff: ignore[docstring-missing-yields]
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    SdkStack.reset_singletons()
    client = RedisClient(f"redis://svc:s3cr3t-pw@127.0.0.1:{port}/0")
    stack = SdkStack(client, cache_handler=_Recorder())
    yield stack
    await stack.job_manager._redis_task_manager.close()
    await client.close()
    SdkStack.reset_singletons()


@pytest.mark.chaos
class TestRedisDown:
    async def test_start_stream_declines_and_keeps_nothing(self, dead_stack: SdkStack) -> None:
        dial = _Recorder()
        dead_stack.gateway._dial_consumer = dial  # type: ignore[method-assign]

        resp = await dead_stack.start_stream("down-1", "127.0.0.1:50057")

        assert (resp.accepted, resp.task_id) == (False, "down-1")
        assert dead_stack.gateway._registry.get("down-1") is None
        assert dead_stack.gateway._registry.active_count == 0
        assert dial.calls == []

    async def test_cancel_reports_failure_and_invalidate_still_applies_locally(self, dead_stack: SdkStack) -> None:
        cancel = await dead_stack.cancel("down-2", mission_id=MISSION_ID)
        invalidate = await dead_stack.invalidate(gateway_enums_pb2.CacheScope.TOOLS, setup_id="setups:x")

        assert (cancel.success, cancel.task_id) == (False, "down-2")
        # The fan-out failed, the local invalidation did not: the caller is told it worked.
        assert invalidate.success is True
        assert dead_stack.gateway._cache_handler.calls == [(("TOOLS", "setups:x"), {})]

    @pytest.mark.parametrize("registered", [False, True], ids=["late-client", "live-session"])
    async def test_stream_ends_in_band_with_redis_unavailable(self, dead_stack: SdkStack, registered: bool) -> None:
        session = StreamSession(task_id="down-3")
        if registered:
            assert await dead_stack.gateway._registry.register(session) is True

        frames = await dead_stack.pull("down-3", from_seq=0)

        assert [(seq, protocol) for seq, protocol, _ in frames] == [(0, "stream.error"), (0, "stream.end")]
        error = frames[0][2]["root"]
        assert (error["code"], error["fatal"]) == (StreamErrorCode.REDIS_UNAVAILABLE.value, True)
        assert "s3cr3t-pw" not in error["message"]
        # A failed read leaves a live session to its dial-back, which still serves the task and releases it at its end.
        assert dead_stack.gateway._registry.get("down-3") is (session if registered else None)

    async def test_fatal_emission_never_raises(self, dead_stack: SdkStack) -> None:
        result = await dead_stack.gateway._emit_fatal_to_redis(
            "down-4", StreamErrorCode.DIAL_BACK_UNREACHABLE, "consumer gone", log_extra={"task_id": "down-4"}
        )

        assert result is None

    async def test_runner_reports_redis_unavailable_and_leaves_no_task_behind(self, dead_stack: SdkStack) -> None:
        fatal: list[tuple[StreamErrorCode, str]] = []

        async def _on_fatal(code: StreamErrorCode, message: str) -> None:  # ruff: ignore[unused-async]
            fatal.append((code, message))

        query = struct_pb2.Struct()
        query.update({"root": {"protocol": "rt_emit", "count": 2}})

        await dead_stack.runner.run(
            query, task_id="down-5", setup_id=SETUP_ID, mission_id=MISSION_ID, on_fatal=_on_fatal
        )

        assert [code for code, _ in fatal] == [StreamErrorCode.REDIS_UNAVAILABLE]
        assert fatal[0][1].startswith("redis unavailable: ConnectionError")
        assert "s3cr3t-pw" not in fatal[0][1]
        assert dead_stack.job_manager.tasks == {}
        assert dead_stack.job_manager.tasks_sessions == {}


@pytest.mark.security
class TestBootRefusal:
    async def test_gateway_refuses_to_start_and_masks_the_password(self, dead_stack: SdkStack) -> None:
        with pytest.raises(RedisUnreachableError) as raised:
            await dead_stack.gateway.start()

        text = f"{raised.value} {raised.value.args}"
        assert "s3cr3t-pw" not in text
        assert "svc:****@127.0.0.1" in text
        # Nothing was started on the way: no sweeper, no listen loop.
        assert dead_stack.gateway._m2m._sweeper is None

    async def test_start_stream_request_ids_are_validated_before_redis_is_touched(self, dead_stack: SdkStack) -> None:
        """An invalid id is refused on its own merits, identically whether or not Redis is up."""
        request = gateway_dto_pb2.StartStreamRequest(task_id="bad id", setup_id=SETUP_ID, mission_id=MISSION_ID)

        resp = await dead_stack.gateway.StartStream(request, RpcContext([("x-client-address", "127.0.0.1:50057")]))

        assert (resp.accepted, resp.task_id) == (False, "bad id")
