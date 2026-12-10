"""A module-to-module call whose target persists on real Redis.

Flow (``docs/gateway_protocol.md``, M2M): caller ``GrpcCommunication.call_module`` → backend
``AssociateTask`` mints the child task → ``StartStream(child)`` on the target over gRPC →
target claims ``idem:{child}``, seeds the stream and dials the caller back → real
``ModuleRunner`` + module write to real Redis → the dial-back drains the Redis stream to the
caller's ``M2MCallRegistry``.

Real on both sides: the caller's ``GatewayServicer``/``GrpcCommunication``, the target's
gateway, runner, job manager and module, gRPC in between. Stood in for: the backend that
mints child ids (``AssociateTask``) and, inside the target, the setup backend.
The setup-access check (``CheckResourceAccess``) of the fakeredis pair
``tests/gateway/test_m2m_end_to_end.py`` is not replayed here.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, Any

import grpc.aio
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_service_pb2_grpc
from google.protobuf import json_format

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.communication.grpc_communication import GrpcCommunication
from tests.integration.redis._sdk_stack import MISSION_ID, SETUP_ID, Knobs, RtGate, SdkStack, Wire

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.grpc, pytest.mark.comp_gateway, pytest.mark.timeout(30)]

PARENT_TASK_ID = "task:parent-rt"


class _Backend(gateway_service_pb2_grpc.GatewayServiceServicer):
    """The platform backend: mints the child task id of an M2M call."""

    def __init__(self) -> None:
        self.parents: list[str] = []

    async def AssociateTask(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        self.parents.append(request.parent_task_id)
        return gateway_dto_pb2.AssociateTaskResponse(
            task_id=f"child-{len(self.parents)}", parent_task_id=request.parent_task_id
        )


class _Mesh:
    """Backend + target (on real Redis) + caller, each behind its own gRPC server."""

    def __init__(self, target: SdkStack, redis_client: RedisClient) -> None:
        self.target = target
        self.backend = _Backend()
        self.caller = GatewayServicer(redis_client=redis_client, client_config=self.client(1), module_runner=None)
        self._servers: list[grpc.aio.Server] = []
        self.ports: dict[str, int] = {}

    @staticmethod
    def client(port: int) -> ClientConfig:
        return ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE)

    async def start(self) -> None:
        for name, servicer in (("backend", self.backend), ("target", self.target.gateway), ("caller", self.caller)):
            server = grpc.aio.server()
            gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(servicer, server)
            self.ports[name] = server.add_insecure_port("127.0.0.1:0")
            await server.start()
            self._servers.append(server)
        await self.caller.start()
        self.caller._m2m.effective_advertise_address = lambda: f"127.0.0.1:{self.ports['caller']}"  # type: ignore[method-assign]

    async def stop(self) -> None:
        await self.caller.stop()
        for server in self._servers:
            await server.stop(grace=0.1)

    def _comm(self) -> GrpcCommunication:
        return GrpcCommunication(
            mission_id=MISSION_ID,
            setup_id=SETUP_ID,
            setup_version_id="setup_versions:rt",
            client_config=self.client(self.ports["target"]),
            m2m_calls=self.caller._m2m,
            gateway_backend_config=self.client(self.ports["backend"]),
        )

    async def call(self, query: dict[str, Any]) -> list[dict[str, Any]]:
        """One tool call made by a running parent task; every yielded output as a dict."""
        comm = self._comm()
        token = RequestContext.bind(task_id=PARENT_TASK_ID, setup_id=SETUP_ID, mission_id=MISSION_ID)
        try:
            return [
                json_format.MessageToDict(out)
                async for out in comm.call_module(
                    module_address="127.0.0.1",
                    module_port=self.ports["target"],
                    input_data=query,
                    setup_id=SETUP_ID,
                    mission_id=MISSION_ID,
                )
            ]
        finally:
            RequestContext.reset(token)
            await comm.close()

    async def call_cut_after(
        self, query: dict[str, Any], chunks: int
    ) -> tuple[list[dict[str, Any]], BaseException | None]:
        """A call whose dial-back dies (the target's push task is killed) once ``chunks`` chunks arrived."""
        comm = self._comm()
        outputs: list[dict[str, Any]] = []
        error: BaseException | None = None
        token = RequestContext.bind(task_id=PARENT_TASK_ID, setup_id=SETUP_ID, mission_id=MISSION_ID)
        try:
            async for out in comm.call_module(
                module_address="127.0.0.1",
                module_port=self.ports["target"],
                input_data=query,
                setup_id=SETUP_ID,
                mission_id=MISSION_ID,
            ):
                outputs.append(json_format.MessageToDict(out))
                if [Wire.protocol(o) for o in outputs].count("rt_chunk") == chunks:
                    for task in asyncio.all_tasks():
                        if task.get_name() == "dial_consumer_child-1":
                            task.cancel()
        except Exception as exc:  # the outcome under test
            error = exc
        finally:
            RequestContext.reset(token)
            await comm.close()
        return outputs, error

    def breaker(self) -> Any:
        return self.caller._m2m.breaker_for(f"127.0.0.1:{self.ports['target']}")


def _indexes(outputs: list[dict[str, Any]]) -> list[int]:
    return [int(o["root"]["index"]) for o in outputs if Wire.protocol(o) == "rt_chunk"]


@contextlib.asynccontextmanager
async def _mesh(redis_client: RedisClient) -> AsyncGenerator[_Mesh, None]:
    async with SdkStack.running(redis_client) as target:
        mesh = _Mesh(target, redis_client)
        await mesh.start()
        try:
            yield mesh
        finally:
            await mesh.stop()


@pytest.mark.e2e
class TestM2MCallOnRealRedis:
    @pytest.mark.smoke
    async def test_tool_call_runs_the_child_on_the_target_and_returns_its_outputs(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Knobs.distinct_ttls(monkeypatch)
        async with _mesh(redis_client) as mesh:
            outputs = await mesh.call({"root": {"protocol": "rt_emit", "count": 3}})
            await mesh.target.wait_idle("child-1")
            stored = await Wire.entries(redis_client, "child-1")
            ttls = await Wire.ttls(redis_client)
            owner = await redis_client.get("idem:child-1")
            pending = dict(mesh.caller._m2m._entries)

        # The caller is handed the target's outputs, in order, to stream.end; stream.start is filtered
        # (CommunicationStrategy.call_module), so the child's id is read from its stored stream below.
        assert [Wire.protocol(o) for o in outputs] == ["rt_chunk", "rt_chunk", "rt_chunk", "stream.end"]
        assert _indexes(outputs) == [0, 1, 2]
        assert mesh.backend.parents == [PARENT_TASK_ID]
        assert mesh.target.setup.resolved == [(SETUP_ID, MISSION_ID)]
        # On the target's Redis the child is an ordinary task: claimed by this process for the caller's mission.
        assert [(seq, p) for seq, p, _ in stored] == [
            ("0", "stream.start"),
            ("1", "rt_chunk"),
            ("2", "rt_chunk"),
            ("3", "rt_chunk"),
            (None, "<eos>"),
        ]
        assert stored[0][2]["root"]["task_id"] == "child-1"
        assert owner == f"{SharedRedisListener.PROCESS_ID}|{MISSION_ID}".encode()
        assert set(ttls) == {"task:child-1:stream", "idem:child-1"}
        assert Knobs.armed(ttls["task:child-1:stream"], Knobs.FINAL)
        assert Knobs.armed(ttls["idem:child-1"], Knobs.FINAL)
        assert pending == {}

    @pytest.mark.regression
    async def test_a_failing_child_reaches_the_caller_as_a_failure_frame_not_a_hang(
        self, redis_client: RedisClient
    ) -> None:
        async with _mesh(redis_client) as mesh:
            outputs = await mesh.call({"root": {"protocol": "rt_emit", "count": 1, "fail": "tool blew up"}})
            await mesh.target.wait_idle("child-1")
            stored = await Wire.entries(redis_client, "child-1")
            pending = dict(mesh.caller._m2m._entries)

        assert [Wire.protocol(o) for o in outputs] == ["rt_chunk", "MODULE_FAILED", "stream.end"]
        assert outputs[1]["message"] == "RuntimeError: tool blew up"
        assert [p for _, p, _ in stored] == ["stream.start", "rt_chunk", "MODULE_FAILED", "<eos>"]
        assert pending == {}

    @pytest.mark.concurrency
    async def test_two_calls_get_two_children_with_separate_streams(self, redis_client: RedisClient) -> None:
        async with _mesh(redis_client) as mesh:
            first, second = await asyncio.gather(
                mesh.call({"root": {"protocol": "rt_emit", "count": 2}}),
                mesh.call({"root": {"protocol": "rt_emit", "count": 4}}),
            )
            await mesh.target.wait_idle("child-1")
            await mesh.target.wait_idle("child-2")
            lengths = sorted([
                len(await Wire.entries(redis_client, "child-1")),
                len(await Wire.entries(redis_client, "child-2")),
            ])

        assert _indexes(first) == [0, 1]
        assert _indexes(second) == [0, 1, 2, 3]
        # stream.start, which named the child, is filtered from the outputs: the two children are told apart by
        # their own stored streams (lengths below).
        assert sorted(mesh.backend.parents) == [PARENT_TASK_ID, PARENT_TASK_ID]
        assert lengths == [4, 6]  # stream.start + chunks + EOS, per child

    @pytest.mark.regression
    async def test_a_call_cut_mid_stream_is_not_reported_as_a_complete_success(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A call that got neither ``stream.end`` nor a fatal ``stream.error`` must not end like a finished one.

        The caller queues outputs "until ``stream.end`` or a fatal ``stream.error``" (architecture, M2M).
        """
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_TIMEOUT_S", "3")
        Knobs.reload()
        async with _mesh(redis_client) as mesh:
            outputs, error = await mesh.call_cut_after(
                {"root": {"protocol": "rt_emit", "count": 2, "hold": True, "tail": 2}}, chunks=2
            )
            RtGate.release.set()
            await mesh.target.wait_idle("child-1")
            failures = mesh.breaker()._failure_count

        protocols = [Wire.protocol(o) for o in outputs]
        assert protocols[:2] == ["rt_chunk", "rt_chunk"]  # stream.start is filtered
        assert "stream.end" not in protocols
        # Told, one way or the other: an exception or a fatal stream.error, and the target charged a failure.
        assert error is not None or protocols[-1] == "stream.error"
        assert failures == 1
