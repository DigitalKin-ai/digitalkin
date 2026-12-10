"""ModuleServer.stop_async: documented order, and what each step can observe of the server.

Order (``docs/architecture.md``): health NOT_SERVING -> deregister -> server stop within ``grace``
-> ``job_manager.stop()`` -> gateway stop -> Redis client close -> registry close -> channels close.
The gRPC server and its health service are real, so "NOT_SERVING before deregistering" and "no new
RPC once tasks are being cancelled" are read from the wire at the moment each step runs; the
collaborators (registry, job manager, gateway, Redis) are recording stand-ins.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from grpc_health.v1 import health_pb2, health_pb2_grpc

from digitalkin.grpc_servers.module_server import ModuleServer
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.settings.module import get_module_settings
from tests.grpc_server.grpc_server_support import ProbeClient, ProbeModule, ProbeServer, ProbeStub

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.lifecycle, pytest.mark.timeout(20)]

ORDER = [
    "deregister",
    "job_manager_stop",
    "gateway_stop",
    "servicer_shutdown",
    "gateway_redis_close",
    "registry_close",
]


class _Shutdown:
    """A ``ModuleServer`` on a real running gRPC server, with recording collaborators."""

    def __init__(self) -> None:
        self.steps: list[str] = []
        self.health_seen: dict[str, str] = {}
        self.failing: set[str] = set()
        self.server = ModuleServer(ProbeModule)
        self.probe = ProbeServer({"Slow": self.slow})
        self.server.server = self.probe.server
        self.server._add_health_service()
        self.channel: Any = None
        self.cached_client: Any = None
        self.server.registry = self._Registry(self)
        self.server.module_servicer = self._Servicer(self)
        self.server._gateway_servicer = self._Gateway(self)
        self.server._gateway_redis_client = self._Redis(self)

    async def slow(self, request: Any, context: Any) -> Any:
        await asyncio.sleep(request["delay"])
        self.steps.append("rpc_done")
        return request

    async def step(self, name: str) -> None:
        """Record the step with the health status a client reads right now, then fail if scripted."""
        self.steps.append(name)
        try:
            reply = await health_pb2_grpc.HealthStub(self.channel).Check(health_pb2.HealthCheckRequest(), timeout=2)
            self.health_seen[name] = health_pb2.HealthCheckResponse.ServingStatus.Name(reply.status)
        except grpc.aio.AioRpcError as error:
            self.health_seen[name] = error.code().name
        if name in self.failing:
            msg = f"{name} failed"
            raise RuntimeError(msg)

    class _Registry:
        def __init__(self, owner: _Shutdown) -> None:
            self.owner = owner
            self.deregistered: list[str] = []

        async def deregister(self, module_id: str) -> bool:
            self.deregistered.append(module_id)
            await self.owner.step("deregister")
            return True

        async def close(self) -> None:
            await self.owner.step("registry_close")

    class _JobManager:
        def __init__(self, owner: _Shutdown) -> None:
            self.owner = owner
            self.tasks: dict[str, Any] = {"task-1": object()}

        async def stop(self) -> None:
            await self.owner.step("job_manager_stop")

    class _Servicer:
        def __init__(self, owner: _Shutdown) -> None:
            self.owner = owner
            self.job_manager = _Shutdown._JobManager(owner)

        async def shutdown(self) -> None:
            await self.owner.step("servicer_shutdown")

    class _Gateway:
        def __init__(self, owner: _Shutdown) -> None:
            self.owner = owner

        async def stop(self) -> None:
            await self.owner.step("gateway_stop")

    class _Redis:
        def __init__(self, owner: _Shutdown) -> None:
            self.owner = owner

        async def close(self) -> None:
            await self.owner.step("gateway_redis_close")


@pytest.fixture
async def shutdown(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Shutdown]:
    monkeypatch.setattr("sys.argv", ["module"])
    monkeypatch.setenv("SERVICE_MODE", "local")
    monkeypatch.setenv("DIGITALKIN_MODULE_ID", "modules:probe")
    get_module_settings.cache_clear()
    harness = _Shutdown()
    async with harness.probe:
        harness.channel = grpc.aio.insecure_channel(f"127.0.0.1:{harness.probe.port}")
        harness.cached_client = ProbeClient(harness.probe.port, ["Slow"])
        ProbeModule._shared["warm"] = True
        yield harness
        await harness.channel.close()
        await GrpcClientWrapper.close_all_cached_channels()
        ProbeModule.clear_shared()


@pytest.mark.contract
class TestStopOrder:
    async def test_steps_run_in_the_documented_order_and_see_the_documented_server_state(
        self, shutdown: _Shutdown
    ) -> None:
        cached_channel = shutdown.cached_client._channel

        await shutdown.server.stop_async(grace=0.5)

        assert shutdown.steps == ORDER
        assert shutdown.server.registry.deregistered == ["modules:probe"]
        assert shutdown.health_seen["deregister"] == "NOT_SERVING"
        assert {shutdown.health_seen[step] for step in ORDER[1:]} == {"UNAVAILABLE"}
        assert shutdown.server.server is None
        assert ProbeModule._shared == {}
        assert cached_channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN

    async def test_channels_stay_usable_until_every_collaborator_has_stopped(self, shutdown: _Shutdown) -> None:
        """Closing the cached channels is the last step: the registry and services are still reachable before."""
        cached_channel = shutdown.cached_client._channel
        states: list[grpc.ChannelConnectivity] = []
        real_close = shutdown.server.registry.close

        async def _close() -> None:
            states.append(cached_channel.get_state())
            await real_close()

        shutdown.server.registry.close = _close

        await shutdown.server.stop_async()

        assert len(states) == 1
        assert states[0] != grpc.ChannelConnectivity.SHUTDOWN
        assert cached_channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN

    async def test_in_flight_rpc_finishes_within_the_grace_before_tasks_are_cancelled(
        self, shutdown: _Shutdown
    ) -> None:
        stub = ProbeStub(shutdown.channel, ["Slow"])
        call = asyncio.ensure_future(stub.Slow(ProbeServer.struct({"delay": 0.3})))
        await asyncio.sleep(0.1)

        await shutdown.server.stop_async(grace=5.0)

        assert (await call)["delay"] == pytest.approx(0.3)
        assert shutdown.steps == ["deregister", "rpc_done", *ORDER[1:]]

    async def test_in_flight_rpc_longer_than_the_grace_is_aborted(self, shutdown: _Shutdown) -> None:
        stub = ProbeStub(shutdown.channel, ["Slow"])
        call = asyncio.ensure_future(stub.Slow(ProbeServer.struct({"delay": 30})))
        await asyncio.sleep(0.1)

        await asyncio.wait_for(shutdown.server.stop_async(grace=0.2), timeout=5)

        with pytest.raises(grpc.aio.AioRpcError):
            await call
        assert shutdown.steps == ORDER


@pytest.mark.edge_case
class TestStopResilience:
    @pytest.mark.parametrize("failing", ORDER)
    async def test_a_failing_step_does_not_skip_the_ones_after_it(self, shutdown: _Shutdown, failing: str) -> None:
        cached_channel = shutdown.cached_client._channel
        shutdown.failing = {failing}

        await shutdown.server.stop_async()

        assert shutdown.steps == ORDER
        assert shutdown.server.server is None
        assert cached_channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN

    async def test_every_step_failing_still_stops_the_server_and_closes_the_channels(self, shutdown: _Shutdown) -> None:
        shutdown.failing = set(ORDER)

        await shutdown.server.stop_async()

        assert shutdown.steps == ORDER
        assert shutdown.health_seen["registry_close"] == "UNAVAILABLE"
        assert shutdown.server.server is None

    @pytest.mark.parametrize("module_id", ["unknown", ""], ids=["unknown", "unset"])
    async def test_module_without_an_id_is_not_deregistered_but_the_registry_is_closed(
        self, shutdown: _Shutdown, monkeypatch: pytest.MonkeyPatch, module_id: str
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_MODULE_ID", module_id)
        get_module_settings.cache_clear()

        await shutdown.server.stop_async()

        assert shutdown.server.registry.deregistered == []
        assert shutdown.steps == ORDER[1:]

    async def test_server_that_never_started_stops_cleanly(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """No server, health service, registry, servicer or gateway yet: stop only releases the channels."""
        monkeypatch.setattr("sys.argv", ["module"])
        monkeypatch.setenv("SERVICE_MODE", "local")
        get_module_settings.cache_clear()
        server = ModuleServer(ProbeModule)
        client = ProbeClient(50077, [])
        channel = client._channel

        await server.stop_async()
        await server.stop_async()

        assert server.server is None
        assert channel.get_state() == grpc.ChannelConnectivity.SHUTDOWN
