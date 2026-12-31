"""ModuleServer registration against a real registry endpoint.

``_init_and_register`` runs with the real ``GrpcRegistry`` client; the registry is a gRPC server
implementing ``RegistryService.RegisterModule`` and the health service, so the assertions read the
``RegisterModuleRequest`` that actually crossed the wire (ids, advertised address, enum, schemas as
Structs), and every refusal comes from the peer rather than from a patched return value.
"""

from __future__ import annotations

import asyncio
import json
import socket
import time
from typing import TYPE_CHECKING, Any, ClassVar

import grpc
import pytest
from agentic_mesh_protocol.module.v1 import module_enums_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from agentic_mesh_protocol.registry.v1 import registry_dto_pb2, registry_messages_pb2, registry_service_pb2_grpc
from google.protobuf import json_format
from grpc_health.v1 import health_pb2, health_pb2_grpc
from grpc_health.v1.health import HealthServicer

from digitalkin.__version__ import __version__
from digitalkin.core.exceptions import RedisUnreachableError
from digitalkin.core.job_manager.single_job_manager import SingleJobManager
from digitalkin.core.task_manager.redis import RedisClient
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.module_server import ModuleServer
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.redis import get_redis_settings
from digitalkin.models.settings.server.server import get_server_settings
from digitalkin.services.communication.grpc_communication import GrpcCommunication
from digitalkin.utils.env_manager import EnvManager
from tests.grpc_server.grpc_server_support import BareModule, CostedModule, ProbeModule, ProbeServer

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.timeout(20)]


class _Unserved(grpc.GenericRpcHandler):
    """Records the path of every call the peer has no method for; grpc answers those UNIMPLEMENTED."""

    def __init__(self) -> None:
        self.paths: list[str] = []

    def service(self, handler_call_details: grpc.HandlerCallDetails) -> None:
        self.paths.append(handler_call_details.method)


class _Registry(registry_service_pb2_grpc.RegistryServiceServicer):
    """Registry peer: records each ``RegisterModuleRequest`` and answers as scripted."""

    def __init__(self) -> None:
        self.requests: list[registry_dto_pb2.RegisterModuleRequest] = []
        self.refuse: tuple[str, str] | None = None
        self.abort: grpc.StatusCode | None = None
        self.health = HealthServicer()
        self.health.set("", health_pb2.HealthCheckResponse.SERVING)
        self.port = 0
        self.unserved = _Unserved()
        self._server = grpc.aio.server()
        registry_service_pb2_grpc.add_RegistryServiceServicer_to_server(self, self._server)
        health_pb2_grpc.add_HealthServicer_to_server(self.health, self._server)
        self._server.add_generic_rpc_handlers((self.unserved,))

    async def RegisterModule(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        self.requests.append(request)
        if self.abort is not None:
            await context.abort(self.abort, "registry says no")
        if self.refuse is not None:
            error = bulk_pb2.OperationError(code=self.refuse[0], message=self.refuse[1])
            return registry_dto_pb2.RegisterModuleResponse(
                result=registry_messages_pb2.RegistryResult(identifier=request.module_id, error=error)
            )
        descriptor = registry_messages_pb2.ModuleDescriptor(
            id=request.module_id, type=request.type, version=request.version, address=request.address, port=request.port
        )
        return registry_dto_pb2.RegisterModuleResponse(
            result=registry_messages_pb2.RegistryResult(identifier=request.module_id, module_descriptor=descriptor)
        )

    async def start(self) -> None:
        self.port = self._server.add_insecure_port("127.0.0.1:0")
        await self._server.start()

    async def stop(self) -> None:
        await self._server.stop(None)


class _Env:
    """Builds the module class and the ``ModuleServer`` of one test."""

    @staticmethod
    def module_class(base: type = ProbeModule, **attributes: Any) -> type:
        """A fresh subclass: ``ModuleServer`` writes the registry config onto the class it serves."""
        return type(f"Registered{base.__name__}", (base,), attributes)

    @staticmethod
    def server(module_class: type, registry: _Registry | None) -> ModuleServer:
        return ModuleServer(module_class, client_config=None if registry is None else ProbeServer.config(registry.port))


@pytest.fixture
async def registry(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Registry]:
    monkeypatch.setattr("sys.argv", ["module"])
    monkeypatch.setenv("SERVICE_MODE", "local")
    monkeypatch.setenv("DIGITALKIN_MODULE_ID", "modules:probe")
    monkeypatch.setenv("SERVER_CHANNEL_HOST", "0.0.0.0")  # ruff: ignore[hardcoded-bind-all-interfaces]
    monkeypatch.setenv("SERVER_CHANNEL_PORT", "50057")
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
    for factory in (get_module_settings, get_server_settings, get_client_settings):
        factory.cache_clear()
    CircuitBreaker.clear_all()
    peer = _Registry()
    await peer.start()
    yield peer
    await GrpcClientWrapper.close_all_cached_channels()
    await peer.stop()


@pytest.mark.wire
class TestRegistrationRequest:
    async def test_registry_receives_identity_type_documentation_and_the_seven_schemas(
        self, registry: _Registry
    ) -> None:
        module_class = _Env.module_class(CostedModule)

        await _Env.server(module_class, registry)._init_and_register()

        (request,) = registry.requests
        assert (request.module_id, request.version) == ("modules:probe", "1.2.3")
        assert request.type == module_enums_pb2.ModuleType.TOOL_MODULE
        assert request.documentation == module_class.build_registry_documentation()
        assert request.documentation.startswith("Module served by the grpc_server tests.\n\n## Triggers")
        sent = json_format.MessageToDict(request, preserving_proto_field_name=True)
        expected = {
            "input_schema": await module_class.get_input_format(llm_format=True),
            "select_input_schema": await module_class.get_select_input_format(),
            "output_schema": await module_class.get_output_format(llm_format=True),
            "setup_schema": await module_class.get_setup_format(llm_format=True),
            "secret_schema": await module_class.get_secret_format(llm_format=True),
            "config_setup_schema": await module_class.get_config_setup_format(llm_format=True),
            "cost_schema": await module_class.get_cost_format(llm_format=True),
        }
        assert {name: sent.get(name, {}) for name in expected} == {k: json.loads(v) for k, v in expected.items()}
        assert set(sent["secret_schema"]) == {"json_schema", "ui_schema"}
        assert {"llm_input", "search"} <= set(json.dumps(sent["cost_schema"]).replace('"', " ").split())

    @pytest.mark.parametrize(
        ("advertise", "announced"),
        [
            ({}, ("0.0.0.0", 50057)),  # ruff: ignore[hardcoded-bind-all-interfaces]
            ({"SERVER_CHANNEL_ADVERTISE_HOST": "module.internal"}, ("module.internal", 50057)),
            ({"SERVER_CHANNEL_ADVERTISE_PORT": "15084"}, ("0.0.0.0", 15084)),  # ruff: ignore[hardcoded-bind-all-interfaces]
            (
                {"SERVER_CHANNEL_ADVERTISE_HOST": "4.tcp.eu.ngrok.io", "SERVER_CHANNEL_ADVERTISE_PORT": "15084"},
                ("4.tcp.eu.ngrok.io", 15084),
            ),
        ],
        ids=["listening", "host_only", "port_only", "tunnel"],
    )
    async def test_announced_address_is_the_advertised_one_part_by_part(
        self,
        registry: _Registry,
        monkeypatch: pytest.MonkeyPatch,
        advertise: dict[str, str],
        announced: tuple[str, int],
    ) -> None:
        for name, value in advertise.items():
            monkeypatch.setenv(name, value)
        get_server_settings.cache_clear()

        await _Env.server(_Env.module_class(), registry)._init_and_register()

        assert (registry.requests[0].address, registry.requests[0].port) == announced

    async def test_module_without_a_version_registers_as_0_0_0(self, registry: _Registry) -> None:
        module_class = _Env.module_class(metadata={"module_id": "modules:from-metadata"})

        await _Env.server(module_class, registry)._init_and_register()

        assert registry.requests[0].version == "0.0.0"
        assert registry.requests[0].module_id == "modules:probe"

    async def test_metadata_module_id_is_used_when_the_environment_names_none(
        self, registry: _Registry, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("DIGITALKIN_MODULE_ID")
        get_module_settings.cache_clear()
        module_class = _Env.module_class(metadata={"module_id": "modules:from-metadata", "version": "2.0.0"})

        await _Env.server(module_class, registry)._init_and_register()

        assert (registry.requests[0].module_id, registry.requests[0].version) == ("modules:from-metadata", "2.0.0")


@pytest.mark.validation
class TestRegistrationGuards:
    """Startup fails with a message naming the fix, before or after the registry is contacted as documented."""

    async def test_no_client_config_fails_before_anything_else(self, registry: _Registry) -> None:
        with pytest.raises(RuntimeError, match=r"^client_config is required for registry registration$"):
            await _Env.server(_Env.module_class(BareModule), None)._init_and_register()

        assert registry.requests == []

    async def test_module_without_a_registry_type_never_reaches_the_registry(self, registry: _Registry) -> None:
        registry.health.set("", health_pb2.HealthCheckResponse.NOT_SERVING)
        server = _Env.server(_Env.module_class(BareModule, description="has a description"), registry)

        with pytest.raises(RuntimeError) as error:
            await server._init_and_register()

        assert str(error.value) == (
            "Module RegisteredBareModule declares no registry_type. "
            "Subclass ToolModule or ArchetypeModule, or set registry_type = RegistryModuleType.SERVICE."
        )
        assert server.registry is None
        assert registry.requests == []

    @pytest.mark.parametrize("outage", ["not_serving", "nothing_listening"])
    async def test_unreachable_registry_stops_startup_without_registering(
        self, registry: _Registry, outage: str
    ) -> None:
        server = _Env.server(_Env.module_class(), registry)
        if outage == "not_serving":
            registry.health.set("", health_pb2.HealthCheckResponse.NOT_SERVING)
        else:
            await registry.stop()

        with pytest.raises(RuntimeError, match=r"^Registry server is unreachable \(health check failed after 1s\)$"):
            await server._init_and_register()

        assert registry.requests == []

    async def test_module_without_an_id_is_refused_locally(
        self, registry: _Registry, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("DIGITALKIN_MODULE_ID")
        get_module_settings.cache_clear()

        with pytest.raises(RuntimeError, match="RegisteredProbeModule has no valid module_id"):
            await _Env.server(_Env.module_class(), registry)._init_and_register()

        assert registry.requests == []

    async def test_registry_refusal_fails_startup_naming_the_module(self, registry: _Registry) -> None:
        registry.refuse = ("NOT_FOUND", "module modules:probe does not exist")

        with pytest.raises(RuntimeError, match=r"^Registry registration failed for module_id=modules:probe$"):
            await _Env.server(_Env.module_class(), registry)._init_and_register()

        assert len(registry.requests) == 1

    @pytest.mark.security
    async def test_permission_denied_by_the_registry_is_not_reworded(self, registry: _Registry) -> None:
        registry.abort = grpc.StatusCode.PERMISSION_DENIED

        with pytest.raises(PermissionDeniedError, match="registry says no"):
            await _Env.server(_Env.module_class(), registry)._init_and_register()


@pytest.mark.unit
class TestServerConstruction:
    async def test_registry_config_is_written_on_the_served_class_only(self, registry: _Registry) -> None:
        """Spawned instances of the served module reach the registry; its parent class is left alone."""
        module_class = _Env.module_class()
        sibling = _Env.module_class()

        server = _Env.server(module_class, registry)

        assert module_class.services_config_params["registry"] == {"client_config": server.client_config}
        assert module_class.services_config_params["storage"] == {"config": {}}
        assert "registry" not in ProbeModule.services_config_params
        assert "registry" not in sibling.services_config_params

    @pytest.mark.parametrize(("mode", "configured"), [("local", False), ("remote", True)])
    async def test_omitted_client_config_comes_from_the_environment_in_remote_mode_only(
        self, registry: _Registry, monkeypatch: pytest.MonkeyPatch, mode: str, configured: bool
    ) -> None:
        monkeypatch.setenv("SERVICE_MODE", mode)
        monkeypatch.setenv("CLIENT_CHANNEL_HOST", "services.internal")
        monkeypatch.setenv("CLIENT_CHANNEL_PORT", "50199")
        for factory in (get_module_settings, get_client_settings):
            factory.cache_clear()
        EnvManager.reset()
        module_class = _Env.module_class()

        server = ModuleServer(module_class)

        assert EnvManager.services_mode() == ServicesMode(mode)
        if configured:
            assert server.client_config.address == "services.internal:50199"
            assert module_class.services_config_params["registry"] == {"client_config": server.client_config}
        else:
            assert server.client_config is None
            assert "registry" not in module_class.services_config_params
        EnvManager.reset()


class _Boot:
    """Serves the module on a free loopback port with Redis at a closed port; records job manager starts.

    ``reachable_redis`` stands in for a Redis that answers the gateway's start-up ping; nothing else of
    Redis is reached (the signal listener's subscription fails and is retried lazily, as in production).
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        monkeypatch.setenv("SERVER_CHANNEL_HOST", "127.0.0.1")
        monkeypatch.setenv("SERVER_CHANNEL_PORT", str(self.port))
        monkeypatch.setenv("DIGITALKIN_REDIS_URL", "redis://127.0.0.1:1/0")
        get_server_settings.cache_clear()
        get_redis_settings.cache_clear()
        monkeypatch.setattr(GrpcCommunication, "_shared_m2m_calls", None)
        self.monkeypatch = monkeypatch
        self.started: list[SingleJobManager] = []

        async def started(job_manager: SingleJobManager) -> None:  # ruff: ignore[unused-async]
            self.started.append(job_manager)

        monkeypatch.setattr(SingleJobManager, "start", started)

    def reachable_redis(self) -> None:
        async def answers(_client: RedisClient) -> bool:  # ruff: ignore[unused-async]
            return True

        self.monkeypatch.setattr(RedisClient, "verify", answers)


@pytest.fixture
def boot(registry: _Registry, monkeypatch: pytest.MonkeyPatch) -> _Boot:
    return _Boot(monkeypatch)


@pytest.mark.lifecycle
class TestStartup:
    async def test_start_runs_the_job_manager_and_the_gateway_then_registers_the_served_address(
        self, registry: _Registry, boot: _Boot
    ) -> None:
        boot.reachable_redis()
        server = _Env.server(_Env.module_class(), registry)

        await server.start_async()
        try:
            requests = list(registry.requests)
            started = list(boot.started)
            m2m = GrpcCommunication._shared_m2m_calls
        finally:
            await server.stop_async()

        assert [(r.module_id, r.address, r.port) for r in requests] == [("modules:probe", "127.0.0.1", boot.port)]
        assert started == [server.module_servicer.job_manager]
        assert m2m is server._gateway_servicer.m2m

    async def test_unreachable_redis_fails_the_start_before_the_module_is_registered(
        self, registry: _Registry, boot: _Boot, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The gateway cannot persist a stream without Redis: the server must not announce itself.

        The versions are told first: a start that fails must still say what was starting.
        """
        server = _Env.server(_Env.module_class(), registry)

        with caplog.at_level("INFO", logger="digitalkin"), pytest.raises(RedisUnreachableError):
            await server.start_async()
        await server.stop_async()

        assert registry.requests == []
        assert caplog.messages[0] == f"Module RegisteredProbeModule 1.2.3 starting with digitalkin {__version__}"

    async def test_cache_invalidation_broadcast_by_another_process_reaches_the_servicer_caches(
        self, registry: _Registry, boot: _Boot
    ) -> None:
        boot.reachable_redis()
        server = _Env.server(_Env.module_class(), None)
        await server.start_async()
        try:
            server.module_servicer.set_tool_cache("setups:broadcast", "tools")
            listener = SharedRedisListener.singleton_or_none()
            assert listener is not None
            signal = {
                "action": "invalidate_tools",
                "setup_id": "setups:broadcast",
                "origin": "another-process",
                "published_at_ns": time.time_ns(),
            }
            listener.dispatch_signal("_global_", signal, json.dumps(signal))
            for _ in range(10):
                await asyncio.sleep(0)
            cached = server.module_servicer.get_tool_cache("setups:broadcast")
        finally:
            await server.stop_async()

        assert cached is None

    async def test_remote_setup_client_talks_to_the_configured_services_backend(
        self, registry: _Registry, boot: _Boot, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SERVICE_MODE", "remote")
        get_module_settings.cache_clear()
        EnvManager.reset()
        boot.reachable_redis()
        server = _Env.server(_Env.module_class(), registry)
        await server.start_async()
        try:
            with pytest.raises(ServerError):
                await server.module_servicer.setup.get_setup({"setup_id": "setups:1"})
        finally:
            await server.stop_async()
            EnvManager.reset()

        assert registry.unserved.paths == ["/agentic_mesh_protocol.setup.v1.SetupService/GetSetup"]

    async def test_sync_mode_server_runs_the_whole_shutdown(
        self, registry: _Registry, boot: _Boot, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SERVER_CHANNEL_COMMUNICATION_MODE", "sync")
        get_server_settings.cache_clear()
        boot.reachable_redis()
        server = _Env.server(_Env.module_class(), None)
        await server.start_async()

        try:
            await server.stop_async(grace=0.1)
        finally:
            if server.server is not None:  # the shutdown stopped half-way: release what it left behind
                await server.module_servicer.job_manager.stop()
                await GrpcClientWrapper.close_all_cached_channels()

        assert server.server is None
