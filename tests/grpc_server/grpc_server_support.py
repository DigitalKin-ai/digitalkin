"""Shared real-gRPC helpers for the grpc_server tests (not a test module).

``ProbeServer`` runs a real ``grpc.aio`` server whose methods are plain coroutines, so a test
drives the SDK client code against real status codes, real metadata and real serialization.
"""

from __future__ import annotations

import asyncio
import json
import sys
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import grpc
import grpc.aio
from agentic_mesh_protocol.module.v1 import module_service_pb2_grpc
from google.protobuf import struct_pb2
from pydantic import BaseModel, Field

from digitalkin.grpc_servers.interceptors.request_ids import RequestIdServerInterceptor
from digitalkin.grpc_servers.interceptors.validation import ValidationServerInterceptor
from digitalkin.grpc_servers.module_servicer import ModuleServicer
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.module.module_types import DataModel, DataTrigger
from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.redis import get_redis_settings
from digitalkin.models.settings.utils.channel import ControlFlow, GrpcCompression, SecurityMode
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.tool_module import ToolModule
from digitalkin.services.cost.cost_strategy import CostConfig
from digitalkin.utils.env_manager import EnvManager
from digitalkin.utils.package_discover import ModuleDiscoverer

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from typing import Self

    from digitalkin.models.module.module_context import ModuleContext


class ProbeServer(grpc.GenericRpcHandler):
    """Real ``grpc.aio`` server exposing ``/probe.Svc/<name>`` methods (Struct in, Struct out).

    The kind of each method is read from its name prefix: ``Stream*`` is unary-stream,
    ``Upload*`` is stream-unary, ``Chat*`` is stream-stream, anything else unary-unary.
    """

    def __init__(self, behaviors: dict[str, Callable[..., Any]], interceptors: Sequence[Any] = ()) -> None:
        self.calls: list[str] = []
        self.port = 0
        self._handlers = {}
        for name, behavior in behaviors.items():
            factory = grpc.unary_unary_rpc_method_handler
            if name.startswith("Stream"):
                factory = grpc.unary_stream_rpc_method_handler
            elif name.startswith("Upload"):
                factory = grpc.stream_unary_rpc_method_handler
            elif name.startswith("Chat"):
                factory = grpc.stream_stream_rpc_method_handler
            self._handlers[f"/probe.Svc/{name}"] = factory(
                behavior,
                request_deserializer=struct_pb2.Struct.FromString,
                response_serializer=struct_pb2.Struct.SerializeToString,
            )
        self.server = grpc.aio.server(interceptors=list(interceptors))
        self.server.add_generic_rpc_handlers((self,))

    def service(self, handler_call_details: grpc.HandlerCallDetails) -> Any:
        self.calls.append(handler_call_details.method.rsplit("/", 1)[-1])
        return self._handlers.get(handler_call_details.method)

    async def __aenter__(self) -> Self:
        """Bind a free loopback port and start serving."""
        self.port = self.server.add_insecure_port("127.0.0.1:0")
        await self.server.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Stop the server at once."""
        await self.server.stop(None)

    @staticmethod
    def struct(data: dict[str, Any]) -> struct_pb2.Struct:
        message = struct_pb2.Struct()
        message.update(data)
        return message

    @staticmethod
    def config(port: int) -> ClientConfig:
        return ClientConfig(
            host="127.0.0.1",
            port=port,
            mode=ControlFlow.ASYNC,
            security=SecurityMode.INSECURE,
            compression=GrpcCompression.NONE,
        )


class ProbeStub:
    """Client stub for ``ProbeServer``: one multicallable attribute per method name."""

    def __init__(self, channel: grpc.aio.Channel, names: Sequence[str]) -> None:
        for name in names:
            factory = channel.unary_unary
            if name.startswith("Stream"):
                factory = channel.unary_stream
            elif name.startswith("Upload"):
                factory = channel.stream_unary
            elif name.startswith("Chat"):
                factory = channel.stream_stream
            self.__dict__[name] = factory(
                f"/probe.Svc/{name}",
                request_serializer=struct_pb2.Struct.SerializeToString,
                response_deserializer=struct_pb2.Struct.FromString,
            )


class ProbeClient(GrpcClientWrapper):
    """A real ``GrpcClientWrapper`` (SDK channel, SDK interceptors) pointed at a ``ProbeServer``."""

    service_name: ClassVar[str] = "ProbeService"

    def __init__(self, port: int, names: Sequence[str]) -> None:
        self.port = port
        self.stub = ProbeStub(self._init_channel(ProbeServer.config(port)), names)


class ProbeTrigger(DataTrigger):
    protocol: Literal["probe"] = "probe"
    display_name: ClassVar[str] = "Probe"
    text: str = ""


class ProbeInput(DataModel[ProbeTrigger]):
    pass


class ProbeOutput(DataModel[ProbeTrigger]):
    pass


class ProbeSetup(SetupModel):
    """``model_name`` is config-only, ``seen_user`` runtime-only, the rest are in both forms."""

    model_name: str = Field(default="base", json_schema_extra={"config": True})
    temperature: float = 0.5
    max_tokens: int = 1024
    seen_user: str = Field(default="", json_schema_extra={"ui:widget": "hidden"})


class ProbeSecret(BaseModel):
    api_key: str = ""


class ProbeModule(ToolModule[ProbeInput, ProbeOutput, ProbeSetup, ProbeSecret]):
    """A real tool module on LOCAL services whose config setup is steered by ``model_name``.

    ``explode`` raises, ``leak`` raises an error whose text carries credentials (a URL query key and a
    bearer token, as an HTTP library error does), ``hang`` never answers; any other value doubles
    ``max_tokens`` and copies the caller's ``x-user`` request header into ``seen_user``.
    """

    name = "ProbeModule"
    description = "Module served by the grpc_server tests."
    input_format = ProbeInput
    output_format = ProbeOutput
    setup_format = ProbeSetup
    secret_format = ProbeSecret
    metadata: ClassVar[dict[str, Any]] = {"version": "1.2.3"}
    triggers_discoverer = ModuleDiscoverer(packages=["tests.mocks"])
    services_config_strategies: ClassVar[dict[str, Any]] = {}
    services_config_params: ClassVar[dict[str, Any]] = {"storage": {"config": {}}, "cost": {"config": {}}}

    async def initialize(self, context: ModuleContext, setup_data: Any) -> None:
        pass

    async def cleanup(self) -> None:
        pass

    async def run_config_setup(self, context: ModuleContext, config_setup_data: Any) -> Any:
        if config_setup_data.model_name == "explode":
            msg = "tool unreachable"
            raise RuntimeError(msg)
        if config_setup_data.model_name == "leak":
            msg = (
                "Client error '401' for url 'https://api.example.com/v1/models?api_key=sk-live-4242' "
                "(sent Authorization: Bearer tok-9f8e7d)"
            )
            raise RuntimeError(msg)
        if config_setup_data.model_name == "hang":
            await asyncio.sleep(3600)
        return config_setup_data.model_copy(
            update={
                "max_tokens": config_setup_data.max_tokens * 2,
                "seen_user": (context.request_metadata or {}).get("x-user", ""),
            }
        )


class CodeSetup(SetupModel):
    """A setup with a field named ``code``, e.g. a coupon or a language snippet."""

    code: str = ""
    label: str = "x"


class CodeFieldModule(ProbeModule):
    name = "CodeFieldModule"
    setup_format = CodeSetup

    async def run_config_setup(self, context: ModuleContext, config_setup_data: Any) -> Any:
        return config_setup_data


class CostedModule(ProbeModule):
    """Declares one real ``CostConfig``."""

    name = "CostedModule"
    services_config_params: ClassVar[dict[str, Any]] = {
        "storage": {"config": {}},
        "cost": {
            "config": {
                "llm_input": CostConfig(
                    cost_name="llm_input", cost_type="TOKEN_INPUT", description="prompt tokens", unit="token", rate=0.25
                ),
                "search": CostConfig(cost_name="search", cost_type="API_CALL", unit="call", rate=2**53 + 2),
            }
        },
    }


class BareModule(BaseModule[Any, Any, Any, Any]):
    """Declares no format at all: every schema RPC with an UNIMPLEMENTED path takes it."""

    name = "BareModule"
    description = "No formats."
    input_format = None
    output_format = None
    setup_format = None
    secret_format = None
    metadata: ClassVar[dict[str, Any]] = {}
    triggers_discoverer = ModuleDiscoverer(packages=["tests.mocks"])
    services_config_strategies: ClassVar[dict[str, Any]] = {}
    services_config_params: ClassVar[dict[str, Any]] = {}

    async def initialize(self, context: ModuleContext, setup_data: Any) -> None:
        pass

    async def cleanup(self) -> None:
        pass


class RecordingRedis:
    """The servicer's Redis boundary: records ``publish`` calls, optionally refusing them."""

    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any]]] = []
        self.fail = False
        self.closed = 0

    async def publish(self, channel: str, payload: str) -> None:
        if self.fail:
            msg = "redis down"
            raise ConnectionError(msg)
        self.published.append((channel, json.loads(payload)))

    async def close(self) -> None:
        self.closed += 1


class ServedModule:
    """A real ``ModuleServicer`` for ``module_class`` behind a real ``grpc.aio`` server.

    The server carries the interceptors ``ModuleServer`` installs (request IDs, then validation),
    the servicer is built by its own ``__init__`` in LOCAL mode, and only Redis is replaced.
    """

    def __init__(self, module_class: type[BaseModule], monkeypatch: Any) -> None:
        monkeypatch.setattr(sys, "argv", ["module"])
        monkeypatch.setenv("SERVICE_MODE", "local")
        monkeypatch.setenv("DIGITALKIN_REDIS_URL", "redis://127.0.0.1:1/0")
        monkeypatch.setenv("DIGITALKIN_MODULE_ID", "modules:probe")
        get_module_settings.cache_clear()
        get_redis_settings.cache_clear()
        EnvManager.reset()
        self.servicer = ModuleServicer(module_class)
        self.redis = RecordingRedis()
        self.servicer._redis_client = self.redis
        self._server = grpc.aio.server(interceptors=[RequestIdServerInterceptor(), ValidationServerInterceptor()])
        module_service_pb2_grpc.add_ModuleServiceServicer_to_server(self.servicer, self._server)
        self._channel: grpc.aio.Channel | None = None
        self.stub: Any = None

    async def __aenter__(self) -> Self:
        """Start the server and open the stub's channel."""
        port = self._server.add_insecure_port("127.0.0.1:0")
        await self._server.start()
        self._channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
        self.stub = module_service_pb2_grpc.ModuleServiceStub(self._channel)
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Close the channel, stop the server, drop the filtered setup models."""
        if self._channel is not None:
            await self._channel.close()
        await self._server.stop(None)
        SetupModel.clear_clean_model_cache()
