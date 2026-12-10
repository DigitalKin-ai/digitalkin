"""Real SDK pipeline used by the real-Redis, chaos and stability suites.

Everything that takes a decision is the production class: ``GatewayServicer``, ``RedisIdempotency``,
``ModuleRunner``, ``SingleJobManager`` → ``LocalTaskManager`` → ``TaskExecutor`` → ``TaskSession``,
``SharedRedisListener``, a ``BaseModule`` subclass with a ``TriggerHandler``, ``ProtoStreamReader``.
Only the two true outside boundaries are stood in for: the setup backend (``SetupBoundary``) and
the consumer the gateway dials back (``Consumer``, a gRPC server written from the protocol doc).
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import os
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import grpc
import grpc.aio
import pytest
from agentic_mesh_protocol.gateway.v1 import (
    gateway_dto_pb2,
    gateway_messages_pb2,
    gateway_service_pb2_grpc,
)
from google.protobuf import json_format, struct_pb2

from digitalkin.core.common.factories import ModuleFactory
from digitalkin.core.job_manager.single_job_manager import SingleJobManager
from digitalkin.core.task_manager.module_runner import ModuleRunner
from digitalkin.core.task_manager.redis.redis_client import RedisClient
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.module.ag_ui import AgUiOutput
from digitalkin.models.module.module_types import DataModel, DataTrigger
from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.module.tool_cache import ToolCache
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.redis import get_redis_settings
from digitalkin.models.settings.task_manager import get_task_manager_settings
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.cost import DefaultCost
from digitalkin.services.services_config import ServicesConfig
from digitalkin.services.setup.setup_strategy import SetupVersionData
from digitalkin.utils.package_discover import ModuleDiscoverer
from tests.mocks.models import MockSecretModel

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from digitalkin.models.module.module_context import ModuleContext

SETUP_ID = "setups:rt"
MISSION_ID = "missions:rt"


class Knobs:
    """Distinct TTLs, so a key armed from the wrong setting shows."""

    INITIAL: ClassVar[int] = 111
    FINAL: ClassVar[int] = 37
    IDEM: ClassVar[int] = 222

    @classmethod
    def distinct_ttls(cls, monkeypatch: Any) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL", str(cls.INITIAL))
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", str(cls.FINAL))
        monkeypatch.setenv("DIGITALKIN_REDIS_IDEM_TTL", str(cls.IDEM))
        cls.reload()

    @staticmethod
    def reload() -> None:
        """Drop the cached settings after an env change made once fixtures have already read them."""
        get_gateway_settings.cache_clear()
        get_redis_settings.cache_clear()
        get_module_settings.cache_clear()
        get_task_manager_settings.cache_clear()

    @staticmethod
    def armed(ttl: int, bound: int) -> bool:
        """True when ``ttl`` was just set to ``bound`` (a few seconds of test time allowed)."""
        return bound - 5 < ttl <= bound


class RealRedis:
    """The real test Redis for suites outside ``tests/integration/redis`` (same rules as its fixture)."""

    @staticmethod
    @contextlib.asynccontextmanager
    async def client(monkeypatch: Any, *, pool_size: int = 40) -> AsyncGenerator[RedisClient, None]:
        """A connected client on a flushed database; skips (or fails under ``DIGITALKIN_REQUIRE_REDIS``) without Redis."""  # ruff: ignore[docstring-missing-yields]
        url = os.environ.get("DIGITALKIN_REDIS_URL", "redis://localhost:6399/0")
        monkeypatch.setenv("DIGITALKIN_REDIS_POOL_SIZE", str(pool_size))
        monkeypatch.setenv("DIGITALKIN_REDIS_HEALTH_CHECK_TIMEOUT", "3.0")
        Knobs.reload()
        client = RedisClient(url)
        if not await client.verify():
            await client.close()
            message = f"Redis not reachable at {url} (docker compose up -d tests-redis, or set DIGITALKIN_REDIS_URL)"
            if os.environ.get("DIGITALKIN_REQUIRE_REDIS"):
                pytest.fail(message)
            pytest.skip(message)
        await client._client.flushdb()
        try:
            yield client
        finally:
            await client._client.flushdb()
            await client.close()


class RtGate:
    """Events the test and the running module handshake on (reset per test by ``reset``)."""

    held: ClassVar[asyncio.Event]
    release: ClassVar[asyncio.Event]
    cleanup_entered: ClassVar[asyncio.Event]
    cleanup_release: ClassVar[asyncio.Event]
    block_cleanup: ClassVar[bool] = False

    @classmethod
    def reset(cls) -> None:
        cls.held = asyncio.Event()
        cls.release = asyncio.Event()
        cls.cleanup_entered = asyncio.Event()
        cls.cleanup_release = asyncio.Event()
        cls.block_cleanup = False


class RtSetup(SetupModel):
    config: str = "default"
    agui: bool = False


class RtInput(DataTrigger):
    """Emit ``count`` chunks, then ``burst`` concurrent ones, optionally hold or fail, then ``tail`` chunks."""

    protocol: Literal["rt_emit"] = "rt_emit"
    count: int = 0
    hold: bool = False
    fail: str = ""
    tail: int = 0
    gap_s: float = 0.0
    pad: int = 0
    burst: int = 0


class RtInputModel(DataModel[RtInput]):
    pass


class RtChunk(DataTrigger):
    protocol: Literal["rt_chunk"] = "rt_chunk"
    index: int
    pad: str = ""


class RtOutputModel(DataModel[RtChunk]):
    pass


class RtEmitTrigger(TriggerHandler):
    """The module's only domain trigger."""

    protocol = "rt_emit"
    description: ClassVar[str] = "emit numbered chunks"
    input_format = RtInput
    output_format = RtChunk

    async def handle(self, input_data: RtInput, setup_data: Any, context: ModuleContext) -> None:
        for index in range(input_data.count):
            await context.callbacks.send_message(RtOutputModel(root=RtChunk(index=index, pad="x" * input_data.pad)))
            if input_data.gap_s:
                await asyncio.sleep(input_data.gap_s)
        if input_data.burst:
            # Outputs sent concurrently, as a handler fanning out sub-steps does.
            await asyncio.gather(*[
                context.callbacks.send_message(RtOutputModel(root=RtChunk(index=1000 + index)))
                for index in range(input_data.burst)
            ])
        if input_data.hold:
            RtGate.held.set()
            await RtGate.release.wait()
        if input_data.fail:
            raise RuntimeError(input_data.fail)
        for index in range(input_data.count, input_data.count + input_data.tail):
            await context.callbacks.send_message(RtOutputModel(root=RtChunk(index=index)))


class RtModule(BaseModule[RtInputModel, RtOutputModel, RtSetup, MockSecretModel]):
    """A real module: LOCAL services config, one domain trigger plus the built-in ones."""

    name = "RtModule"
    description = "Real-Redis pipeline module"
    input_format = RtInputModel
    output_format = RtOutputModel
    setup_format = RtSetup
    secret_format = MockSecretModel
    services_config_strategies: ClassVar[dict[str, Any]] = {}
    services_config_params: ClassVar[dict[str, Any]] = {}
    services_config: Any = ServicesConfig(mode=ServicesMode.LOCAL)
    # An importable package holding no ``*_trigger.py``: the handlers are registered by hand below.
    triggers_discoverer = ModuleDiscoverer(packages=["tests.mocks"])
    _registered: ClassVar[bool] = False

    def _init_strategies(self, mission_id: str, setup_id: str, setup_version_id: str) -> dict:
        """No service is under test here: skip the per-service construction."""
        # Cost is the one service the job manager and stop() reach on every task (outbox, flush).
        return {
            **dict.fromkeys(self.services_config.valid_strategy_names()),
            "cost": DefaultCost(mission_id, setup_id, setup_version_id, {}),
        }

    async def initialize(self, context: ModuleContext, setup_data: RtSetup) -> None:
        """Open an AG-UI run when the setup asks for one."""
        if setup_data.agui:
            context.agui_run = AgUiRunState()

    async def cleanup(self) -> None:
        """Park in cleanup when a test asks for it (cancel-during-stop)."""
        if RtGate.block_cleanup:
            RtGate.cleanup_entered.set()
            await RtGate.cleanup_release.wait()

    @classmethod
    def ensure_registered(cls) -> None:
        """Register the triggers once: the discoverer's handler table is process-wide and append-only."""
        if not cls._registered:
            cls.discover()
            cls.register(RtEmitTrigger)
            cls._registered = True


class RtAgUiModule(RtModule):
    """The same module declaring AG-UI output, as every AG-UI archetype does."""

    name = "RtAgUiModule"
    output_format = AgUiOutput  # type: ignore[assignment]


class SetupBoundary:
    """The setup backend as ``ModuleRunner`` sees it through the servicer (outside boundary)."""

    def __init__(
        self, job_manager: SingleJobManager, content: dict[str, Any] | None = None, module_class: type = RtModule
    ) -> None:
        self.module_class = module_class
        self.job_manager = job_manager
        self.setup = None
        self.content = content or {}
        self.resolved: list[tuple[str, str]] = []

    async def resolve_setup(self, setup_id: str, mission_id: str) -> SetupVersionData:
        self.resolved.append((setup_id, mission_id))
        return SetupVersionData(
            id="setup_versions:rt",
            setup_id=setup_id,
            version="1",
            content=self.content,
            creation_date=dt.datetime.now(dt.timezone.utc),
        )

    @staticmethod
    def get_tool_cache(setup_id: str) -> ToolCache:  # ruff: ignore[unused-static-method-argument]
        return ToolCache()

    def invalidate_setup_cache(self) -> None:
        """Nothing cached."""


class RpcContext:
    """The slice of ``grpc.aio.ServicerContext`` the gateway reads: the invocation metadata."""

    def __init__(self, metadata: list[tuple[str, str]] | None = None) -> None:
        self._metadata = metadata or []

    def invocation_metadata(self) -> list[tuple[str, str]]:
        return self._metadata


class Consumer(gateway_service_pb2_grpc.GatewayServiceServicer):
    """A dial-back consumer written from ``docs/gateway_protocol.md`` (a real gRPC server).

    Answers ``stream.init`` with its query and ``stream.resume`` with its cursor (highest seq
    seen), records every pushed frame, and can die mid-stream once (``cut_after`` frames).
    ``silent`` closes the BiDi without ever replying; ``pause_after`` stops reading after that many
    frames until ``go_on`` is set (a slow reader: gRPC flow control then stalls the gateway).
    """

    def __init__(
        self,
        query: dict[str, Any],
        *,
        cut_after: int | None = None,
        silent: bool = False,
        pause_after: int | None = None,
    ) -> None:
        self.query = query
        self.cut_after = cut_after
        self.silent = silent
        self.pause_after = pause_after
        self.go_on = asyncio.Event()
        self.handshakes: list[str] = []
        self.frames: list[tuple[int, str, dict[str, Any]]] = []
        self.done = asyncio.Event()
        self.port = 0
        self._server: grpc.aio.Server | None = None

    @property
    def address(self) -> str:
        return f"127.0.0.1:{self.port}"

    @property
    def cursor(self) -> int:
        return max((seq for seq, _, _ in self.frames), default=0)

    async def start(self) -> None:
        self._server = grpc.aio.server()
        gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(self, self._server)
        self.port = self._server.add_insecure_port("127.0.0.1:0")
        await self._server.start()

    async def stop(self) -> None:
        if self._server is not None:
            await self._server.stop(grace=0.1)

    async def Stream(self, request_iterator: Any, context: grpc.aio.ServicerContext) -> Any:
        first = await anext(request_iterator)
        handshake = Wire.protocol(json_format.MessageToDict(first.data))
        self.handshakes.append(handshake)
        if self.silent:
            return
        if handshake == "stream.resume":
            yield gateway_messages_pb2.StreamResponse(seq=self.cursor, task_id=first.task_id)
        else:
            query = struct_pb2.Struct()
            query.update(self.query)
            yield gateway_messages_pb2.StreamResponse(seq=0, task_id=first.task_id, data=query)
        async for msg in request_iterator:
            data = json_format.MessageToDict(msg.data)
            self.frames.append((msg.from_seq, Wire.protocol(data), data))
            if self.cut_after is not None and len(self.frames) >= self.cut_after:
                self.cut_after = None
                await context.abort(grpc.StatusCode.UNAVAILABLE, "consumer died mid-stream")
            if Wire.protocol(data) == "stream.end":
                self.done.set()
                return
            if self.pause_after is not None and len(self.frames) == self.pause_after:
                await self.go_on.wait()

    async def wait_frames(self, count: int, timeout: float = 5.0) -> None:
        """Wait until at least ``count`` frames were pushed."""

        async def _poll() -> None:
            while len(self.frames) < count:  # ruff: ignore[async-busy-wait]
                await asyncio.sleep(0.01)

        await asyncio.wait_for(_poll(), timeout)

    def protocols(self) -> list[str]:
        return [protocol for _, protocol, _ in self.frames]

    def indexes(self) -> list[int]:
        """``index`` of every domain chunk received, in arrival order."""
        return [int(data["root"]["index"]) for _, protocol, data in self.frames if protocol == "rt_chunk"]

    @classmethod
    @contextlib.asynccontextmanager
    async def serving(cls, query: dict[str, Any], **options: Any) -> AsyncGenerator[Consumer, None]:
        consumer = cls(query, **options)
        await consumer.start()
        try:
            yield consumer
        finally:
            await consumer.stop()

    def seqs(self) -> list[int]:
        return [seq for seq, _, _ in self.frames]


class Wire:
    """Decoders for what the SDK stores in Redis and pushes on the wire."""

    @staticmethod
    def protocol(data: dict[str, Any]) -> str:
        """Protocol of a frame: sentinels and domain outputs live under ``root``; a module failure frame has none."""
        root = data.get("root")
        if isinstance(root, dict):
            return str(root.get("protocol", ""))
        return str(data.get("code", ""))

    @staticmethod
    def struct(payload: dict[str, Any]) -> bytes:
        s = struct_pb2.Struct()
        s.update(payload)
        return s.SerializeToString()

    @staticmethod
    async def entries(redis_client: RedisClient, task_id: str) -> list[tuple[str | None, str, dict[str, Any]]]:
        """Every entry of ``task:{id}:stream`` in order as ``(stored seq or None, protocol, data)``; EOS is ``<eos>``."""
        out: list[tuple[str | None, str, dict[str, Any]]] = []
        for _, fields in await redis_client._client.xrange(f"task:{task_id}:stream"):
            seq = fields[b"seq"].decode() if b"seq" in fields else None
            if fields.get(b"eos") == b"true":
                out.append((seq, "<eos>", {}))
                continue
            data = json_format.MessageToDict(struct_pb2.Struct.FromString(fields[b"pb"]))
            out.append((seq, Wire.protocol(data), data))
        return out

    @staticmethod
    async def ttls(redis_client: RedisClient) -> dict[str, int]:
        """``{key: TTL seconds}`` for every key of the database (-1 = no expiry)."""
        found: dict[str, int] = {}
        async for raw in redis_client._client.scan_iter(match="*", count=1000):
            found[raw.decode()] = await redis_client._client.ttl(raw)
        return found

    @staticmethod
    async def seed(redis_client: RedisClient, task_id: str, chunks: int, *, eos: bool = True) -> None:
        """Write what a finished task leaves: ``stream.start`` (seq 0), ``chunks`` outputs (seq 1..n), EOS."""
        key = f"task:{task_id}:stream"
        await redis_client.xadd(key, {"pb": Wire.struct({"root": {"protocol": "stream.start"}}), "seq": "0"})
        for seq in range(1, chunks + 1):
            payload = {"root": {"protocol": "rt_chunk", "index": seq - 1}}
            await redis_client.xadd(key, {"pb": Wire.struct(payload), "seq": str(seq)})
        if eos:
            await redis_client.xadd(key, {"eos": b"true"})


class SdkStack:
    """One module process: gateway + runner + job manager + module, on the given Redis."""

    def __init__(
        self,
        redis_client: RedisClient,
        *,
        with_runner: bool = True,
        cache_handler: Any = None,
        module_class: type[RtModule] = RtModule,
    ) -> None:
        RtModule.ensure_registered()
        self.redis = redis_client
        self.job_manager: SingleJobManager = SingleJobManager(module_class, ServicesMode.LOCAL, redis_client)
        self.setup = SetupBoundary(self.job_manager, module_class=module_class)
        self.runner = ModuleRunner(redis_client=redis_client, servicer=self.setup)  # type: ignore[arg-type]
        self.gateway = GatewayServicer(
            redis_client=redis_client,
            cache_handler=cache_handler,
            client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
            module_runner=self.runner if with_runner else None,
        )
        self._stopped = False

    async def start(self) -> None:
        await self.gateway.start()

    async def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        await self.gateway.stop()
        await self.job_manager.stop()

    @staticmethod
    async def _isolated(coro: Any) -> Any:
        """Run one RPC in its own task, as gRPC does: the handler's context binding stays in it."""
        return await asyncio.create_task(coro)

    async def start_stream(
        self, task_id: str, address: str, *, mission_id: str = MISSION_ID, setup_id: str = SETUP_ID
    ) -> Any:
        request = gateway_dto_pb2.StartStreamRequest(task_id=task_id, setup_id=setup_id, mission_id=mission_id)
        return await self._isolated(self.gateway.StartStream(request, RpcContext([("x-client-address", address)])))

    async def cancel(self, task_id: str, *, mission_id: str = "") -> Any:
        """``SendSignal(cancel)`` as the interceptor would deliver it: ``x-mission-id`` bound for the call."""

        async def _call() -> Any:
            RequestContext.bind(mission_id=mission_id)
            request = gateway_dto_pb2.SendSignalRequest(cancel=gateway_messages_pb2.CancelSignal(task_id=task_id))
            return await self.gateway.SendSignal(request, RpcContext())

        return await self._isolated(_call())

    async def invalidate(self, scope: int, *, setup_id: str = "") -> Any:
        """``SendSignal(invalidate)`` with ``x-setup-id`` bound for the call."""

        async def _call() -> Any:
            RequestContext.bind(setup_id=setup_id)
            request = gateway_dto_pb2.SendSignalRequest(invalidate=gateway_messages_pb2.InvalidateSignal(scope=scope))
            return await self.gateway.SendSignal(request, RpcContext())

        return await self._isolated(_call())

    async def pull(self, task_id: str, from_seq: int = 0) -> list[tuple[int, str, dict[str, Any]]]:
        """Client-initiated ``Stream``: one first request, every response as ``(seq, protocol, data)``."""

        async def _requests() -> Any:  # ruff: ignore[unused-async]
            yield gateway_messages_pb2.StreamRequest(task_id=task_id, from_seq=from_seq)

        out: list[tuple[int, str, dict[str, Any]]] = []
        async for resp in self.gateway.Stream(_requests(), RpcContext()):
            data = json_format.MessageToDict(resp.data)
            out.append((resp.seq, Wire.protocol(data), data))
        return out

    async def wait_idle(self, task_id: str, timeout: float = 5.0) -> None:
        """Wait until the task's slot is released and its dial-back session is torn down."""

        async def _poll() -> None:
            while (  # ruff: ignore[async-busy-wait]
                task_id in self.job_manager.tasks_sessions
                or task_id in self.job_manager.tasks
                or self.gateway._registry.get(task_id) is not None
            ):
                await asyncio.sleep(0.02)

        await asyncio.wait_for(_poll(), timeout)

    @staticmethod
    def session(task_id: str) -> TaskSession:
        """A real ``TaskSession`` around a real module instance, for driving the listener directly."""
        RtModule.ensure_registered()
        module = ModuleFactory.create_module_instance(RtModule, task_id, MISSION_ID, SETUP_ID, "setup_versions:rt")
        return TaskSession(task_id, MISSION_ID, module)

    @staticmethod
    def reset_singletons() -> None:
        SharedRedisListener._instances.clear()
        CircuitBreaker._instances.clear()

    @classmethod
    @contextlib.asynccontextmanager
    async def running(
        cls,
        redis_client: RedisClient,
        *,
        with_runner: bool = True,
        cache_handler: Any = None,
        module_class: type[RtModule] = RtModule,
    ) -> AsyncGenerator[SdkStack, None]:
        """A started stack; process-wide singletons and the module gates are reset around it."""  # ruff: ignore[docstring-missing-yields]
        cls.reset_singletons()
        RtGate.reset()
        stack = cls(redis_client, with_runner=with_runner, cache_handler=cache_handler, module_class=module_class)
        await stack.start()
        try:
            yield stack
        finally:
            RtGate.release.set()
            RtGate.cleanup_release.set()
            try:
                await stack.stop()
            finally:
                cls.reset_singletons()

    async def run_to_end(self, task_id: str, consumer: Consumer, *, mission_id: str = MISSION_ID) -> None:
        """Start ``task_id`` towards ``consumer`` and wait for ``stream.end`` and the release of every slot."""
        resp = await self.start_stream(task_id, consumer.address, mission_id=mission_id)
        assert resp.accepted is True
        await asyncio.wait_for(consumer.done.wait(), 10)
        await self.wait_idle(task_id)
