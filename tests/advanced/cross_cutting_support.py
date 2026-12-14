"""Shared machinery of the cross-cutting suites (``tests/advanced`` and ``tests/performances``).

Only the true outside boundaries are faked: the remote gRPC peer (a real ``grpc.aio`` server that answers from a
script), the Redis pub/sub connection (:class:`SignalBus`) and the clock of the circuit breaker
(:class:`ManualClock`). Everything that decides something is the production object: ``GrpcClientWrapper`` on a
real channel with its interceptors, ``SharedRedisListener``, ``SingleJobManager``, ``LocalTaskManager``,
``TaskExecutor``, ``TaskSession`` and a real ``BaseModule`` subclass running a real ``TriggerHandler``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import types
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import grpc
from google.protobuf import json_format, struct_pb2
from pydantic import BaseModel

from digitalkin.core.job_manager.single_job_manager import SingleJobManager
from digitalkin.core.resilience.bulkhead import Bulkhead
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.utils import circuit_breaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.module.module_types import DataModel, DataTrigger, SetupModel
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.redis import get_redis_settings
from digitalkin.models.settings.resilience import get_bulkhead_settings
from digitalkin.models.settings.task_manager import get_job_manager_settings, get_task_manager_settings
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.cost import DefaultCost
from digitalkin.utils.package_discover import ModuleDiscoverer

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

    import pytest

    from digitalkin.core.task_manager.task_session import TaskSession
    from digitalkin.models.module.module_context import ModuleContext


class Settings:
    """Environment of one test: set variables, then drop every cached settings object that could hide them."""

    @staticmethod
    def apply(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        for factory in (
            get_bulkhead_settings,
            get_client_settings,
            get_gateway_settings,
            get_job_manager_settings,
            get_redis_settings,
            get_task_manager_settings,
        ):
            factory.cache_clear()


class Waiter:
    """Bounded wait on a condition that other tasks make true."""

    @staticmethod
    async def until(condition: Callable[[], bool], *, timeout: float = 5.0, what: str = "condition") -> None:
        deadline = time.monotonic() + timeout
        while not condition():
            if time.monotonic() > deadline:
                msg = f"timed out after {timeout}s waiting for {what}"
                raise AssertionError(msg)
            await asyncio.sleep(0.001)


class ManualClock:
    """Clock of the circuit breaker, moved by the test instead of by the wall."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, start: float = 1000.0) -> None:
        self.now = start
        monkeypatch.setattr(circuit_breaker, "time", types.SimpleNamespace(monotonic=self.monotonic))

    def monotonic(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FaultServer:
    """A real ``grpc.aio`` peer with one unary RPC that answers each request from its own script.

    ``outcomes[request]`` is consumed one entry per arrival: ``bytes`` is the reply, a ``grpc.StatusCode`` aborts
    the call with that status, a ``float`` is a reply delayed by that many seconds. A request without script
    (or with an exhausted one) is answered ``b"reply:" + request``. ``gates[request]`` holds every arrival of
    that request until the event is set, so a test decides the order in which in-flight calls complete.
    """

    def __init__(self) -> None:
        self.outcomes: dict[bytes, list[bytes | grpc.StatusCode | float]] = {}
        self.gates: dict[bytes, asyncio.Event] = {}
        self.hits: list[tuple[bytes, dict[str, str], float]] = []
        self.in_flight = 0
        self.peak_in_flight = 0
        self.client = _FaultClient()
        self._server = grpc.aio.server()
        self._server.add_generic_rpc_handlers((
            grpc.method_handlers_generic_handler(
                "fault.Injected", {"Call": grpc.unary_unary_rpc_method_handler(self._handle)}
            ),
        ))

    async def _handle(self, request: bytes, context: grpc.aio.ServicerContext) -> bytes:
        self.hits.append((request, {str(k): str(v) for k, v in context.invocation_metadata()}, time.monotonic()))
        self.in_flight += 1
        self.peak_in_flight = max(self.peak_in_flight, self.in_flight)
        try:
            gate = self.gates.get(request)
            if gate is not None:
                await gate.wait()
            script = self.outcomes.get(request)
            outcome: bytes | grpc.StatusCode | float = script.pop(0) if script else b"reply:" + request
            if isinstance(outcome, float):
                await asyncio.sleep(outcome)
                outcome = b"reply:" + request
            if isinstance(outcome, grpc.StatusCode):
                await context.abort(outcome, f"injected {outcome.name}")
            return outcome  # type: ignore[return-value]
        finally:
            self.in_flight -= 1

    def hits_for(self, request: bytes) -> int:
        return sum(1 for seen, _, _ in self.hits if seen == request)

    async def call(
        self,
        request: bytes,
        *,
        timeout: float | None = None,
        metadata: tuple[tuple[str, str], ...] | None = None,
    ) -> Any:
        """One ``exec_grpc_query`` of the production client against this peer.

        Returns:
            The peer's reply.
        """
        return await self.client.exec_grpc_query("Call", request, timeout=timeout, metadata=metadata)

    @classmethod
    @contextlib.asynccontextmanager
    async def open(cls, monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> AsyncGenerator[FaultServer, None]:
        """Start the peer and dial it with the production client wrapper.

        Yields:
            The running peer; ``client`` is a ``GrpcClientWrapper`` on a real channel to it.
        """
        Settings.apply(monkeypatch, env)
        await GrpcClientWrapper.close_all_cached_channels()
        Bulkhead.clear_all()
        fault = cls()
        port = fault._server.add_insecure_port("127.0.0.1:0")
        await fault._server.start()
        channel = fault.client._init_channel(ClientConfig(host="127.0.0.1", port=port))
        fault.client.stub = types.SimpleNamespace(Call=channel.unary_unary("/fault.Injected/Call"))
        try:
            yield fault
        finally:
            for gate in fault.gates.values():
                gate.set()
            await GrpcClientWrapper.close_all_cached_channels()
            Bulkhead.clear_all()
            await fault._server.stop(0)


class _FaultClient(GrpcClientWrapper):
    service_name = "FaultInjectedService"


class _Subscription:
    """One Redis pub/sub connection as ``redis.asyncio`` exposes it to ``SharedRedisListener``."""

    def __init__(self, bus: SignalBus) -> None:
        self._bus = bus
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.patterns: list[str] = []
        self.closed = False
        self.delivered = 0
        self.handled = 0
        self._handed_out = 0
        self.failures: list[Exception] = []

    async def psubscribe(self, pattern: str) -> None:
        self._bus.psubscribe_calls += 1
        await asyncio.sleep(0)
        if self._bus.refuse_subscribe is not None:
            raise self._bus.refuse_subscribe
        self.patterns.append(pattern)

    async def punsubscribe(self, pattern: str) -> None:
        self.patterns.remove(pattern)

    async def aclose(self) -> None:
        self.closed = True

    def push(self, message: dict[str, Any]) -> None:
        self.delivered += 1
        self._queue.put_nowait(message)

    async def get_message(self, *, ignore_subscribe_messages: bool = False, timeout: float = 0.0) -> dict | None:
        # The listener dispatches a message synchronously, then comes back here: everything handed out
        # before this call has been handled.
        assert ignore_subscribe_messages
        self.handled = self._handed_out
        if self.failures:
            raise self.failures.pop(0)
        try:
            message = await asyncio.wait_for(self._queue.get(), timeout)
        except asyncio.TimeoutError:
            return None
        self._handed_out += 1
        return message


class SignalBus:
    """The Redis boundary of the signal path: ``PUBLISH`` fans out to every live ``PSUBSCRIBE signal_ch:*``.

    Like Redis pub/sub it is at-most-once: a payload published while no subscription is open is lost.
    """

    def __init__(self) -> None:
        self.subscriptions: list[_Subscription] = []
        self.published: list[tuple[str, str]] = []
        self.psubscribe_calls = 0
        self.refuse_subscribe: Exception | None = None
        self.refuse_publish: Exception | None = None

    def pubsub(self) -> _Subscription:
        subscription = _Subscription(self)
        self.subscriptions.append(subscription)
        return subscription

    @property
    def live(self) -> list[_Subscription]:
        return [s for s in self.subscriptions if not s.closed and "signal_ch:*" in s.patterns]

    async def publish(self, channel: str, message: str | bytes) -> int:
        if self.refuse_publish is not None:
            raise self.refuse_publish
        text = message.decode() if isinstance(message, bytes) else message
        self.published.append((channel, text))
        return self.deliver({
            "type": "pmessage",
            "pattern": b"signal_ch:*",
            "channel": channel.encode(),
            "data": text.encode(),
        })

    def deliver(self, message: dict[str, Any]) -> int:
        """Hand one raw pub/sub message to every live subscription, as the server would.

        Returns:
            The number of subscriptions that received it.
        """
        receivers = self.live
        for subscription in receivers:
            subscription.push(message)
        return len(receivers)

    async def signal(self, task_id: str, /, **payload: Any) -> None:
        """Publish ``payload`` on ``signal_ch:{task_id}`` as the gateway does, then wait until it is handled."""
        await self.publish(f"signal_ch:{task_id}", json.dumps(payload))
        await self.settled()

    async def settled(self) -> None:
        """Wait until every delivered message has been dispatched by its listener."""
        await Waiter.until(
            lambda: all(s.handled == s.delivered for s in self.subscriptions if not s.closed),
            what="the listener to handle every delivered signal",
        )


class ScriptTrigger(DataTrigger):
    protocol: Literal["cross_cutting_script"] = "cross_cutting_script"
    text: str = ""


class ScriptInput(DataModel[ScriptTrigger]):
    pass


class ScriptOutputTrigger(DataTrigger):
    protocol: Literal["cross_cutting_out"] = "cross_cutting_out"
    value: Any = None


class ScriptOutput(DataModel[ScriptOutputTrigger]):
    pass


class ScriptSetup(SetupModel):
    label: str = "unset"


class ScriptSecret(BaseModel):
    api_key: str = "unused"


class Pipeline:
    """One process worth of production task machinery on a :class:`SignalBus`.

    ``run`` follows ``ModuleRunner``: ``preload_instance`` with an output callback, then ``run_instance``. The
    callback records every output as the gateway would persist it (``model_dump(mode="json")`` through a
    protobuf ``Struct``), per task, in ``frames``.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch, env: dict[str, str] | None = None) -> None:
        Settings.apply(monkeypatch, env or {})
        SharedRedisListener._instances.clear()
        self.bus = SignalBus()
        self.scripts: dict[str, Callable[[ModuleContext], Awaitable[None]]] = {}
        self.cleanups: dict[str, Callable[[], Awaitable[None]]] = {}
        self.initializers: dict[str, Callable[[], Awaitable[None]]] = {}
        self.frames: dict[str, list[dict[str, Any]]] = {}
        self.modules: dict[str, BaseModule] = {}
        self.events: list[str] = []
        self.module_class = self._module_class()
        self.manager: SingleJobManager = SingleJobManager(self.module_class, ServicesMode.LOCAL, self.bus)  # type: ignore[arg-type]
        self.listener = SharedRedisListener._instances["default"]

    def _module_class(self) -> type[BaseModule]:
        pipeline = self
        # ``ModuleDiscoverer._trigger_handlers_cls`` is one dict for the whole process: a private one keeps the
        # handlers of other test files from answering this protocol.
        discoverer = ModuleDiscoverer(["cross_cutting_pkg"])
        discoverer._trigger_handlers_cls = {}  # type: ignore[misc]

        class _ScriptModule(BaseModule[ScriptInput, ScriptOutput, ScriptSetup, ScriptSecret]):
            name = "cross_cutting_script"
            description = "Scripted module of the cross-cutting suites"
            input_format = ScriptInput
            output_format = ScriptOutput
            setup_format = ScriptSetup
            secret_format = ScriptSecret
            metadata: ClassVar[dict[str, Any]] = {"module_id": "cross_cutting_script_id"}
            triggers_discoverer = discoverer
            services_config_strategies: ClassVar[dict] = {}
            services_config_params: ClassVar[dict] = {}

            def _init_strategies(self, mission_id: str, setup_id: str, setup_version_id: str) -> dict:
                # Cost is the one service the job manager and stop() reach on every task (outbox, flush).
                return {
                    **dict.fromkeys(self.services_config.valid_strategy_names()),
                    "cost": DefaultCost(mission_id, setup_id, setup_version_id, {}),
                }

            async def initialize(self, context: ModuleContext, setup_data: Any) -> None:
                job_id = context.session.job_id
                pipeline.events.append(f"initialize:{job_id}")
                hook = pipeline.initializers.get(job_id)
                if hook is not None:
                    await hook()

            async def cleanup(self) -> None:
                job_id = self.context.session.job_id
                pipeline.events.append(f"cleanup:{job_id}")
                hook = pipeline.cleanups.get(job_id)
                if hook is not None:
                    await hook()

        class _ScriptHandler(TriggerHandler):
            protocol = "cross_cutting_script"
            description: ClassVar[str] = "runs the script registered for the task"
            input_format = ScriptTrigger
            output_format = ScriptOutputTrigger

            async def handle(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
                job_id = context.session.job_id
                pipeline.events.append(f"handle:{job_id}")
                script = pipeline.scripts.get(job_id)
                if script is not None:
                    await script(context)

        _ScriptModule.register(_ScriptHandler)
        return _ScriptModule

    @classmethod
    @contextlib.asynccontextmanager
    async def open(
        cls, monkeypatch: pytest.MonkeyPatch, env: dict[str, str] | None = None
    ) -> AsyncGenerator[Pipeline, None]:
        """Build the pipeline with its signal listener subscribed, and tear both down.

        Yields:
            The pipeline.
        """
        pipeline = cls(monkeypatch, env)
        await pipeline.listener.start()
        try:
            yield pipeline
        finally:
            await pipeline.manager.stop()
            SharedRedisListener._instances.clear()

    @staticmethod
    async def emit(context: ModuleContext, value: Any) -> None:
        await context.callbacks.send_message(ScriptOutput(root=ScriptOutputTrigger(value=value)))

    async def preload(self, task_id: str, mission_id: str = "missions:m1") -> tuple[BaseModule, Any, Any]:
        """Build and prepare the module of ``task_id`` with the recording output callback.

        Returns:
            ``(module, setup_data, callback)`` to hand to :meth:`start`.
        """
        frames = self.frames.setdefault(task_id, [])

        async def record(output: Any) -> None:  # ruff: ignore[unused-async] — awaited as the module's output callback
            wire = struct_pb2.Struct()
            wire.update(output.model_dump(mode="json"))
            frames.append(json_format.MessageToDict(wire))

        setup_data = await self.module_class.create_setup_model({})
        module, _, callback = await self.manager.preload_instance(
            setup_data, mission_id, "setups:s1", "setup_versions:v1", job_id=task_id, callback=record
        )
        self.modules[task_id] = module
        return module, setup_data, callback

    async def start(
        self, task_id: str, module: BaseModule, setup_data: Any, callback: Any, mission_id: str = "missions:m1"
    ) -> None:
        input_data = self.module_class.create_input_model({"root": {"protocol": "cross_cutting_script"}})
        await self.manager.run_instance(module, task_id, mission_id, input_data, setup_data, callback)

    async def run(
        self,
        task_id: str,
        script: Callable[[ModuleContext], Awaitable[None]] | None = None,
        mission_id: str = "missions:m1",
    ) -> tuple[TaskSession, asyncio.Task[None]]:
        """Start ``task_id`` running ``script`` inside its trigger handler.

        Returns:
            The live session and the asyncio task that runs the module.
        """
        if script is not None:
            self.scripts[task_id] = script
        module, setup_data, callback = await self.preload(task_id, mission_id)
        await self.start(task_id, module, setup_data, callback, mission_id)
        return self.manager.tasks_sessions[task_id], self.manager.tasks[task_id]

    def protocols(self, task_id: str) -> list[str]:
        """Protocol of every frame the task emitted, in order; ``<code:X>`` for a root-less failure frame.

        Returns:
            The ordered protocol names.
        """
        return [
            frame["root"]["protocol"] if "root" in frame else f"<code:{frame.get('code')}>"
            for frame in self.frames.get(task_id, [])
        ]

    async def finished(self, task: asyncio.Task[None]) -> None:
        """Wait for a module task and for the loop callbacks its end schedules."""
        await asyncio.wait({task}, timeout=5.0)
        assert task.done(), "the module task did not end"
        for _ in range(5):
            await asyncio.sleep(0)
