"""Shared harness of the core-runner tests: real module, job manager, servicer and gateway on a fake Redis.

Only the true outside boundary is faked: the Redis server (fakeredis, driven through the ``RedisClient``
surface) and, when a test asks for it, a refusal or outage of the setup / user-profile backend. Everything
that decides something is the production object: ``ModuleServicer`` resolves the setup from a real
``DefaultSetup``, ``SingleJobManager`` and ``LocalTaskManager`` own the task, a real ``BaseModule`` subclass
runs a real ``TriggerHandler``, and the gateway's own ``_emit_fatal_to_redis`` is the ``on_fatal`` callback.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import fakeredis
import fakeredis.aioredis as fakeredis_aio
from google.protobuf import json_format, struct_pb2
from pydantic import BaseModel, Field

from digitalkin.core.task_manager.module_runner import ModuleRunner
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.module_servicer import ModuleServicer
from digitalkin.models.module.module_types import DataModel, DataTrigger, SetupModel
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.profiling import get_profiling_settings
from digitalkin.models.settings.redis import get_redis_settings
from digitalkin.models.settings.task_manager import get_job_manager_settings, get_task_manager_settings
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.cost import DefaultCost
from digitalkin.utils.package_discover import ModuleDiscoverer

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

    import pytest

    from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
    from digitalkin.models.module.module_context import ModuleContext


class RunnerPipeline:
    """Records what one pipeline queues, then runs it on fakeredis in a single ``execute``."""

    def __init__(self, redis: RunnerRedis) -> None:
        self._redis = redis
        self._pipe = redis.raw.pipeline()
        self._queued: list[tuple[Any, ...]] = []

    def xadd(self, name: str, fields: dict[str, Any], *, maxlen: int | None = None, approximate: bool = True) -> None:
        self._queued.append(("xadd", name, dict(fields), maxlen, approximate))
        self._pipe.xadd(name, fields, maxlen=maxlen, approximate=approximate)

    def expire(self, name: str, seconds: int) -> None:
        self._queued.append(("expire", name, seconds))
        self._pipe.expire(name, seconds)

    async def execute(self) -> list[Any]:
        self._redis.fail_if("pipeline")
        self._redis.round_trips.append(("pipeline", tuple(self._queued)))
        self._redis.write_times.append(time.monotonic())
        replies = await self._pipe.execute()
        # The transaction landed but its reply never came back (a read timeout or a reset after EXEC).
        self._redis.fail_if("pipeline_reply")
        return replies


class RunnerRedis:
    """``RedisClient`` surface over fakeredis that records round trips and can fail or interleave a writer."""

    def __init__(self) -> None:
        # A server of its own: one created by key goes into fakeredis' process-wide map and is never freed, and with
        # it the last exception a socket saw, its frames, the module and its TaskSession (held for the whole run).
        self.raw = fakeredis_aio.FakeRedis(server=fakeredis.FakeServer())
        self.round_trips: list[tuple[str, tuple[Any, ...]]] = []
        self.write_times: list[float] = []
        self.exists_calls: list[tuple[str, ...]] = []
        # check number (1-based) -> coroutine run right before that EXISTS reaches Redis: the "other writer".
        self.before_exists: dict[int, Callable[[], Awaitable[None]]] = {}
        self.failures: dict[str, Exception] = {}

    def fail_if(self, op: str) -> None:
        exc = self.failures.get(op)
        if exc is not None:
            # A fresh instance: raising the stored one ties its traceback (and through its frames the stack, the
            # module and its TaskSession) to an object a parametrize mark keeps for the whole run.
            raise type(exc)(*exc.args)

    async def exists(self, *names: str) -> int:
        self.exists_calls.append(names)
        hook = self.before_exists.get(len(self.exists_calls))
        if hook is not None:
            await hook()
        self.fail_if("exists")
        return await self.raw.exists(*names)

    async def xadd(self, name: str, fields: dict[str, Any], *, maxlen: int | None = None) -> bytes:
        self.fail_if("xadd")
        self.round_trips.append(("xadd", (name, dict(fields), maxlen)))
        self.write_times.append(time.monotonic())
        kwargs: dict[str, Any] = {} if maxlen is None else {"maxlen": maxlen, "approximate": True}
        return await self.raw.xadd(name, fields, **kwargs)

    async def expire(self, name: str, seconds: int) -> bool:
        self.fail_if("expire")
        self.round_trips.append(("expire", (name, seconds)))
        return await self.raw.expire(name, seconds)

    async def set(self, name: str, value: str | bytes, *, ex: int | None = None) -> bool:
        return await self.raw.set(name, value, ex=ex)

    async def publish(self, channel: str, message: str | bytes) -> int:
        self.fail_if("publish")
        return await self.raw.publish(channel, message)

    async def eval(self, script: str, keys: list[str], args: list[str]) -> Any:
        self.fail_if("eval")
        return await self.raw.eval(script, len(keys), *keys, *args)

    def pipeline(self) -> RunnerPipeline:
        return RunnerPipeline(self)

    def pubsub(self) -> Any:
        return self.raw.pubsub()

    async def close(self) -> None:
        await self.raw.aclose()

    async def entries(self, task_id: str) -> list[dict[str, Any]]:
        """Decode ``task:{task_id}:stream`` as it sits in Redis, oldest first.

        Returns:
            One dict per entry: ``{"eos": True}`` or ``{"seq": int | None, "frame": dict}``.
        """
        out: list[dict[str, Any]] = []
        for _entry_id, fields in await self.raw.xrange(f"task:{task_id}:stream"):
            if b"eos" in fields:
                out.append({"eos": True, "fields": sorted(k.decode() for k in fields)})
                continue
            frame = json_format.MessageToDict(struct_pb2.Struct.FromString(fields[b"pb"]))
            seq = fields.get(b"seq")
            out.append({"seq": None if seq is None else int(seq), "frame": frame})
        return out

    async def protocols(self, task_id: str) -> list[str]:
        """Protocol of every stream entry in order; ``<eos>`` for the terminator, ``<code:X>`` for a failure frame.

        Returns:
            The ordered protocol names.
        """
        names: list[str] = []
        for entry in await self.entries(task_id):
            if entry.get("eos"):
                names.append("<eos>")
            elif "root" in entry["frame"]:
                names.append(entry["frame"]["root"]["protocol"])
            else:
                names.append(f"<code:{entry['frame'].get('code')}>")
        return names

    async def seqs(self, task_id: str) -> list[int | None]:
        """``seq`` of every non-EOS entry, in stream order.

        Returns:
            The seq values, ``None`` for an entry written without one.
        """
        return [e["seq"] for e in await self.entries(task_id) if not e.get("eos")]


class ScriptTrigger(DataTrigger):
    protocol: Literal["script"] = "script"
    text: str = ""
    number: int = 0


class OtherTrigger(DataTrigger):
    protocol: Literal["other"] = "other"
    required_note: str


class ScriptInput(DataModel[ScriptTrigger | OtherTrigger]):
    pass


class ScriptOutputTrigger(DataTrigger):
    protocol: Literal["script_out"] = "script_out"
    value: Any = None


class ScriptOutput(DataModel[ScriptOutputTrigger]):
    pass


class Credentials(BaseModel):
    region: str
    endpoint: str


class ScriptSetup(SetupModel):
    label: str = Field(default="unset")
    retries: int = Field(default=1)
    credentials: Credentials | None = Field(default=None)


class StrictSetup(SetupModel):
    label: str
    credentials: Credentials
    retries: int = Field(default=1)


class ScriptSecret(BaseModel):
    api_key: str = Field(default="unused")


class RunnerStack:
    """One process worth of production objects on a :class:`RunnerRedis`."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        setup_format: type[SetupModel] = ScriptSetup,
        output_format: type[BaseModel] = ScriptOutput,
        env: dict[str, str] | None = None,
    ) -> None:
        self.configure(monkeypatch, env or {})
        SharedRedisListener._instances.clear()
        self.redis = RunnerRedis()
        self.module_class = self.make_module_class(setup_format, output_format)
        monkeypatch.setenv("DIGITALKIN_REDIS_URL", "redis://runner-harness.invalid:6379/0")
        monkeypatch.setattr("sys.argv", ["runner-harness", "-d", "LOCAL"])
        monkeypatch.setattr("digitalkin.core.task_manager.redis.RedisClient", lambda _url: self.redis)
        self.servicer = ModuleServicer(self.module_class)
        self.job_manager = self.servicer.job_manager
        self.gateway = GatewayServicer(redis_client=self.redis)  # type: ignore[arg-type]
        self.runner = ModuleRunner(redis_client=self.redis, servicer=self.servicer)  # type: ignore[arg-type]
        self.fatals: list[tuple[StreamErrorCode, str]] = []
        self.modules: list[BaseModule] = []
        self.events: list[str] = []

    @staticmethod
    def configure(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> None:
        """Set environment variables and drop every cached settings object that could hide them."""
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        for factory in (
            get_gateway_settings,
            get_job_manager_settings,
            get_module_settings,
            get_profiling_settings,
            get_redis_settings,
            get_task_manager_settings,
        ):
            factory.cache_clear()

    @classmethod
    @contextlib.asynccontextmanager
    async def open(
        cls,
        monkeypatch: pytest.MonkeyPatch,
        *,
        setup_format: type[SetupModel] = ScriptSetup,
        output_format: type[BaseModel] = ScriptOutput,
        env: dict[str, str] | None = None,
    ) -> AsyncGenerator[RunnerStack, None]:
        """Build a stack and tear it down, listener and live tasks included.

        Yields:
            The stack.
        """
        stack = cls(monkeypatch, setup_format=setup_format, output_format=output_format, env=env)
        await SharedRedisListener._instances["default"].start()
        try:
            yield stack
        finally:
            await stack.close()

    def make_module_class(self, setup_format: type[SetupModel], output_format: type[BaseModel]) -> type[BaseModule]:
        """Build a fresh module class with its own discoverer and a scripted ``script`` trigger.

        Returns:
            The module class; ``stack.script`` decides what its handler does.
        """
        stack = self
        # ``ModuleDiscoverer._trigger_handlers_cls`` is one dict for the whole process: without a
        # private one, the handlers of every earlier stack (and test file) would answer ``script``.
        discoverer = ModuleDiscoverer(["runner_harness_pkg"])
        discoverer._trigger_handlers_cls = {}  # type: ignore[misc]

        class _ScriptModule(BaseModule[ScriptInput, ScriptOutput, setup_format, ScriptSecret]):  # type: ignore[valid-type]
            name = "runner_script"
            description = "Scripted module of the runner tests"
            input_format = ScriptInput
            secret_format = ScriptSecret
            metadata: ClassVar[dict[str, Any]] = {"module_id": "runner_script_id"}
            triggers_discoverer = discoverer
            services_config_strategies: ClassVar[dict] = {}
            services_config_params: ClassVar[dict] = {}

            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                stack.modules.append(self)
                release = self.context.cleanup

                async def _recorded_cleanup() -> None:
                    stack.events.append("context_cleanup")
                    await release()

                self.context.cleanup = _recorded_cleanup  # type: ignore[method-assign]

            def _init_strategies(self, mission_id: str, setup_id: str, setup_version_id: str) -> dict:
                # Cost is the one service the job manager and stop() reach on every task (outbox, flush).
                return {
                    **dict.fromkeys(self.services_config.valid_strategy_names()),
                    "cost": DefaultCost(mission_id, setup_id, setup_version_id, {}),
                }

            async def initialize(self, context: ModuleContext, setup_data: Any) -> None:
                stack.events.append("initialize")
                await stack.on_initialize(self, context, setup_data)

            async def cleanup(self) -> None:
                stack.events.append("cleanup")
                await stack.on_cleanup(self)

            async def run_config_setup(self, context: ModuleContext, config_setup_data: Any) -> Any:
                stack.events.append("config_setup")
                return await stack.on_config_setup(self, context, config_setup_data)

        _ScriptModule.setup_format = setup_format
        _ScriptModule.output_format = output_format

        class _ScriptHandler(TriggerHandler):
            protocol = "script"
            description: ClassVar[str] = "runs the test script"
            input_format = ScriptTrigger
            output_format = ScriptOutputTrigger

            async def handle(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
                stack.events.append("handle")
                await stack.script(input_data, setup_data, context)

        _ScriptModule.register(_ScriptHandler)
        return _ScriptModule

    async def on_initialize(self, module: BaseModule, context: ModuleContext, setup_data: Any) -> None:
        """Hook run inside ``initialize()``; tests replace it."""

    async def on_cleanup(self, module: BaseModule) -> None:
        """Hook run inside ``cleanup()``; tests replace it."""

    async def on_config_setup(self, module: BaseModule, context: ModuleContext, config_setup_data: Any) -> Any:
        """Hook run as ``run_config_setup()``; tests replace it.

        Returns:
            The setup the module answers with.
        """
        return config_setup_data

    async def script(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
        """What the ``script`` trigger does; tests replace it."""

    @staticmethod
    async def emit(context: ModuleContext, value: Any) -> None:
        await context.callbacks.send_message(ScriptOutput(root=ScriptOutputTrigger(value=value)))

    async def create_setup(self, name: str, content: dict[str, Any]) -> Any:
        """Store a setup in the servicer's real ``DefaultSetup``.

        Returns:
            The stored ``SetupData``.
        """
        return await self.servicer.setup.create_setup({"name": name, "content": content})

    async def seed_claim(self, task_id: str, ttl: int = 86_400) -> None:
        """Do what ``StartStream`` does before the runner starts: claim ``idem:{task_id}``."""
        await self.redis.raw.set(f"idem:{task_id}", "missions:m1", ex=ttl)

    async def on_fatal(self, task_id: str, code: StreamErrorCode, message: str) -> None:
        self.fatals.append((code, message))
        await self.gateway._emit_fatal_to_redis(task_id, code, message, log_extra={"task_id": task_id}, logged=True)

    async def run(
        self,
        task_id: str,
        setup_id: str,
        query: dict[str, Any] | None = None,
        *,
        mission_id: str = "missions:m1",
    ) -> None:
        """Run ``ModuleRunner.run`` the way the gateway does, the real fatal writer included."""
        struct = struct_pb2.Struct()
        struct.update({"root": {"protocol": "script"}} if query is None else query)

        async def _fatal(code: StreamErrorCode, message: str) -> None:
            await self.on_fatal(task_id, code, message)

        await self.runner.run(struct, task_id=task_id, setup_id=setup_id, mission_id=mission_id, on_fatal=_fatal)

    async def wait_task(self, task_id: str, timeout: float = 5.0) -> None:
        """Wait until the task is gone from the task manager and its finalizers have run to the end.

        ``_cleanup_task`` pops the session before it awaits ``session.cleanup()`` (where ``stop()`` writes
        ``stream.cancelled`` / ``stream.end``), and a task cancelled before its first step is finalized by a
        separate backstop task: the registry alone empties before the last writes land.
        """
        deadline = time.monotonic() + timeout
        names = {f"{task_id}_main", f"{task_id}_cleanup", f"{task_id}_backstop"}
        while (
            task_id in self.job_manager.tasks
            or task_id in self.job_manager.tasks_sessions
            or any(task.get_name() in names for task in asyncio.all_tasks())
        ):
            if time.monotonic() > deadline:
                msg = f"task {task_id} still registered after {timeout}s"
                raise AssertionError(msg)
            await asyncio.sleep(0.005)

    def slots(self) -> tuple[int, int, int]:
        """Admission state of the task manager.

        Returns:
            ``(free execution slots, free admission slots, active slots)``.
        """
        tm = self.job_manager._task_manager
        return tm._task_slot._value, tm._system_gate._value, tm._active_slots

    async def close(self) -> None:
        for task in list(self.job_manager.tasks.values()):
            task.cancel()
        for task in list(self.job_manager.tasks.values()):
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        listener = SharedRedisListener._instances.get("default")
        if listener is not None:
            await listener.close()
        SharedRedisListener._instances.clear()
        await self.redis.close()
