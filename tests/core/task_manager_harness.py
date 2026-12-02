"""Real collaborators for the core task-manager tests.

Only Redis is faked (``FakeRedis``: PUBLISH and one PubSub connection). The module is a real
``BaseModule`` subclass, signals travel through the real ``RedisTaskManager`` and the real
``SharedRedisListener`` listen loop, and the output callback records the frames a consumer would read.
"""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import BaseModel
from typing_extensions import Self

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.module.module_types import DataModel, DataTrigger, SetupModel
from digitalkin.models.module.utility import StreamCancelledOutput
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.settings.task_manager import get_task_manager_settings
from digitalkin.modules._base_module import BaseModule
from digitalkin.services.cost import DefaultCost
from digitalkin.services.services_config import ServicesConfig
from digitalkin.services.task_manager.redis_task_manager import RedisTaskManager
from digitalkin.utils.package_discover import ModuleDiscoverer

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine

    import pytest

    from digitalkin.core.task_manager.base_task_manager import BaseTaskManager
    from digitalkin.services.services_models import ServicesStrategy


class FakePubSub:
    """The PubSub connection of ``FakeRedis``: delivers what ``publish`` queued."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.patterns: list[str] = []

    async def psubscribe(self, pattern: str) -> None:
        self.patterns.append(pattern)

    async def punsubscribe(self, pattern: str) -> None:
        self.patterns.remove(pattern)

    async def get_message(self, *, ignore_subscribe_messages: bool = True, timeout: float = 0.5) -> dict | None:
        try:
            return await asyncio.wait_for(self.queue.get(), timeout)
        except asyncio.TimeoutError:
            return None

    async def aclose(self) -> None:
        self.patterns.clear()


class FakeRedis:
    """The Redis boundary: PUBLISH reaches the single PubSub connection unless ``deliver`` is off.

    ``deliver=False`` is a signal lost on the wire; ``publish_error`` is an outage.
    """

    def __init__(self) -> None:
        self.channel = FakePubSub()
        self.published: list[tuple[str, str]] = []
        self.deliver = True
        self.publish_error: Exception | None = None

    def pubsub(self) -> FakePubSub:
        return self.channel

    async def publish(self, channel: str, message: str) -> int:
        if self.publish_error is not None:
            raise self.publish_error
        self.published.append((channel, message))
        if not self.deliver:
            return 0
        self.channel.queue.put_nowait({
            "type": "pmessage",
            "pattern": b"signal_ch:*",
            "channel": channel.encode(),
            "data": message.encode(),
        })
        return 1


class SignalBus:
    """Real ``RedisTaskManager`` + started ``SharedRedisListener`` over a ``FakeRedis``."""

    def __init__(self) -> None:
        SharedRedisListener._instances.clear()
        self.redis = FakeRedis()
        self.service = RedisTaskManager(self.redis, redis_url="core-tasks")  # type: ignore[arg-type]
        self.listener = SharedRedisListener._instances["core-tasks"]

    async def start(self) -> None:
        await self.listener.start()

    async def close(self) -> None:
        await self.service.close()
        SharedRedisListener._instances.clear()


class ProbeTrigger(DataTrigger):
    """Input of ``ProbeModule``."""

    protocol: Literal["probe"] = "probe"


class ProbeData(DataModel[ProbeTrigger]):
    """Input and output model of ``ProbeModule``."""


class ProbeModule(BaseModule[ProbeData, ProbeData, SetupModel, BaseModel]):
    """Real module whose ``run`` and ``cleanup`` bodies are given by the test.

    ``frames`` is what the output callback received, in order: ``("stream.cancelled", reason)``,
    ``("stream.end",)`` or ``("code", code, message)``.
    """

    name = "probe"
    description = "task manager probe"
    setup_format = SetupModel
    input_format = ProbeData
    output_format = ProbeData
    secret_format = BaseModel
    metadata: ClassVar[dict[str, Any]] = {"module_id": "probe_id"}
    triggers_discoverer = ModuleDiscoverer([])
    services_config_strategies: ClassVar[dict[str, ServicesStrategy | None]] = {}
    services_config_params: ClassVar[dict[str, dict[str, str | None] | None]] = {}
    services_config: ClassVar[ServicesConfig] = ServicesConfig(
        services_config_strategies={}, services_config_params={}, mode=ServicesMode.LOCAL
    )

    def __init__(
        self,
        job_id: str,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        request_metadata: dict[str, str] | None = None,
        tool_cache: Any = None,
    ) -> None:
        super().__init__(
            job_id, mission_id, setup_id, setup_version_id, request_metadata=request_metadata, tool_cache=tool_cache
        )
        self.calls: list[str] = []
        self.frames: list[tuple[Any, ...]] = []
        self.entered = asyncio.Event()
        self.cleaning = asyncio.Event()
        self.gate = asyncio.Event()
        self.body: Callable[[], Awaitable[None]] | None = None
        self.cleanup_body: Callable[[], Awaitable[None]] | None = None

    def _init_strategies(self, mission_id: str, setup_id: str, setup_version_id: str) -> dict[str, Any]:
        # Cost is the one service the job manager and stop() reach on every task (outbox, flush).
        return {
            **dict.fromkeys(self.services_config.valid_strategy_names()),
            "cost": DefaultCost(mission_id, setup_id, setup_version_id, {}),
        }

    async def initialize(self, context: Any, setup_data: Any) -> None:
        self.calls.append("initialize")

    async def run(self, input_data: Any, setup_data: Any) -> None:
        self.calls.append("run")
        self.entered.set()
        if self.body is not None:
            await self.body()

    async def cleanup(self) -> None:
        self.calls.append("cleanup")
        self.cleaning.set()
        if self.cleanup_body is not None:
            await self.cleanup_body()

    async def record(self, output: Any) -> None:
        """Output callback: the frame as the stream consumer would see it."""
        if isinstance(output, ModuleCodeModel):
            self.frames.append(("code", output.code, output.message))
        elif isinstance(output.root, StreamCancelledOutput):
            self.frames.append((output.root.protocol, output.root.reason))
        else:
            self.frames.append((output.root.protocol,))

    async def preload(self) -> None:
        """What ``preload_instance`` does before the task exists: wire the callback and initialize."""
        await self.prepare(SetupModel(), self.record)

    def launch(self) -> Coroutine[Any, Any, None]:
        """The coroutine ``SingleJobManager.run_instance`` hands to ``create_task``."""
        return self.start(ProbeData(root=ProbeTrigger()), SetupModel(), self.record)

    @classmethod
    def build(
        cls,
        task_id: str,
        bus: SignalBus | None = None,
        *,
        mission_id: str = "missions:alpha",
        setup_id: str = "setups:alpha",
        setup_version_id: str = "setup_versions:alpha-3",
    ) -> ProbeModule:
        """A module wired as ``preload_instance`` wires it; without ``bus`` it is a config-setup module."""
        module = cls(task_id, mission_id, setup_id, setup_version_id)
        if bus is not None:
            module.context.task_manager = bus.service
        return module


class SlotLedger:
    """Reads the admission state of a manager the way an operator would count it."""

    @staticmethod
    def free(manager: BaseTaskManager) -> tuple[int, int, int, int]:
        """``(free execution slots, free gate places, active counter, waiting counter)``."""
        return (
            manager._task_slot._value,
            manager._system_gate._value,
            manager._active_slots,
            manager._waiting_count,
        )


class Rig:
    """One test's world: settings, the signal bus, the managers and modules it created.

    Leaving the context cancels whatever is still running so a failed test cannot leak tasks.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._monkeypatch = monkeypatch
        self.bus = SignalBus()
        self.managers: list[BaseTaskManager] = []
        self.modules: list[ProbeModule] = []
        self.held: list[asyncio.Event] = []

    async def __aenter__(self) -> Self:
        """Start the listen loop and let it park on the PubSub before any task exists."""
        await self.bus.start()
        await asyncio.sleep(0)
        return self

    async def __aexit__(self, *_: object) -> None:
        """Unblock what the test held back, cancel what still runs, then close the bus.

        A failed assertion can leave a cleanup held or a module gate shut; a cleanup waiting on either would
        hold the teardown forever, so both are released first and the wait is bounded.
        """
        for module in self.modules:
            module.gate.set()
        for gate in self.held:
            gate.set()
        for manager in self.managers:
            leftovers = [task for task in manager.tasks.values() if not task.done()]
            for task in leftovers:
                task.cancel()
            if leftovers:
                await asyncio.wait(leftovers, timeout=5.0)
        await self.bus.close()

    def settings(
        self,
        *,
        max_concurrent: int,
        max_queued: int = 0,
        task_wait: float = 5.0,
        admission: float = 5.0,
        queue_slot: float = 5.0,
    ) -> None:
        """Set ``TaskManagerSettings`` through its environment, as a deployment does."""
        for name, value in (
            ("MAX_CONCURRENT_TASKS", max_concurrent),
            ("MAX_QUEUED_TASKS", max_queued),
            ("TASK_WAIT_TIMEOUT", task_wait),
            ("ADMISSION_TIMEOUT", admission),
            ("QUEUE_SLOT_TIMEOUT", queue_slot),
        ):
            self._monkeypatch.setenv(f"DIGITALKIN_TASK_MANAGER_{name}", str(value))
        get_task_manager_settings.cache_clear()

    def manager(self, cls: type[BaseTaskManager], default_timeout: float = 1.0) -> Any:
        manager = cls(default_timeout)
        self.managers.append(manager)
        return manager

    def module(self, task_id: str, *, signals: bool = True, **ids: str) -> ProbeModule:
        module = ProbeModule.build(task_id, self.bus if signals else None, **ids)
        self.modules.append(module)
        return module

    def hold_cleanup(self, manager: BaseTaskManager, *task_ids: str) -> asyncio.Event:
        """Park the cleanup of ``task_ids`` until the returned event is set: each ended task stays tracked."""
        gate = asyncio.Event()
        self.held.append(gate)
        cleanup = manager._cleanup_task

        async def held(task_id: str, mission_id: str) -> None:
            if task_id in task_ids:
                await gate.wait()
            await cleanup(task_id, mission_id)

        self._monkeypatch.setattr(manager, "_cleanup_task", held)
        return gate

    async def spawn(
        self,
        manager: BaseTaskManager,
        task_id: str,
        *,
        hold: bool = False,
        mission_id: str = "missions:alpha",
        **ids: str,
    ) -> ProbeModule:
        """Create a task the way ``run_instance`` does; with ``hold`` its run parks on ``module.gate``.

        A held local task is returned once its run is parked.
        """
        module = self.module(task_id, mission_id=mission_id, **ids)
        if hold:
            module.body = module.gate.wait
        await manager.create_task(task_id, mission_id, module, module.launch())
        if hold and task_id in manager.tasks:
            await module.entered.wait()
        return module

    @staticmethod
    async def finish(manager: BaseTaskManager, task_id: str, module: ProbeModule) -> None:
        """End a held task: a local one runs to its end, a remote one is cleaned by its owner."""
        task = manager.tasks.get(task_id)
        if task is None:
            await manager.clean_session(task_id, "missions:alpha")
            return
        module.gate.set()
        await task

    def signals(self) -> list[tuple[str, dict[str, Any]]]:
        """Every PUBLISH so far as ``(channel, body without its timestamp)``."""
        out = []
        for channel, raw in self.bus.redis.published:
            body = json.loads(raw)
            del body["timestamp"]
            out.append((channel, body))
        return out

    @staticmethod
    async def until(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
        """Yield to the loop until ``predicate`` holds; fail the test when it never does."""
        deadline = asyncio.get_running_loop().time() + timeout
        while not predicate():
            if asyncio.get_running_loop().time() > deadline:
                msg = "condition never became true"
                raise AssertionError(msg)
            await asyncio.sleep(0.001)
