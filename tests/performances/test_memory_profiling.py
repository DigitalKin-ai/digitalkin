"""Memory of the task pipeline: a finished task leaves nothing behind, however it ended.

Contract: ``BaseTaskManager._cleanup_task`` "drain[s] in-flight writes, pop[s] the session, release[s] slot";
``SharedRedisListener.register`` stores the task until it is done; ``TaskSession.cleanup`` "stop[s] the module,
then release[s] its services"; ``SingleJobManager.stop()`` cancels live tasks (``CLAUDE.md``). A module process
runs tasks for as long as it lives, so anything kept per task is a leak.

Tasks run through the production chain (``SingleJobManager`` → ``LocalTaskManager`` → ``TaskExecutor`` →
``TaskSession`` → a real module and trigger handler); signals reach them through ``SharedRedisListener``. The
release of a task is checked with weak references to its session, module, module context and asyncio task:
exact, whatever the allocator does. A bound on the live blocks SDK code allocated over 800 tasks covers what
cannot be weakly referenced (ids, dict entries).
"""

from __future__ import annotations

import asyncio
import gc
import json
import weakref
from typing import TYPE_CHECKING, Any, ClassVar

import pytest
from tests.advanced.cross_cutting_support import Pipeline, Waiter
from tests.performances.perf_support import Bench, PytestLogCapture, SdkMemory

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.performance, pytest.mark.timeout(300)]


@pytest.fixture
async def pipeline(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Pipeline]:
    async with Pipeline.open(monkeypatch, {"DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "4"}) as opened:
        yield opened


class Endings:
    """Drive tasks to one kind of end and keep only weak references to what each one created."""

    # The stream each ending leaves, as the gateway would persist it.
    STREAMS: ClassVar[dict[str, list[str]]] = {
        "completed": ["cross_cutting_out", "stream.end"],
        "failed": ["cross_cutting_out", "<code:MODULE_FAILED>", "stream.end"],
        "cancelled": ["cross_cutting_out", "stream.cancelled", "stream.end"],
        "stopped": ["cross_cutting_out", "stream.cancelled", "stream.end"],
        "cancelled_before_start": ["stream.cancelled", "stream.end"],
    }

    def __init__(self, pipeline: Pipeline) -> None:
        self.pipeline = pipeline
        self.refs: dict[str, weakref.ref[Any]] = {}
        self.running: dict[str, asyncio.Event] = {}

    async def _script(self, context: Any) -> None:
        job_id = context.session.job_id
        await self.pipeline.emit(context, f"output of {job_id}")
        if job_id.startswith("failed"):
            msg = f"disk full under {job_id}"
            raise OSError(msg)
        if job_id.startswith(("cancelled", "stopped")):
            self.running[job_id].set()
            await asyncio.sleep(60)

    def _watch(self, task_id: str) -> None:
        manager, module = self.pipeline.manager, self.pipeline.modules[task_id]
        for kind, obj in (
            ("session", manager.tasks_sessions[task_id]),
            ("task", manager.tasks[task_id]),
            ("module", module),
            ("context", module.context),
        ):
            self.refs[f"{task_id}:{kind}"] = weakref.ref(obj)

    async def start(self, task_id: str) -> None:
        self.running[task_id] = asyncio.Event()
        module, setup_data, callback = await self.pipeline.preload(task_id)
        self.pipeline.scripts[task_id] = self._script
        await self.pipeline.start(task_id, module, setup_data, callback)
        self._watch(task_id)
        if task_id.startswith("cancelled_before_start"):
            payload = {"action": "cancel", "task_id": task_id}
            assert self.pipeline.listener.dispatch_signal(task_id, payload, json.dumps(payload)) is True

    async def signal_when_running(self, task_id: str) -> None:
        if task_id.startswith(("cancelled", "stopped")) and not task_id.startswith("cancelled_before_start"):
            await self.running[task_id].wait()
            action = "stop" if task_id.startswith("stopped") else "cancel"
            await self.pipeline.bus.signal(task_id, action=action, task_id=task_id)

    async def ended(self, task_ids: list[str]) -> None:
        tasks = self.pipeline.manager.tasks
        await Waiter.until(lambda: not any(t in tasks for t in task_ids), timeout=30, what="every task to end")
        for _ in range(10):
            await asyncio.sleep(0)

    def forget(self, task_ids: list[str]) -> None:
        """Drop what the test itself holds of the tasks: the recorded stream, the module, the script."""
        for task_id in task_ids:
            self.pipeline.frames.pop(task_id, None)
            self.pipeline.modules.pop(task_id, None)
            self.pipeline.scripts.pop(task_id, None)
            self.running.pop(task_id, None)
        self.pipeline.events.clear()

    def alive(self) -> list[str]:
        gc.collect()
        return sorted(name for name, ref in self.refs.items() if ref() is not None)


@pytest.mark.lifecycle
@pytest.mark.stability
class TestFinishedTaskIsReleased:
    """Session, module, context and asyncio task of a finished task are unreachable once it is cleaned up."""

    @pytest.mark.parametrize("ending", list(Endings.STREAMS))
    async def test_every_object_of_the_task_is_released(self, pipeline: Pipeline, ending: str) -> None:
        with PytestLogCapture.detached():
            endings = Endings(pipeline)
            task_ids = [f"{ending}-{index}" for index in range(10)]

            # Four slots for ten tasks: six of them wait in the queue before they run.
            if ending == "cancelled_before_start":
                for task_id in task_ids:
                    await endings.start(task_id)
            else:
                starters = [asyncio.create_task(endings.start(task_id)) for task_id in task_ids]
                for task_id in task_ids:
                    await Waiter.until(lambda t=task_id: f"{t}:task" in endings.refs, what=f"{task_id} to start")
                    await endings.signal_when_running(task_id)
                await asyncio.gather(*starters)
            await endings.ended(task_ids)

            assert {task_id: pipeline.protocols(task_id) for task_id in task_ids} == dict.fromkeys(
                task_ids, Endings.STREAMS[ending]
            )
            assert (pipeline.manager.tasks, pipeline.manager.tasks_sessions) == ({}, {})
            for task_id in task_ids:
                payload = {"action": "cancel", "task_id": task_id, "probe": "after the end"}
                assert pipeline.listener.dispatch_signal(task_id, payload, json.dumps(payload)) is False
            endings.forget(task_ids)

            assert len(endings.refs) == 40
            assert endings.alive() == []

    async def test_tasks_cancelled_by_shutdown_are_released(self, pipeline: Pipeline) -> None:
        with PytestLogCapture.detached():
            endings = Endings(pipeline)
            task_ids = [f"cancelled-shutdown-{index}" for index in range(4)]
            for task_id in task_ids:
                await endings.start(task_id)
            await asyncio.gather(*(endings.running[task_id].wait() for task_id in task_ids))

            await pipeline.manager.stop()

            assert {task_id: pipeline.protocols(task_id) for task_id in task_ids} == {
                key: ["cross_cutting_out", "stream.cancelled", "stream.end"] for key in task_ids
            }
            assert [pipeline.frames[task_id][1]["root"]["reason"] for task_id in task_ids] == ["shutdown"] * 4
            assert (pipeline.manager.tasks, pipeline.manager.tasks_sessions) == ({}, {})
            endings.forget(task_ids)
            assert endings.alive() == []


@pytest.mark.stability
class TestMemoryOverManyTasks:
    """Live SDK allocations do not grow with the number of tasks a process has run."""

    async def test_eight_hundred_tasks_leave_less_than_one_block_each(self, pipeline: Pipeline) -> None:
        with PytestLogCapture.detached():
            endings = Endings(pipeline)
            memory = SdkMemory()
            kinds = ["completed", "failed", "cancelled"]

            async def run(first: int, count: int) -> None:
                for index in range(first, first + count):
                    task_id = f"{kinds[index % 3]}-{index}"
                    await endings.start(task_id)
                    await endings.signal_when_running(task_id)
                    await endings.ended([task_id])
                    assert pipeline.protocols(task_id) == Endings.STREAMS[kinds[index % 3]], task_id
                    endings.forget([task_id])
                    endings.refs.clear()

            await run(0, 60)
            with memory.tracing():
                await run(60, 30)
                memory.mark()
                await run(90, 800)
                memory.mark()
                await run(890, 800)
                memory.mark()

            noise_bytes, noise_blocks = memory.growth()
            grown_bytes, grown_blocks = memory.growth(since=1)
            Bench.save(
                "MEMORY_800_TASKS",
                {
                    "growth_b": grown_bytes,
                    "growth_blocks": grown_blocks,
                    "noise_b": noise_bytes,
                    "noise_blocks": noise_blocks,
                },
            )
            # The first 800 tasks fill caches that do not grow with the count (the ``re`` and pydantic caches, the last
            # log timestamps, event-loop internals): ~550 blocks and ~60 KB in docker, whether 800 or 1600 tasks ran.
            # The next 800 run in that steady state, where one id kept per task in any table is still +800 blocks: the
            # block count tells a leak apart from the noise; the bytes catch a larger object kept per task.
            assert grown_blocks < 400, f"+{grown_blocks} live blocks over the second 800 tasks"
            assert grown_bytes < 32 * 1024, (
                f"+{grown_bytes} B over the second 800 tasks ({grown_bytes / 800:.0f} B per task)"
            )
