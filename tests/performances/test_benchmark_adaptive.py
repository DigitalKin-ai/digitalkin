"""Signal hot path at scale: what routing one signal costs as a process holds more tasks, and what a flood leaves.

Contract: ``SharedRedisListener.register`` is "sub-millisecond, never awaits" and ``dispatch_signal`` routes a
signal by its task id (``cancel``/``stop`` reach the task registered under that exact id, other actions are
audit-only; ``False`` "on dedup or already-done task"). One ``PSUBSCRIBE signal_ch:*`` per process (``CLAUDE.md``)
means every process receives the signals of every task of the cluster, most of them for tasks it does not run,
for as long as it lives (``DIGITALKIN_SIGNAL_MAX_TASKS`` allows 10 000 of its own).

So: routing cost does not grow with the number of registered tasks, and signals for other processes' tasks leave
nothing behind. Wall-clock numbers depend on the machine and are only written to ``DIGITALKIN_AGUI_BENCH_OUT``
(``Bench``); what is asserted is their ratio within one process, and exact return values.

Tasks are the production chain started through ``SingleJobManager`` (``Pipeline``); signals reach the real
listener from a pub/sub connection, the only fake.
"""

from __future__ import annotations

import asyncio
import json
import logging
import statistics
import time
from typing import TYPE_CHECKING, Any

import pytest
from tests.advanced.cross_cutting_support import Pipeline, Waiter
from tests.performances.perf_support import Bench, PytestLogCapture, SdkMemory

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

pytestmark = [pytest.mark.comp_core, pytest.mark.performance, pytest.mark.timeout(180)]


@pytest.fixture(autouse=True)
def _production_log_level() -> Iterator[None]:
    """Run at INFO like a deployed module: at DEBUG the JSON formatter of each ``[perf]`` line is the measurement."""
    dk_logger = logging.getLogger("digitalkin")
    previous = dk_logger.level
    dk_logger.setLevel(logging.INFO)
    yield
    dk_logger.setLevel(previous)


@pytest.fixture
async def pipeline(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Pipeline]:
    async with Pipeline.open(monkeypatch, {"DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "500"}) as opened:
        yield opened


class Fleet:
    """Tasks parked in their trigger handler until released, then each emits its own id."""

    def __init__(self, pipeline: Pipeline) -> None:
        self.pipeline = pipeline
        self.release = asyncio.Event()
        self.running: dict[str, asyncio.Event] = {}

    async def _script(self, context: Any) -> None:
        self.running[context.session.job_id].set()
        await self.release.wait()
        await self.pipeline.emit(context, f"done by {context.session.job_id}")

    async def start(self, task_ids: list[str]) -> None:
        for task_id in task_ids:
            self.running[task_id] = asyncio.Event()
            await self.pipeline.run(task_id, self._script)
        await asyncio.gather(*(self.running[task_id].wait() for task_id in task_ids))

    async def finish(self) -> None:
        """Release every task still parked and check each one completed on its own."""
        self.release.set()
        tasks = self.pipeline.manager.tasks
        await Waiter.until(lambda: not tasks, timeout=30, what="every parked task to complete")
        for _ in range(5):
            await asyncio.sleep(0)


class Routing:
    """Time ``dispatch_signal`` over a mix of signals for this process's tasks and for others'."""

    @staticmethod
    def measure(pipeline: Pipeline, registered: list[str], rounds: int, tag: str) -> tuple[list[int], list[bool]]:
        """Dispatch ``rounds`` unique signals: audit-only ones to registered tasks, cancels to foreign ids.

        Returns:
            The cost of each dispatch in ns, and each return value.
        """
        listener = pipeline.listener
        clock = time.perf_counter_ns
        samples, answers = [], []
        for index in range(rounds):
            if index % 2:
                task_id = registered[index % len(registered)]
                payload = {"action": "progress", "task_id": task_id, "n": f"{tag}-{index}"}
            else:
                task_id = f"other-process-{tag}-{index}"
                payload = {"action": "cancel", "task_id": task_id}
            raw = json.dumps(payload)
            start = clock()
            answers.append(listener.dispatch_signal(task_id, payload, raw))
            samples.append(clock() - start)
        return samples, answers


@pytest.mark.performance
@pytest.mark.stress
class TestRoutingCostAtScale:
    """Routing a signal is a lookup by id: its cost is the same with 2 and with 400 registered tasks."""

    async def test_dispatch_cost_does_not_grow_with_the_number_of_registered_tasks(self, pipeline: Pipeline) -> None:
        fleet = Fleet(pipeline)
        few = [f"t-{index:03d}" for index in range(2)]
        await fleet.start(few)
        Routing.measure(pipeline, few, 500, "warmup")
        small, small_answers = Routing.measure(pipeline, few, 4000, "small")

        many = few + [f"t-{index:03d}" for index in range(2, 400)]
        await fleet.start(many[2:])
        large, large_answers = Routing.measure(pipeline, many, 4000, "large")

        # Audit-only signals are dispatched; a cancel for a task this process does not run is not.
        assert small_answers == large_answers == [False, True] * 2000
        early, late = statistics.median(small), statistics.median(large)
        Bench.save("SIGNAL_DISPATCH", {"median_ns_2_tasks": early, "median_ns_400_tasks": late})
        assert late < early * 2, f"routing with 400 tasks costs {late / early:.1f}x routing with 2: not a lookup"
        assert sorted(pipeline.manager.tasks) == many
        assert {pipeline.manager.tasks_sessions[t].pending_signal_action for t in many} == {""}

        # With 400 registered, a cancel reaches the one task it names, wherever it sits.
        target = many[137]
        await pipeline.bus.signal(target, action="cancel", task_id=target)
        await Waiter.until(lambda: target not in pipeline.manager.tasks, what=f"{target} to end")
        assert sorted(pipeline.manager.tasks) == [t for t in many if t != target]
        await fleet.finish()

        assert pipeline.protocols(target) == ["stream.cancelled", "stream.end"]
        assert {t: pipeline.protocols(t) for t in many if t != target} == {
            key: ["cross_cutting_out", "stream.end"] for key in [t for t in many if t != target]
        }


@pytest.mark.stability
@pytest.mark.stress
class TestForeignSignalFlood:
    """Signals for tasks this process does not run are routed and forgotten: a flood leaves no state."""

    async def test_five_thousand_foreign_signals_leave_no_memory_and_no_trace_on_local_tasks(
        self, pipeline: Pipeline
    ) -> None:
        fleet = Fleet(pipeline)
        local = ["local-a", "local-b", "local-c"]
        await fleet.start(local)
        memory = SdkMemory()
        actions = ["cancel", "stop", "progress", "invalidate_setup"]

        def flood(first: int, count: int) -> None:
            for index in range(first, first + count):
                task_id = f"remote-{index}"
                pipeline.bus.deliver({
                    "type": "pmessage",
                    "pattern": b"signal_ch:*",
                    "channel": f"signal_ch:{task_id}".encode(),
                    "data": json.dumps({"action": actions[index % 4], "task_id": task_id, "n": index}).encode(),
                })

        with PytestLogCapture.detached():
            flood(0, 1000)
            await pipeline.bus.settled()
            with memory.tracing():
                flood(1000, 500)
                await pipeline.bus.settled()
                memory.mark()
                flood(1500, 5000)
                await pipeline.bus.settled()
                memory.mark()

        grown_bytes, grown_blocks = memory.growth()
        Bench.save("MEMORY_20K_FOREIGN_SIGNALS", {"growth_b": grown_bytes, "growth_blocks": grown_blocks})
        # One entry kept per foreign id (a dedup table, a counter per id) is 5000 blocks and over 300 KB.
        assert grown_blocks < 1000, f"+{grown_blocks} live blocks after 5000 foreign signals"
        assert grown_bytes < 64 * 1024, f"+{grown_bytes} B after 5000 foreign signals"
        assert pipeline.bus.psubscribe_calls == 1
        assert sorted(pipeline.manager.tasks) == local
        assert {pipeline.manager.tasks_sessions[t].pending_signal_action for t in local} == {""}

        # The local tasks still answer their own signals after the flood.
        await pipeline.bus.signal("local-b", action="cancel", task_id="local-b")
        await Waiter.until(lambda: "local-b" not in pipeline.manager.tasks, what="local-b to end")
        await fleet.finish()
        assert {t: pipeline.protocols(t) for t in local} == {
            "local-a": ["cross_cutting_out", "stream.end"],
            "local-b": ["stream.cancelled", "stream.end"],
            "local-c": ["cross_cutting_out", "stream.end"],
        }
