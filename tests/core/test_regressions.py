"""Regressions of the task and job managers: one test per bug that was fixed, on real objects.

Each docstring names the original defect. Regressions that are now held by a contract test elsewhere
(duplicate task id, finished tasks holding slots, context-manager shutdown, factory validation) live
there, not here.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest
import pytest_asyncio

from digitalkin.core.task_manager.local_task_manager import LocalTaskManager
from digitalkin.services.task_manager.task_manager_strategy import TaskManagerStrategy
from tests.core.task_manager_harness import ProbeModule, Rig, SlotLedger

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.timeout(30), pytest.mark.comp_core, pytest.mark.regression]


@pytest_asyncio.fixture
async def rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Rig]:
    async with Rig(monkeypatch) as rig:
        yield rig


class PrivateSignals(TaskManagerStrategy):
    """A second signal transport, owned by one task only."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []

    async def send_signal(self, task_id: str, data: dict[str, Any]) -> dict[str, Any]:
        self.sent.append((task_id, data["action"].value))
        return data

    async def close(self) -> None:
        self.sent.append(("closed", ""))


@pytest.mark.unit
class TestSignalGoesThroughTheSessionsOwnService:
    """Was: ``send_signal`` used one manager-wide channel, whatever service the task's module carried."""

    async def test_each_task_is_signalled_on_the_service_its_module_was_wired_with(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        private = PrivateSignals()
        await rig.spawn(manager, "on-redis", hold=True)
        module = rig.module("on-private")
        module.context.task_manager = private
        module.body = module.gate.wait
        await manager.create_task("on-private", "missions:alpha", module, module.launch())

        assert await manager.send_signal("on-private", "missions:alpha", "stop", {}) is True
        assert private.sent == [("on-private", "stop")]
        assert rig.signals() == []

        assert await manager.send_signal("on-redis", "missions:alpha", "cancel", {}) is True
        assert private.sent == [("on-private", "stop")]
        assert [(channel, body["action"]) for channel, body in rig.signals()] == [("signal_ch:on-redis", "cancel")]


@pytest.mark.lifecycle
class TestCleanupDrainsTheSessionQueue:
    """Was: ``_cleanup_task`` popped the session with its queue still full, keeping every item alive."""

    async def test_no_item_and_no_unfinished_count_is_left_after_the_manager_cleans_the_task(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2)
        manager = rig.manager(LocalTaskManager)
        await rig.spawn(manager, "kept", hold=True)
        full = await rig.spawn(manager, "full", hold=True)
        kept_queue = manager.tasks_sessions["kept"].queue
        full_queue = manager.tasks_sessions["full"].queue
        for number in range(100):
            full_queue.put_nowait({"n": number})
        kept_queue.put_nowait({"n": "kept"})

        await rig.finish(manager, "full", full)
        await rig.until(lambda: "full" not in manager.tasks_sessions)

        assert full_queue.qsize() == 0
        await asyncio.wait_for(full_queue.join(), timeout=0.5)
        assert kept_queue.qsize() == 1
        assert list(manager.tasks_sessions) == ["kept"]


@pytest.mark.concurrency
class TestShutdownRacingTaskCompletion:
    """Was: sessions whose task ended while ``shutdown`` was cancelling the others were never cleaned."""

    async def test_tasks_ending_on_their_own_and_tasks_cancelled_are_all_released(self, rig: Rig) -> None:
        rig.settings(max_concurrent=5, max_queued=2)
        manager = rig.manager(LocalTaskManager)
        modules: list[ProbeModule] = []
        for number in range(5):
            module = rig.module(f"task-{number}")
            await module.preload()
            if number % 2:
                module.body = module.gate.wait
            modules.append(module)
            await manager.create_task(f"task-{number}", "missions:alpha", module, module.launch())

        # No task has taken its first step yet: the even ones finish in it, the odd ones park.
        await manager.shutdown("missions:ops", grace_period=1.0)

        assert [module.frames for module in modules] == [
            [("stream.end",)],
            [("stream.cancelled", "shutdown"), ("stream.end",)],
            [("stream.end",)],
            [("stream.cancelled", "shutdown"), ("stream.end",)],
            [("stream.end",)],
        ]
        assert manager.tasks == {}
        assert manager.tasks_sessions == {}
        assert rig.bus.listener._task_refs == {}
        assert SlotLedger.free(manager) == (5, 7, 0, 0)
