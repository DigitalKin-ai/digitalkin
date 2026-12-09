"""RemoteTaskManager: metadata and signals only, the coroutine runs in a remote worker.

The shared admission, duplicate-id, cleanup and ``send_signal`` behaviour is held on this class by the
``remote`` parameter of ``test_base_task_manager.py``. Here: what registration does and does not do, and
how a registered task is cancelled and released when no asyncio task exists locally.
"""

from __future__ import annotations

import asyncio
import inspect
from typing import TYPE_CHECKING

import pytest
import pytest_asyncio

from digitalkin.core.task_manager.remote_task_manager import RemoteTaskManager
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.module.module import ModuleStatus
from tests.core.task_manager_harness import Rig, SlotLedger

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.timeout(30), pytest.mark.comp_core]


@pytest_asyncio.fixture
async def rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Rig]:
    async with Rig(monkeypatch) as rig:
        yield rig


@pytest.mark.contract
class TestRegistration:
    """``create_task`` registers a session and a slot; it never runs or schedules the coroutine."""

    async def test_the_coroutine_is_closed_unrun_and_the_session_holds_a_slot(self, rig: Rig) -> None:
        rig.settings(max_concurrent=3, max_queued=2)
        manager = rig.manager(RemoteTaskManager)
        modules = [rig.module(name, setup_id=f"setups:{name}") for name in ("a", "b")]
        coros = [module.launch() for module in modules]

        for name, module, coro in zip(("a", "b"), modules, coros, strict=True):
            await manager.create_task(name, "missions:alpha", module, coro)
        await asyncio.sleep(0.01)

        assert [inspect.getcoroutinestate(coro) for coro in coros] == [inspect.CORO_CLOSED] * 2
        assert [module.calls for module in modules] == [[], []]
        assert [module.status for module in modules] == [ModuleStatus.CREATED] * 2
        assert manager.tasks == {}
        assert manager.running_tasks == set()
        assert rig.bus.listener._task_refs == {}

        sessions = manager.tasks_sessions
        assert list(sessions) == ["a", "b"]
        assert [sessions[name].module for name in ("a", "b")] == modules
        assert [sessions[name].status for name in ("a", "b")] == ["pending", "pending"]
        assert [sessions[name].setup_id for name in ("a", "b")] == ["setups:a", "setups:b"]
        assert sessions["b"].signal_service is rig.bus.service
        assert manager.task_count == 2
        assert SlotLedger.free(manager) == (1, 3, 2, 0)


@pytest.mark.lifecycle
class TestRelease:
    """A registered task has no asyncio task: it is released by ``clean_session`` or ``shutdown``."""

    async def test_clean_session_stops_the_module_and_frees_the_slot_of_that_task_only(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2, max_queued=1)
        manager = rig.manager(RemoteTaskManager)
        kept = await rig.spawn(manager, "kept")
        cleaned = await rig.spawn(manager, "cleaned")
        session = manager.tasks_sessions["cleaned"]

        assert await manager.clean_session("cleaned", "missions:alpha") is True

        assert session.stream_closed
        assert session.module is None
        assert not session.cancelled
        assert session.cancellation_reason == CancellationReason.UNKNOWN
        assert cleaned.calls == ["cleanup"]
        assert cleaned.status == ModuleStatus.STOPPED
        # The callback was never wired here (the worker owns the stream): no frame from this process.
        assert cleaned.frames == []
        assert kept.calls == []
        assert list(manager.tasks_sessions) == ["kept"]
        assert SlotLedger.free(manager) == (1, 2, 1, 0)

        assert await manager.clean_session("cleaned", "missions:alpha") is False
        assert SlotLedger.free(manager) == (1, 2, 1, 0)

    async def test_shutdown_marks_every_session_shutdown_and_releases_all_of_them(self, rig: Rig) -> None:
        rig.settings(max_concurrent=3, max_queued=1)
        manager = rig.manager(RemoteTaskManager)
        modules = [await rig.spawn(manager, name) for name in ("a", "b", "c")]
        sessions = list(manager.tasks_sessions.values())
        sessions[1].cancellation_reason = CancellationReason.TIMEOUT

        await manager.shutdown("missions:ops", timeout=0.5)

        assert [session.cancellation_reason for session in sessions] == [
            CancellationReason.SHUTDOWN,
            CancellationReason.TIMEOUT,
            CancellationReason.SHUTDOWN,
        ]
        assert [module.calls for module in modules] == [["cleanup"]] * 3
        assert [session.module for session in sessions] == [None] * 3
        assert manager.tasks_sessions == {}
        assert manager._shutdown_event.is_set()
        assert SlotLedger.free(manager) == (3, 4, 0, 0)


@pytest.mark.edge_case
class TestCancelReachesTheWorker:
    """The only way this process can stop a remote task is the signal channel."""

    async def test_cancel_task_publishes_a_cancel_for_the_registered_task(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2)
        manager = rig.manager(RemoteTaskManager)
        await rig.spawn(manager, "other", setup_id="setups:other")
        await rig.spawn(manager, "remote", setup_id="setups:remote", setup_version_id="setup_versions:remote-4")

        await manager.cancel_task("remote", "missions:alpha", timeout=0.1)

        assert rig.signals() == [
            (
                "signal_ch:remote",
                {
                    "task_id": "remote",
                    "mission_id": "missions:alpha",
                    "setup_id": "setups:remote",
                    "setup_version_id": "setup_versions:remote-4",
                    "action": "cancel",
                    "payload": {},
                },
            )
        ]

    async def test_cancel_task_releases_the_registered_task_and_no_other(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2)
        manager = rig.manager(RemoteTaskManager)
        other = await rig.spawn(manager, "other")
        remote = await rig.spawn(manager, "remote")

        assert await manager.cancel_task("remote", "missions:alpha", timeout=0.1) is True

        assert remote.calls == ["cleanup"]
        assert other.calls == []
        assert list(manager.tasks_sessions) == ["other"]
        assert SlotLedger.free(manager) == (1, 2, 1, 0)
