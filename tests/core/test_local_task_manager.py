"""LocalTaskManager: what is specific to running the task in-process through TaskExecutor.

The shared admission, cleanup, signal and cancel behaviour is in ``test_base_task_manager.py``. Here:
the run pipeline from ``create_task`` to the released slot, the failure path of ``create_task`` itself,
and the pipeline under load.
"""

from __future__ import annotations

import asyncio
import inspect
from typing import TYPE_CHECKING, Any

import pytest
import pytest_asyncio

from digitalkin.core.task_manager.local_task_manager import LocalTaskManager
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.events import RunErrorCode
from digitalkin.models.module.module import ModuleStatus
from digitalkin.modules import ToolError
from tests.core.task_manager_harness import FakeRedis, ProbeModule, Rig, SlotLedger

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.timeout(30), pytest.mark.comp_core]


@pytest_asyncio.fixture
async def rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Rig]:
    async with Rig(monkeypatch) as rig:
        yield rig


class Bodies:
    """Run bodies of the outcome table."""

    @staticmethod
    async def succeed() -> None:
        await asyncio.sleep(0)

    @staticmethod
    async def refuse() -> None:
        await asyncio.sleep(0)
        msg = "upstream refused"
        raise ToolError(msg, retryable=False)

    @staticmethod
    async def crash() -> None:
        await asyncio.sleep(0)
        msg = "bad row 7"
        raise ValueError(msg)

    @staticmethod
    async def crash_silently() -> None:
        await asyncio.sleep(0)
        raise KeyError


@pytest.mark.lifecycle
@pytest.mark.smoke
class TestRunPipeline:
    """``create_task`` → TaskExecutor → ``module.start`` → cleanup: what the consumer and the ledger see."""

    @pytest.mark.parametrize(
        ("body", "frames", "status", "reason", "module_status"),
        [
            pytest.param(
                Bodies.succeed,
                [("stream.end",)],
                "completed",
                CancellationReason.COMPLETED,
                ModuleStatus.STOPPED,
                id="run-returns",
            ),
            pytest.param(
                Bodies.refuse,
                [("code", RunErrorCode.MODULE_FAILED, "upstream refused"), ("stream.end",)],
                "failed",
                CancellationReason.UNKNOWN,
                ModuleStatus.FAILED,
                id="tool-error",
            ),
            pytest.param(
                Bodies.crash,
                [("code", RunErrorCode.MODULE_FAILED, "ValueError: bad row 7"), ("stream.end",)],
                "failed",
                CancellationReason.UNKNOWN,
                ModuleStatus.FAILED,
                id="other-exception",
            ),
            pytest.param(
                Bodies.crash_silently,
                [("code", RunErrorCode.MODULE_FAILED, "KeyError"), ("stream.end",)],
                "failed",
                CancellationReason.UNKNOWN,
                ModuleStatus.FAILED,
                id="exception-without-text",
            ),
        ],
    )
    async def test_the_run_decides_the_task_outcome_and_the_slot_always_comes_back(
        self,
        rig: Rig,
        body: Any,
        frames: list[tuple[Any, ...]],
        status: str,
        reason: CancellationReason,
        module_status: ModuleStatus,
    ) -> None:
        rig.settings(max_concurrent=2, max_queued=1)
        manager = rig.manager(LocalTaskManager)
        bystander = await rig.spawn(manager, "bystander", hold=True)
        module = rig.module("subject")
        module.body = body

        await manager.create_task("subject", "missions:alpha", module, module.launch())
        session = manager.tasks_sessions["subject"]
        task = manager.tasks["subject"]
        assert task.get_name() == "subject_main"
        # Scheduled, not started: the caller gets control back before the task's first step.
        assert (session.status, session.started_at, module.calls) == ("pending", None, [])
        assert rig.bus.listener._task_sessions["subject"] is session
        await task

        assert task.exception() is None
        assert module.calls == ["initialize", "run", "cleanup"]
        assert module.frames == frames
        assert module.status == module_status
        assert session.status == status
        assert session.cancellation_reason == reason
        assert not session.cancelled
        assert session.module is None
        assert session.created_at <= session.started_at <= session.completed_at

        assert manager.tasks_sessions == {"bystander": bystander.task_session}
        assert manager.running_tasks == {"bystander"}
        assert sorted(rig.bus.listener._task_refs) == ["bystander"]
        assert SlotLedger.free(manager) == (1, 2, 1, 0)
        assert rig.signals() == []

    async def test_a_cleanup_hook_that_raises_does_not_turn_a_delivered_run_into_a_failure(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        """DEV-1108: the outcome is the run's; the slot and the session are released all the same."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("subject")

        async def close_fails() -> None:
            await asyncio.sleep(0)
            msg = "client close failed"
            raise RuntimeError(msg)

        module.cleanup_body = close_fails
        with caplog.at_level("INFO", logger="digitalkin"):
            await manager.create_task("subject", "missions:alpha", module, module.launch())
            session = manager.tasks_sessions["subject"]
            await manager.tasks["subject"]

        assert session.status == "completed"
        assert session.cancellation_reason == CancellationReason.COMPLETED
        assert module.status == ModuleStatus.STOPPED
        assert module.calls == ["initialize", "run", "cleanup"]
        assert "Cleanup of module probe failed, the run's outcome is unchanged" in caplog.text
        assert "Task done: completed in " in caplog.text
        assert manager.tasks_sessions == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)

    async def test_a_failed_module_ends_its_task_as_failed_in_the_log(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("subject")
        module.body = Bodies.refuse

        with caplog.at_level("INFO", logger="digitalkin"):
            await manager.create_task("subject", "missions:alpha", module, module.launch())
            await manager.tasks["subject"]

        done = [record for record in caplog.records if record.message.startswith("Task done: ")]
        assert len(done) == 1
        assert done[0].message.startswith("Task done: failed in ")
        assert (done[0].mission_id, done[0].task_id) == ("missions:alpha", "subject")

    async def test_a_module_without_a_signal_service_runs_unregistered(self, rig: Rig) -> None:
        """No ``context.task_manager``: the task runs, the listener never hears of it."""
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("unwired", signals=False)
        module.body = module.gate.wait

        await manager.create_task("unwired", "missions:alpha", module, module.launch())
        await module.entered.wait()
        assert rig.bus.listener._task_refs == {}
        assert manager.tasks_sessions["unwired"].signal_service is None

        module.gate.set()
        await manager.tasks["unwired"]
        assert module.frames == [("stream.end",)]
        assert SlotLedger.free(manager) == (1, 1, 0, 0)


@pytest.mark.edge_case
class TestCancelDuringFinalize:
    """A cancel that lands while a finished task is being cleaned up: the cleanup ends, the outcome stays."""

    async def test_a_completed_task_cancelled_mid_cleanup_stays_completed_and_is_finalized_once(
        self, rig: Rig, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rig.settings(max_concurrent=1)
        manager = rig.manager(LocalTaskManager)
        module = rig.module("finishing")
        await manager.create_task("finishing", "missions:alpha", module, module.launch())
        session = manager.tasks_sessions["finishing"]
        task = manager.tasks["finishing"]
        # The finalizer, run from the task's own ``finally``, parks in the session cleanup, inside the shield.
        entered, release = asyncio.Event(), asyncio.Event()
        session_cleanup = session.cleanup

        async def held() -> None:
            entered.set()
            await release.wait()
            await session_cleanup()

        monkeypatch.setattr(session, "cleanup", held)
        await rig.until(entered.is_set)
        assert session.status == "completed"

        with caplog.at_level("INFO", logger="digitalkin"):
            task.cancel()
            await asyncio.sleep(0.01)
            assert not task.done()
            release.set()
            # The cleanup the cancel interrupted finishes first; the cancel is then raised (``_cleanup_task``).
            with pytest.raises(asyncio.CancelledError):
                await task
            await asyncio.sleep(0.01)

        assert (session.status, session.cancellation_reason, session.cancelled) == (
            "completed",
            CancellationReason.COMPLETED,
            False,
        )
        assert module.frames == [("stream.end",)]
        assert module.calls == ["initialize", "run", "cleanup"]
        assert "before it started" not in caplog.text
        assert manager.tasks_sessions == {}
        assert manager.tasks == {}
        assert SlotLedger.free(manager) == (1, 1, 0, 0)


@pytest.mark.edge_case
class TestCreateTaskFailure:
    """``create_task`` fails after the session is registered: the caller gets the error, nothing stays behind."""

    async def test_a_broken_listener_registry_fails_the_create_and_releases_everything(self, rig: Rig) -> None:
        rig.settings(max_concurrent=2, max_queued=1)
        manager = rig.manager(LocalTaskManager)
        bystander = await rig.spawn(manager, "bystander", hold=True)
        SharedRedisListener._instances["second-url"] = SharedRedisListener(FakeRedis())  # type: ignore[arg-type]
        module = rig.module("subject")
        coro = module.launch()

        with pytest.raises(RuntimeError, match="singleton invariant violated"):
            await manager.create_task("subject", "missions:alpha", module, coro)
        del SharedRedisListener._instances["second-url"]
        await rig.until(lambda: SlotLedger.free(manager) == (1, 2, 1, 0))

        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert "run" not in module.calls
        assert manager.tasks_sessions == {"bystander": bystander.task_session}
        assert manager.running_tasks == {"bystander"}
        assert "subject" not in rig.bus.listener._task_refs

        # The id and the slot are usable again.
        again = await rig.spawn(manager, "subject")
        await rig.until(lambda: "subject" not in manager.tasks_sessions)
        assert again.frames == [("stream.end",)]
        assert SlotLedger.free(manager) == (1, 2, 1, 0)


@pytest.mark.stress
@pytest.mark.concurrency
class TestUnderLoad:
    """Many tasks through few slots: the limit holds at every instant and the ledger closes at zero."""

    async def test_sixty_tasks_through_five_slots_never_run_more_than_five_at_once(self, rig: Rig) -> None:
        rig.settings(max_concurrent=5, max_queued=60, queue_slot=10.0)
        manager = rig.manager(LocalTaskManager)
        running = 0
        peak = 0
        modules: list[ProbeModule] = []

        async def work() -> None:
            nonlocal running, peak
            running += 1
            peak = max(peak, running)
            await asyncio.sleep(0.002)
            running -= 1

        for number in range(60):
            module = rig.module(f"load-{number}")
            module.body = work
            modules.append(module)

        await asyncio.gather(*[
            manager.create_task(f"load-{number}", "missions:alpha", module, module.launch())
            for number, module in enumerate(modules)
        ])
        # A session is popped inside its task's finalizer: the listener drops the task a few loop turns later.
        await rig.until(lambda: not manager.tasks_sessions and not rig.bus.listener._task_refs, timeout=10.0)

        assert peak == 5
        assert [module.frames for module in modules] == [[("stream.end",)]] * 60
        assert [module.calls for module in modules] == [["initialize", "run", "cleanup"]] * 60
        assert manager.tasks == {}
        assert rig.bus.listener._counters["subscribed"] == 60
        assert SlotLedger.free(manager) == (5, 65, 0, 0)

    async def test_cancelling_every_other_task_mid_run_cancels_those_and_only_those(self, rig: Rig) -> None:
        rig.settings(max_concurrent=20, max_queued=5)
        manager = rig.manager(LocalTaskManager)
        modules = [await rig.spawn(manager, f"race-{number}", hold=True) for number in range(20)]

        results = await asyncio.gather(*[
            manager.cancel_task(f"race-{number}", "missions:alpha", grace_period=2.0) for number in range(0, 20, 2)
        ])
        for module in modules[1::2]:
            module.gate.set()
        await rig.until(lambda: not manager.tasks_sessions)

        assert results == [True] * 10
        assert [module.frames for module in modules[0::2]] == [
            [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        ] * 10
        assert [module.frames for module in modules[1::2]] == [[("stream.end",)]] * 10
        assert SlotLedger.free(manager) == (20, 25, 0, 0)
