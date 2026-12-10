"""Convergence of the three views of a task's end: its output stream, its session and the manager.

Contract (``docs/gateway_protocol.md``): "every stream ends with exactly one ``stream.end``"; a cancelled task
"ends with ``stream.cancelled`` then ``stream.end``, so a cancel is distinguishable from a normal finish.
Repeated cancels are no-ops"; "the SDK's internal ``stop`` signal is a hard cancel that only records a
different reason". ``CLAUDE.md`` (Signal Flow): the first cancel only reaches ``task.cancel()``;
``SingleJobManager.stop()`` cancels live tasks with reason ``shutdown``.

Each case runs the production chain (``SingleJobManager`` → ``LocalTaskManager`` → ``TaskExecutor`` →
``TaskSession`` → a real module and trigger handler) and delivers signals through ``SharedRedisListener`` from
a pub/sub connection, the only fake. The stream is what the output callback received, read after a protobuf
``Struct`` round-trip. One execution slot is configured, so a slot that is not given back fails the follow-up
task every case ends with.
"""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.module.module import ModuleStatus
from tests.advanced.cross_cutting_support import Pipeline, Waiter

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.task_session import TaskSession

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]


@pytest.fixture
async def pipeline(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Pipeline]:
    env = {
        "DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "1",
        "DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS": "0",
        "DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT": "0.5",
    }
    async with Pipeline.open(monkeypatch, env) as opened:
        yield opened


class Ending:
    """What a task left behind once it is over, read from every place that records it."""

    @staticmethod
    async def reached(session: TaskSession) -> None:
        # ``TaskSession.cleanup`` drops its module last, after ``module.stop()`` wrote the terminators.
        await Waiter.until(lambda: session.module is None, what=f"task {session.task_id} to be cleaned up")
        for _ in range(5):
            await asyncio.sleep(0)

    @staticmethod
    async def assert_released(pipeline: Pipeline, session: TaskSession) -> None:
        """Nothing of the task is left in the manager or the listener, and its slot serves the next task."""
        task_id = session.task_id
        assert task_id not in pipeline.manager.tasks_sessions
        assert task_id not in pipeline.manager.tasks
        payload = {"action": "cancel", "task_id": task_id, "probe": "after-the-end"}
        assert pipeline.listener.dispatch_signal(task_id, payload, json.dumps(payload)) is False
        assert session.stream_closed
        assert session.completed_at is not None

        async def follow_up(context: Any) -> None:
            await pipeline.emit(context, "served")

        next_session, _ = await pipeline.run(f"{task_id}-next", follow_up)
        await Ending.reached(next_session)
        assert pipeline.protocols(f"{task_id}-next") == ["cross_cutting_out", "stream.end"]


@pytest.mark.lifecycle
class TestTerminalStates:
    """However a task ends, stream, session and module tell the same story and the stream ends once."""

    async def test_completed_task(self, pipeline: Pipeline) -> None:
        async def script(context: Any) -> None:
            await pipeline.emit(context, "first")
            await pipeline.emit(context, {"count": 3, "ratio": 0.1})

        session, _ = await pipeline.run("t-ok", script)
        await Ending.reached(session)

        assert pipeline.protocols("t-ok") == ["cross_cutting_out", "cross_cutting_out", "stream.end"]
        assert [f["root"].get("value") for f in pipeline.frames["t-ok"][:2]] == [
            "first",
            {"count": 3, "ratio": 0.1},
        ]
        assert (session.status, session.cancellation_reason) == ("completed", CancellationReason.COMPLETED)
        assert not session.cancelled
        assert pipeline.modules["t-ok"].status == ModuleStatus.STOPPED
        assert pipeline.events == ["initialize:t-ok", "handle:t-ok", "cleanup:t-ok"]
        await Ending.assert_released(pipeline, session)

    async def test_failed_task_reports_the_failure_then_still_ends_the_stream(self, pipeline: Pipeline) -> None:
        async def script(context: Any) -> None:
            await pipeline.emit(context, "before the crash")
            msg = "disk quota exceeded"
            raise OSError(msg)

        session, _ = await pipeline.run("t-fail", script)
        await Ending.reached(session)

        assert pipeline.protocols("t-fail") == ["cross_cutting_out", "<code:MODULE_FAILED>", "stream.end"]
        assert pipeline.frames["t-fail"][1] == {
            "code": "MODULE_FAILED",
            "message": "OSError: disk quota exceeded",
            "short_description": "Module execution failed",
            "retryable": None,
        }
        assert session.status == "failed"
        assert not session.cancelled
        assert pipeline.modules["t-fail"].status == ModuleStatus.FAILED
        await Ending.assert_released(pipeline, session)

    @pytest.mark.parametrize(
        ("action", "reason"),
        [
            ("cancel", CancellationReason.SIGNAL_SERVICE_CANCEL),
            ("stop", CancellationReason.SIGNAL_SERVICE_STOP),
        ],
    )
    async def test_signalled_task_ends_cancelled_with_the_reason_of_its_signal(
        self, pipeline: Pipeline, action: str, reason: CancellationReason
    ) -> None:
        running = asyncio.Event()

        async def script(context: Any) -> None:
            await pipeline.emit(context, "partial")
            running.set()
            await asyncio.sleep(60)
            await pipeline.emit(context, "never sent")

        session, _ = await pipeline.run("t-signal", script)
        await running.wait()
        await pipeline.bus.signal("t-signal", action=action, task_id="t-signal")
        await Ending.reached(session)

        assert pipeline.protocols("t-signal") == ["cross_cutting_out", "stream.cancelled", "stream.end"]
        assert pipeline.frames["t-signal"][1]["root"]["reason"] == reason.value
        assert (session.status, session.cancellation_reason) == ("cancelled", reason)
        assert (session.cancelled, session.pending_signal_action) == (True, "")
        assert pipeline.events == ["initialize:t-signal", "handle:t-signal", "cleanup:t-signal"]
        await Ending.assert_released(pipeline, session)

    async def test_cancel_with_no_recorded_cause_is_recorded_as_unknown_everywhere(self, pipeline: Pipeline) -> None:
        # ``docs/gateway_protocol.md``: "A cancel the user did not ask for (server shutdown, timeout, a failed
        # service, an unknown cause) ends on ``RUN_ERROR`` ``RUN_INTERRUPTED``. Both are followed by
        # ``stream.cancelled`` carrying the cause"; ``SIGNAL_SERVICE_CANCEL`` is a "Cancel via TaskManagerStrategy
        # signal service", which this one is not.
        running = asyncio.Event()

        async def script(context: Any) -> None:
            running.set()
            await asyncio.sleep(60)

        session, task = await pipeline.run("t-orphan", script)
        await running.wait()

        # Nobody recorded why: no signal, no manager reason, as when ``asyncio.wait_for`` gives up on the task.
        task.cancel()
        await Ending.reached(session)

        assert pipeline.protocols("t-orphan") == ["stream.cancelled", "stream.end"]
        assert pipeline.frames["t-orphan"][0]["root"]["reason"] == CancellationReason.UNKNOWN.value
        assert session.cancellation_reason == CancellationReason.UNKNOWN

    @pytest.mark.parametrize("cancelled", [False, True], ids=["completed", "cancelled"])
    async def test_output_sent_while_the_module_cleans_up_lands_before_the_terminators(
        self, pipeline: Pipeline, cancelled: bool
    ) -> None:
        # ``stream.end`` is the "**Last** entry on every stream. Always present, no exceptions", and
        # ``stream.cancelled`` is "immediately followed by ``stream.end``": what ``cleanup()`` sends comes first.
        running = asyncio.Event()

        async def farewell() -> None:
            await pipeline.emit(pipeline.modules["t-bye"].context, "farewell")

        async def script(context: Any) -> None:
            await pipeline.emit(context, "work")
            running.set()
            if cancelled:
                await asyncio.sleep(60)

        pipeline.cleanups["t-bye"] = farewell
        session, _ = await pipeline.run("t-bye", script)
        await running.wait()
        if cancelled:
            await pipeline.bus.signal("t-bye", action="cancel", task_id="t-bye")
        await Ending.reached(session)

        terminators = ["stream.cancelled", "stream.end"] if cancelled else ["stream.end"]
        assert pipeline.protocols("t-bye") == ["cross_cutting_out", "cross_cutting_out", *terminators]
        assert [frame["root"]["value"] for frame in pipeline.frames["t-bye"][:2]] == ["work", "farewell"]
        await Ending.assert_released(pipeline, session)

    async def test_manager_stop_cancels_running_tasks_with_reason_shutdown(self, pipeline: Pipeline) -> None:
        running = asyncio.Event()

        async def script(context: Any) -> None:
            running.set()
            await asyncio.sleep(60)

        session, task = await pipeline.run("t-shutdown", script)
        await running.wait()

        await pipeline.manager.stop()

        assert task.done()
        assert pipeline.protocols("t-shutdown") == ["stream.cancelled", "stream.end"]
        assert pipeline.frames["t-shutdown"][0]["root"]["reason"] == "shutdown"
        assert (session.status, session.cancellation_reason) == ("cancelled", CancellationReason.SHUTDOWN)
        assert pipeline.manager.tasks_sessions == {}
        assert pipeline.bus.live == [], "the signal subscription outlived the manager"


@pytest.mark.concurrency
class TestCancelTiming:
    """A cancel may land at any point of the task's life: the three views must still agree."""

    async def test_cancel_before_the_first_step_never_runs_the_handler(self, pipeline: Pipeline) -> None:
        module, setup_data, callback = await pipeline.preload("t-early")
        await pipeline.start("t-early", module, setup_data, callback)
        session = pipeline.manager.tasks_sessions["t-early"]
        payload = {"action": "cancel", "task_id": "t-early"}

        # No await since ``run_instance`` returned: the task exists and is registered, but has not started.
        assert pipeline.listener.dispatch_signal("t-early", payload, json.dumps(payload)) is True
        await Ending.reached(session)

        assert pipeline.events == ["initialize:t-early", "cleanup:t-early"]
        assert pipeline.protocols("t-early") == ["stream.cancelled", "stream.end"]
        assert pipeline.frames["t-early"][0]["root"]["reason"] == "signal_service_cancel"
        assert (session.status, session.cancellation_reason) == (
            "cancelled",
            CancellationReason.SIGNAL_SERVICE_CANCEL,
        )
        assert session.started_at is None
        await Ending.assert_released(pipeline, session)

    async def test_cancel_for_another_task_leaves_this_one_alone(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with Pipeline.open(monkeypatch, {"DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "3"}) as wide:
            release, running = asyncio.Event(), {name: asyncio.Event() for name in ("t-1", "t-10", "t-2")}

            async def script(context: Any) -> None:
                running[context.session.job_id].set()
                await release.wait()
                await wide.emit(context, f"done by {context.session.job_id}")

            sessions = {name: (await wide.run(name, script))[0] for name in running}
            await asyncio.gather(*(event.wait() for event in running.values()))

            # ``t-1`` is a prefix of ``t-10``: only the exact id is cancelled.
            await wide.bus.signal("t-10", action="cancel", task_id="t-10")
            await Ending.reached(sessions["t-10"])
            release.set()
            await Ending.reached(sessions["t-1"])
            await Ending.reached(sessions["t-2"])

            assert wide.protocols("t-10") == ["stream.cancelled", "stream.end"]
            assert {name: s.status for name, s in sessions.items()} == {
                "t-1": "completed",
                "t-10": "cancelled",
                "t-2": "completed",
            }
            for name in ("t-1", "t-2"):
                assert wide.protocols(name) == ["cross_cutting_out", "stream.end"]
                assert wide.frames[name][0]["root"]["value"] == f"done by {name}"

    async def test_cancel_after_the_end_changes_nothing(self, pipeline: Pipeline) -> None:
        async def script(context: Any) -> None:
            await pipeline.emit(context, "all of it")

        session, _ = await pipeline.run("t-late", script)
        await Ending.reached(session)
        before = list(pipeline.frames["t-late"])

        await pipeline.bus.signal("t-late", action="cancel", task_id="t-late")

        assert pipeline.frames["t-late"] == before
        assert pipeline.protocols("t-late") == ["cross_cutting_out", "stream.end"]
        assert (session.status, session.cancellation_reason) == ("completed", CancellationReason.COMPLETED)
        assert not session.cancelled

    async def test_cancel_during_stop_still_ends_the_stream_exactly_once(self, pipeline: Pipeline) -> None:
        stopping = asyncio.Event()

        async def slow_cleanup() -> None:
            stopping.set()
            await asyncio.sleep(60)

        async def script(context: Any) -> None:
            await pipeline.emit(context, "all of it")

        pipeline.cleanups["t-stopping"] = slow_cleanup
        session, _ = await pipeline.run("t-stopping", script)
        await stopping.wait()
        await pipeline.bus.signal("t-stopping", action="cancel", task_id="t-stopping")
        await Ending.reached(session)

        protocols = pipeline.protocols("t-stopping")
        assert protocols.count("stream.end") == 1, f"stream left without its terminator: {protocols}"
        assert protocols[-1] == "stream.end"


@pytest.mark.concurrency
@pytest.mark.edge_case
class TestExecutionSlot:
    """The single slot every case relies on is real: a second task is refused while the first one holds it."""

    async def test_second_task_is_refused_while_the_only_slot_is_held_then_served_once_it_is_released(
        self, pipeline: Pipeline
    ) -> None:
        running, release = asyncio.Event(), asyncio.Event()

        async def holder(context: Any) -> None:
            running.set()
            await release.wait()
            await pipeline.emit(context, "held the slot")

        session, _ = await pipeline.run("t-holder", holder)
        await running.wait()
        module, setup_data, callback = await pipeline.preload("t-refused")

        # ``DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS`` 0: wait up to ``TASK_WAIT_TIMEOUT`` (0.5 s), then refuse.
        with pytest.raises(RuntimeError, match=r"^Maximum concurrent tasks \(1\) reached, waited 0\.5s$"):
            await pipeline.start("t-refused", module, setup_data, callback)

        assert "t-refused" not in pipeline.manager.tasks_sessions
        assert pipeline.events == ["initialize:t-holder", "handle:t-holder", "initialize:t-refused"]
        release.set()
        await Ending.reached(session)
        assert pipeline.protocols("t-holder") == ["cross_cutting_out", "stream.end"]
        assert pipeline.protocols("t-refused") == []
        await Ending.assert_released(pipeline, session)


@pytest.mark.idempotency
class TestRepeatedSignals:
    """Only the first cancel or stop acts; whatever follows is a no-op, whatever its payload."""

    async def test_later_signals_do_not_interrupt_the_stop_nor_change_its_reason(self, pipeline: Pipeline) -> None:
        running, stopping, finish_stop = asyncio.Event(), asyncio.Event(), asyncio.Event()
        cleanup_completed: list[bool] = []

        async def slow_cleanup() -> None:
            stopping.set()
            await finish_stop.wait()
            cleanup_completed.append(True)

        async def script(context: Any) -> None:
            running.set()
            await asyncio.sleep(60)

        pipeline.cleanups["t-twice"] = slow_cleanup
        session, _ = await pipeline.run("t-twice", script)
        await running.wait()
        await pipeline.bus.signal("t-twice", action="stop", task_id="t-twice", published_at_ns=1)
        await stopping.wait()

        # The module is now inside stop(): a second task.cancel() here would abort its cleanup.
        await pipeline.bus.signal("t-twice", action="cancel", task_id="t-twice", published_at_ns=2)
        await pipeline.bus.signal("t-twice", action="stop", task_id="t-twice", published_at_ns=3)
        await pipeline.bus.signal("t-twice", action="stop", task_id="t-twice", published_at_ns=1)
        finish_stop.set()
        await Ending.reached(session)

        assert cleanup_completed == [True]
        assert pipeline.protocols("t-twice") == ["stream.cancelled", "stream.end"]
        assert pipeline.frames["t-twice"][0]["root"]["reason"] == "signal_service_stop"
        assert (session.status, session.cancellation_reason) == (
            "cancelled",
            CancellationReason.SIGNAL_SERVICE_STOP,
        )
        await Ending.assert_released(pipeline, session)

    async def test_signal_that_is_neither_cancel_nor_stop_does_not_end_the_task(self, pipeline: Pipeline) -> None:
        running, release = asyncio.Event(), asyncio.Event()

        async def script(context: Any) -> None:
            running.set()
            await release.wait()
            await pipeline.emit(context, "finished on its own")

        session, _ = await pipeline.run("t-other", script)
        await running.wait()

        for action in ("start", "pause", "cancelled", ""):
            await pipeline.bus.signal("t-other", action=action, task_id="t-other")
        await pipeline.bus.signal("t-other", task_id="t-other")
        release.set()
        await Ending.reached(session)

        assert pipeline.protocols("t-other") == ["cross_cutting_out", "stream.end"]
        assert (session.status, session.cancellation_reason) == ("completed", CancellationReason.COMPLETED)
