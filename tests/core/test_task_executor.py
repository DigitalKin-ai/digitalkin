"""TaskExecutor: one asyncio task per module run, its outcome, its cancel cause and its finalizer.

The executor is driven directly with a real ``TaskSession`` and a real ``BaseModule`` subclass; a cancel
arrives the production way, through ``SharedRedisListener.dispatch_signal`` (pending action + ``task.cancel()``).
"""

from __future__ import annotations

import asyncio
import gc
import inspect
import json
import logging
import re
import time
import weakref
from typing import TYPE_CHECKING, Any

import pytest
import pytest_asyncio

from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.core.task_manager.task_executor import TaskExecutor
from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.events import RunErrorCode
from digitalkin.models.module.module import ModuleStatus
from digitalkin.modules import ToolError
from tests.core.task_manager_harness import FakeRedis, ProbeModule, Rig

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Coroutine

pytestmark = [pytest.mark.timeout(30), pytest.mark.comp_core]


@pytest_asyncio.fixture
async def rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Rig]:
    async with Rig(monkeypatch) as rig:
        yield rig


class StatusStoreDown(TaskSession):
    """A session whose status write fails for the statuses in ``refused`` (the status backend is down)."""

    refused: frozenset[str] = frozenset()

    async def set_status(self, value: str) -> None:
        if value in self.refused:
            msg = f"status store down, cannot write {value}"
            raise ConnectionError(msg)
        await super().set_status(value)


class Run:
    """One executor run: the module, its session, the finalizer calls and the session state each one saw."""

    def __init__(
        self, rig: Rig, task_id: str, *, signals: bool = True, session_cls: type[TaskSession] = TaskSession
    ) -> None:
        self.rig = rig
        self.task_id = task_id
        self.executor = TaskExecutor()
        self.module: ProbeModule = rig.module(task_id, signals=signals)
        self.session = session_cls(task_id, "missions:alpha", self.module)
        self.finalized: list[tuple[str, bool]] = []
        self.published_at_ns = 0
        self.task: asyncio.Task[None]

    async def finalize(self) -> None:
        """Stands for ``manager._cleanup_task``: records the state it is called in, then cleans the session."""
        self.finalized.append((self.session.status, self.session.completed_at is not None))
        await self.session.cleanup()

    async def start(self, coro: Coroutine[Any, Any, None] | None = None) -> asyncio.Task[None]:
        self.task = await self.executor.execute_task(
            self.task_id,
            "missions:alpha",
            self.module.launch() if coro is None else coro,
            self.session,
            on_finalize=self.finalize,
        )
        return self.task

    def signal(self, action: str) -> bool:
        """Deliver a signal exactly as the listen loop does once it has parsed the PubSub message.

        The body has the gateway's shape (``gateway_servicer`` cancel): action, task id and the publish stamp.
        """
        self.published_at_ns = time.time_ns()
        data = {"action": action, "task_id": self.task_id, "published_at_ns": self.published_at_ns}
        return self.rig.bus.listener.dispatch_signal(self.task_id, data, json.dumps(data))


@pytest.mark.contract
class TestOutcome:
    """How the coroutine ends decides the session status; the module status decides between failed and completed."""

    async def test_a_returning_coroutine_completes_the_task(self, rig: Rig) -> None:
        run = Run(rig, "done")

        task = await run.start()
        assert task.get_name() == "done_main"
        assert run.session.status == "pending"
        await task

        assert run.session.status == "completed"
        assert run.session.cancellation_reason == CancellationReason.COMPLETED
        assert not run.session.cancelled
        assert run.session.created_at <= run.session.started_at <= run.session.completed_at
        assert run.session._last_exception is None
        assert run.module.frames == [("stream.end",)]
        assert run.finalized == [("completed", True)]

    async def test_a_module_that_reports_its_own_failure_fails_the_task(self, rig: Rig) -> None:
        """``module.start`` swallows the run's error and returns: only the module status tells."""
        run = Run(rig, "refused")

        async def refuse() -> None:
            await asyncio.sleep(0)
            msg = "upstream refused"
            raise ToolError(msg, retryable=True)

        run.module.body = refuse
        await (await run.start())

        assert run.task.exception() is None
        assert run.module.status == ModuleStatus.FAILED
        assert run.session.status == "failed"
        assert run.session.cancellation_reason == CancellationReason.UNKNOWN
        assert run.session._last_exception is None
        assert run.module.frames == [("code", RunErrorCode.MODULE_FAILED, "upstream refused"), ("stream.end",)]
        assert run.finalized == [("failed", True)]

    async def test_an_exception_escaping_the_coroutine_fails_the_task_and_is_recorded(self, rig: Rig) -> None:
        run = Run(rig, "escaped")

        async def explode_in_the_coroutine() -> None:
            await asyncio.sleep(0)
            msg = "row 12 has no id"
            raise LookupError(msg)

        await (await run.start(explode_in_the_coroutine()))

        assert run.task.exception() is None
        assert run.session.status == "failed"
        assert run.session.cancellation_reason == CancellationReason.UNKNOWN
        assert run.session._last_exception == "row 12 has no id"
        assert run.session._last_traceback.rstrip().endswith("LookupError: row 12 has no id")
        assert "explode_in_the_coroutine" in run.session._last_traceback
        assert run.session.started_at <= run.session.completed_at
        assert run.finalized == [("failed", True)]

    @pytest.mark.security
    async def test_the_message_of_a_tool_error_stays_out_of_the_log(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        async def fails() -> None:
            await asyncio.sleep(0)
            msg = "Server says: pr1vate"
            raise ToolError(msg)

        with caplog.at_level("INFO", logger="digitalkin"):
            await (await Run(rig, "quoting").start(fails()))

        assert "Task failed" in caplog.text
        assert ", in fails\n" in caplog.text
        assert "pr1vate" not in caplog.text

    async def test_a_status_write_that_fails_is_a_failed_task_whose_coroutine_never_runs(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The run is not started on a status nobody could record; its coroutine is closed, not leaked.

        The task did take its first step: the before-first-step backstop must stay idle, or it would rewrite the
        failure as a cancel and finalize the task a second time. It runs from a done-callback, so the outcome is
        read only once the loop has had the turns to run it.
        """
        run = Run(rig, "unrecorded", session_cls=StatusStoreDown)
        run.session.refused = frozenset({"running"})
        coro = run.module.launch()

        with caplog.at_level("INFO", logger="digitalkin"):
            await (await run.start(coro))
            await asyncio.sleep(0.01)

        assert run.executor._backstops == set()
        assert "before it started" not in caplog.text
        assert not run.session.cancelled
        assert run.task.exception() is None
        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert run.module.calls == ["cleanup"]
        assert run.session.status == "failed"
        assert run.session._last_exception == "status store down, cannot write running"
        assert run.session.cancellation_reason == CancellationReason.UNKNOWN
        assert run.session.started_at <= run.session.completed_at
        assert run.finalized == [("failed", True)]

    async def test_a_finalizer_that_raises_is_contained(self, rig: Rig, caplog: pytest.LogCaptureFixture) -> None:
        run = Run(rig, "leaky")
        calls = 0

        async def broken_finalizer() -> None:
            nonlocal calls
            calls += 1
            await asyncio.sleep(0)
            msg = "cleanup backend gone"
            raise ConnectionError(msg)

        with caplog.at_level("ERROR", logger="digitalkin"):
            task = await run.executor.execute_task(
                "leaky", "missions:alpha", run.module.launch(), run.session, on_finalize=broken_finalizer
            )
            await task

        assert task.exception() is None
        assert calls == 1
        assert run.session.status == "completed"
        leaked = [record for record in caplog.records if "Task cleanup failed" in record.message]
        assert len(leaked) == 1
        assert (leaked[0].mission_id, leaked[0].task_id) == ("missions:alpha", "leaky")

    async def test_without_a_finalizer_the_session_is_left_to_its_owner(self, rig: Rig) -> None:
        run = Run(rig, "bare")

        task = await run.executor.execute_task("bare", "missions:alpha", run.module.launch(), run.session)
        await task

        assert run.session.status == "completed"
        assert run.session.completed_at is not None
        assert run.session.module is run.module
        assert not run.session._cleanup_done


@pytest.mark.lifecycle
class TestCancelCause:
    """The reason written on the stream and the reason recorded on the session, for every recorded cause."""

    @pytest.mark.parametrize(
        ("action", "manager_reason", "expected"),
        [
            ("cancel", CancellationReason.UNKNOWN, CancellationReason.SIGNAL_SERVICE_CANCEL),
            ("stop", CancellationReason.UNKNOWN, CancellationReason.SIGNAL_SERVICE_STOP),
            ("cancel", CancellationReason.SHUTDOWN, CancellationReason.SHUTDOWN),
            ("stop", CancellationReason.SHUTDOWN, CancellationReason.SIGNAL_SERVICE_STOP),
            ("cancel", CancellationReason.TIMEOUT, CancellationReason.TIMEOUT),
            ("stop", CancellationReason.TIMEOUT, CancellationReason.SIGNAL_SERVICE_STOP),
        ],
    )
    async def test_a_signalled_task_says_the_same_cause_on_the_stream_and_on_the_session(
        self,
        rig: Rig,
        action: str,
        manager_reason: CancellationReason,
        expected: CancellationReason,
    ) -> None:
        run = Run(rig, "signalled")
        run.module.body = run.module.gate.wait
        await run.start()
        assert (run.session.status, run.session.started_at) == ("pending", None)
        await run.module.entered.wait()
        assert run.session.status == "running"
        assert run.session.created_at <= run.session.started_at
        assert run.session.completed_at is None
        run.session.cancellation_reason = manager_reason

        assert run.signal(action) is True
        assert run.session.pending_signal_action == action
        assert run.session.last_signal_published_ns == run.published_at_ns > 0
        await run.task

        assert not run.task.cancelled()
        assert run.module.frames == [("stream.cancelled", expected.value), ("stream.end",)]
        assert run.session.cancellation_reason == expected
        assert run.session.status == "cancelled"
        assert run.session.cancelled
        assert not run.session.pending_signal_action
        assert run.session.last_signal_published_ns == 0
        assert run.module.status == ModuleStatus.STOPPED
        assert run.finalized == [("cancelled", True)]
        assert run.module.calls == ["initialize", "run", "cleanup"]

    @pytest.mark.parametrize("manager_reason", [CancellationReason.SHUTDOWN, CancellationReason.TIMEOUT])
    async def test_a_manager_cancel_without_a_signal_carries_the_managers_reason(
        self, rig: Rig, manager_reason: CancellationReason
    ) -> None:
        run = Run(rig, "forced")
        run.module.body = run.module.gate.wait
        await run.start()
        await run.module.entered.wait()

        run.session.cancellation_reason = manager_reason
        run.task.cancel()
        await run.task

        assert run.module.frames == [("stream.cancelled", manager_reason.value), ("stream.end",)]
        assert run.session.cancellation_reason == manager_reason
        assert run.session.status == "cancelled"

    async def test_a_cancel_nobody_explained_reads_the_same_on_the_stream_and_on_the_session(self, rig: Rig) -> None:
        run = Run(rig, "unexplained")
        run.module.body = run.module.gate.wait
        await run.start()
        await run.module.entered.wait()

        run.task.cancel()
        await run.task

        [cancelled, end] = run.module.frames
        assert end == ("stream.end",)
        assert cancelled == ("stream.cancelled", run.session.cancellation_reason.value)

    async def test_a_second_signal_while_the_task_unwinds_is_refused(self, rig: Rig) -> None:
        run = Run(rig, "unwinding")
        run.module.body = run.module.gate.wait
        run.module.cleanup_body = run.module.cleaning.wait
        await run.start()
        await run.module.entered.wait()

        assert run.signal("cancel") is True
        await asyncio.sleep(0)
        assert run.signal("stop") is False
        await run.task

        assert run.module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]
        assert run.session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_CANCEL
        assert run.signal("cancel") is False


@pytest.mark.edge_case
class TestCancelBeforeFirstStep:
    """A task cancelled before ``_run`` starts never enters its ``finally``: the done-callback finalizes it."""

    async def test_the_backstop_cancels_the_session_closes_the_coroutine_and_finalizes_once(self, rig: Rig) -> None:
        run = Run(rig, "early")
        await run.module.preload()
        coro = run.module.launch()

        await run.start(coro)
        assert run.signal("stop") is True
        with pytest.raises(asyncio.CancelledError):
            await run.task
        await rig.until(lambda: not run.executor._backstops and bool(run.finalized))

        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
        assert run.module.calls == ["initialize", "cleanup"]
        assert run.module.frames == [("stream.cancelled", "signal_service_stop"), ("stream.end",)]
        assert run.session.status == "cancelled"
        assert run.session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_STOP
        assert not run.session.pending_signal_action
        assert run.session.started_at is None
        assert run.session.completed_at >= run.session.created_at
        assert run.finalized == [("cancelled", True)]
        assert rig.bus.listener._task_refs == {}

    async def test_the_backstop_survives_a_garbage_collection_while_it_waits(self, rig: Rig) -> None:
        """The event loop keeps only weak references to tasks: an unreferenced backstop could be collected mid-finalize.

        The finalizer parks on a future nothing else references, so only the executor can keep the backstop alive.
        """
        run = Run(rig, "early")
        await run.module.preload()
        parked: list[weakref.ref[asyncio.Future[None]]] = []

        async def finalize_after_a_wait() -> None:
            waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            parked.append(weakref.ref(waiter))
            await waiter
            await run.finalize()

        task = await run.executor.execute_task(
            "early", "missions:alpha", run.module.launch(), run.session, on_finalize=finalize_after_a_wait
        )
        assert run.signal("cancel") is True
        with pytest.raises(asyncio.CancelledError):
            await task
        await rig.until(lambda: bool(parked))
        del task

        gc.collect()

        waiter = parked[0]()
        assert waiter is not None, "the backstop and its finalizer were garbage-collected before they finished"
        waiter.set_result(None)
        del waiter
        await rig.until(lambda: not run.executor._backstops and bool(run.finalized))
        assert run.finalized == [("cancelled", True)]
        assert run.module.frames == [("stream.cancelled", "signal_service_cancel"), ("stream.end",)]

    async def test_the_backstop_stays_idle_for_a_task_that_started(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Completed, failed and cancelled-in-flight tasks are finalized by ``_run`` alone: exactly once.

        The outcome is read after the done-callbacks ran: a backstop that fired would rewrite it as cancelled.
        """
        runs = [Run(rig, name) for name in ("completes", "fails", "cancelled")]

        async def fail() -> None:
            await asyncio.sleep(0)
            msg = "no"
            raise ToolError(msg)

        runs[1].module.body = fail
        runs[2].module.body = runs[2].module.gate.wait
        with caplog.at_level("INFO"):
            for run in runs:
                await run.start()
            await runs[2].module.entered.wait()
            runs[2].signal("cancel")
            await asyncio.gather(*[run.task for run in runs])
            await asyncio.sleep(0.01)

        assert [run.finalized for run in runs] == [
            [("completed", True)],
            [("failed", True)],
            [("cancelled", True)],
        ]
        assert [(run.session.status, run.session.cancellation_reason) for run in runs] == [
            ("completed", CancellationReason.COMPLETED),
            ("failed", CancellationReason.UNKNOWN),
            ("cancelled", CancellationReason.SIGNAL_SERVICE_CANCEL),
        ]
        assert [run.session.cancelled for run in runs] == [False, False, True]
        assert [run.executor._backstops for run in runs] == [set(), set(), set()]
        assert [message for message in caplog.messages if message.startswith("Background task")] == []
        # One "Task done" line per task, whatever the end: the backstop's would say "before it started".
        done = {r.task_id: r.getMessage() for r in caplog.records if r.getMessage().startswith("Task done: ")}  # type: ignore[attr-defined]
        assert len([message for message in caplog.messages if message.startswith("Task done: ")]) == 3
        assert re.fullmatch(r"Task done: completed in \d+\.\d\d s", done["completes"])
        assert re.fullmatch(r"Task done: failed in \d+\.\d\d s", done["fails"])
        assert re.fullmatch(r"Task done: cancelled in \d+\.\d\d s \(signal_service_cancel\)", done["cancelled"])

    async def test_a_task_cancelled_before_its_first_step_says_so_in_its_end_line(
        self, rig: Rig, caplog: pytest.LogCaptureFixture
    ) -> None:
        run = Run(rig, "early")
        await run.module.preload()

        with caplog.at_level("INFO"):
            await run.start()
            assert run.signal("cancel") is True
            with pytest.raises(asyncio.CancelledError):
                await run.task
            await rig.until(lambda: not run.executor._backstops)

        done = [r for r in caplog.records if r.getMessage().startswith("Task done: ")]
        assert [(r.getMessage(), r.task_id) for r in done] == [  # type: ignore[attr-defined]
            ("Task done: cancelled before it started (signal_service_cancel)", "early")
        ]

    async def test_a_backstop_that_dies_is_named_in_the_log(self, rig: Rig, caplog: pytest.LogCaptureFixture) -> None:
        """The backstop is a fire-and-forget task: its failure must not vanish with it."""
        run = Run(rig, "early", session_cls=StatusStoreDown)
        run.session.refused = frozenset({"cancelled"})
        await run.module.preload()

        with caplog.at_level("ERROR"):
            await run.start()
            assert run.signal("cancel") is True
            with pytest.raises(asyncio.CancelledError):
                await run.task
            await rig.until(lambda: not run.executor._backstops)

        assert [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR] == [
            "Background task 'early_backstop' failed with ConnectionError: status store down, cannot write cancelled"
        ]


@pytest.mark.unit
class TestSignalRegistration:
    """The executor registers the task with the process listener when the session can receive signals."""

    async def test_the_task_is_registered_while_it_runs_and_dropped_when_it_ends(self, rig: Rig) -> None:
        first = Run(rig, "first")
        second = Run(rig, "second")
        for run in (first, second):
            run.module.body = run.module.gate.wait
            await run.start()
        listener = rig.bus.listener

        assert listener._task_refs == {"first": first.task, "second": second.task}
        assert listener._task_sessions == {"first": first.session, "second": second.session}

        await second.module.entered.wait()
        second.module.gate.set()
        await second.task
        await asyncio.sleep(0)

        assert listener._task_refs == {"first": first.task}
        assert listener._task_sessions == {"first": first.session}

    async def test_a_session_without_a_signal_service_is_not_registered(self, rig: Rig) -> None:
        run = Run(rig, "config-setup", signals=False)
        run.module.body = run.module.gate.wait

        await run.start()
        await run.module.entered.wait()

        assert run.session.signal_service is None
        assert rig.bus.listener._task_refs == {}
        assert run.signal("cancel") is False
        run.module.gate.set()
        await run.task
        assert run.session.status == "completed"

    @pytest.mark.parametrize("listener_state", ["absent", "not-started"])
    async def test_the_task_still_runs_when_it_cannot_be_registered(
        self, rig: Rig, caplog: pytest.LogCaptureFixture, listener_state: str
    ) -> None:
        """No listener, or one whose loop is not running: signals are off for that task and it says so."""
        live = SharedRedisListener._instances.pop("core-tasks")
        if listener_state == "not-started":
            SharedRedisListener._instances["cold"] = SharedRedisListener(FakeRedis())  # type: ignore[arg-type]
        run = Run(rig, "deaf")

        try:
            with caplog.at_level("WARNING", logger="digitalkin"):
                await (await run.start())
        finally:
            SharedRedisListener._instances.clear()
            SharedRedisListener._instances["core-tasks"] = live

        assert run.session.status == "completed"
        assert run.module.frames == [("stream.end",)]
        assert live._task_refs == {}
        disabled = [r for r in caplog.records if r.message.startswith("Task runs without cancel signals: ")]
        assert [r.task_id for r in disabled] == ["deaf"]
