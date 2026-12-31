"""TaskSession: the cancel cause, the first-cancel-wins rule, and cleanup order and retry.

The session wraps a real ``BaseModule`` subclass with a real ``ModuleContext``: ``cleanup()`` is judged by
what the module and the context services actually went through, not by calls on a mock.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
import pytest_asyncio
from hypothesis import given
from hypothesis import strategies as st

from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.module.module import ModuleStatus
from digitalkin.modules.tool_error import ToolError
from tests.core.task_manager_harness import ProbeModule, Rig

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.timeout(60), pytest.mark.comp_core]


@pytest_asyncio.fixture
async def rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Rig]:
    async with Rig(monkeypatch) as rig:
        yield rig


class OwnedService:
    """A per-task service on the module context: ``ModuleContext.cleanup`` closes it."""

    def __init__(self, journal: list[str], error: Exception | None = None) -> None:
        self.journal = journal
        self.error = error

    async def close(self) -> None:
        self.journal.append("storage.close")
        if self.error is not None:
            raise self.error


class TornRun(AgUiRunState):
    """An AG-UI run still open at cleanup whose closing fails: ``ModuleContext.cleanup`` raises on it."""

    def close(self) -> None:
        msg = "usage flush failed"
        raise OSError(msg)


class Journal:
    """Builds a module whose cleanup hook and owned storage service write to one ordered journal."""

    @staticmethod
    def wire(module: ProbeModule, close_error: Exception | None = None) -> list[str]:
        journal: list[str] = []

        async def hook() -> None:
            await asyncio.sleep(0)
            journal.append("module.cleanup")

        module.cleanup_body = hook
        module.context.storage = OwnedService(journal, close_error)  # type: ignore[assignment]
        return journal


@pytest.mark.unit
class TestIdentity:
    """What a session takes from its module at construction."""

    async def test_ids_and_signal_service_come_from_the_module_it_wraps(self, rig: Rig) -> None:
        other = rig.module("other", setup_id="setups:other", setup_version_id="setup_versions:other-1")
        module = rig.module(
            "task-7", mission_id="missions:beta", setup_id="setups:beta", setup_version_id="setup_versions:beta-9"
        )
        TaskSession("other", "missions:alpha", other)

        session = TaskSession("task-7", "missions:beta", module)

        assert module.task_session is session
        assert other.task_session is not session
        assert session.signal_service is rig.bus.service
        assert (session.setup_id, session.setup_version_id) == ("setups:beta", "setup_versions:beta-9")
        assert session.session_ids == module.context.session.current_ids()
        assert session.session_ids["mission_id"] == "missions:beta"
        assert session.session_ids["setup_version_id"] == "setup_versions:beta-9"
        assert session.queue.maxsize == 1000
        assert (session.status, session.cancelled, session.completed_at) == ("pending", False, None)
        assert session.cancellation_reason == CancellationReason.UNKNOWN

    async def test_a_config_setup_module_gives_a_session_without_signals(self, rig: Rig) -> None:
        """Regression: an assert on ``context.task_manager`` once broke every config-setup call."""
        module = rig.module("config", signals=False)

        session = TaskSession("config", "missions:alpha", module)
        await session._handle_cancel(CancellationReason.SIGNAL_SERVICE_CANCEL)

        assert session.signal_service is None
        assert session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_CANCEL
        assert rig.signals() == []


@pytest.mark.contract
class TestCancelCause:
    """``cancel_cause``: a stop signal, then a reason the manager set, then a cancel signal, else UNKNOWN."""

    @pytest.mark.parametrize(
        ("action", "reason", "expected"),
        [
            ("stop", CancellationReason.UNKNOWN, CancellationReason.SIGNAL_SERVICE_STOP),
            ("stop", CancellationReason.SHUTDOWN, CancellationReason.SIGNAL_SERVICE_STOP),
            ("stop", CancellationReason.COMPLETED, CancellationReason.SIGNAL_SERVICE_STOP),
            ("cancel", CancellationReason.SHUTDOWN, CancellationReason.SHUTDOWN),
            ("cancel", CancellationReason.TIMEOUT, CancellationReason.TIMEOUT),
            ("cancel", CancellationReason.GRPC_SERVICE_ERROR, CancellationReason.GRPC_SERVICE_ERROR),
            ("cancel", CancellationReason.UNKNOWN, CancellationReason.SIGNAL_SERVICE_CANCEL),
            ("cancel", CancellationReason.COMPLETED, CancellationReason.SIGNAL_SERVICE_CANCEL),
            ("", CancellationReason.SHUTDOWN, CancellationReason.SHUTDOWN),
            ("", CancellationReason.COMPLETED, CancellationReason.UNKNOWN),
            ("", CancellationReason.UNKNOWN, CancellationReason.UNKNOWN),
            ("start", CancellationReason.UNKNOWN, CancellationReason.UNKNOWN),
            ("STOP", CancellationReason.UNKNOWN, CancellationReason.UNKNOWN),
        ],
    )
    async def test_the_cause_follows_the_documented_order(
        self, rig: Rig, action: str, reason: CancellationReason, expected: CancellationReason
    ) -> None:
        session = TaskSession("t", "missions:alpha", rig.module("t"))
        session.pending_signal_action = action
        session.cancellation_reason = reason

        assert session.cancel_cause() == expected
        # Reading the cause consumes nothing.
        assert (session.pending_signal_action, session.cancellation_reason) == (action, reason)


@pytest.mark.property
class TestCancelCauseProperty:
    """The same rule over every action and every reason."""

    @given(
        action=st.sampled_from(["", "cancel", "stop", "start", "pause"]),
        reason=st.sampled_from(list(CancellationReason)),
    )
    def test_no_combination_reports_completed_and_a_set_reason_is_never_downgraded(
        self, action: str, reason: CancellationReason
    ) -> None:
        session = TaskSession("t", "missions:alpha", ProbeModule.build("t"))
        session.pending_signal_action = action
        session.cancellation_reason = reason
        idle = {CancellationReason.UNKNOWN, CancellationReason.COMPLETED}

        cause = session.cancel_cause()

        assert cause != CancellationReason.COMPLETED
        if action == "stop":
            assert cause == CancellationReason.SIGNAL_SERVICE_STOP
        elif reason not in idle:
            assert cause == reason
        else:
            assert (cause == CancellationReason.SIGNAL_SERVICE_CANCEL) == (action == "cancel")
            assert (cause == CancellationReason.UNKNOWN) == (action != "cancel")


@pytest.mark.idempotency
class TestHandleCancel:
    """``_handle_cancel``: the first reason is final."""

    async def test_the_first_reason_sticks_and_the_signal_stamp_is_consumed_once(self, rig: Rig) -> None:
        module = rig.module("t")
        session = TaskSession("t", "missions:alpha", module)
        session.last_signal_published_ns = 1_765_000_000_000_000_000

        await session._handle_cancel(CancellationReason.SIGNAL_SERVICE_STOP)
        assert (session.status, session.cancelled) == ("cancelled", True)
        assert session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_STOP
        assert session.last_signal_published_ns == 0

        session.last_signal_published_ns = 42
        await session._handle_cancel(CancellationReason.TIMEOUT)
        await session._handle_cancel()

        assert session.cancellation_reason == CancellationReason.SIGNAL_SERVICE_STOP
        assert session.status == "cancelled"
        assert session.last_signal_published_ns == 42
        # Cancelling acknowledges nothing on the signal channel, and neither ends the task nor stops its module.
        assert rig.signals() == []
        assert session.completed_at is None
        assert module.calls == []


@pytest.mark.lifecycle
class TestCleanup:
    """``cleanup``: drain the queue, stop the module, then release the context; done only once complete."""

    async def test_the_module_stops_before_its_services_close_and_the_queue_is_drained(self, rig: Rig) -> None:
        module = rig.module("t")
        await module.preload()
        journal = Journal.wire(module)
        session = TaskSession("t", "missions:alpha", module)
        for item in ({"n": 1}, {"n": 2}, {"n": 3}):
            session.queue.put_nowait(item)

        await session.cleanup()

        assert journal == ["module.cleanup", "storage.close"]
        assert module.frames == [("stream.end",)]
        assert module.status == ModuleStatus.STOPPED
        assert session.queue.empty()
        await asyncio.wait_for(session.queue.join(), timeout=0.5)
        assert session.module is None
        assert session._cleanup_done

        # A second cleanup touches nothing: no second stop, no second close, no second stream.end.
        await session.cleanup()
        assert journal == ["module.cleanup", "storage.close"]
        assert module.frames == [("stream.end",)]

    @pytest.mark.parametrize(
        ("reason", "frames"),
        [
            (CancellationReason.SHUTDOWN, [("stream.cancelled", "shutdown"), ("stream.end",)]),
            (CancellationReason.SIGNAL_SERVICE_STOP, [("stream.cancelled", "signal_service_stop"), ("stream.end",)]),
            (None, [("stream.end",)]),
        ],
    )
    async def test_a_cancelled_session_stops_its_module_with_the_recorded_reason(
        self, rig: Rig, reason: CancellationReason | None, frames: list[tuple[str, ...]]
    ) -> None:
        module = rig.module("t")
        await module.preload()
        session = TaskSession("t", "missions:alpha", module)
        if reason is None:
            # A reason alone does not make a session cancelled: only ``_handle_cancel`` does.
            session.cancellation_reason = CancellationReason.TIMEOUT
        else:
            await session._handle_cancel(reason)

        await session.cleanup()

        assert module.frames == frames

    async def test_the_shared_signal_service_is_borrowed_and_never_closed(self, rig: Rig) -> None:
        """Closing it per task would drop the process-wide listener under every other running task."""
        module = rig.module("t")
        session = TaskSession("t", "missions:alpha", module)
        listener = rig.bus.listener

        await session.cleanup()

        assert listener._listen_task is not None
        assert not listener._listen_task.done()
        assert listener._refcount == 1
        assert rig.bus.redis.channel.patterns == ["signal_ch:*"]

    async def test_a_module_whose_stop_raises_still_has_its_services_released(self, rig: Rig) -> None:
        module = rig.module("t")
        journal = Journal.wire(module)

        async def stop_crashes(cancel_reason: str | None = None) -> None:
            await asyncio.sleep(0)
            journal.append(f"module.stop({cancel_reason})")
            msg = "stop boom"
            raise RuntimeError(msg)

        module.stop = stop_crashes  # type: ignore[method-assign]
        session = TaskSession("t", "missions:alpha", module)
        await session._handle_cancel(CancellationReason.TIMEOUT)

        await session.cleanup()

        assert journal == ["module.stop(timeout)", "storage.close"]
        assert session.module is None
        assert session._cleanup_done

    @pytest.mark.security
    @pytest.mark.parametrize(
        ("step", "line"),
        [
            ("stop", "Module stop failed during the task cleanup"),
            ("context", "Module context cleanup failed"),
            ("service", "Failed to close service storage (OwnedService)"),
        ],
    )
    async def test_the_message_of_a_tool_error_stays_out_of_the_log(
        self, rig: Rig, caplog: pytest.LogCaptureFixture, step: str, line: str
    ) -> None:
        error = ToolError("Server says: pr1vate")
        module = rig.module("t")
        Journal.wire(module, close_error=error if step == "service" else None)

        async def fails(cancel_reason: str | None = None) -> None:
            await asyncio.sleep(0)
            raise error

        if step == "stop":
            module.stop = fails  # type: ignore[method-assign]
        elif step == "context":
            module.context.cleanup = fails  # type: ignore[method-assign]

        with caplog.at_level("INFO", logger="digitalkin"):
            await TaskSession("t", "missions:alpha", module).cleanup()

        assert line in caplog.text
        assert "Traceback" in caplog.text
        assert "pr1vate" not in caplog.text

    async def test_a_service_that_fails_to_close_does_not_block_the_cleanup(self, rig: Rig) -> None:
        module = rig.module("t")
        journal = Journal.wire(module, close_error=ConnectionError("channel already closed"))
        session = TaskSession("t", "missions:alpha", module)

        await session.cleanup()

        assert journal == ["module.cleanup", "storage.close"]
        assert session.module is None
        assert session._cleanup_done

    async def test_a_context_cleanup_that_raises_does_not_block_the_cleanup(self, rig: Rig) -> None:
        """The context itself fails (not one of its services): the module is stopped and the session released."""
        module = rig.module("t")
        await module.preload()
        journal = Journal.wire(module)
        module.context.agui_run = TornRun()
        session = TaskSession("t", "missions:alpha", module)

        await session.cleanup()

        # The context raised before it reached its services: only the module hook ran, and the stream ended.
        assert journal == ["module.cleanup"]
        assert module.frames == [("stream.end",)]
        assert session.module is None
        assert session._cleanup_done

    async def test_a_cleanup_cut_by_a_cancel_is_not_marked_done_and_a_retry_finishes_it(self, rig: Rig) -> None:
        module = rig.module("t")
        journal = Journal.wire(module)
        gate = asyncio.Event()

        async def slow_hook() -> None:
            journal.append("module.cleanup")
            await gate.wait()

        module.cleanup_body = slow_hook
        session = TaskSession("t", "missions:alpha", module)

        first = asyncio.create_task(session.cleanup())
        await module.cleaning.wait()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first

        assert journal == ["module.cleanup"]
        assert not session._cleanup_done
        assert session.module is module

        gate.set()
        await session.cleanup()

        assert journal == ["module.cleanup", "storage.close"]
        assert session._cleanup_done
        assert session.module is None

    async def test_the_retry_after_a_cut_cleanup_still_terminates_the_stream(self, rig: Rig) -> None:
        module = rig.module("t")
        await module.preload()
        module.cleanup_body = module.gate.wait
        session = TaskSession("t", "missions:alpha", module)
        await session._handle_cancel(CancellationReason.SHUTDOWN)

        first = asyncio.create_task(session.cleanup())
        await module.cleaning.wait()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        module.gate.set()
        await session.cleanup()

        assert module.frames == [("stream.cancelled", "shutdown"), ("stream.end",)]
