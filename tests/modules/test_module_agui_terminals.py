"""A crashed or cancelled module closes the AG-UI run its handler opened, and still ends its stream.

The run is opened by a real trigger handler on a real module, through ``AgUiMixin`` (``RUN_STARTED`` then
the state snapshot, as an agent emits them); cancels are delivered by the real ``TaskExecutor`` to a real
``TaskSession`` (``tests/modules/_test_base_module.py``). Which terminal the run gets (``RUN_FINISHED``
cancelled, ``RUN_ERROR``) and where it sits before ``stream.cancelled`` / ``stream.end`` is
``BaseModule``'s decision, checked here on the full frame sequence.
"""

import asyncio
from pathlib import Path
from typing import Any, ClassVar

import pytest
from tests.modules._test_base_module import LcHarness, LcSetup, LcSink

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.events import RunErrorCode, RunErrorEvent, RunStartedEvent
from digitalkin.models.module.ag_ui import AgUiRunErrorOutput, AgUiRunFinishedOutput, AgUiStateDeltaOutput
from digitalkin.models.module.module import ModuleStatus
from digitalkin.modules import ToolError

pytestmark = [pytest.mark.comp_modules, pytest.mark.regression, pytest.mark.timeout(20)]


@pytest.fixture(autouse=True)
def _isolated_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` reads and writes ``<mission>_local_storage.json`` in the working directory."""
    monkeypatch.chdir(tmp_path)


class LcAgUi:
    """Handler bodies that open an AG-UI run through ``AgUiMixin``, the way an agent's ``RUN_STARTED`` does."""

    opened: ClassVar[list[str]] = ["agui_run_started", "agui_state_snapshot"]

    @staticmethod
    async def opens(handler: Any, context: Any) -> AgUiRunState:
        """Open the task's run from the handler: ``RUN_STARTED`` and the first state snapshot are sent.

        Returns:
            The run the mixin installed on the context.
        """
        await handler.send_message(context, RunStartedEvent(thread_id="threads:lc", run_id="runs:lc"))
        return context.agui_run

    @classmethod
    def failing(cls, error: Exception) -> Any:
        """Body that opens a run then raises ``error``.

        Returns:
            The handler body.
        """

        async def body(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            await cls.opens(handler, context)
            raise error

        return body

    @classmethod
    async def parked(cls, *, closed_first: bool = False) -> tuple[Any, LcSink, Any, asyncio.Task[None]]:
        """Start a module whose handler opens a run then waits forever.

        Args:
            closed_first: The handler ends its run on ``RUN_ERROR`` before it waits.

        Returns:
            The module, its sink, its session and its task, with the handler parked.
        """
        waiting = asyncio.Event()

        async def body(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            await cls.opens(handler, context)
            if closed_first:
                await handler.send_message(
                    context, RunErrorEvent(content="model overloaded", error_type=RunErrorCode.MODEL_OVERLOADED)
                )
            waiting.set()
            await asyncio.Event().wait()

        module = LcHarness.instance(LcHarness.module_cls(handlers={"lc_beta": body}))
        sink = LcSink()
        session, task = await LcHarness.launch(module, sink, {"protocol": "lc_beta"})
        await waiting.wait()
        return module, sink, session, task


@pytest.mark.lifecycle
class TestCrashTerminal:
    """A handler that raises with a run open: failure frame, ``RUN_ERROR``, ``stream.end``."""

    @pytest.mark.parametrize(
        ("error", "frame_code", "run_code", "run_message"),
        [
            (
                RuntimeError("upstream 500 at https://api.x/v1?api_key=SECRET"),
                "MODULE_FAILED",
                RunErrorCode.MODULE_FAILED,
                "module execution failed",
            ),
            (
                ToolError("quota hit, retry in 30 s", retryable=True),
                "MODULE_FAILED",
                RunErrorCode.MODULE_FAILED,
                "module execution failed",
            ),
            (
                PermissionDeniedError("mission may not read setups:other"),
                "PERMISSION_DENIED",
                RunErrorCode.PERMISSION_DENIED,
                "mission may not read setups:other",
            ),
        ],
    )
    async def test_run_error_follows_the_failure_frame_and_precedes_the_only_stream_end(
        self, error: Exception, frame_code: str, run_code: RunErrorCode, run_message: str
    ) -> None:
        """``RUN_ERROR`` of a crash carries no exception detail; a second ``stop`` adds no terminal."""
        module_cls = LcHarness.module_cls(handlers={"lc_beta": LcAgUi.failing(error)})
        module = LcHarness.instance(module_cls)
        sink = LcSink()

        await module.start(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), sink)
        await module.stop("shutdown")

        assert sink.labels() == [*LcAgUi.opened, frame_code, "agui_state_delta", "agui_run_error", "stream.end"]
        started = sink.sent[0].root.event
        assert (started.thread_id, started.run_id) == ("threads:lc", "runs:lc")
        run_error = sink.sent[-2].root
        assert isinstance(run_error, AgUiRunErrorOutput)
        assert run_error.event.code == run_code
        assert run_error.event.model_dump(mode="json")["code"] == run_code.value
        assert run_error.event.message == run_message
        assert "SECRET" not in run_error.event.model_dump_json()
        run = module.context.agui_run
        assert (run.open, run.state["run"]["status"], run.state["run"]["error"]) == (False, "failed", run_message)
        assert module.status == ModuleStatus.FAILED

    async def test_a_failure_before_any_run_was_opened_sends_no_run_event(self) -> None:
        def body(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            msg = "boom"
            raise RuntimeError(msg)

        module_cls = LcHarness.module_cls(handlers={"lc_beta": body})
        module = LcHarness.instance(module_cls)
        sink = LcSink()

        await module.start(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), sink)

        assert sink.labels() == ["MODULE_FAILED", "stream.end"]
        assert module.context.agui_run is None


@pytest.mark.lifecycle
@pytest.mark.concurrency
class TestCancelTerminal:
    """A cancel with a run open: the user's ends it ``RUN_FINISHED`` cancelled, the platform's ``RUN_ERROR``."""

    @pytest.mark.parametrize(
        ("action", "reason"),
        [("cancel", "signal_service_cancel"), ("stop", "signal_service_stop")],
    )
    async def test_user_cancel_finishes_the_run_cancelled_before_stream_cancelled(
        self, action: str, reason: str
    ) -> None:
        module, sink, session, task = await LcAgUi.parked()
        run = module.context.agui_run

        session.pending_signal_action = action
        task.cancel()
        await asyncio.wait([task])

        assert sink.labels() == [
            *LcAgUi.opened,
            "agui_state_delta",
            "agui_run_finished",
            "stream.cancelled",
            "stream.end",
        ]
        assert isinstance(sink.sent[-4].root, AgUiStateDeltaOutput)
        finished = sink.sent[-3].root
        assert isinstance(finished, AgUiRunFinishedOutput)
        assert finished.event.outcome.type == "cancelled"
        assert (finished.event.thread_id, finished.event.run_id) == ("threads:lc", "runs:lc")
        assert sink.sent[-2].root.reason == reason
        assert (run.open, run.state["run"]["status"]) == (False, "cancelled")
        assert module.status == ModuleStatus.STOPPED
        assert session.cancellation_reason.value == reason

    @pytest.mark.parametrize(
        ("manager_reason", "reason"),
        [
            (CancellationReason.SHUTDOWN, "shutdown"),
            (CancellationReason.TIMEOUT, "timeout"),
            (CancellationReason.GRPC_SERVICE_ERROR, "grpc_service_error"),
            (None, "unknown"),
        ],
    )
    async def test_platform_cancel_ends_the_run_on_retryable_run_interrupted(
        self, manager_reason: CancellationReason | None, reason: str
    ) -> None:
        module, sink, session, task = await LcAgUi.parked()
        run = module.context.agui_run

        if manager_reason is not None:
            session.cancellation_reason = manager_reason
        task.cancel()
        await asyncio.wait([task])

        assert sink.labels() == [
            *LcAgUi.opened,
            "agui_state_delta",
            "agui_run_error",
            "stream.cancelled",
            "stream.end",
        ]
        run_error = sink.sent[-3].root
        assert isinstance(run_error, AgUiRunErrorOutput)
        assert run_error.event.code == RunErrorCode.RUN_INTERRUPTED
        assert run_error.event.message == f"run interrupted ({reason})"
        assert run_error.event.metadata == {"retryable": True}
        assert sink.sent[-2].root.reason == reason
        assert (run.open, run.state["run"]["status"]) == (False, "failed")
        assert module.status == ModuleStatus.STOPPED

    async def test_a_shutdown_overriding_a_user_cancel_is_reported_as_the_platform_s(self) -> None:
        """Both were recorded: the manager's reason outranks a ``cancel`` signal, so the run is retryable."""
        _module, sink, session, task = await LcAgUi.parked()

        session.pending_signal_action = "cancel"
        session.cancellation_reason = CancellationReason.SHUTDOWN
        task.cancel()
        await asyncio.wait([task])

        assert sink.labels() == [
            *LcAgUi.opened,
            "agui_state_delta",
            "agui_run_error",
            "stream.cancelled",
            "stream.end",
        ]
        assert sink.sent[-3].root.event.code == RunErrorCode.RUN_INTERRUPTED
        assert sink.sent[-2].root.reason == "shutdown"

    async def test_a_run_the_handler_already_ended_gets_no_second_terminal(self) -> None:
        module, sink, session, task = await LcAgUi.parked(closed_first=True)

        session.pending_signal_action = "cancel"
        task.cancel()
        await asyncio.wait([task])

        assert sink.labels() == [
            *LcAgUi.opened,
            "agui_state_delta",
            "agui_run_error",
            "stream.cancelled",
            "stream.end",
        ]
        assert sink.sent[-3].root.event.code == RunErrorCode.MODEL_OVERLOADED
        assert sink.sent[-3].root.event.message == "model overloaded"
        assert sink.sent[-2].root.reason == "signal_service_cancel"
        assert module.context.agui_run.state["run"]["status"] == "failed"


@pytest.mark.edge_case
class TestRunLeftOpen:
    """A handler that returns without ending its run."""

    async def test_task_cleanup_releases_the_run_without_inventing_a_terminal(self) -> None:
        """The run stops counting usage for the task; the stream ends as a plain success."""

        async def body(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            await LcAgUi.opens(handler, context)
            assert LcHarness.ids["job_id"] in AgUiRunState._open

        module = LcHarness.instance(LcHarness.module_cls(handlers={"lc_beta": body}))
        sink = LcSink()
        session, task = await LcHarness.launch(module, sink, {"protocol": "lc_beta"})
        await asyncio.wait([task])
        run = module.context.agui_run

        assert sink.labels() == [*LcAgUi.opened, "stream.end"]
        assert run.open is False
        assert LcHarness.ids["job_id"] not in AgUiRunState._open
        assert (session.status, module.status) == ("completed", ModuleStatus.STOPPED)
