"""A HITL pause ends the run as AG-UI 1.0 success naming its pending frontend tool calls, plus the legacy result."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from ag_ui.core.events import RunFinishedSuccessOutcome

pytest.importorskip("agno", reason="optional agno dependency not installed")

from digitalkin.community.agno.hitl import HitlEvents
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.module.ag_ui import AgUiRunFinishedOutput, AgUiStateDeltaOutput

pytestmark = pytest.mark.unit


def _ctx(run: AgUiRunState | None) -> MagicMock:
    ctx = MagicMock()
    ctx.callbacks.send_message = AsyncMock()
    ctx.agui_run = run
    return ctx


async def test_pause_finishes_as_success_with_pending_tool_calls() -> None:
    run = AgUiRunState()
    run.state["tools"]["call-1"] = {"name": "ask_user", "status": "completed"}
    ctx = _ctx(run)

    await HitlEvents.emit_awaiting_tool_result(ctx, thread_id="t1", run_id="r1", pending_tool_call_ids=["call-1"])

    delta, finished = (call.args[0].root for call in ctx.callbacks.send_message.await_args_list)
    assert isinstance(delta, AgUiStateDeltaOutput)
    assert run.state["tools"]["call-1"]["status"] == "awaiting_input"
    assert run.state["run"]["status"] == "completed"
    assert "interrupts" not in run.state
    assert run.open is False
    assert isinstance(finished, AgUiRunFinishedOutput)
    assert finished.event.outcome == RunFinishedSuccessOutcome(pending_tool_call_ids=["call-1"])
    assert finished.event.model_dump(mode="json", by_alias=True, exclude_none=True)["outcome"] == {
        "type": "success",
        "pendingToolCallIds": ["call-1"],
    }
    assert finished.event.result == {"status": "awaiting_tool_result", "pending_tool_call_ids": ["call-1"]}


async def test_pause_without_open_run_still_names_pending_calls() -> None:
    ctx = _ctx(None)

    await HitlEvents.emit_awaiting_tool_result(ctx, thread_id="t1", run_id="r1", pending_tool_call_ids=["call-9"])

    (finished,) = (call.args[0].root for call in ctx.callbacks.send_message.await_args_list)
    assert finished.event.outcome == RunFinishedSuccessOutcome(pending_tool_call_ids=["call-9"])


async def test_pause_with_no_pending_ids_omits_outcome() -> None:
    ctx = _ctx(None)

    await HitlEvents.emit_awaiting_tool_result(ctx, thread_id="t1", run_id="r1", pending_tool_call_ids=[])

    (finished,) = (call.args[0].root for call in ctx.callbacks.send_message.await_args_list)
    assert finished.event.outcome is None
