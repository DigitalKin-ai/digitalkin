"""A HITL pause on the wire: what the front receives when a run stops to wait for a human.

The run is driven with real agno events through the adapter and the AG-UI mixin, then closed by
``HitlEvents.emit_awaiting_tool_result``; every frame is read after its protobuf ``Struct`` hop.
Contract: ``docs/agui_events.md``, "Human in the loop" and the run state table.
"""

from __future__ import annotations

import time
from typing import Any

import pytest
from ag_ui.core.token_usage import TokenUsage

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.community.agno.hitl import HitlEvents
from digitalkin.mixins.agui_mixin import AgUiMixin, AgUiRunState
from tests.community.agno.agno_adapter_events import Speaker, Wire

pytestmark = [pytest.mark.comp_community]


class Front:
    """One task as the front sees it: agno events in, AG-UI frames out."""

    class Host(AgUiMixin):
        """The mixin, hosted as a module hosts it."""

    def __init__(self) -> None:
        """Start a task with nothing sent."""
        self.adapter = AgnoStreamAdapter()
        self.host = Front.Host()
        self.wire = Wire()
        self.lead = Speaker("r1", name="Ada", ident="ada")

    async def play(self, *agno_events: Any) -> None:
        """Send agno events through the adapter and the mixin, then what the adapter still holds."""
        for agno_event in agno_events:
            for event in self.adapter.to_digitalkin_events(agno_event):
                await self.host.send_message(self.wire.context, event)
        for event in self.adapter.flush():
            await self.host.send_message(self.wire.context, event)

    async def pause(self, *pending: str) -> list[dict[str, Any]]:
        """Close the run on the interrupt for ``pending``.

        Returns:
            The frames the interrupt added, without their timestamps.
        """
        before = len(self.wire.events)
        await HitlEvents.emit_awaiting_tool_result(
            self.wire.context, thread_id="s1", run_id="r1", pending_tool_call_ids=list(pending)
        )
        return [
            {key: value for key, value in frame.items() if key != "timestamp"} for frame in self.wire.events[before:]
        ]

    @staticmethod
    def asked(call_id: str, name: str) -> Any:
        """A frontend tool call agno leaves for the front.

        Returns:
            The tool execution.
        """
        return Speaker.tool(call_id, name, tool_args={"question": "which?"}, external_execution_required=True)

    @staticmethod
    def interrupt(call_id: str, tool_name: str) -> dict[str, Any]:
        """The interrupt the front shows for one pending call.

        Returns:
            The interrupt, in its wire shape.
        """
        return {
            "id": call_id,
            "reason": "tool_call",
            "toolCallId": call_id,
            "message": f"Waiting for the result of {tool_name}",
        }


@pytest.mark.wire
class TestPauseOnAnOpenRun:
    """Steps 2 and 3 of the documented flow: the state delta, then the interrupt ``RUN_FINISHED``."""

    async def test_each_pending_frontend_tool_gets_its_interrupt_and_the_server_tool_is_left_alone(self) -> None:
        """Two frontend tools wait; the server tool that completed in the same run keeps its status."""
        front = Front()
        await front.play(
            front.lead.started(),
            front.lead.tool_started(Speaker.tool("srv-1", "search")),
            front.lead.tool_completed(Speaker.tool("srv-1", "search", result="3 documents"), "done"),
            front.lead.paused([Front.asked("ask-1", "ask_user"), Front.asked("ask-2", "pick_date")]),
        )

        frames = await front.pause("ask-2", "ask-1")

        interrupts = [Front.interrupt("ask-2", "pick_date"), Front.interrupt("ask-1", "ask_user")]
        assert frames == [
            {
                "type": "STATE_DELTA",
                "delta": [
                    {"op": "replace", "path": "/tools/ask-2/status", "value": "awaiting_input"},
                    {"op": "replace", "path": "/tools/ask-1/status", "value": "awaiting_input"},
                    {"op": "replace", "path": "/interrupts", "value": interrupts},
                    {"op": "replace", "path": "/run/status", "value": "interrupted"},
                ],
            },
            {
                "type": "RUN_FINISHED",
                "threadId": "s1",
                "runId": "r1",
                "outcome": {"type": "interrupt", "interrupts": interrupts},
                "result": {"status": "awaiting_tool_result", "pending_tool_call_ids": ["ask-2", "ask-1"]},
            },
        ]
        run = front.wire.context.agui_run
        assert run is not None
        assert run.open is False
        assert {call_id: tool["status"] for call_id, tool in run.state["tools"].items()} == {
            "srv-1": "completed",
            "ask-1": "awaiting_input",
            "ask-2": "awaiting_input",
        }

    async def test_a_pending_call_the_run_never_announced_is_still_an_interrupt(self) -> None:
        """The state has no entry to move for it, and its message names no tool."""
        front = Front()
        await front.play(front.lead.started(), front.lead.paused([Front.asked("ask-1", "ask_user")]))

        delta, finished = await front.pause("ask-1", "ghost")

        interrupts = [Front.interrupt("ask-1", "ask_user"), Front.interrupt("ghost", "a frontend tool")]
        assert delta["delta"] == [
            {"op": "replace", "path": "/tools/ask-1/status", "value": "awaiting_input"},
            {"op": "replace", "path": "/interrupts", "value": interrupts},
            {"op": "replace", "path": "/run/status", "value": "interrupted"},
        ]
        assert finished["outcome"] == {"type": "interrupt", "interrupts": interrupts}
        assert finished["result"] == {"status": "awaiting_tool_result", "pending_tool_call_ids": ["ask-1", "ghost"]}

    async def test_the_interrupt_carries_the_tokens_the_run_spent_per_provider_and_model(self) -> None:
        """Two calls of one model add up; a call reported once the run is paused belongs to no run."""
        front = Front()
        await front.play(front.lead.started(), front.lead.paused([Front.asked("ask-1", "ask_user")]))
        for model, tokens in (("claude-opus-5", (10, 5)), ("claude-opus-5", (1, 2)), ("claude-haiku-5", (7, 0))):
            AgUiRunState.record_usage(
                "task-1",
                TokenUsage(
                    provider="anthropic",
                    model=model,
                    input_tokens=tokens[0],
                    output_tokens=tokens[1],
                    total_tokens=sum(tokens),
                ),
                time.time(),
            )

        _, finished = await front.pause("ask-1")
        AgUiRunState.record_usage(
            "task-1",
            TokenUsage(provider="anthropic", model="claude-opus-5", input_tokens=99, output_tokens=1, total_tokens=100),
            time.time(),
        )

        assert finished["usage"] == [
            {
                "provider": "anthropic",
                "model": "claude-opus-5",
                "inputTokens": 11,
                "outputTokens": 7,
                "totalTokens": 18,
            },
            {"provider": "anthropic", "model": "claude-haiku-5", "inputTokens": 7, "outputTokens": 0, "totalTokens": 7},
        ]
        run = front.wire.context.agui_run
        assert run is not None
        assert [usage.total_tokens for usage in run.usage] == [15, 3, 7]

    async def test_the_resumed_run_starts_from_a_fresh_snapshot_with_no_interrupt(self) -> None:
        """Step 4: a new ``RUN_STARTED`` and a ``STATE_SNAPSHOT`` whose interrupts are empty again."""
        front = Front()
        await front.play(front.lead.started(), front.lead.paused([Front.asked("ask-1", "ask_user")]))
        await front.pause("ask-1")
        resumed = Front()
        resumed.wire.context.agui_run = front.wire.context.agui_run
        again = Speaker("r2", name="Ada", ident="ada")

        await resumed.play(again.started(), again.content("thanks"), again.completed("thanks"))

        first, snapshot = resumed.wire.events[:2]
        assert (first["type"], first["runId"], first["threadId"]) == ("RUN_STARTED", "r2", "s1")
        assert snapshot["type"] == "STATE_SNAPSHOT"
        assert snapshot["snapshot"] == {
            "run": {"status": "running", "error": None, "heartbeatAt": None},
            "tools": {},
            "subagents": {},
            "interrupts": [],
        }
        assert resumed.wire.context.agui_run is not front.wire.context.agui_run
        assert [frame["type"] for frame in resumed.wire.events[-2:]] == ["STATE_DELTA", "RUN_FINISHED"]
        assert "outcome" not in resumed.wire.events[-1]


@pytest.mark.edge_case
class TestPauseOutsideTheNominalFlow:
    """No open run, a run already closed, or nothing left to ask."""

    async def test_without_a_run_only_the_interrupt_is_sent(self) -> None:
        """A module that never opened an AG-UI run has no state to move."""
        front = Front()

        frames = await front.pause("call-9")

        assert frames == [
            {
                "type": "RUN_FINISHED",
                "threadId": "s1",
                "runId": "r1",
                "outcome": {"type": "interrupt", "interrupts": [Front.interrupt("call-9", "a frontend tool")]},
                "result": {"status": "awaiting_tool_result", "pending_tool_call_ids": ["call-9"]},
            }
        ]
        assert front.wire.context.agui_run is None

    async def test_a_run_already_interrupted_is_not_moved_a_second_time(self) -> None:
        """The second interrupt still names the tool, and sends no state delta nor usage."""
        front = Front()
        await front.play(front.lead.started(), front.lead.paused([Front.asked("ask-1", "ask_user")]))
        AgUiRunState.record_usage(
            "task-1",
            TokenUsage(provider="anthropic", model="claude-opus-5", input_tokens=1, output_tokens=1, total_tokens=2),
            time.time(),
        )
        first = await front.pause("ask-1")

        second = await front.pause("ask-1")

        assert [frame["type"] for frame in first] == ["STATE_DELTA", "RUN_FINISHED"]
        assert second == [
            {
                "type": "RUN_FINISHED",
                "threadId": "s1",
                "runId": "r1",
                "outcome": {"type": "interrupt", "interrupts": [Front.interrupt("ask-1", "ask_user")]},
                "result": {"status": "awaiting_tool_result", "pending_tool_call_ids": ["ask-1"]},
            }
        ]

    async def test_with_nothing_pending_the_run_finishes_without_an_interrupt_outcome(self) -> None:
        """The legacy result still says the run waits; there is no interrupt to show."""
        front = Front()
        await front.play(front.lead.started())

        frames = await front.pause()

        assert frames == [
            {
                "type": "STATE_DELTA",
                "delta": [
                    {"op": "replace", "path": "/interrupts", "value": []},
                    {"op": "replace", "path": "/run/status", "value": "interrupted"},
                ],
            },
            {
                "type": "RUN_FINISHED",
                "threadId": "s1",
                "runId": "r1",
                "result": {"status": "awaiting_tool_result", "pending_tool_call_ids": []},
            },
        ]
