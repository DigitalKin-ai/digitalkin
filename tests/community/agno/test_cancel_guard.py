"""After a task is cancelled, no agent may keep calling tools."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import pytest
from agno.agent import Agent
from agno.exceptions import RunCancelledException
from agno.models.response import ModelResponse
from agno.tools import tool

from digitalkin.community.agno.cancel_guard import CancelGuard
from tests.community.agno.agno_adapter_events import ScriptedModel

pytestmark = [pytest.mark.comp_community]


@pytest.mark.unit
class TestToolHook:
    """The hook alone: the next link runs while the event is clear, and never once it is set."""

    @pytest.mark.parametrize("is_async", [True, False], ids=["async-link", "sync-link"])
    async def test_the_next_link_gets_the_arguments_and_its_result_is_returned(self, is_async: bool) -> None:
        received: list[dict[str, Any]] = []

        async def async_link(**kwargs: Any) -> str:
            await asyncio.sleep(0)
            received.append(kwargs)
            return "written"

        def sync_link(**kwargs: Any) -> str:
            received.append(kwargs)
            return "written"

        result = await CancelGuard(asyncio.Event(), owner="search").tool_hook(
            "write_json", async_link if is_async else sync_link, {"path": "a.json", "data": {"x": 1}}
        )

        assert result == "written"
        assert received == [{"path": "a.json", "data": {"x": 1}}]

    async def test_the_event_is_read_at_each_call(self, caplog: pytest.LogCaptureFixture) -> None:
        """Set between two calls: the first ran, the second is refused and names the tool and the agent."""
        event = asyncio.Event()
        guard = CancelGuard(event, owner="analyst")
        calls: list[dict[str, Any]] = []

        def link(**kwargs: Any) -> int:
            calls.append(kwargs)
            return len(calls)

        assert await guard.tool_hook("write_json", link, {"x": 1}) == 1
        event.set()
        with (
            caplog.at_level(logging.WARNING),
            pytest.raises(RunCancelledException, match=r"^task cancelled before tool 'delete_file'$"),
        ):
            await guard.tool_hook("delete_file", link, {"x": 2})

        assert calls == [{"x": 1}]
        assert [record.getMessage() for record in caplog.records] == [
            "Tool call refused after task cancellation: owner=analyst tool=delete_file"
        ]
        event.clear()
        assert await guard.tool_hook("write_json", link, {"x": 3}) == 2

    async def test_a_failing_tool_fails_as_itself(self) -> None:
        def link(**_kwargs: Any) -> None:
            msg = "no such file"
            raise LookupError(msg)

        with pytest.raises(LookupError, match=r"^no such file$"):
            await CancelGuard(asyncio.Event(), owner="search").tool_hook("read_file", link, {})


@pytest.mark.lifecycle
class TestInsideAnAgnoRun:
    """The hook where it lives: under a real agno agent's tool chain, only the LLM scripted."""

    async def test_a_run_cancelled_mid_flight_executes_no_further_tool_and_agno_stops_it(self) -> None:
        """The model asks for two more tools after the cancel: neither body runs, and agno ends the run.

        agno turns the guard's exception into its own ``RunCancelled`` event instead of a failure,
        and does not go back to the model.
        """
        cancelled = asyncio.Event()
        executed: list[str] = []
        model_calls: list[int] = []

        @tool
        def step(name: str) -> str:
            """Run one step, then cancel the task.

            Returns:
                The step's name.
            """
            executed.append(name)
            cancelled.set()
            return name

        def script(messages: list[Any], _tools: list[str]) -> ModelResponse:
            done = sum(message.role == "tool" for message in messages)
            model_calls.append(done)
            return ModelResponse(
                role="assistant",
                tool_calls=[
                    {
                        "id": f"call-{done}-{index}",
                        "type": "function",
                        "function": {"name": "step", "arguments": json.dumps({"name": f"step-{done}-{index}"})},
                    }
                    for index in range(1 if done == 0 else 2)
                ],
            )

        agent = Agent(
            name="Ada",
            model=ScriptedModel(script),
            tools=[step],
            tool_hooks=[CancelGuard(cancelled, owner="Ada").tool_hook],
            telemetry=False,
        )

        events = [event async for event in agent.arun("go", stream=True, stream_events=True)]

        assert executed == ["step-0-0"]
        assert model_calls == [0, 1]
        assert [(event.reason, event.content) for event in events if event.event == "RunCancelled"] == [
            ("task cancelled before tool 'step'", "task cancelled before tool 'step'")
        ]
        assert [event.event for event in events if event.event == "RunError"] == []
        assert [event.tool.tool_call_id for event in events if event.event == "ToolCallCompleted"] == ["call-0-0"]
