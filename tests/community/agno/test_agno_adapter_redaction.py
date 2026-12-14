"""What the agno adapter sends to the front, the run state and the log: no credential, no conversation text."""

from __future__ import annotations

import json
import logging
from typing import Any

import pytest
from agno.agent import Agent
from agno.exceptions import ModelProviderError
from agno.models.response import ModelResponse
from agno.tools import tool

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.mixins.agui_mixin import AgUiMixin
from digitalkin.models.events import RunErrorCode, RunErrorEvent, SubagentErrorEvent, ToolCallErrorEvent
from digitalkin.modules.tool_error import ToolError
from tests.community.agno.agno_adapter_events import ScriptedModel, Speaker
from tests.mixins.agui_harness import Contexts, Wire

pytestmark = [pytest.mark.comp_community, pytest.mark.security]

# The str() of the httpx error an in-process tool lets out; agno puts it in ``tool.result`` and ``error``.
RAISED = (
    "Client error '401 Unauthorized' for url 'https://api.x/v1/items?q=a&api_key=S3CR3T'; "
    "sent Metadata((('authorization', 'Bearer S3CR3T.jwt'),))"
)


class _Trigger(AgUiMixin):
    """A trigger as a module writes it."""


class _Logs(logging.Handler):
    """Every record of the SDK logger and its children (the adapter's), whatever the root's handlers."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


@pytest.fixture
def logs() -> Any:
    handler, sdk = _Logs(), logging.getLogger("digitalkin")
    level = sdk.level
    sdk.addHandler(handler)
    sdk.setLevel(logging.DEBUG)
    yield handler
    sdk.removeHandler(handler)
    sdk.setLevel(level)


class TestToolFailureText:
    async def test_a_raised_in_process_tool_reaches_the_front_the_run_state_and_the_log_redacted(
        self, logs: _Logs
    ) -> None:
        """A real agno run: the tool raises, agno flags the completion then sends its own error."""

        @tool
        def fetch(q: str) -> str:
            """Fetch.

            Raises:
                ValueError: Always, with the text httpx gives.
            """
            raise ValueError(RAISED)

        def script(messages: list[Any], _tools: list[str]) -> ModelResponse:
            if any(message.role == "tool" for message in messages):
                return ModelResponse(role="assistant", content="recovered")
            call = {"id": "c1", "type": "function", "function": {"name": "fetch", "arguments": json.dumps({"q": "a"})}}
            return ModelResponse(role="assistant", tool_calls=[call])

        adapter, wire = AgnoStreamAdapter(), Wire()
        ctx, trigger = Contexts.build(wire), _Trigger()
        agent = Agent(name="Ada", model=ScriptedModel(script), tools=[fetch], telemetry=False)
        events = [
            event
            async for agno_event in agent.arun("go", stream=True, stream_events=True)
            for event in adapter.to_digitalkin_events(agno_event)
        ]
        for event in events:
            await trigger.send_message(ctx, event)

        (failed,) = [event for event in events if isinstance(event, ToolCallErrorEvent)]
        assert failed.error_message == ToolError.redact(RAISED)
        assert failed.tool is not None
        assert failed.tool.result == failed.error_message
        assert "url 'https://api.x/v1/items?<redacted>'" in failed.error_message
        state = ctx.agui_run.state["tools"]["c1"]
        assert (state["status"], state["error"]) == ("failed", failed.error_message)
        assert "S3CR3T" not in json.dumps(wire.frames)
        assert "S3CR3T" not in json.dumps(ctx.agui_run.state)
        assert [message for message in logs.messages if "S3CR3T" in message] == []

    def test_a_tool_error_that_arrives_alone_is_redacted(self, logs: _Logs) -> None:
        """Only reachable when the completion was not streamed (agno's ``events_to_skip``)."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())
        adapter.to_digitalkin_events(lead.tool_started(Speaker.tool("t1")))

        (failed,) = adapter.to_digitalkin_events(
            lead.tool_failed(Speaker.tool("t1", result=RAISED, tool_call_error=True), RAISED)
        )

        assert isinstance(failed, ToolCallErrorEvent)
        assert failed.error_message == ToolError.redact(RAISED)
        assert [message for message in logs.messages if "S3CR3T" in message] == []


class TestProviderFailureText:
    """A provider's failure text reaches RUN_ERROR, SUBAGENT_ERROR and the log redacted; its code is read raw."""

    @pytest.mark.parametrize(
        ("text", "code"),
        [
            (
                (
                    "429 quota exceeded for https://generativelanguage.googleapis.com/v1beta/models/gemini:generateContent"
                    "?key=AIzaS3CR3T, request api_key=sk-S3CR3T"
                ),
                RunErrorCode.MODEL_RATE_LIMITED,
            ),
            # The cookie mask runs to the end of the line and would hide the cause word.
            (
                "Upstream answered with request cookie: session=S3CR3T; region=eu (quota exceeded)",
                RunErrorCode.MODEL_RATE_LIMITED,
            ),
        ],
        ids=["key-in-url-and-field", "mask-over-the-cause"],
    )
    async def test_a_provider_error_quoting_a_key_reaches_the_front_and_the_log_redacted(
        self, logs: _Logs, text: str, code: RunErrorCode
    ) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, wire = AgnoStreamAdapter(), Wire()
        ctx, trigger = Contexts.build(wire), _Trigger()
        raised = ModelProviderError(text)

        events = [
            event
            for agno_event in (lead.started(), member.started(), member.failed(raised), lead.failed(raised))
            for event in adapter.to_digitalkin_events(agno_event)
        ]
        for event in events:
            await trigger.send_message(ctx, event)

        (member_failed,) = [event for event in events if isinstance(event, SubagentErrorEvent)]
        (run_failed,) = [event for event in events if isinstance(event, RunErrorEvent)]
        assert (member_failed.message, member_failed.code) == (ToolError.redact(text), code)
        assert (run_failed.content, run_failed.error_type) == (ToolError.redact(text), code)
        assert "S3CR3T" not in json.dumps(wire.frames)
        assert [message for message in logs.messages if "S3CR3T" in message] == []
        masked = [message for message in logs.messages if "[VALIDATE AGNO-RUN-ERROR-REDACT]" in message]
        size = len(ToolError.redact(text))
        assert masked == [
            f"[VALIDATE AGNO-RUN-ERROR-REDACT] run {run} failure text masked ({size} chars)" for run in ("m1", "r1")
        ]

    def test_an_unmapped_failure_is_logged_with_its_redacted_text(self, logs: _Logs) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())

        (failed,) = adapter.to_digitalkin_events(lead.failed(ValueError("bad config: api_key=sk-S3CR3T")))

        assert isinstance(failed, RunErrorEvent)
        assert failed.content == "bad config: api_key=<redacted>"
        assert "[VALIDATE RUN-ERROR-CODE-UNMAPPED] ValueError: bad config: api_key=<redacted>" in logs.messages
        assert [message for message in logs.messages if "S3CR3T" in message] == []


class TestContentStaysOutOfTheLog:
    def test_a_repeated_reasoning_step_logs_lengths_not_the_reasoning(self, logs: _Logs) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())

        adapter.to_digitalkin_events(lead.reasoning_step("PRIVATE plan. "))
        adapter.to_digitalkin_events(lead.reasoning_step("PRIVATE plan. PRIVATE next."))

        cut = [message for message in logs.messages if "[VALIDATE AGNO-REASONING-STEP-DELTA]" in message]
        assert len(cut) == 1
        assert cut[0].endswith("step repeats, cut 14 of 27 chars")
        assert [message for message in logs.messages if "PRIVATE" in message] == []

    def test_a_held_delegation_logs_its_call_and_result_length_not_the_answer(self, logs: _Logs) -> None:
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        member = Speaker("m1", name="Bo", ident="bo", parent="t1")
        marker = "Member 'Bo' requires human input before continuing."
        adapter = AgnoStreamAdapter()
        for agno_event in (
            team.started(),
            team.tool_started(Speaker.tool("d1", "delegate_task_to_member")),
            member.started(),
            member.paused([Speaker.tool("load-1", "load_manager", external_execution_required=True)]),
            team.tool_completed(Speaker.tool("d1", "delegate_task_to_member", result=marker), "delegated"),
            team.paused(),
        ):
            adapter.to_digitalkin_events(agno_event)
        adapter.resume()

        for agno_event in (member.continued(), member.content("PRIVATE sunny"), member.completed("PRIVATE sunny")):
            adapter.to_digitalkin_events(agno_event)

        held = [message for message in logs.messages if "[VALIDATE AGNO-HELD-DELEGATION-RESULT]" in message]
        assert held == ["[VALIDATE AGNO-HELD-DELEGATION-RESULT] held delegation d1 closes with a 13-char result"]
        assert [message for message in logs.messages if "PRIVATE" in message] == []
