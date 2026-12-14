"""PausedRunStore: a paused agno run is stored trimmed, and what the backend hands back still resumes.

Storage is a ``WireStorage``: every record is kept as serialized protobuf, so the payload read back
has crossed the same ``Struct`` round trip as with the storage service.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest
from agno.models.message import Message
from agno.models.response import ToolExecution
from agno.run.agent import RunOutput, RunStartedEvent
from agno.run.requirement import RunRequirement
from agno.run.team import TeamRunOutput

from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG, PausedRunRecord, PausedRunStore
from digitalkin.community.agno.models import PauseInfo
from tests.community.agno.agno_adapter_events import WireStorage

pytestmark = [pytest.mark.comp_community]


class Paused:
    """Paused agno runs, as agno hands them to the runner."""

    @staticmethod
    def call(call_id: str, name: str = "ask") -> dict[str, Any]:
        """An assistant tool call.

        Returns:
            The call, in the model's wire shape.
        """
        return {"id": call_id, "type": "function", "function": {"name": name, "arguments": '{"q": "which?"}'}}

    @staticmethod
    def run(*tools: ToolExecution, run_id: str | None = "run-1") -> RunOutput:
        """An agent run paused after two history messages and one new exchange.

        Returns:
            The run output.
        """
        return RunOutput(
            run_id=run_id,
            session_id="thread-1",
            agent_id="ada",
            messages=[
                Message(role="user", content="old question", from_history=True),
                Message(role="assistant", content="old answer", from_history=True),
                Message(role="user", content="new question"),
                Message(role="assistant", tool_calls=[Paused.call("call-1")]),
            ],
            events=[RunStartedEvent(run_id="run-1")],
            tools=list(tools)
            or [ToolExecution(tool_call_id="call-1", tool_name="ask", external_execution_required=True)],
        )


@pytest.fixture
def storage() -> WireStorage:
    """A backend holding only what crossed the wire."""
    return WireStorage(dict(HITL_STORAGE_CONFIG))


@pytest.mark.parity
class TestSaveAndLoad:
    """What is stored for a thread, and what comes back from the backend."""

    async def test_the_record_drops_history_and_events_and_the_live_run_keeps_them(
        self, storage: WireStorage, caplog: pytest.LogCaptureFixture
    ) -> None:
        """History is re-read from the session on resume and events are never replayed; the drop is logged."""
        run = Paused.run()

        with caplog.at_level(logging.INFO, logger="digitalkin.community.agno.hitl"):
            info = await PausedRunStore(storage).save(run, "thread-1")

        assert info == PauseInfo(thread_id="thread-1", run_id="run-1", pending_tool_call_ids=["call-1"])
        stored = storage.stored("paused_runs", "thread-1")
        assert isinstance(stored, PausedRunRecord)
        assert (stored.thread_id, stored.run_id, stored.pending_tool_call_ids) == ("thread-1", "run-1", ["call-1"])
        assert [(message["role"], message.get("content")) for message in stored.payload["messages"]] == [
            ("user", "new question"),
            ("assistant", None),
        ]
        assert "events" not in stored.payload
        assert [(message.role, message.content) for message in run.messages or []] == [
            ("user", "old question"),
            ("assistant", "old answer"),
            ("user", "new question"),
            ("assistant", None),
        ]
        assert len(run.events or []) == 1
        (dropped,) = [record.getMessage() for record in caplog.records if "dropped" in record.getMessage()]
        history = [(message.id, message.role) for message in (run.messages or [])[:2]]
        assert dropped == f"thread_id=thread-1 dropped 2 history message(s) {history} and 1 event(s)"

    async def test_what_the_backend_returns_rebuilds_the_run_agno_continues(self, storage: WireStorage) -> None:
        """Numbers came back through a double and nulls through ``NullValue``: agno must still accept it."""
        store = PausedRunStore(storage)
        saved = Paused.run()
        await store.save(saved, "thread-1")

        record = await store.load("thread-1")

        assert record is not None
        restored = RunOutput.from_dict(record.payload)
        assert (restored.run_id, restored.session_id, restored.agent_id) == ("run-1", "thread-1", "ada")
        assert (restored.created_at, type(restored.created_at)) == (saved.created_at, int)
        assert [(message.role, message.content, message.from_history) for message in restored.messages or []] == [
            ("user", "new question", False),
            ("assistant", None, False),
        ]
        assert (restored.messages or [])[1].tool_calls == [Paused.call("call-1")]
        assert [
            (tool.tool_call_id, tool.tool_name, tool.external_execution_required, tool.result)
            for tool in restored.tools or []
        ] == [("call-1", "ask", True, None)]
        assert not restored.events

    async def test_a_team_run_keeps_the_member_its_requirement_belongs_to(self, storage: WireStorage) -> None:
        """A member's pause is lifted onto the team run as a requirement tagged with the member."""
        store = PausedRunStore(storage)
        asked = ToolExecution(tool_call_id="call-ask", tool_name="ask_user", external_execution_required=True)
        requirement = RunRequirement(tool_execution=asked)
        requirement.member_agent_id = "analyst"
        requirement.member_run_id = "member-run"
        team_run = TeamRunOutput(
            run_id="team-run",
            session_id="thread-1",
            team_id="crew",
            messages=[Message(role="user", content="weather?")],
            tools=[ToolExecution(tool_call_id="call-delegate", tool_name="delegate_task_to_member", result="held")],
            requirements=[requirement],
        )
        await store.save(team_run, "thread-1")

        record = await store.load("thread-1")

        assert record is not None
        restored = TeamRunOutput.from_dict(record.payload)
        assert (restored.run_id, restored.team_id) == ("team-run", "crew")
        assert [
            (
                item.member_agent_id,
                item.member_run_id,
                item.tool_execution.tool_call_id if item.tool_execution else None,
                item.needs_external_execution,
            )
            for item in restored.requirements or []
        ] == [("analyst", "member-run", "call-ask", True)]

    async def test_one_record_per_thread_replaced_by_the_next_pause_and_gone_once_deleted(
        self, storage: WireStorage
    ) -> None:
        store = PausedRunStore(storage)
        await store.save(Paused.run(run_id="run-a"), "thread-a")
        await store.save(Paused.run(run_id="run-b"), "thread-b")
        await store.save(
            Paused.run(
                ToolExecution(tool_call_id="call-2", tool_name="ask", external_execution_required=True), run_id="run-a2"
            ),
            "thread-a",
        )

        first, second, unknown = await store.load("thread-a"), await store.load("thread-b"), await store.load("nope")
        await store.delete("thread-a")
        await store.delete("thread-a")

        assert first is not None
        assert second is not None
        assert (first.run_id, first.pending_tool_call_ids) == ("run-a2", ["call-2"])
        assert (second.run_id, second.pending_tool_call_ids) == ("run-b", ["call-1"])
        assert unknown is None
        assert await store.load("thread-a") is None
        assert (await store.load("thread-b")) == second


@pytest.mark.edge_case
class TestPendingToolCalls:
    """Which tool calls the front is asked to answer: unresolved frontend tools, each once."""

    async def test_only_unresolved_frontend_tools_are_pending_in_call_order(self, storage: WireStorage) -> None:
        """A server tool, a call the runner already resolved, a repeat and a call without id are not asked."""
        info = await PausedRunStore(storage).save(
            Paused.run(
                ToolExecution(tool_call_id="srv-1", tool_name="search", result="3 documents"),
                ToolExecution(tool_call_id="ask-2", tool_name="ask", external_execution_required=True),
                ToolExecution(
                    tool_call_id="load-1", tool_name="load_manager", external_execution_required=True, result="loaded"
                ),
                ToolExecution(tool_call_id="ask-1", tool_name="ask", external_execution_required=True),
                ToolExecution(tool_call_id="ask-2", tool_name="ask", external_execution_required=True),
                ToolExecution(tool_call_id=None, tool_name="ask", external_execution_required=True),
                ToolExecution(tool_call_id="confirm-1", tool_name="delete", requires_confirmation=True),
            ),
            "thread-1",
        )

        assert info.pending_tool_call_ids == ["ask-2", "ask-1"]
        record = await PausedRunStore(storage).load("thread-1")
        assert record is not None
        assert record.pending_tool_call_ids == ["ask-2", "ask-1"]
        assert [tool["tool_call_id"] for tool in record.payload["tools"]] == [
            "srv-1",
            "ask-2",
            "load-1",
            "ask-1",
            "ask-2",
            None,
            "confirm-1",
        ]

    async def test_a_run_without_an_id_is_stored_under_an_empty_run_id(self, storage: WireStorage) -> None:
        info = await PausedRunStore(storage).save(Paused.run(run_id=None), "thread-1")

        assert (info.run_id, info.thread_id) == ("", "thread-1")
        stored = storage.stored("paused_runs", "thread-1")
        assert (stored.thread_id, stored.run_id) == ("thread-1", "")
