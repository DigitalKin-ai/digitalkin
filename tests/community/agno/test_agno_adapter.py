"""AgnoStreamAdapter, driven by agno's own event objects.

Every input is the dataclass agno emits, stamped the way agno stamps it (``event`` is the enum
*value*, identity in ``agent_*`` or ``team_*`` fields, no ``timestamp`` attribute), and most
assertions compare the whole converted sequence. ``TestRealAgnoRuns`` goes one step further and
lets a real agno ``Agent`` or ``Team`` produce the events, with only the LLM scripted.
"""

from __future__ import annotations

import json
import logging
import re
import sys
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from agno.agent import Agent
from agno.db.in_memory import InMemoryDb
from agno.exceptions import (
    AgnoError,
    InputCheckError,
    ModelAuthenticationError,
    ModelProviderError,
    ModelRateLimitError,
    OutputCheckError,
    RunCancelledException,
    UnsupportedMediaError,
)
from agno.models.response import ModelResponse
from agno.run.agent import CustomEvent as AgnoCustomEvent
from agno.team import Team
from agno.tools import tool
from agno.tools.reasoning import ReasoningTools
from hypothesis import given, settings
from hypothesis import strategies as st

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.community.agno.safe_litellm import ContentFilteredError, ModelCallError
from digitalkin.community.agno.toolkits import LoadManager, ServicesManager
from digitalkin.models.events import (
    ModelInfo,
    ReasoningCompletedEvent,
    ReasoningContentDeltaEvent,
    ReasoningStartedEvent,
    ReasoningStepEvent,
    RunErrorCode,
    SubagentErrorEvent,
    TextMessageStartedEvent,
    ToolCallCompletedEvent,
    ToolCallErrorEvent,
    ToolCallStartedEvent,
)
from tests.community.agno import agno_adapter_legacy_fakes
from tests.community.agno.agno_adapter_events import ScriptedModel, Speaker, Trace

pytestmark = [pytest.mark.comp_community]


def __getattr__(name: str) -> Any:
    """Serve the retired fake-agno helpers to ``tests/performances/test_agui_hot_path.py``.

    They stay out of this module's namespace: ``fake_agno_modules`` is an autouse fixture that
    swaps agno for fake enums, and these tests need the real package.

    Returns:
        The legacy helper.

    Raises:
        AttributeError: For any other name.
    """
    if name in {"_FakeRunEvent", "_FakeTeamRunEvent", "_make_event", "_make_tool", "_make_tool_execution"} or (
        name == "fake_agno_modules"
    ):
        return vars(agno_adapter_legacy_fakes)[name]
    raise AttributeError(name)


@pytest.mark.edge_case
class TestDispatch:
    """The entry point: a missing dependency and agno events the adapter has no use for."""

    def test_missing_agno_raises_the_install_hint_and_recovers(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The hint is the adapter's own text, and a failed import does not poison the instance."""
        adapter = AgnoStreamAdapter()
        started = Speaker("r1").started()

        with monkeypatch.context() as patch:
            patch.setitem(sys.modules, "agno.run.agent", None)
            with pytest.raises(ImportError, match=r"Install it with: pip install agno$"):
                adapter.to_digitalkin_events(started)

        assert Trace().feed(adapter, started) == [("run_started", "r1", "s1")]

    def test_unmapped_agno_events_emit_nothing_and_leave_the_open_message_alone(self) -> None:
        """Bookkeeping events from the run and from a member arrive between two deltas of one message."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.content("Hel"),
            lead.other("ModelRequestStartedEvent"),
            member.other("MemoryUpdateStartedEvent"),
            lead.other("ModelRequestCompletedEvent"),
            lead.other("RunContentCompletedEvent"),
            lead.content("lo"),
            lead.completed("Hello"),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "Hel", None),
            ("text", "M1", "lo", None),
            ("text_end", "M1", None),
            ("run_completed", "r1", "Hello"),
        ]


@pytest.mark.lifecycle
@pytest.mark.smoke
class TestRunLifecycle:
    """One top-level run from its start to its completion, or to the end of a stream that had none."""

    @staticmethod
    def _everything_open(adapter: AgnoStreamAdapter, trace: Trace) -> Speaker:
        """Leave the leader mid-message, one member mid-reasoning, one mid-message, each with a tool running.

        Returns:
            The leader.
        """
        lead = Speaker("r1", name="Ada", ident="ada")
        first = Speaker("a", name="A", ident="a-id", parent="r1")
        second = Speaker("b", name="B", ident="b-id", parent="r1")
        assert trace.feed(
            adapter,
            lead.started(),
            first.started(),
            second.started(),
            lead.content("L"),
            first.tool_started(Speaker.tool("ta")),
            first.reasoning_delta("hmm"),
            second.tool_started(Speaker.tool("tb")),
            second.content("B1"),
        ) == [
            ("run_started", "r1", "s1"),
            ("subagent_start", "a", "A", None),
            ("subagent_start", "b", "B", None),
            ("text_start", "M1", None, None),
            ("text", "M1", "L", None),
            ("tool_start", "ta", "a"),
            ("reasoning_start", "R1", "a"),
            ("reasoning", "R1", "hmm", "a"),
            ("tool_start", "tb", "b"),
            ("text_start", "M2", "B", "b"),
            ("text", "M2", "B1", "b"),
        ]
        return lead

    def test_a_plain_run_is_one_start_one_message_one_completion(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(adapter, lead.started(), lead.content("Hel"), lead.content("lo"), lead.completed("Hello"))

        assert rows == [
            ("run_started", "r1", "s1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "Hel", None),
            ("text", "M1", "lo", None),
            ("text_end", "M1", None),
            ("run_completed", "r1", "Hello"),
        ]
        assert trace.flush(adapter) == []

    def test_completion_closes_what_is_still_open_before_it_finishes(self) -> None:
        """Messages innermost first, then reasoning, unfinished tool calls as failures, then subagents."""
        adapter, trace = AgnoStreamAdapter(), Trace()
        lead = self._everything_open(adapter, trace)

        assert trace.feed(adapter, lead.completed("done")) == [
            ("text_end", "M2", "b"),
            ("text_end", "M1", None),
            ("reasoning_end", "R1", "a"),
            ("tool_error", "ta", "tool call did not complete before its run ended", "a"),
            ("tool_error", "tb", "tool call did not complete before its run ended", "b"),
            ("subagent_end", "b", None, None),
            ("subagent_end", "a", None, None),
            ("run_completed", "r1", "done"),
        ]
        assert trace.flush(adapter) == []

    def test_a_stream_that_ends_without_completion_is_closed_by_flush(self) -> None:
        """Same closing order as a completion, with no RunCompleted: the caller decides how the run ended."""
        adapter, trace = AgnoStreamAdapter(), Trace()
        self._everything_open(adapter, trace)

        assert trace.flush(adapter) == [
            ("text_end", "M2", "b"),
            ("text_end", "M1", None),
            ("reasoning_end", "R1", "a"),
            ("tool_error", "ta", "tool call did not complete before its run ended", "a"),
            ("tool_error", "tb", "tool call did not complete before its run ended", "b"),
            ("subagent_end", "b", None, None),
            ("subagent_end", "a", None, None),
        ]

    def test_an_event_without_run_id_belongs_to_the_run_in_progress(self) -> None:
        """Its message is the leader's, so the leader's next tool call closes it right away."""
        lead = Speaker("r1", name="Ada", ident="ada")
        anonymous = Speaker(None, name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            anonymous.content("x"),
            lead.tool_started(Speaker.tool("t1")),
            lead.tool_completed(Speaker.tool("t1", result="ok"), "search() completed"),
            lead.completed(),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "x", None),
            ("text_end", "M1", None),
            ("tool_start", "t1", None),
            ("tool_end", "t1", "search() completed", None),
            ("run_completed", "r1", None),
        ]


@pytest.mark.idempotency
class TestDuplicateEvents:
    """What agno repeats, and what a caller may call twice, reaches the stream once."""

    def test_a_run_starts_and_completes_once_until_it_runs_again(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        assert trace.feed(adapter, lead.started(), lead.started(), lead.content("a"), lead.started()) == [
            ("run_started", "r1", "s1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "a", None),
        ]
        assert trace.feed(adapter, lead.completed("a"), lead.completed("a")) == [
            ("text_end", "M1", None),
            ("run_completed", "r1", "a"),
        ]
        # the same run id starts again when a paused run is continued
        assert trace.feed(adapter, lead.started(), lead.completed("b"), lead.completed("b")) == [
            ("run_started", "r1", "s1"),
            ("run_completed", "r1", "b"),
        ]

    @pytest.mark.edge_case
    def test_events_without_a_run_id_cannot_be_told_apart_and_all_pass(self) -> None:
        anonymous = Speaker(None)
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter, anonymous.started(), anonymous.started(), anonymous.completed("x"), anonymous.completed("x")
        )

        assert rows == [
            ("run_started", None, "s1"),
            ("run_started", None, "s1"),
            ("run_completed", None, "x"),
            ("run_completed", None, "x"),
        ]

    @pytest.mark.parametrize(
        ("flagged", "expected"),
        [(True, ("tool_error", "t1", "kaboom", None)), (False, ("tool_end", "t1", "search() completed", None))],
        ids=["raised", "succeeded"],
    )
    def test_the_tool_error_agno_sends_after_a_completion_is_dropped(
        self, flagged: bool, expected: tuple[Any, ...]
    ) -> None:
        """Agno flags a raised tool on ToolCallCompleted, then repeats it as ToolCallError."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()
        done = Speaker.tool("t1", result="kaboom" if flagged else "ok", tool_call_error=flagged)

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.tool_started(Speaker.tool("t1")),
            lead.tool_completed(done, "search() completed"),
            lead.tool_failed(done, "kaboom"),
            lead.completed("after"),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("tool_start", "t1", None),
            expected,
            ("run_completed", "r1", "after"),
        ]

    def test_flush_closes_once(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()
        assert trace.flush(adapter) == []
        trace.feed(adapter, lead.started(), member.started(), member.tool_started(Speaker.tool("t1")))
        trace.feed(adapter, member.reasoning_delta("hmm"), lead.content("L"))

        assert trace.flush(adapter) == [
            ("text_end", "M1", None),
            ("reasoning_end", "R1", "m1"),
            ("tool_error", "t1", "tool call did not complete before its run ended", "m1"),
            ("subagent_end", "m1", None, None),
        ]
        assert trace.flush(adapter) == []

    def test_a_call_failed_when_its_run_ended_is_not_failed_again_by_a_late_error(self) -> None:
        """The member's end failed its open call: agno's own error for it, arriving after, adds nothing."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            member.started(),
            member.tool_started(Speaker.tool("t1")),
            member.completed("gave up"),
            member.tool_failed(Speaker.tool("t1", result="kaboom", tool_call_error=True), "kaboom"),
            lead.completed("done"),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("subagent_start", "m1", "Bo", None),
            ("tool_start", "t1", "m1"),
            ("tool_error", "t1", "tool call did not complete before its run ended", "m1"),
            ("subagent_end", "m1", "gave up", None),
            ("run_completed", "r1", "done"),
        ]

    def test_what_was_seen_is_forgotten_by_the_next_top_level_run_only(self) -> None:
        """A member's start keeps the run's dedup; the next top-level run cites and closes afresh."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        again = Speaker("r2", name="Ada", ident="ada")
        cited = Speaker.cited(("https://a.io/x", "A"))
        adapter, trace = AgnoStreamAdapter(), Trace()

        first = trace.feed(
            adapter,
            lead.started(),
            lead.content("a", citations=cited),
            lead.tool_started(Speaker.tool("t1")),
            lead.tool_completed(Speaker.tool("t1", result="ok"), "ok"),
            member.started(),
            member.content("m", citations=cited),
            member.completed("m", citations=cited),
            lead.tool_failed(Speaker.tool("t1"), "late"),
            lead.completed("a", citations=cited),
        )
        second = trace.feed(
            adapter,
            again.started(),
            again.content("b", citations=cited),
            again.tool_started(Speaker.tool("t1")),
            again.tool_failed(Speaker.tool("t1"), "late"),
            again.content("c"),
            again.completed("bc"),
        )

        assert first == [
            ("run_started", "r1", "s1"),
            ("source", "https://a.io/x", "A", None),
            ("text_start", "M1", None, None),
            ("text", "M1", "a", None),
            ("text_end", "M1", None),
            ("tool_start", "t1", None),
            ("tool_end", "t1", "ok", None),
            ("subagent_start", "m1", "Bo", None),
            ("text_start", "M2", "Bo", "m1"),
            ("text", "M2", "m", "m1"),
            ("text_end", "M2", "m1"),
            ("subagent_end", "m1", "m", None),
            ("run_completed", "r1", "a"),
        ]
        # The failure is t1's own, sent when it arrives: a t1 still open would only fail at completion.
        assert [row[:2] for row in second] == [
            ("run_started", "r2"),
            ("source", "https://a.io/x"),
            ("text_start", "M3"),
            ("text", "M3"),
            ("text_end", "M3"),
            ("tool_start", "t1"),
            ("tool_error", "t1"),
            ("text_start", "M4"),
            ("text", "M4"),
            ("text_end", "M4"),
            ("run_completed", "r2"),
        ]


@pytest.mark.wire
class TestAttribution:
    """Who an event is attributed to: the speaker agno stamped on it, and the model of its run."""

    @staticmethod
    def _models(events: list[Any]) -> list[tuple[str, str | None, str | None, str | None]]:
        """The model named on each sequence opening.

        Returns:
            ``(event class, subagent, model name, requested name)`` per opening event.
        """
        return [
            (
                type(event).__name__,
                event.subagent_run_id,
                event.model.name if event.model else None,
                event.model.requested_name if event.model else None,
            )
            for event in events
            if isinstance(event, TextMessageStartedEvent | ReasoningStartedEvent | ToolCallStartedEvent)
        ]

    def test_every_event_carries_the_identity_of_the_run_that_spoke(self) -> None:
        """No ``run_id`` key: the typed fields carry it. The leader's close is still the leader's."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        ada = {"source": "agent", "name": "Ada", "id": "ada", "parent_run_id": None}
        bo = {"source": "agent", "name": "Bo", "id": "bo", "parent_run_id": "r1"}
        adapter = AgnoStreamAdapter()

        events = [
            event
            for agno_event in (
                lead.started(),
                lead.content("a"),
                member.started(),
                member.content("b"),
                member.completed("b"),
                lead.completed("a"),
            )
            for event in adapter.to_digitalkin_events(agno_event)
        ]

        assert [(type(event).__name__, event.metadata) for event in events] == [
            ("RunStartedEvent", ada),
            ("TextMessageStartedEvent", ada),
            ("RunContentEvent", ada),
            ("TextMessageCompletedEvent", ada),
            ("SubagentStartedEvent", bo),
            ("TextMessageStartedEvent", bo),
            ("RunContentEvent", bo),
            ("TextMessageCompletedEvent", bo),
            ("SubagentFinishedEvent", bo),
            ("RunCompletedEvent", ada),
        ]

    def test_what_the_leader_closes_for_a_member_stays_the_members(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        ada = {"source": "agent", "name": "Ada", "id": "ada", "parent_run_id": None}
        bo = {"source": "agent", "name": "Bo", "id": "bo", "parent_run_id": "r1"}
        adapter = AgnoStreamAdapter()
        for agno_event in (
            lead.started(),
            member.started(),
            member.tool_started(Speaker.tool("t1")),
            member.content("partial"),
        ):
            adapter.to_digitalkin_events(agno_event)

        closing = adapter.to_digitalkin_events(lead.completed("done"))

        assert [(type(event).__name__, event.subagent_run_id, event.metadata) for event in closing] == [
            ("TextMessageCompletedEvent", "m1", bo),
            ("ToolCallErrorEvent", "m1", bo),
            ("SubagentFinishedEvent", "m1", bo),
            ("RunCompletedEvent", None, ada),
        ]

    def test_a_team_run_converts_like_an_agent_run(self) -> None:
        """Agno names team events ``TeamRunStarted``, ``TeamToolCallStarted``...: same sequence out."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        member = Speaker("m1", name="Bo", ident="bo", parent="t1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            team.started(),
            team.reasoning_started(),
            team.reasoning_delta("plan"),
            team.tool_started(Speaker.tool("d1", "delegate_task_to_member")),
            member.started(),
            member.content("found"),
            member.completed("found"),
            team.tool_completed(Speaker.tool("d1", "delegate_task_to_member", result="found"), "delegated"),
            team.custom(name="progress", value={"step": 1}),
            team.content("so: found"),
            team.completed("so: found"),
        )

        assert rows == [
            ("run_started", "t1", "s1"),
            ("reasoning_start", "R1", None),
            ("reasoning", "R1", "plan", None),
            ("reasoning_end", "R1", None),
            ("tool_start", "d1", None),
            ("subagent_start", "m1", "Bo", None),
            ("text_start", "M1", "Bo", "m1"),
            ("text", "M1", "found", "m1"),
            ("text_end", "M1", "m1"),
            ("subagent_end", "m1", "found", None),
            ("tool_end", "d1", "delegated", None),
            ("custom", "progress", {"step": 1}, None),
            ("text_start", "M2", None, None),
            ("text", "M2", "so: found", None),
            ("text_end", "M2", None),
            ("run_completed", "t1", "so: found"),
        ]

    def test_a_team_leaders_events_carry_the_teams_identity(self) -> None:
        team = Speaker("t1", name="Crew", ident="crew", team=True)

        (started,) = AgnoStreamAdapter().to_digitalkin_events(team.started())

        assert started.metadata == {"source": "team", "name": "Crew", "id": "crew", "parent_run_id": None}

    def test_a_team_that_is_itself_a_member_is_announced_under_its_own_name(self) -> None:
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        inner = Speaker("t2", name="Research", ident="research", parent="t1", team=True)
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(adapter, team.started(), inner.started(), inner.content("found"))

        assert rows == [
            ("run_started", "t1", "s1"),
            ("subagent_start", "t2", "Research", None),
            ("text_start", "M1", "Research", "t2"),
            ("text", "M1", "found", "t2"),
        ]

    def test_events_are_stamped_with_the_time_agno_created_them(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        delta = lead.content("a")
        delta.created_at = 1_700_000_123
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())

        events = adapter.to_digitalkin_events(delta)

        assert [event.timestamp for event in events] == [1_700_000_123, 1_700_000_123]

    def test_a_reasoning_sequence_opened_by_a_step_starts_under_the_identity_it_ends_with(self) -> None:
        """``_close_reasoning``: the end carries the opener's metadata so a parent_run_id filter keeps both."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())
        adapter.to_digitalkin_events(member.started())

        events = [
            event
            for agno_event in (member.reasoning_step("## Plan\n"), member.content("x"))
            for event in adapter.to_digitalkin_events(agno_event)
            if isinstance(event, ReasoningStartedEvent | ReasoningCompletedEvent)
        ]

        bo = {"source": "agent", "name": "Bo", "id": "bo", "parent_run_id": "r1"}
        assert [(type(event).__name__, event.metadata) for event in events] == [
            ("ReasoningStartedEvent", bo),
            ("ReasoningCompletedEvent", bo),
        ]

    def test_each_sequence_names_the_model_of_its_own_run(self) -> None:
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        member = Speaker("m1", name="Bo", ident="bo", parent="t1")
        silent = Speaker("m2", name="Cy", ident="cy", parent="t1")
        adapter = AgnoStreamAdapter()

        events = [
            event
            for agno_event in (
                team.started(model="claude-opus-4-5"),
                member.started(model="gemini-2.5-flash"),
                silent.started(),
                member.reasoning_delta("hmm"),
                member.tool_started(Speaker.tool("t1")),
                team.content("lead"),
                silent.content("no model known"),
                member.content("member"),
            )
            for event in adapter.to_digitalkin_events(agno_event)
        ]

        assert self._models(events) == [
            ("ReasoningStartedEvent", "m1", "gemini-2.5-flash", None),
            ("ToolCallStartedEvent", "m1", "gemini-2.5-flash", None),
            ("TextMessageStartedEvent", None, "claude-opus-4-5", None),
            ("TextMessageStartedEvent", "m2", None, None),
            ("TextMessageStartedEvent", "m1", "gemini-2.5-flash", None),
        ]

    def test_the_model_that_answered_replaces_the_configured_one_until_another_reports(self) -> None:
        """A fallback is reported on a delta, with or without text; it labels what the run opens next."""
        lead = Speaker("r1", name="Ada", ident="ada")
        fallback = {ModelInfo.PROVIDER_DATA_KEY: {"name": "claude-sonnet-4-5", "requested_name": "claude-opus-4-5"}}
        recovered = {ModelInfo.PROVIDER_DATA_KEY: {"name": "claude-opus-4-5", "requested_name": None}}
        adapter = AgnoStreamAdapter()

        events = [
            event
            for agno_event in (
                lead.started(model="claude-opus-4-5"),
                lead.content("one", model_provider_data=fallback),
                lead.tool_started(Speaker.tool("t1")),
                lead.tool_completed(Speaker.tool("t1", result="ok"), "ok"),
                lead.content("two"),
                lead.content(model_provider_data=recovered),
                lead.tool_started(Speaker.tool("t2")),
            )
            for event in adapter.to_digitalkin_events(agno_event)
        ]

        assert self._models(events) == [
            ("TextMessageStartedEvent", None, "claude-sonnet-4-5", "claude-opus-4-5"),
            ("ToolCallStartedEvent", None, "claude-sonnet-4-5", "claude-opus-4-5"),
            ("TextMessageStartedEvent", None, "claude-sonnet-4-5", "claude-opus-4-5"),
            ("ToolCallStartedEvent", None, "claude-opus-4-5", None),
        ]

    @pytest.mark.parametrize(
        "provider_data",
        [
            None,
            {},
            {"id": "chatcmpl-1"},
            {ModelInfo.PROVIDER_DATA_KEY: None},
            {ModelInfo.PROVIDER_DATA_KEY: "claude-sonnet-4-5"},
            {ModelInfo.PROVIDER_DATA_KEY: {"requested_name": "claude-opus-4-5"}},
            {ModelInfo.PROVIDER_DATA_KEY: {"name": ""}},
        ],
        ids=["absent", "empty", "other-keys", "null", "bare-string", "no-name", "empty-name"],
    )
    def test_provider_data_that_names_no_model_keeps_the_configured_one(self, provider_data: Any) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started(model="claude-opus-4-5"))

        events = adapter.to_digitalkin_events(lead.content("hi", model_provider_data=provider_data))

        assert self._models(events) == [("TextMessageStartedEvent", None, "claude-opus-4-5", None)]


@pytest.mark.lifecycle
class TestDelegation:
    """A nested run is a subagent of the stream's single run, from its start to its completion."""

    def test_a_member_run_is_announced_streams_under_its_id_and_reports_its_result(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="analyst", ident="an", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.content("Let me ask"),
            member.started(),
            member.content("sun"),
            member.content("ny"),
            member.completed("sunny"),
            lead.content("It is sunny"),
            lead.completed("It is sunny"),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "Let me ask", None),
            ("text_end", "M1", None),
            ("subagent_start", "m1", "analyst", None),
            ("text_start", "M2", "analyst", "m1"),
            ("text", "M2", "sun", "m1"),
            ("text", "M2", "ny", "m1"),
            ("text_end", "M2", "m1"),
            ("subagent_end", "m1", "sunny", None),
            ("text_start", "M3", None, None),
            ("text", "M3", "It is sunny", None),
            ("text_end", "M3", None),
            ("run_completed", "r1", "It is sunny"),
        ]

    def test_a_member_without_a_name_gets_a_generic_label_and_no_author_on_its_text(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(adapter, lead.started(), member.started(), member.content("x"), member.completed())

        assert rows == [
            ("run_started", "r1", "s1"),
            ("subagent_start", "m1", "member", None),
            ("text_start", "M1", None, "m1"),
            ("text", "M1", "x", "m1"),
            ("text_end", "M1", "m1"),
            ("subagent_end", "m1", None, None),
        ]

    @pytest.mark.edge_case
    def test_a_nested_start_without_a_run_id_opens_nothing(self) -> None:
        """Nothing could ever be attributed to it or close it; the leader's message stays open too."""
        lead = Speaker("r1", name="Ada", ident="ada")
        nameless = Speaker(None, name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter, lead.started(), lead.content("a"), nameless.started(), lead.content("b"), lead.completed("ab")
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "a", None),
            ("text", "M1", "b", None),
            ("text_end", "M1", None),
            ("run_completed", "r1", "ab"),
        ]

    def test_a_member_of_a_member_names_the_delegation_that_owns_it(self) -> None:
        """Three levels deep; an unfinished tree is closed innermost first."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        inner = Speaker("t2", name="Research", ident="research", parent="t1")
        worker = Speaker("w1", name="Reader", ident="reader", parent="t2")
        sibling = Speaker("w2", name="Writer", ident="writer", parent="t1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            team.started(),
            inner.started(),
            inner.content("delegating"),
            worker.started(),
            sibling.started(),
            worker.content("read"),
            team.completed("done"),
        )

        assert rows == [
            ("run_started", "t1", "s1"),
            ("subagent_start", "t2", "Research", None),
            ("text_start", "M1", "Research", "t2"),
            ("text", "M1", "delegating", "t2"),
            ("text_end", "M1", "t2"),
            ("subagent_start", "w1", "Reader", "t2"),
            ("subagent_start", "w2", "Writer", None),
            ("text_start", "M2", "Reader", "w1"),
            ("text", "M2", "read", "w1"),
            ("text_end", "M2", "w1"),
            ("subagent_end", "w2", None, None),
            ("subagent_end", "w1", None, None),
            ("subagent_end", "t2", None, None),
            ("run_completed", "t1", "done"),
        ]

    def test_a_member_finishing_closes_its_own_message_reasoning_and_tool_calls_only(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        first = Speaker("a", name="A", ident="a-id", parent="r1")
        second = Speaker("b", name="B", ident="b-id", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()
        trace.feed(
            adapter,
            lead.started(),
            first.started(),
            second.started(),
            second.tool_started(Speaker.tool("tb")),
            second.content("B1"),
            first.tool_started(Speaker.tool("ta")),
            first.reasoning_delta("hmm"),
        )

        assert trace.feed(adapter, first.completed("A done")) == [
            ("reasoning_end", "R1", "a"),
            ("tool_error", "ta", "tool call did not complete before its run ended", "a"),
            ("subagent_end", "a", "A done", None),
        ]
        assert trace.feed(adapter, second.content("B2"), second.completed()) == [
            ("text", "M1", "B2", "b"),
            ("text_end", "M1", "b"),
            ("tool_error", "tb", "tool call did not complete before its run ended", "b"),
            ("subagent_end", "b", None, None),
        ]

    def test_a_completion_for_a_member_never_announced_finishes_nothing(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        stray = Speaker("m9", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(adapter, lead.started(), lead.content("a"), stray.completed("late"), lead.completed("a"))

        assert rows == [
            ("run_started", "r1", "s1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "a", None),
            ("text_end", "M1", None),
            ("run_completed", "r1", "a"),
        ]

    @pytest.mark.parametrize(
        ("run_id", "parent", "expected"),
        [
            ("m1", "r1", [("subagent_start", "m1", "Bo", None)]),
            ("r1", None, []),
            (None, "r1", []),
        ],
        ids=["suspended-member", "top-level", "no-run-id"],
    )
    def test_a_continued_run_reopens_only_a_member_that_is_not_open(
        self, run_id: str | None, parent: str | None, expected: list[tuple[Any, ...]]
    ) -> None:
        """A resumed stream starts with the member's RunContinued: its delegation opens under the same id."""
        resumed = Speaker(run_id, name="Bo", ident="bo", parent=parent)
        adapter, trace = AgnoStreamAdapter(), Trace()

        assert trace.feed(adapter, resumed.continued()) == expected

    def test_a_continue_inside_the_stream_finds_the_member_still_open(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter, lead.started(), member.started(), member.content("a"), member.continued(), member.content("b")
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("subagent_start", "m1", "Bo", None),
            ("text_start", "M1", "Bo", "m1"),
            ("text", "M1", "a", "m1"),
            ("text", "M1", "b", "m1"),
        ]


@pytest.mark.concurrency
class TestInterleavedMembers:
    """agno drains parallel members through one queue: their events interleave on the stream."""

    def test_interleaved_members_keep_their_own_messages_reasoning_and_tool_calls(self) -> None:
        """Both members share a name; only the run id tells them apart."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        first = Speaker("a", name="Twin", ident="a-id", parent="t1")
        second = Speaker("b", name="Twin", ident="b-id", parent="t1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            team.started(),
            first.started(),
            second.started(),
            first.content("A1"),
            second.content("B1"),
            first.content("A2"),
            second.tool_started(Speaker.tool("tb")),
            first.content("A3"),
            second.reasoning_started(),
            first.reasoning_delta("a thinks"),
            second.reasoning_delta("b thinks"),
            second.tool_completed(Speaker.tool("tb", result="ok"), "tb done"),
            first.reasoning_completed(),
            second.content("B2"),
            first.completed("A"),
            second.completed("B"),
            team.completed("AB"),
        )

        assert rows == [
            ("run_started", "t1", "s1"),
            ("subagent_start", "a", "Twin", None),
            ("subagent_start", "b", "Twin", None),
            ("text_start", "M1", "Twin", "a"),
            ("text", "M1", "A1", "a"),
            ("text_start", "M2", "Twin", "b"),
            ("text", "M2", "B1", "b"),
            ("text", "M1", "A2", "a"),
            ("text_end", "M2", "b"),
            ("tool_start", "tb", "b"),
            ("text", "M1", "A3", "a"),
            ("reasoning_start", "R1", "b"),
            ("text_end", "M1", "a"),
            ("reasoning_start", "R2", "a"),
            ("reasoning", "R2", "a thinks", "a"),
            ("reasoning", "R1", "b thinks", "b"),
            ("tool_end", "tb", "tb done", "b"),
            ("reasoning_end", "R2", "a"),
            ("reasoning_end", "R1", "b"),
            ("text_start", "M3", "Twin", "b"),
            ("text", "M3", "B2", "b"),
            ("subagent_end", "a", "A", None),
            ("text_end", "M3", "b"),
            ("subagent_end", "b", "B", None),
            ("run_completed", "t1", "AB"),
        ]

    @pytest.mark.property
    @settings(max_examples=100, deadline=None)
    @given(data=st.data())
    def test_any_interleaving_gives_each_member_the_stream_it_has_alone(self, data: st.DataObject) -> None:
        """Whatever order agno's queue delivers them in, a member's own events convert the same."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        scripts: dict[str, list[Any]] = {}
        for run_id in ("a", "b", "c"):
            member = Speaker(run_id, name=f"member-{run_id}", ident=f"{run_id}-id", parent="t1")
            events = [member.started()]
            for index, step in enumerate(
                data.draw(st.lists(st.sampled_from(["text", "think", "step", "tool", "pause-text"]), max_size=6))
            ):
                match step:
                    case "text":
                        events.append(member.content(f"{run_id}{index}"))
                    case "think":
                        events.append(member.reasoning_delta(f"{run_id}{index}"))
                    case "step":
                        events.append(member.reasoning_step(f"{run_id}{index}"))
                    case "pause-text":
                        events.append(member.content(""))
                    case _:
                        call = f"{run_id}-t{index}"
                        events.extend((
                            member.tool_started(Speaker.tool(call)),
                            member.tool_completed(Speaker.tool(call, result="ok"), f"{call} done"),
                        ))
            if data.draw(st.booleans()):
                events.append(member.completed(f"{run_id} done"))
            scripts[run_id] = events
        order = data.draw(st.permutations([run_id for run_id, events in scripts.items() for _ in events]))

        cursors = dict.fromkeys(scripts, 0)
        adapter = AgnoStreamAdapter()
        mixed = adapter.to_digitalkin_events(team.started())
        for run_id in order:
            mixed.extend(adapter.to_digitalkin_events(scripts[run_id][cursors[run_id]]))
            cursors[run_id] += 1
        mixed.extend(adapter.flush())

        for run_id, events in scripts.items():
            alone = AgnoStreamAdapter()
            expected = alone.to_digitalkin_events(team.started())
            for agno_event in events:
                expected.extend(alone.to_digitalkin_events(agno_event))
            expected.extend(alone.flush())
            assert Trace().rows([event for event in mixed if event.subagent_run_id == run_id]) == Trace().rows([
                event for event in expected if event.subagent_run_id == run_id
            ])


@pytest.mark.lifecycle
@pytest.mark.edge_case
class TestRunFailure:
    """A failing run: terminal for the stream when it is the top-level one, local when it is a member."""

    def test_a_top_level_error_closes_text_and_reasoning_then_abandons_the_rest(self) -> None:
        """After RUN_ERROR nothing is closed: the front treats tool calls and subagents as abandoned."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        thinker = Speaker("m2", name="Cy", ident="cy", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.tool_started(Speaker.tool("d1", "delegate_task_to_member")),
            member.started(),
            thinker.started(),
            member.tool_started(Speaker.tool("t1")),
            member.content("partial"),
            thinker.reasoning_delta("hmm"),
            lead.failed(ModelProviderError("Overloaded", status_code=529)),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("tool_start", "d1", None),
            ("subagent_start", "m1", "Bo", None),
            ("subagent_start", "m2", "Cy", None),
            ("tool_start", "t1", "m1"),
            ("text_start", "M1", "Bo", "m1"),
            ("text", "M1", "partial", "m1"),
            ("reasoning_start", "R1", "m2"),
            ("reasoning", "R1", "hmm", "m2"),
            ("text_end", "M1", "m1"),
            ("reasoning_end", "R1", "m2"),
            ("run_error", "MODEL_OVERLOADED", "Overloaded"),
        ]
        assert trace.flush(adapter) == []

    def test_a_failing_member_ends_as_a_subagent_error_and_the_run_goes_on(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        failing = Speaker("m1", name="Bo", ident="bo", parent="r1")
        sibling = Speaker("m2", name="Cy", ident="cy", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            failing.started(),
            sibling.started(),
            sibling.content("still here"),
            failing.tool_started(Speaker.tool("t1")),
            failing.content("partial"),
            failing.failed(ModelRateLimitError("Rate limit reached for gpt-4o")),
            sibling.content(", going on"),
            sibling.completed("still here, going on"),
            lead.content("one member failed"),
            lead.completed("one member failed"),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("subagent_start", "m1", "Bo", None),
            ("subagent_start", "m2", "Cy", None),
            ("text_start", "M1", "Cy", "m2"),
            ("text", "M1", "still here", "m2"),
            ("tool_start", "t1", "m1"),
            ("text_start", "M2", "Bo", "m1"),
            ("text", "M2", "partial", "m1"),
            ("text_end", "M2", "m1"),
            ("tool_error", "t1", "tool call did not complete before its run ended", "m1"),
            ("subagent_error", "m1", "Rate limit reached for gpt-4o", "MODEL_RATE_LIMITED"),
            ("text", "M1", ", going on", "m2"),
            ("text_end", "M1", "m2"),
            ("subagent_end", "m2", "still here, going on", None),
            ("text_start", "M3", None, None),
            ("text", "M3", "one member failed", None),
            ("text_end", "M3", None),
            ("run_completed", "r1", "one member failed"),
        ]

    def test_an_error_that_says_nothing_still_names_a_failure(self) -> None:
        """A member's error needs a message; the run's own keeps an empty content and UNKNOWN."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter, lead.started(), member.started(), member.other("RunErrorEvent"), lead.other("RunErrorEvent")
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("subagent_start", "m1", "Bo", None),
            ("subagent_error", "m1", "subagent run failed", "UNKNOWN"),
            ("run_error", "UNKNOWN", None),
        ]


@pytest.mark.wire
@pytest.mark.edge_case
class TestErrorCode:
    """agno's ``error_type`` and, for a provider failure, the provider's own wording -> ``RunErrorCode``.

    The events are built from the exception the way agno builds them (``error_type_of``), so a slug
    agno renames or a class that changes family shows up here.
    """

    @staticmethod
    def _anthropic(status: int, kind: str, message: str) -> ModelProviderError:
        """The failure agno's Claude model raises: the Anthropic SDK's ``APIStatusError.message``.

        Returns:
            The provider error, with the documented Anthropic error body in its text.
        """
        body = {"type": "error", "error": {"type": kind, "message": message}}
        return ModelProviderError(message=f"Error code: {status} - {body!r}", status_code=status, model_id="claude")

    @pytest.mark.parametrize(
        ("raised", "code"),
        [
            (InputCheckError("prompt injection detected"), RunErrorCode.INPUT_REJECTED),
            (UnsupportedMediaError("no video"), RunErrorCode.INPUT_REJECTED),
            (OutputCheckError("leaked a secret"), RunErrorCode.OUTPUT_REJECTED),
            (ContentFilteredError("claude refused"), RunErrorCode.MODEL_CONTENT_FILTERED),
            (RunCancelledException("task cancelled before tool 'search'"), RunErrorCode.RUN_CANCELLED),
            (ModelAuthenticationError("ANTHROPIC_API_KEY not set"), RunErrorCode.MODEL_AUTHENTICATION_FAILED),
        ],
        ids=lambda value: type(value).__name__ if isinstance(value, BaseException) else value.value,
    )
    def test_agno_typed_failures_map_to_their_code(self, raised: BaseException, code: RunErrorCode) -> None:
        """``ContentFilteredError`` is an output check by class; its own type must win over the family's."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(adapter, lead.started(), member.started(), member.failed(raised), lead.failed(raised))

        assert rows[2:] == [("subagent_error", "m1", str(raised), code.value), ("run_error", code.value, str(raised))]

    @pytest.mark.parametrize("code", list(RunErrorCode), ids=lambda code: code.value)
    def test_a_failure_the_sdk_already_classified_keeps_its_code(self, code: RunErrorCode) -> None:
        """``SafeLiteLLM`` raises with the code as its type; every member of the enum passes through."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(adapter, lead.started(), lead.failed(ModelCallError(code, "claude: provider said no")))

        assert rows[1:] == [("run_error", code.value, "claude: provider said no")]

    @pytest.mark.parametrize(
        ("raised", "logged"),
        [
            (ValueError("boom"), "[VALIDATE RUN-ERROR-CODE-UNMAPPED] ValueError: boom"),
            (AgnoError("generic"), "[VALIDATE RUN-ERROR-CODE-UNMAPPED] agno_error: generic"),
            (
                ModelProviderError("Unknown model error"),
                "[VALIDATE RUN-ERROR-CODE-AGNO-PROVIDER] UNKNOWN: Unknown model error",
            ),
        ],
        ids=["python-exception", "agno-untyped", "provider-without-cause"],
    )
    def test_a_failure_that_names_no_cause_is_unknown_and_logged_with_its_text(
        self, raised: BaseException, logged: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        with caplog.at_level(logging.WARNING, logger="digitalkin.community.agno.agno_adapter"):
            rows = trace.feed(adapter, lead.started(), lead.failed(raised))

        assert rows[1:] == [("run_error", "UNKNOWN", str(raised))]
        assert [record.getMessage() for record in caplog.records if "VALIDATE" in record.getMessage()] == [logged]

    def test_an_error_without_a_type_is_unknown_and_not_reported_as_unmapped(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        with caplog.at_level(logging.WARNING, logger="digitalkin.community.agno.agno_adapter"):
            rows = trace.feed(adapter, lead.started(), lead.other("RunErrorEvent", content="it broke"))

        assert rows[1:] == [("run_error", "UNKNOWN", "it broke")]
        assert [record.getMessage() for record in caplog.records if "VALIDATE" in record.getMessage()] == []

    @pytest.mark.parametrize(
        ("raised", "code"),
        [
            (
                ModelRateLimitError(
                    "Rate limit reached for gpt-4o in organization org-1 on tokens per min (TPM): Limit 30000, "
                    "Used 28000, Requested 4000. Please try again in 4s."
                ),
                RunErrorCode.MODEL_RATE_LIMITED,
            ),
            (
                ModelRateLimitError("You exceeded your current quota, please check your plan and billing details."),
                RunErrorCode.MODEL_RATE_LIMITED,
            ),
            (
                ModelProviderError(
                    "This model's maximum context length is 128000 tokens. However, your messages resulted in "
                    "131072 tokens. Please reduce the length of the messages.",
                    status_code=400,
                ),
                RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED,
            ),
            (
                ModelProviderError("The model `gpt-9` does not exist or you do not have access to it.", 404),
                RunErrorCode.MODEL_NOT_FOUND,
            ),
            (ModelProviderError("Request timed out."), RunErrorCode.MODEL_TIMEOUT),
            (ModelProviderError("Connection error."), RunErrorCode.MODEL_UNAVAILABLE),
            (ModelProviderError("Error code: 403 - Forbidden", status_code=403), RunErrorCode.MODEL_PERMISSION_DENIED),
        ],
        ids=[
            "openai-429",
            "openai-quota",
            "openai-context",
            "openai-404",
            "openai-timeout",
            "openai-connection",
            "proxy-403-forbidden",
        ],
    )
    def test_openai_wording(self, raised: ModelProviderError, code: RunErrorCode) -> None:
        """Agno's OpenAI model raises with the API's ``error.message``, or the SDK's own connection text."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        assert trace.feed(adapter, lead.started(), lead.failed(raised))[1:] == [("run_error", code.value, str(raised))]

    @pytest.mark.parametrize(
        ("status", "kind", "message", "code"),
        [
            (429, "rate_limit_error", "This request would exceed your rate limit.", RunErrorCode.MODEL_RATE_LIMITED),
            (529, "overloaded_error", "Overloaded", RunErrorCode.MODEL_OVERLOADED),
            (404, "not_found_error", "model: claude-9", RunErrorCode.MODEL_NOT_FOUND),
            (400, "invalid_request_error", "messages: at least one is required", RunErrorCode.MODEL_REQUEST_INVALID),
            (
                400,
                "invalid_request_error",
                "prompt is too long: 215000 tokens > 200000 maximum",
                RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED,
            ),
            (500, "api_error", "Internal server error", RunErrorCode.MODEL_UNAVAILABLE),
        ],
        ids=["429", "529", "404", "400", "400-overflow", "500"],
    )
    def test_anthropic_wording(self, status: int, kind: str, message: str, code: RunErrorCode) -> None:
        """The overflow is an ``invalid_request_error`` too: the more specific family must win."""
        lead = Speaker("r1", name="Ada", ident="ada")
        raised = self._anthropic(status, kind, message)
        adapter, trace = AgnoStreamAdapter(), Trace()

        assert trace.feed(adapter, lead.started(), lead.failed(raised))[1:] == [("run_error", code.value, str(raised))]

    def test_anthropic_403_is_a_permission_denial(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        raised = self._anthropic(
            403, "permission_error", "Your API key does not have permission to use the specified resource."
        )

        (error,) = AgnoStreamAdapter().to_digitalkin_events(lead.failed(raised))

        assert error.error_type == RunErrorCode.MODEL_PERMISSION_DENIED.value

    def test_anthropic_413_names_a_request_the_model_cannot_take(self) -> None:
        """The table has no 413 row: an oversized request is either an overflow or an invalid request."""
        lead = Speaker("r1", name="Ada", ident="ada")
        raised = self._anthropic(413, "request_too_large", "Request exceeds the maximum allowed number of bytes.")

        (error,) = AgnoStreamAdapter().to_digitalkin_events(lead.failed(raised))

        assert error.error_type in {
            RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED.value,
            RunErrorCode.MODEL_REQUEST_INVALID.value,
        }

    @staticmethod
    def _gemini(status: int, kind: str, message: str) -> ModelProviderError:
        """The failure agno's Gemini model raises: the google-genai response body as its text.

        Returns:
            The provider error, with Google's documented error body.
        """
        body = json.dumps({"error": {"code": status, "message": message, "status": kind}}, indent=2)
        return ModelProviderError(message=body, status_code=status, model_id="gemini")

    @pytest.mark.parametrize(
        ("status", "kind", "message", "code"),
        [
            (
                403,
                "PERMISSION_DENIED",
                "Method doesn't allow unregistered callers (callers without established identity).",
                RunErrorCode.MODEL_PERMISSION_DENIED,
            ),
            (
                404,
                "NOT_FOUND",
                "models/gemini-9 is not found for API version v1beta, or is not supported for generateContent.",
                RunErrorCode.MODEL_NOT_FOUND,
            ),
            (
                429,
                "RESOURCE_EXHAUSTED",
                "Resource has been exhausted (e.g. check quota).",
                RunErrorCode.MODEL_RATE_LIMITED,
            ),
            (503, "UNAVAILABLE", "The service is currently unavailable.", RunErrorCode.MODEL_UNAVAILABLE),
            (400, "INVALID_ARGUMENT", "Request contains an invalid argument.", RunErrorCode.MODEL_REQUEST_INVALID),
            (
                500,
                "INTERNAL",
                (
                    "An internal error has occurred. Please retry or report in "
                    "https://developers.generativeai.google/guide/troubleshooting"
                ),
                RunErrorCode.MODEL_UNAVAILABLE,
            ),
            (
                504,
                "DEADLINE_EXCEEDED",
                "Deadline expired before operation could complete.",
                RunErrorCode.MODEL_TIMEOUT,
            ),
        ],
        ids=["403", "404", "429", "503", "400", "500", "504"],
    )
    def test_gemini_wording(self, status: int, kind: str, message: str, code: RunErrorCode) -> None:
        """Google's documented error statuses, as agno's Gemini model words them (the JSON body)."""
        lead = Speaker("r1", name="Ada", ident="ada")
        raised = self._gemini(status, kind, message)

        (error,) = AgnoStreamAdapter().to_digitalkin_events(lead.failed(raised))

        assert error.error_type == code.value

    def test_a_gemini_overload_is_an_overload_though_its_status_says_unavailable(self) -> None:
        """Both families match the text; the retry hint differs, so the order is the decision."""
        lead = Speaker("r1", name="Ada", ident="ada")
        raised = ModelProviderError(
            "503 UNAVAILABLE. {'error': {'code': 503, 'message': 'The model is overloaded. Please try again "
            "later.', 'status': 'UNAVAILABLE'}}",
            status_code=503,
        )

        (error,) = AgnoStreamAdapter().to_digitalkin_events(lead.failed(raised))

        assert isinstance(error.error_type, str)
        assert error.error_type == RunErrorCode.MODEL_OVERLOADED.value


@pytest.mark.unit
class TestTextAndReasoning:
    """The per-run state machine: one text message or one reasoning sequence open at a time."""

    @staticmethod
    def _rows(*steps: tuple[str, Any]) -> list[tuple[Any, ...]]:
        """Convert a leader's steps, the run already started.

        Args:
            *steps: ``(kind, payload)``; kinds are the ``Speaker`` builders used below.

        Returns:
            The rows the steps produced.
        """
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()
        trace.feed(adapter, lead.started())
        agno_events = []
        for kind, payload in steps:
            match kind:
                case "text":
                    agno_events.append(lead.content(payload))
                case "thought":
                    agno_events.append(lead.content(reasoning_content=payload))
                case "both":
                    agno_events.append(lead.content(payload[1], reasoning_content=payload[0]))
                case "reasoning_started":
                    agno_events.append(lead.reasoning_started())
                case "reasoning_delta":
                    agno_events.append(lead.reasoning_delta(payload))
                case "reasoning_step":
                    agno_events.append(lead.reasoning_step(payload))
                case _:
                    agno_events.append(lead.reasoning_completed())
        return trace.feed(adapter, *agno_events)

    @pytest.mark.parametrize(
        ("steps", "expected"),
        [
            (
                [("thought", "why"), ("thought", " so"), ("text", "what")],
                [
                    ("reasoning_start", "R1", None),
                    ("reasoning", "R1", "why", None),
                    ("reasoning", "R1", " so", None),
                    ("reasoning_end", "R1", None),
                    ("text_start", "M1", None, None),
                    ("text", "M1", "what", None),
                ],
            ),
            (
                [("text", "what"), ("thought", "why"), ("text", "then")],
                [
                    ("text_start", "M1", None, None),
                    ("text", "M1", "what", None),
                    ("text_end", "M1", None),
                    ("reasoning_start", "R1", None),
                    ("reasoning", "R1", "why", None),
                    ("reasoning_end", "R1", None),
                    ("text_start", "M2", None, None),
                    ("text", "M2", "then", None),
                ],
            ),
            (
                [("both", ("why", "what"))],
                [
                    ("reasoning_start", "R1", None),
                    ("reasoning", "R1", "why", None),
                    ("reasoning_end", "R1", None),
                    ("text_start", "M1", None, None),
                    ("text", "M1", "what", None),
                ],
            ),
            (
                [("text", "a"), ("text", ""), ("text", ""), ("text", "b")],
                [
                    ("text_start", "M1", None, None),
                    ("text", "M1", "a", None),
                    ("text_end", "M1", None),
                    ("text_start", "M2", None, None),
                    ("text", "M2", "b", None),
                ],
            ),
            (
                [("thought", "a"), ("thought", ""), ("thought", ""), ("thought", "b")],
                [
                    ("reasoning_start", "R1", None),
                    ("reasoning", "R1", "a", None),
                    ("reasoning_end", "R1", None),
                    ("reasoning_start", "R2", None),
                    ("reasoning", "R2", "b", None),
                ],
            ),
            ([("text", None), ("text", ""), ("thought", "")], []),
            (
                [("text", "a"), ("thought", "")],
                [("text_start", "M1", None, None), ("text", "M1", "a", None)],
            ),
        ],
        ids=[
            "reasoning-then-text",
            "text-reasoning-text",
            "one-delta-carrying-both",
            "empty-text-closes-once",
            "empty-reasoning-closes-once",
            "nothing-to-say",
            "empty-reasoning-leaves-text-open",
        ],
    )
    def test_run_content_deltas(self, steps: list[tuple[str, Any]], expected: list[tuple[Any, ...]]) -> None:
        """Content opens or extends its sequence and closes the other kind; an empty string closes its own."""
        assert self._rows(*steps) == expected

    @pytest.mark.parametrize(
        ("steps", "expected"),
        [
            (
                [
                    ("text", "a"),
                    ("reasoning_started", None),
                    ("reasoning_delta", "x"),
                    ("reasoning_delta", "y"),
                    ("reasoning_completed", None),
                    ("reasoning_completed", None),
                ],
                [
                    ("text_start", "M1", None, None),
                    ("text", "M1", "a", None),
                    ("text_end", "M1", None),
                    ("reasoning_start", "R1", None),
                    ("reasoning", "R1", "x", None),
                    ("reasoning", "R1", "y", None),
                    ("reasoning_end", "R1", None),
                ],
            ),
            (
                [("text", "a"), ("reasoning_delta", "x"), ("thought", "y"), ("reasoning_completed", None)],
                [
                    ("text_start", "M1", None, None),
                    ("text", "M1", "a", None),
                    ("text_end", "M1", None),
                    ("reasoning_start", "R1", None),
                    ("reasoning", "R1", "x", None),
                    ("reasoning", "R1", "y", None),
                    ("reasoning_end", "R1", None),
                ],
            ),
            (
                [("text", "a"), ("reasoning_delta", ""), ("reasoning_delta", None), ("text", "b")],
                [("text_start", "M1", None, None), ("text", "M1", "a", None), ("text", "M1", "b", None)],
            ),
            ([("reasoning_completed", None)], []),
        ],
        ids=["native-lifecycle", "delta-without-start", "empty-delta-is-ignored", "completed-with-nothing-open"],
    )
    def test_native_reasoning_events(self, steps: list[tuple[str, Any]], expected: list[tuple[Any, ...]]) -> None:
        """The model's own thinking: started, deltas, completed. A delta alone opens the sequence itself."""
        assert self._rows(*steps) == expected

    @pytest.mark.parametrize(
        ("steps", "expected"),
        [
            (
                [("text", "a"), ("reasoning_step", "## Plan\n"), ("reasoning_step", "## Check\n"), ("text", "b")],
                [
                    ("text_start", "M1", None, None),
                    ("text", "M1", "a", None),
                    ("text_end", "M1", None),
                    ("reasoning_start", "R1", None),
                    ("reasoning_step", "R1", "## Plan\n", None),
                    ("reasoning_step", "R1", "## Check\n", None),
                    ("reasoning_end", "R1", None),
                    ("text_start", "M2", None, None),
                    ("text", "M2", "b", None),
                ],
            ),
            (
                [("reasoning_started", None), ("reasoning_step", "## Plan\n"), ("reasoning_completed", None)],
                [
                    ("reasoning_start", "R1", None),
                    ("reasoning_step", "R1", "## Plan\n", None),
                    ("reasoning_end", "R1", None),
                ],
            ),
            (
                [("text", "a"), ("reasoning_step", ""), ("text", "b")],
                [("text_start", "M1", None, None), ("text", "M1", "a", None), ("text", "M1", "b", None)],
            ),
        ],
        ids=["step-without-start", "step-inside-a-started-sequence", "empty-step-is-ignored"],
    )
    def test_reasoning_tool_steps(self, steps: list[tuple[str, Any]], expected: list[tuple[Any, ...]]) -> None:
        """``ReasoningTools`` sends steps with no lifecycle of their own; AG-UI needs one around them."""
        assert self._rows(*steps) == expected

    def test_structured_content_is_sent_as_its_text(self) -> None:
        assert self._rows(("text", {"answer": 42})) == [
            ("text_start", "M1", None, None),
            ("text", "M1", "{'answer': 42}", None),
        ]


@pytest.mark.lifecycle
@pytest.mark.wire
class TestToolCalls:
    """Tool calls as agno reports them: a start, then a completion that may carry the failure."""

    @staticmethod
    def _managers() -> dict[str, Any]:
        """The function -> toolkit map the HITL runner hands the adapter.

        Returns:
            Two real manager toolkits, keyed by their function name.
        """
        return {"services_manager": ServicesManager(Mock(), Mock()), "load_manager": LoadManager()}

    def test_a_call_closes_the_callers_own_sequences_and_carries_its_arguments_then_its_result(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()
        adapter.to_digitalkin_events(lead.started())
        adapter.to_digitalkin_events(lead.content("searching"))

        closing, started = adapter.to_digitalkin_events(
            lead.tool_started(Speaker.tool("t1", "rag__search_documents", tool_args={"q": "x"}))
        )
        (completed,) = adapter.to_digitalkin_events(
            lead.tool_completed(
                Speaker.tool("t1", "rag__search_documents", tool_args={"q": "x"}, result="3 documents"),
                "rag__search_documents(q=x) completed in 0.1s.",
            )
        )

        assert trace.row(closing) == ("text_end", "M1", None)
        assert isinstance(started, ToolCallStartedEvent)
        assert started.tool is not None
        assert started.tool.model_dump() == {
            "tool_call_id": "t1",
            "tool_name": "rag__search_documents",
            "tool_args": {"q": "x"},
            "result": None,
            "tool_display_name": "Search documents",
            "function_display_name": None,
        }
        assert isinstance(completed, ToolCallCompletedEvent)
        assert completed.tool == started.tool.model_copy(update={"result": "3 documents"})
        assert completed.content == "rag__search_documents(q=x) completed in 0.1s."

    def test_a_tool_that_raised_fails_on_its_completion_with_the_tools_own_text(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())
        adapter.to_digitalkin_events(lead.tool_started(Speaker.tool("t1", tool_args={"q": "x"})))

        (failed,) = adapter.to_digitalkin_events(
            lead.tool_completed(
                Speaker.tool("t1", tool_args={"q": "x"}, result="kaboom", tool_call_error=True),
                "search(q=x) completed in 0.1s.",
            )
        )

        assert isinstance(failed, ToolCallErrorEvent)
        assert failed.error_message == "kaboom"
        assert failed.tool is not None
        assert (failed.tool.tool_call_id, failed.tool.tool_args, failed.tool.result) == ("t1", {"q": "x"}, "kaboom")

    def test_a_tool_error_that_arrives_alone_keeps_agnos_error_text(self) -> None:
        """Only reachable when the completion was not streamed (agno's ``events_to_skip``)."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.tool_started(Speaker.tool("t1")),
            lead.tool_failed(Speaker.tool("t1", result="kaboom", tool_call_error=True), "kaboom"),
        )

        assert rows[1:] == [("tool_start", "t1", None), ("tool_error", "t1", "kaboom", None)]

    def test_a_lone_tool_error_closes_its_call(self) -> None:
        """Whatever its text, the call is no longer open: completion has nothing left to fail."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.tool_started(Speaker.tool("t1")),
            lead.tool_failed(Speaker.tool("t1"), "kaboom"),
            lead.completed("after"),
        )

        assert [row[:2] for row in rows] == [
            ("run_started", "r1"),
            ("tool_start", "t1"),
            ("tool_error", "t1"),
            ("run_completed", "r1"),
        ]

    @pytest.mark.edge_case
    def test_events_without_a_tool_or_without_an_id_are_forwarded_untracked(self) -> None:
        """Nothing to pair them with: they pass through and completion fails no phantom call."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.tool_started(None),
            lead.tool_completed(None),
            lead.tool_failed(None),
            lead.tool_started(Speaker.tool(None, "search")),
            lead.tool_completed(Speaker.tool(None, "search", result="ok"), "done"),
            lead.completed(),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("tool_start", None, None),
            ("tool_end", None, None, None),
            ("tool_error", None, None, None),
            ("tool_start", None, None),
            ("tool_end", None, "done", None),
            ("run_completed", "r1", None),
        ]

    @pytest.mark.parametrize(
        ("name", "args", "labels"),
        [
            (
                "services_manager",
                {"action": {"action": "create", "name": "x", "content": {"a": 1}}},
                ("Services Manager", "Create"),
            ),
            ("services_manager", {"action": '{"action": "search", "query": "zzz"}'}, ("Services Manager", "Search")),
            ("services_manager", None, ("Services Manager", None)),
            ("load_manager", {"action": {"action": "tool", "setup_id": "s1"}}, ("Load Manager", "Load tool")),
            ("ask_form", {}, ("Ask form", None)),
            ("delegate_task_to_member", {"member_id": "analyst"}, ("Delegate task to member", None)),
            (None, None, (None, None)),
        ],
        ids=["manager-dict", "manager-json", "manager-unreadable", "loader", "frontend-tool", "delegation", "unnamed"],
    )
    def test_user_facing_labels_travel_beside_the_technical_name(
        self, name: str | None, args: dict[str, Any] | None, labels: tuple[str | None, str | None]
    ) -> None:
        """The owning toolkit labels the call from its arguments; an unowned function is humanized.

        Start, completion and failure of one call carry the same labels, and ``tool_name`` never changes.
        """
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter = AgnoStreamAdapter(toolkits=self._managers())
        adapter.to_digitalkin_events(lead.started())

        events = [
            *adapter.to_digitalkin_events(lead.tool_started(Speaker.tool("t1", name, tool_args=args))),
            *adapter.to_digitalkin_events(
                lead.tool_completed(Speaker.tool("t1", name, tool_args=args, result="ok"), "ok")
            ),
            *adapter.to_digitalkin_events(
                lead.tool_completed(
                    Speaker.tool("t2", name, tool_args=args, result="kaboom", tool_call_error=True), "ko"
                )
            ),
            *adapter.to_digitalkin_events(
                lead.paused([Speaker.tool("t3", name, tool_args=args, external_execution_required=True)])
            ),
            # A load call closes later than its pause: here, at the end of the stream.
            *adapter.flush(),
        ]

        assert [
            (type(event).__name__, event.tool.tool_name, event.tool.tool_display_name, event.tool.function_display_name)
            for event in events
        ] == [
            ("ToolCallStartedEvent", name, *labels),
            ("ToolCallCompletedEvent", name, *labels),
            ("ToolCallErrorEvent", name, *labels),
            ("ToolCallStartedEvent", name, *labels),
            ("ToolCallCompletedEvent", name, *labels),
        ]

    def test_toolkits_set_after_construction_label_the_next_call(self) -> None:
        """``load_manager`` enlarges the tool list mid-run; the runner then replaces the map."""
        lead = Speaker("r1", name="Ada", ident="ada")
        call = Speaker.tool("t1", "load_manager", tool_args={"action": {"action": "tool", "setup_id": "s1"}})
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())

        (before,) = adapter.to_digitalkin_events(lead.tool_started(call))
        adapter.set_toolkits(self._managers())
        (after,) = adapter.to_digitalkin_events(lead.tool_started(call))

        assert (before.tool.tool_display_name, before.tool.function_display_name) == ("Load manager", None)
        assert (after.tool.tool_display_name, after.tool.function_display_name) == ("Load Manager", "Load tool")


@pytest.mark.lifecycle
@pytest.mark.idempotency
class TestPause:
    """A run paused on a tool the front must execute: what the front is shown, once."""

    def test_a_frontend_tool_agno_never_streamed_is_announced_as_a_started_and_ended_call(self) -> None:
        """A tool the server runs was streamed already, and one already answered is not asked again."""
        lead = Speaker("r1", name="Ada", ident="ada")
        asked = Speaker.tool("ask-1", "ask_user", tool_args={"question": "which?"}, external_execution_required=True)
        answered = Speaker.tool("ask-0", "ask_user", external_execution_required=True, result="blue")
        server_side = Speaker.tool("srv-1", "search", result="3 documents")
        nameless = Speaker.tool(None, "ask_user", external_execution_required=True)
        adapter, trace = AgnoStreamAdapter(), Trace()
        trace.feed(adapter, lead.started(), lead.content("let me ask"))

        events = adapter.to_digitalkin_events(lead.paused([server_side, answered, asked, nameless, asked]))

        assert trace.rows(events) == [
            ("text_end", "M1", None),
            ("tool_start", "ask-1", None),
            ("tool_end", "ask-1", None, None),
        ]
        assert events[1].tool.model_dump() == {
            "tool_call_id": "ask-1",
            "tool_name": "ask_user",
            "tool_args": {"question": "which?"},
            "result": None,
            "tool_display_name": "Ask user",
            "function_display_name": None,
        }
        assert events[2].tool == events[1].tool
        assert adapter.is_paused is True
        assert adapter.paused_tool_executions == [server_side, answered, asked, nameless, asked]
        assert trace.flush(adapter) == []

    def test_a_call_agno_did_stream_is_closed_not_opened_twice_and_the_others_cannot_finish(self) -> None:
        """The paused call ends clean under its opener; a server tool still running fails."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()
        trace.feed(
            adapter,
            lead.started(),
            lead.tool_started(Speaker.tool("ask-1", "ask_user")),
            lead.tool_started(Speaker.tool("srv-1", "search")),
        )

        rows = trace.feed(adapter, lead.paused([Speaker.tool("ask-1", "ask_user", external_execution_required=True)]))

        assert rows == [
            ("tool_end", "ask-1", None, None),
            ("tool_error", "srv-1", "tool call did not complete before its run ended", None),
        ]

    def test_a_members_call_closed_by_the_teams_pause_ends_under_the_member(self) -> None:
        """Every ``*_END`` carries the attribution of its ``*_START``: the opener's, not the pausing run's."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        member = Speaker("m1", name="Bo", ident="bo", parent="t1")
        adapter = AgnoStreamAdapter()
        for agno_event in (team.started(), member.started()):
            adapter.to_digitalkin_events(agno_event)
        (opened,) = adapter.to_digitalkin_events(member.tool_started(Speaker.tool("ask-1", "ask_user")))

        closing = adapter.to_digitalkin_events(
            team.paused([Speaker.tool("ask-1", "ask_user", external_execution_required=True)])
        )

        assert [(type(event).__name__, event.subagent_run_id, event.metadata) for event in closing] == [
            ("ToolCallCompletedEvent", "m1", opened.metadata)
        ]
        assert opened.metadata == {"source": "agent", "name": "Bo", "id": "bo", "parent_run_id": "t1"}

    def test_a_pause_exposes_what_agno_is_waiting_for_until_resume(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        asked = Speaker.tool("ask-1", "ask_user", external_execution_required=True)
        requirement = object()
        adapter = AgnoStreamAdapter()
        assert (adapter.is_paused, adapter.paused_tool_executions, adapter.paused_requirements) == (False, [], [])
        adapter.to_digitalkin_events(lead.started())

        adapter.to_digitalkin_events(lead.paused([asked], [requirement]))
        handed_out = adapter.paused_tool_executions
        handed_out.clear()

        assert (adapter.is_paused, adapter.paused_tool_executions, adapter.paused_requirements) == (
            True,
            [asked],
            [requirement],
        )
        adapter.resume()
        assert (adapter.is_paused, adapter.paused_tool_executions, adapter.paused_requirements) == (False, [], [])

    @pytest.mark.edge_case
    def test_a_pause_listing_nothing_still_pauses(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        assert trace.feed(adapter, lead.started(), lead.paused(None, None)) == [("run_started", "r1", "s1")]
        assert (adapter.is_paused, adapter.paused_tool_executions, adapter.paused_requirements) == (True, [], [])

    def test_a_members_pause_suspends_that_member_only_and_holds_its_delegation(self) -> None:
        """The stream ends on the pause: the delegation closes with agno's marker, the member as suspended."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        asking = Speaker("m1", name="Bo", ident="bo", parent="t1")
        sibling = Speaker("m2", name="Cy", ident="cy", parent="t1")
        delegation = Speaker.tool("d1", "delegate_task_to_member")
        marker = "Member 'Bo' requires human input before continuing."
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            team.started(),
            team.tool_started(delegation),
            asking.started(),
            sibling.started(),
            sibling.content("still"),
            asking.content("I need to ask"),
            asking.paused([Speaker.tool("ask-1", "ask_user", external_execution_required=True)]),
            sibling.content(" streaming"),
            team.tool_completed(Speaker.tool("d1", "delegate_task_to_member", result=marker), "delegated"),
            sibling.completed("still streaming"),
            team.paused(),
        )

        assert rows == [
            ("run_started", "t1", "s1"),
            ("tool_start", "d1", None),
            ("subagent_start", "m1", "Bo", None),
            ("subagent_start", "m2", "Cy", None),
            ("text_start", "M1", "Cy", "m2"),
            ("text", "M1", "still", "m2"),
            ("text_start", "M2", "Bo", "m1"),
            ("text", "M2", "I need to ask", "m1"),
            ("text_end", "M2", "m1"),
            ("tool_start", "ask-1", "m1"),
            ("tool_end", "ask-1", None, "m1"),
            ("text", "M1", " streaming", "m2"),
            ("text_end", "M1", "m2"),
            ("subagent_end", "m2", "still streaming", None),
        ]
        assert trace.flush(adapter) == [
            ("tool_end", "d1", "delegated", None),
            ("subagent_end", "m1", None, "suspended"),
        ]
        assert trace.flush(adapter) == []

    @staticmethod
    def resolve_loads(adapter: AgnoStreamAdapter, *call_ids: str) -> None:
        """What the runner does before it resumes: the loads have their results."""
        tools = [Speaker.tool(i, "load_manager", result="{}", external_execution_required=True) for i in call_ids]
        adapter.settle_loads(SimpleNamespace(tools=tools, requirements=[]))

    def test_a_pause_resolved_in_process_leaves_no_trace_and_the_delegation_reports_the_real_answer(self) -> None:
        """The runner continues the member itself: same delegation, closed with what the member returned."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        member = Speaker("m1", name="Bo", ident="bo", parent="t1")
        marker = "Member 'Bo' requires human input before continuing."
        adapter, trace = AgnoStreamAdapter(), Trace()
        trace.feed(
            adapter,
            team.started(),
            team.tool_started(Speaker.tool("d1", "delegate_task_to_member")),
            member.started(),
            member.paused([Speaker.tool("load-1", "load_manager", external_execution_required=True)]),
            team.tool_completed(Speaker.tool("d1", "delegate_task_to_member", result=marker), "delegated"),
            team.paused(),
        )

        self.resolve_loads(adapter, "load-1")
        adapter.resume()
        rows = trace.feed(
            adapter,
            member.continued(),
            member.content("sunny"),
            member.completed("sunny"),
            team.content("it is sunny"),
            team.completed("it is sunny"),
        )

        assert rows == [
            ("text_start", "M1", "Bo", "m1"),
            ("text", "M1", "sunny", "m1"),
            ("text_end", "M1", "m1"),
            ("subagent_end", "m1", "sunny", None),
            ("tool_end", "d1", "sunny", None),
            ("text_start", "M2", None, None),
            ("text", "M2", "it is sunny", None),
            ("text_end", "M2", None),
            ("run_completed", "t1", "it is sunny"),
        ]
        assert trace.flush(adapter) == []

    def test_an_earlier_delegations_answer_never_reaches_the_one_held_across_the_pause(self) -> None:
        """Two delegations in a row: only the second pauses, and it reports its own member's answer."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        first = Speaker("x", name="Xia", ident="xia", parent="t1")
        second = Speaker("y", name="Yan", ident="yan", parent="t1")
        marker = "Member 'Yan' requires human input before continuing."
        adapter, trace = AgnoStreamAdapter(), Trace()
        trace.feed(
            adapter,
            team.started(),
            team.tool_started(Speaker.tool("d0", "delegate_task_to_member")),
            first.started(),
            first.completed("x-answer"),
            team.tool_completed(Speaker.tool("d0", "delegate_task_to_member", result="x-answer"), "delegated"),
            team.tool_started(Speaker.tool("d1", "delegate_task_to_member")),
            second.started(),
            second.paused([Speaker.tool("load-1", "load_manager", external_execution_required=True)]),
            team.tool_completed(Speaker.tool("d1", "delegate_task_to_member", result=marker), "delegated"),
            team.paused(),
        )

        self.resolve_loads(adapter, "load-1")
        adapter.resume()
        rows = trace.feed(adapter, second.continued(), second.completed("y-answer"), team.completed("both"))

        assert rows == [
            ("subagent_end", "y", "y-answer", None),
            ("tool_end", "d1", "y-answer", None),
            ("run_completed", "t1", "both"),
        ]

    def test_a_member_failing_after_the_resume_closes_its_delegation_at_once(self) -> None:
        """The member is gone: its delegation closes with no answer, before the leader speaks again."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        member = Speaker("m1", name="Bo", ident="bo", parent="t1")
        marker = "Member 'Bo' requires human input before continuing."
        adapter, trace = AgnoStreamAdapter(), Trace()
        trace.feed(
            adapter,
            team.started(),
            team.tool_started(Speaker.tool("d1", "delegate_task_to_member")),
            member.started(),
            member.paused([Speaker.tool("load-1", "load_manager", external_execution_required=True)]),
            team.tool_completed(Speaker.tool("d1", "delegate_task_to_member", result=marker), "delegated"),
            team.paused(),
        )

        self.resolve_loads(adapter, "load-1")
        adapter.resume()
        rows = trace.feed(
            adapter,
            member.continued(),
            member.failed(ModelProviderError("Internal server error", status_code=500)),
            team.content("Bo failed"),
            team.completed("Bo failed"),
        )

        assert rows == [
            ("subagent_error", "m1", "Internal server error", "MODEL_UNAVAILABLE"),
            ("tool_end", "d1", None, None),
            ("text_start", "M1", None, None),
            ("text", "M1", "Bo failed", None),
            ("text_end", "M1", None),
            ("run_completed", "t1", "Bo failed"),
        ]

    def test_a_fan_out_whose_members_all_paused_reports_each_answer_once_the_last_one_is_done(self) -> None:
        """``delegate_task_to_members`` words its marker ``Agent <name>: Requires human input``, capitalised."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        first = Speaker("a", name="Ann", ident="ann", parent="t1")
        second = Speaker("b", name="Ben", ident="ben", parent="t1")
        marker = "Agent Ann: Requires human input before continuing.Agent Ben: Requires human input before continuing."
        adapter, trace = AgnoStreamAdapter(), Trace()
        trace.feed(
            adapter,
            team.started(),
            team.tool_started(Speaker.tool("d-all", "delegate_task_to_members")),
            first.started(),
            second.started(),
            first.paused([Speaker.tool("load-a", "load_manager", external_execution_required=True)]),
            second.paused([Speaker.tool("load-b", "load_manager", external_execution_required=True)]),
        )
        assert (
            trace.feed(
                adapter,
                team.tool_completed(Speaker.tool("d-all", "delegate_task_to_members", result=marker), "delegated"),
                team.paused(),
            )
            == []
        )

        self.resolve_loads(adapter, "load-a", "load-b")
        adapter.resume()
        rows = trace.feed(
            adapter,
            first.continued(),
            second.continued(),
            first.completed("sunny"),
            second.completed("rainy"),
            team.completed("mixed"),
        )

        assert [row for row in rows if row[0] != "tool_end"] == [
            ("subagent_end", "a", "sunny", None),
            ("subagent_end", "b", "rainy", None),
            ("run_completed", "t1", "mixed"),
        ]
        (released,) = [row for row in rows if row[0] == "tool_end"]
        assert rows.index(released) == 2
        assert (released[1], released[3]) == ("d-all", None)
        assert [answer for answer in ("sunny", "rainy", "Requires human input") if answer in released[2]] == [
            "sunny",
            "rainy",
        ]
        assert released[2].index("sunny") < released[2].index("rainy")

    @pytest.mark.parametrize("side_by_side", [False, True], ids=["one-after-the-other", "side-by-side"])
    def test_a_fan_out_released_after_a_pause_keeps_the_answer_given_before_it(self, side_by_side: bool) -> None:
        """The leader reads every member's answer; the front's card for the same call must not lose one."""
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        writer = Speaker("w", name="writer", ident="writer", parent="t1")
        analyst = Speaker("a", name="analyst", ident="analyst", parent="t1")
        adapter = AgnoStreamAdapter()
        members = (
            (writer.started(), analyst.started(), writer.completed("written"))
            if side_by_side
            else (writer.started(), writer.completed("written"), analyst.started())
        )
        for agno_event in (
            team.started(),
            team.tool_started(Speaker.tool("d-all", "delegate_task_to_members")),
            *members,
            analyst.paused([Speaker.tool("load-1", "load_manager", external_execution_required=True)]),
            team.tool_completed(
                Speaker.tool(
                    "d-all",
                    "delegate_task_to_members",
                    result="writtenAgent analyst: Requires human input before continuing.",
                ),
                "delegated",
            ),
            team.paused(),
        ):
            adapter.to_digitalkin_events(agno_event)
        adapter.resume()

        events = [
            event
            for agno_event in (analyst.continued(), analyst.completed("found doc-7"))
            for event in adapter.to_digitalkin_events(agno_event)
        ]

        (released,) = [event for event in events if isinstance(event, ToolCallCompletedEvent)]
        assert released.tool is not None
        assert ("written" in str(released.tool.result), "found doc-7" in str(released.tool.result)) == (True, True)

    def test_a_delegation_that_completes_with_the_marker_while_nothing_is_paused_is_a_plain_result(self) -> None:
        team = Speaker("t1", name="Crew", ident="crew", team=True)
        marker = "Member 'Bo' requires human input before continuing."
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            team.started(),
            team.tool_started(Speaker.tool("d1", "delegate_task_to_member")),
            team.tool_completed(Speaker.tool("d1", "delegate_task_to_member", result=marker), "delegated"),
        )

        assert rows[1:] == [("tool_start", "d1", None), ("tool_end", "d1", "delegated", None)]


@pytest.mark.validation
class TestCitationsAndCustomEvents:
    """Sources and custom events: what is forwarded, what is refused, and to whom it is attributed."""

    def test_model_citations_are_sent_once_per_url_ahead_of_the_text_they_support(self) -> None:
        """Providers repeat the list on every delta and on completion; a member cites under its own id."""
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            member.started(),
            member.content("see", citations=Speaker.cited(("https://a.io/x", "A"), (None, "no link"), ("", "empty"))),
            member.content(" more", citations=Speaker.cited(("https://a.io/x", "A"), ("https://b.io/y", None))),
            member.completed("see more", citations=Speaker.cited(("https://c.io/z", "C"), ("https://b.io/y", "B"))),
            lead.completed("done", citations=Speaker.cited(("https://a.io/x", "A"), ("https://d.io/", "D"))),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("subagent_start", "m1", "Bo", None),
            ("source", "https://a.io/x", "A", "m1"),
            ("text_start", "M1", "Bo", "m1"),
            ("text", "M1", "see", "m1"),
            ("source", "https://b.io/y", None, "m1"),
            ("text", "M1", " more", "m1"),
            ("source", "https://c.io/z", "C", "m1"),
            ("text_end", "M1", "m1"),
            ("subagent_end", "m1", "see more", None),
            ("source", "https://d.io/", "D", None),
            ("run_completed", "r1", "done"),
        ]

    @pytest.mark.security
    def test_a_citation_that_is_not_a_web_link_is_refused(self, caplog: pytest.LogCaptureFixture) -> None:
        """The front renders a source as a link: only http(s) goes out, the refused one is logged."""
        lead = Speaker("r1", name="Ada", ident="ada")
        adapter, trace = AgnoStreamAdapter(), Trace()

        with caplog.at_level(logging.WARNING, logger="digitalkin.community.agno.agno_adapter"):
            rows = trace.feed(
                adapter,
                lead.started(),
                lead.content(
                    "x",
                    citations=Speaker.cited(
                        ("javascript:alert(1)", "xss"), ("file:///etc/passwd", "local"), ("https://ok.io/", "ok")
                    ),
                ),
                lead.custom(name="source_citation", value={"url": "not a url"}),
                lead.custom(name="source_citation", value=None),
            )

        assert rows[1:] == [
            ("source", "https://ok.io/", "ok", None),
            ("text_start", "M1", None, None),
            ("text", "M1", "x", None),
        ]
        dropped = [record.getMessage() for record in caplog.records if "Dropped source citation" in record.getMessage()]
        assert [message.split(": 1 validation error")[0] for message in dropped] == [
            "Dropped source citation {'url': 'javascript:alert(1)', 'title': 'xss'}",
            "Dropped source citation {'url': 'file:///etc/passwd', 'title': 'local'}",
            "Dropped source citation {'url': 'not a url'}",
            "Dropped source citation None",
        ]

    def test_a_tools_custom_event_is_forwarded_under_the_run_that_emitted_it(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.custom(name="progress", value={"done": 1, "of": 3}),
            member.started(),
            member.custom(name="source_citation", value={"url": "https://a.io/x", "title": "A", "description": "why"}),
            member.custom(name="progress", value=[1, 2]),
            member.custom(name="flag"),
            lead.custom(name="", value="unnamed"),
            lead.custom(value="unnamed"),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("custom", "progress", {"done": 1, "of": 3}, None),
            ("subagent_start", "m1", "Bo", None),
            ("source", "https://a.io/x", "A", "m1"),
            ("custom", "progress", [1, 2], "m1"),
            ("custom", "flag", None, "m1"),
        ]

    def test_a_custom_source_keeps_its_description_and_is_not_deduplicated_here(self) -> None:
        """Only the model's own citations repeat per delta; a tool citing twice is the tool's call."""
        lead = Speaker("r1", name="Ada", ident="ada")
        cite = {"url": "https://a.io/x", "title": "A", "description": "supports the claim"}
        adapter = AgnoStreamAdapter()
        adapter.to_digitalkin_events(lead.started())

        events = [
            *adapter.to_digitalkin_events(lead.custom(name="source_citation", value=cite)),
            *adapter.to_digitalkin_events(lead.custom(name="source_citation", value=cite)),
        ]

        assert [event.model_dump(mode="json")["value"] for event in events] == [cite, cite]

    def test_compaction_is_forwarded_with_its_fold_counts(self) -> None:
        lead = Speaker("r1", name="Ada", ident="ada")
        member = Speaker("m1", name="Bo", ident="bo", parent="r1")
        adapter, trace = AgnoStreamAdapter(), Trace()

        rows = trace.feed(
            adapter,
            lead.started(),
            lead.other("CompactionStartedEvent"),
            lead.other(
                "CompactionCompletedEvent", messages_compacted=12, tokens_before=90_000, tokens_after=8_000, archived=3
            ),
            member.started(),
            member.other("CompactionStartedEvent"),
            member.other("CompactionCompletedEvent"),
        )

        assert rows == [
            ("run_started", "r1", "s1"),
            ("custom", "compaction_started", {}, None),
            (
                "custom",
                "compaction_completed",
                {"messages_compacted": 12, "tokens_before": 90_000, "tokens_after": 8_000, "archived": 3},
                None,
            ),
            ("subagent_start", "m1", "Bo", None),
            ("custom", "compaction_started", {}, "m1"),
            (
                "custom",
                "compaction_completed",
                {"messages_compacted": None, "tokens_before": None, "tokens_after": None, "archived": None},
                "m1",
            ),
        ]


@pytest.mark.wire
@pytest.mark.smoke
class TestRealAgnoRuns:
    """A real agno ``Agent`` or ``Team`` produces the events; only the LLM's replies are scripted."""

    @staticmethod
    def _call(name: str, arguments: dict[str, Any], call_id: str) -> ModelResponse:
        """A model reply asking for one tool call.

        Returns:
            The reply.
        """
        return ModelResponse(
            role="assistant",
            tool_calls=[
                {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
            ],
        )

    @staticmethod
    async def _run(runner: Agent | Team) -> tuple[AgnoStreamAdapter, Trace, list[Any], list[tuple[Any, ...]]]:
        """Stream one run through a fresh adapter.

        Returns:
            The adapter, its trace, the converted events and their rows, tool timings blanked.
        """
        adapter, trace = AgnoStreamAdapter(), Trace(anonymous=True)
        events = [
            event
            async for agno_event in runner.arun("go", stream=True, stream_events=True)
            for event in adapter.to_digitalkin_events(agno_event)
        ]
        rows = [
            tuple(
                re.sub(r" completed in \S+s\. $", " completed", cell) if isinstance(cell, str) else cell for cell in row
            )
            for row in trace.rows(events)
        ]
        return adapter, trace, events, rows

    def _leader(self, messages: list[Any], _tools: list[str]) -> ModelResponse:
        if any(message.role == "tool" for message in messages):
            return ModelResponse(role="assistant", content="leader done")
        return self._call("delegate_task_to_member", {"member_id": "analyst", "task": "weather?"}, "call-delegate")

    async def test_an_agent_whose_tool_raises(self) -> None:
        """Agno reports the failure twice (flagged completion, then error): the call fails once."""

        @tool
        def boom(x: str) -> str:
            """Fail.

            Raises:
                ValueError: Always.
            """
            raise ValueError("kaboom " + x)

        def script(messages: list[Any], _tools: list[str]) -> ModelResponse:
            if any(message.role == "tool" for message in messages):
                return ModelResponse(role="assistant", content="recovered")
            return self._call("boom", {"x": "1"}, "c1")

        adapter, trace, _, rows = await self._run(
            Agent(name="Ada", model=ScriptedModel(script), tools=[boom], telemetry=False)
        )

        assert rows == [
            ("run_started", "run-1", "thread-1"),
            ("tool_start", "c1", None),
            ("tool_error", "c1", "kaboom 1", None),
            ("text_start", "M1", None, None),
            ("text", "M1", "recovered", None),
            ("text_end", "M1", None),
            ("run_completed", "run-1", "recovered"),
        ]
        assert trace.flush(adapter) == []

    async def test_an_agent_pausing_on_a_frontend_tool(self) -> None:
        @tool(external_execution=True)
        def ask_user(question: str) -> str:
            """Ask the user.

            Returns:
                The question.
            """
            return question

        def script(_messages: list[Any], _tools: list[str]) -> ModelResponse:
            reply = self._call("ask_user", {"question": "which?"}, "c-ask")
            reply.content = "let me ask"
            return reply

        adapter, trace, events, rows = await self._run(
            Agent(name="Ada", model=ScriptedModel(script), tools=[ask_user], telemetry=False)
        )

        assert rows == [
            ("run_started", "run-1", "thread-1"),
            ("text_start", "M1", None, None),
            ("text", "M1", "let me ask", None),
            ("text_end", "M1", None),
            ("tool_start", "c-ask", None),
            ("tool_end", "c-ask", None, None),
        ]
        assert events[-2].tool.tool_args == {"question": "which?"}
        assert adapter.is_paused is True
        assert [paused.tool_call_id for paused in adapter.paused_tool_executions] == ["c-ask"]
        assert trace.flush(adapter) == []

    async def test_a_team_delegating_to_a_member(self) -> None:
        def member(_messages: list[Any], _tools: list[str]) -> ModelResponse:
            return ModelResponse(role="assistant", content="sunny")

        team = Team(
            name="Crew",
            model=ScriptedModel(self._leader),
            members=[Agent(name="analyst", model=ScriptedModel(member))],
            db=InMemoryDb(),
            telemetry=False,
        )

        adapter, trace, _, rows = await self._run(team)

        assert rows == [
            ("run_started", "run-1", "thread-1"),
            ("tool_start", "call-delegate", None),
            ("subagent_start", "run-2", "analyst", None),
            ("text_start", "M1", "analyst", "run-2"),
            ("text", "M1", "sunny", "run-2"),
            ("text_end", "M1", "run-2"),
            ("subagent_end", "run-2", "sunny", None),
            ("tool_end", "call-delegate", "delegate_task_to_member(member_id=analyst, task=weather?) completed", None),
            ("text_start", "M2", None, None),
            ("text", "M2", "leader done", None),
            ("text_end", "M2", None),
            ("run_completed", "run-1", "leader done"),
        ]
        assert trace.flush(adapter) == []

    async def test_a_team_whose_member_fails(self) -> None:
        """The member's provider error stays the member's: classified, and the leader finishes the run."""

        def member(_messages: list[Any], _tools: list[str]) -> ModelResponse:
            raise ModelProviderError(message="Overloaded", status_code=529)

        team = Team(
            name="Crew",
            model=ScriptedModel(self._leader),
            members=[Agent(name="analyst", model=ScriptedModel(member), retries=0)],
            db=InMemoryDb(),
            telemetry=False,
        )

        _, _, events, rows = await self._run(team)

        assert rows == [
            ("run_started", "run-1", "thread-1"),
            ("tool_start", "call-delegate", None),
            ("subagent_start", "run-2", "analyst", None),
            ("subagent_error", "run-2", "Overloaded", "MODEL_OVERLOADED"),
            ("tool_end", "call-delegate", "delegate_task_to_member(member_id=analyst, task=weather?) completed", None),
            ("text_start", "M1", None, None),
            ("text", "M1", "leader done", None),
            ("text_end", "M1", None),
            ("run_completed", "run-1", "leader done"),
        ]
        assert [type(event) for event in events].count(SubagentErrorEvent) == 1

    async def test_a_real_teams_leader_is_identified_as_the_team(self) -> None:
        team = Team(
            id="crew",
            name="Crew",
            model=ScriptedModel(lambda _messages, _tools: ModelResponse(role="assistant", content="hi")),
            members=[Agent(name="analyst", model=ScriptedModel(self._leader))],
            db=InMemoryDb(),
            telemetry=False,
        )

        _, _, events, _ = await self._run(team)

        assert events[0].metadata == {"source": "team", "name": "Crew", "id": "crew", "parent_run_id": None}

    async def test_reasoning_tool_steps_reach_the_front_once_each(self) -> None:
        """Two ``think`` calls: the second step event repeats the first step's text ahead of its own."""

        def script(messages: list[Any], _tools: list[str]) -> ModelResponse:
            thoughts = sum(message.role == "tool" for message in messages)
            if thoughts == 2:
                return ModelResponse(role="assistant", content="answer")
            return self._call(
                "think", {"title": f"Step {thoughts}", "thought": f"thought {thoughts}"}, f"call-{thoughts}"
            )

        _, _, events, _ = await self._run(
            Agent(name="Ada", model=ScriptedModel(script), tools=[ReasoningTools()], telemetry=False)
        )

        shown = "".join(
            event.delta for event in events if isinstance(event, ReasoningStepEvent | ReasoningContentDeltaEvent)
        )
        assert (shown.count("thought 0"), shown.count("thought 1")) == (1, 1)

    async def test_a_tool_yielding_a_source_cites_it_under_the_member_that_ran_it(self) -> None:
        @dataclass
        class Cited(AgnoCustomEvent):
            name: str = "source_citation"
            value: Any = None

        @tool
        async def cite(topic: str) -> Any:  # ruff: ignore[unused-async] - agno runs an async generator tool
            """Cite a source.

            Yields:
                The citation, then the result.
            """
            yield Cited(value={"url": "https://a.io/x", "title": topic})
            yield "cited"

        def member(messages: list[Any], _tools: list[str]) -> ModelResponse:
            if any(message.role == "tool" for message in messages):
                return ModelResponse(role="assistant", content="sunny")
            return self._call("cite", {"topic": "weather"}, "c-cite")

        team = Team(
            name="Crew",
            model=ScriptedModel(self._leader),
            members=[Agent(name="analyst", model=ScriptedModel(member), tools=[cite])],
            db=InMemoryDb(),
            telemetry=False,
        )

        _, _, _, rows = await self._run(team)

        assert rows[2:8] == [
            ("subagent_start", "run-2", "analyst", None),
            ("tool_start", "c-cite", "run-2"),
            ("source", "https://a.io/x", "weather", "run-2"),
            ("tool_end", "c-cite", "cite(topic=weather) completed", "run-2"),
            ("text_start", "M1", "analyst", "run-2"),
            ("text", "M1", "sunny", "run-2"),
        ]
