"""AG-UI 1.0 stream invariants over real adapter → mixin → Struct streams (what the gateway relays).

Each scenario feeds agno's own event objects through ``AgnoStreamAdapter`` and ``AgUiMixin`` into a
real ``ModuleContext``, round-trips every output through ``google.protobuf.Struct`` exactly like
``ModuleRunner``/gateway, and checks the resulting event list against the 1.0 lifecycle, pairing
and attribution rules. When ``DIGITALKIN_AGUI_FIXTURES_OUT`` is set, each stream is also written
there as JSON for the reference-client replay (``@ag-ui/client``).
"""

from __future__ import annotations

import asyncio
import json
import os
import pathlib
from typing import Any

import pytest
from agno.exceptions import ModelProviderError
from hypothesis import given, settings
from hypothesis import strategies as st

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.community.agno.hitl import HitlEvents
from digitalkin.mixins.agui_mixin import AgUiMixin
from tests.community.agno.agno_adapter_events import Speaker, Wire

pytestmark = [pytest.mark.comp_community]


class _Host(AgUiMixin):
    """Concrete mixin host."""


class StreamValidator:
    """Checks one AG-UI event stream against the 1.0 rules the SDK produces under."""

    @staticmethod
    def violations(events: list[dict[str, Any]]) -> list[str]:
        """Every rule broken by ``events``, as readable strings (empty when the stream conforms)."""
        out: list[str] = []
        texts: dict[str, Any] = {}
        tools: dict[str, Any] = {}
        spans: set[str] = set()
        reasonings: dict[str, Any] = {}
        active: set[str] = set()
        finished: set[str] = set()
        started_tools: set[str] = set()
        run_calls: list[str] = []
        answered: set[str] = set()
        message_ids: set[str] = set()
        activities: dict[str, Any] = {}
        terminal: str | None = None

        def attr_ok(i: int, ev: dict[str, Any], opened: Any) -> None:
            if ev.get("subagentRunId") != opened:
                out.append(f"#{i} {ev['type']}: attribution {ev.get('subagentRunId')} != opener {opened}")

        for i, ev in enumerate(events):
            kind = ev["type"]
            if kind.startswith("THINKING"):
                out.append(f"#{i} retired type {kind}")
            if i == 0 and kind not in {"RUN_STARTED", "RUN_ERROR"}:
                out.append(f"#0 stream starts with {kind}")
            if terminal is not None and not (
                kind == "RUN_STARTED" or (kind == "RUN_ERROR" and terminal == "RUN_FINISHED")
            ):
                out.append(f"#{i} {kind} after {terminal}")
            if any(value is None for value in ev.values()):
                out.append(f"#{i} {kind}: null field {[k for k, v in ev.items() if v is None]}")
            if "timestamp" in ev and not float(ev["timestamp"]).is_integer():
                out.append(f"#{i} {kind}: non-integer timestamp")
            sub = ev.get("subagentRunId")
            if sub is not None and not kind.startswith("SUBAGENT_") and sub not in active:
                out.append(f"#{i} {kind}: attributed to unannounced/closed subagent {sub}")

            if kind == "RUN_STARTED":
                if ev.get("protocolVersion") != "1.0":
                    out.append(f"#{i} RUN_STARTED protocolVersion={ev.get('protocolVersion')}")
                terminal = None
                texts, tools, reasonings, spans, active, finished = {}, {}, {}, set(), set(), set()
                run_calls, answered = [], set()
            elif kind == "SUBAGENT_STARTED":
                if sub in active or sub in finished:
                    out.append(f"#{i} subagent id {sub} reused")
                parent = ev.get("parentSubagentRunId")
                if parent is not None and parent not in active | finished:
                    out.append(f"#{i} parent {parent} cited before announced")
                active.add(sub)
            elif kind in {"SUBAGENT_FINISHED", "SUBAGENT_ERROR"}:
                if sub not in active:
                    out.append(f"#{i} {kind} for inactive {sub}")
                active.discard(sub)
                finished.add(sub)
                outcome = ev.get("outcome")
                if outcome is not None and outcome.get("type") not in {"success", "suspended"}:
                    out.append(f"#{i} unknown subagent outcome {outcome}")
            elif kind == "TEXT_MESSAGE_START":
                if ev["messageId"] in message_ids:
                    out.append(f"#{i} message id {ev['messageId']} reused")
                message_ids.add(ev["messageId"])
                texts[ev["messageId"]] = sub
            elif kind in {"TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END"}:
                if ev["messageId"] not in texts:
                    out.append(f"#{i} {kind} on unopened message {ev['messageId']}")
                else:
                    attr_ok(i, ev, texts[ev["messageId"]])
                    if kind == "TEXT_MESSAGE_END":
                        del texts[ev["messageId"]]
            elif kind == "TOOL_CALL_START":
                if ev["toolCallId"] in started_tools:
                    out.append(f"#{i} tool call id {ev['toolCallId']} reused")
                started_tools.add(ev["toolCallId"])
                run_calls.append(ev["toolCallId"])
                tools[ev["toolCallId"]] = sub
            elif kind in {"TOOL_CALL_ARGS", "TOOL_CALL_END"}:
                if ev["toolCallId"] not in tools:
                    out.append(f"#{i} {kind} on unopened tool call {ev['toolCallId']}")
                else:
                    attr_ok(i, ev, tools[ev["toolCallId"]])
                    if kind == "TOOL_CALL_END":
                        del tools[ev["toolCallId"]]
            elif kind == "TOOL_CALL_RESULT":
                answered.add(ev["toolCallId"])
                if ev["toolCallId"] not in started_tools or ev["toolCallId"] in tools:
                    out.append(f"#{i} result for a tool call not started and ended: {ev['toolCallId']}")
            elif kind == "REASONING_START":
                spans.add(ev["messageId"])
            elif kind == "REASONING_END":
                if ev["messageId"] not in spans:
                    out.append(f"#{i} REASONING_END for unopened span")
                spans.discard(ev["messageId"])
            elif kind == "REASONING_MESSAGE_START":
                if ev["messageId"] in message_ids:
                    out.append(f"#{i} reasoning message id reused")
                message_ids.add(ev["messageId"])
                reasonings[ev["messageId"]] = sub
            elif kind in {"REASONING_MESSAGE_CONTENT", "REASONING_MESSAGE_END"}:
                if ev["messageId"] not in reasonings:
                    out.append(f"#{i} {kind} on unopened reasoning message")
                else:
                    attr_ok(i, ev, reasonings[ev["messageId"]])
                    if kind == "REASONING_MESSAGE_END":
                        del reasonings[ev["messageId"]]
            elif kind == "ACTIVITY_SNAPSHOT":
                if not isinstance(ev.get("content"), dict):
                    out.append(f"#{i} activity content is not an object")
                if ev.get("replace") is not True:
                    out.append(f"#{i} activity replace not explicit")
                if ev["messageId"] in message_ids:
                    out.append(f"#{i} activity id collides with a text/reasoning message")
                activities[ev["messageId"]] = sub
            elif kind == "RUN_FINISHED":
                # AG-UI 1.0: a named pending list is exactly the run's calls left without a result, in order.
                pending = (ev.get("outcome") or {}).get("pendingToolCallIds")
                if pending and pending != [call for call in run_calls if call not in answered]:
                    out.append(f"#{i} pendingToolCallIds {pending} != unanswered calls of the run")
                for name, still_open in (
                    ("text", texts),
                    ("tool", tools),
                    ("reasoning message", reasonings),
                    ("reasoning span", spans),
                    ("subagent", active),
                ):
                    if still_open:
                        out.append(f"#{i} RUN_FINISHED with open {name}: {sorted(still_open)}")
                terminal = kind
            elif kind == "RUN_ERROR":
                terminal = kind
        if terminal is None:
            out.append("stream has no terminal event")
        return out


class Recorder:
    """Runs agno events through the adapter and the mixin and returns what the client receives."""

    @staticmethod
    async def stream(name: str, agno_events: list[Any], *, pause_ids: list[str] | None = None) -> list[dict[str, Any]]:
        """Record one stream, closed the way the HITL runner closes it.

        Args:
            name: Fixture name of the stream.
            agno_events: agno events in order; ``AgnoStreamAdapter.resume`` in the list stands for
                the runner resolving a pause itself and continuing.
            pause_ids: When given, the stream ends paused on these pending tool calls.

        Returns:
            The AG-UI events, as JSON objects.
        """
        adapter, host, wire = AgnoStreamAdapter(), _Host(), Wire()
        for agno_event in agno_events:
            if agno_event is AgnoStreamAdapter.resume:
                adapter.resume()
                continue
            for dk_event in adapter.to_digitalkin_events(agno_event):
                await host.send_message(wire.context, dk_event)
        for dk_event in adapter.flush():
            await host.send_message(wire.context, dk_event)
        if pause_ids is not None:
            await HitlEvents.emit_awaiting_tool_result(
                wire.context, thread_id="s1", run_id="r1", pending_tool_call_ids=pause_ids
            )
        out = os.environ.get("DIGITALKIN_AGUI_FIXTURES_OUT")
        if out:
            pathlib.Path(out).mkdir(parents=True, exist_ok=True)  # ruff: ignore[blocking-path-method-in-async-function] - opt-in fixture dump
            (pathlib.Path(out) / f"{name}.json").write_text(json.dumps(wire.events, indent=1), encoding="utf-8")
        return wire.events

    @staticmethod
    def tool(speaker: Speaker, call_id: str) -> list[Any]:
        """A server tool call of ``speaker``, started and completed.

        Returns:
            The two agno events.
        """
        return [
            speaker.tool_started(Speaker.tool(call_id, tool_args={"q": "x"})),
            speaker.tool_completed(Speaker.tool(call_id, tool_args={"q": "x"}, result="ok"), "search(q=x) completed"),
        ]

    @staticmethod
    def source(speaker: Speaker, url: str) -> Any:
        """A ``source_citation`` custom event of ``speaker``.

        Returns:
            The agno event.
        """
        return speaker.custom(name="source_citation", value={"url": url, "title": "T"})

    @staticmethod
    def of(events: list[dict[str, Any]], *kinds: str) -> list[dict[str, Any]]:
        """The events of the given AG-UI types, in order.

        Returns:
            The matching events.
        """
        return [event for event in events if event["type"] in kinds]


@pytest.mark.lifecycle
class TestStreamInvariants:
    """Whole streams: every scenario must conform, and shows the one thing it is about."""

    @staticmethod
    def _cast() -> tuple[Speaker, Speaker, Speaker]:
        """A team leader and two of its members.

        Returns:
            ``(team, alice, bob)``.
        """
        return (
            Speaker("r1", name="Crew", ident="crew", team=True),
            Speaker("m1", name="Alice", ident="alice", parent="r1"),
            Speaker("m2", name="Bob", ident="bob", parent="r1"),
        )

    def _member_pause_under_delegation(self) -> list[Any]:
        """A delegation whose member pauses: agno closes the call with its pause marker.

        Returns:
            The agno events up to the team's own pause.
        """
        team, alice, _ = self._cast()
        marker = "Member 'Alice' requires human input before continuing."
        return [
            team.started(),
            team.tool_started(Speaker.tool("d1", "delegate_task_to_member", tool_args={})),
            alice.started(),
            alice.paused(),
            team.tool_completed(Speaker.tool("d1", "delegate_task_to_member", tool_args={}, result=marker), marker),
            team.paused(),
        ]

    async def test_nominal_run(self) -> None:
        team, alice, _ = self._cast()
        events = await Recorder.stream(
            "nominal",
            [
                team.started(),
                team.content(reasoning_content="thinking"),
                team.content("Hello"),
                *Recorder.tool(team, "c1"),
                *Recorder.tool(team, "c2"),
                *Recorder.tool(team, "c3"),
                Recorder.source(team, "https://a.io/x"),
                alice.started(),
                alice.content("member says"),
                Recorder.source(alice, "https://b.io/"),
                alice.completed("done"),
                Recorder.source(team, "https://a.io/x#again"),
                team.content(" world"),
                team.completed("final"),
            ],
        )

        assert StreamValidator.violations(events) == []
        assert (events[0]["type"], events[-1]["type"]) == ("RUN_STARTED", "RUN_FINISHED")
        assert [(e["type"], e.get("subagentRunId")) for e in Recorder.of(events, "TEXT_MESSAGE_START")] == [
            ("TEXT_MESSAGE_START", None),
            ("TEXT_MESSAGE_START", "m1"),
            ("TEXT_MESSAGE_START", None),
        ]
        assert [(e["delta"], e.get("subagentRunId")) for e in Recorder.of(events, "TEXT_MESSAGE_CONTENT")] == [
            ("Hello", None),
            ("member says", "m1"),
            (" world", None),
        ]
        assert [(e["toolCallId"], e["content"]) for e in Recorder.of(events, "TOOL_CALL_RESULT")] == [
            ("c1", "ok"),
            ("c2", "ok"),
            ("c3", "ok"),
        ]
        # A1: the client merges metadata onto messages and sends it back in RunAgentInput, so only
        # identity keys and tool-call labels may ever be written there (no prompt, token or secret).
        written = {key for e in events for key in e.get("metadata", {}).get("digitalkin", {})}
        assert written <= {"source", "name", "id", "parent_run_id"}
        labels = {"toolDisplayName", "functionDisplayName"}
        assert all(
            set(e.get("metadata", {}))
            <= ({"digitalkin"} | labels if e["type"] == "TOOL_CALL_START" else {"digitalkin"})
            for e in events
        )
        # the fragment-only repeat of a known source adds nothing: one snapshot per owner
        assert [
            (a.get("subagentRunId"), [source["url"] for source in a["content"]["sources"]])
            for a in Recorder.of(events, "ACTIVITY_SNAPSHOT")
        ] == [(None, ["https://a.io/x"]), ("m1", ["https://b.io/"])]

    async def test_hitl_pause_suspends_open_subagent_and_closes_open_tool_call(self) -> None:
        team, alice, _ = self._cast()
        external = Speaker.tool("ext1", "ask_user", tool_args={}, external_execution_required=True)
        events = await Recorder.stream(
            "hitl_pause",
            [
                team.started(),
                alice.started(),
                alice.content("checking"),
                alice.tool_started(Speaker.tool("c9", "slow")),
                team.paused([external]),
            ],
            pause_ids=["ext1"],
        )

        assert StreamValidator.violations(events) == []
        assert [
            (e["type"], e.get("outcome")) for e in Recorder.of(events, "SUBAGENT_STARTED", "SUBAGENT_FINISHED")
        ] == [
            ("SUBAGENT_STARTED", None),
            ("SUBAGENT_FINISHED", {"type": "suspended"}),
        ]
        assert [
            (e["type"], e["toolCallId"], e.get("subagentRunId"))
            for e in Recorder.of(events, "TOOL_CALL_START", "TOOL_CALL_END")
        ] == [
            ("TOOL_CALL_START", "c9", "m1"),
            ("TOOL_CALL_START", "ext1", None),
            ("TOOL_CALL_END", "ext1", None),
            ("TOOL_CALL_END", "c9", "m1"),
        ]
        assert [(e["toolCallId"], json.loads(e["content"])) for e in Recorder.of(events, "TOOL_CALL_RESULT")] == [
            ("c9", {"error": "tool call did not complete before its run ended"})
        ]
        assert events[-1]["type"] == "RUN_FINISHED"
        assert events[-1]["outcome"] == {"type": "success", "pendingToolCallIds": ["ext1"]}

    async def test_member_pause_leaves_its_sibling_streaming(self) -> None:
        team, alice, bob = self._cast()
        events = await Recorder.stream(
            "member_pause_sibling",
            [
                team.started(),
                alice.started(),
                bob.started(),
                bob.content("still going"),
                alice.paused(),
                bob.content(" and on"),
                team.paused(),
            ],
            pause_ids=[],
        )

        assert StreamValidator.violations(events) == []
        (opened,) = Recorder.of(events, "TEXT_MESSAGE_START")
        assert [
            (e["type"], e.get("delta"), e["messageId"] == opened["messageId"], e.get("subagentRunId"))
            for e in Recorder.of(events, "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END")
        ] == [
            ("TEXT_MESSAGE_CONTENT", "still going", True, "m2"),
            ("TEXT_MESSAGE_CONTENT", " and on", True, "m2"),
            ("TEXT_MESSAGE_END", None, True, "m2"),
        ]
        assert sorted((e["subagentRunId"], e["outcome"]["type"]) for e in Recorder.of(events, "SUBAGENT_FINISHED")) == [
            ("m1", "suspended"),
            ("m2", "suspended"),
        ]

    @staticmethod
    def _delegation_results(events: list[dict[str, Any]]) -> list[str]:
        return [e["content"] for e in Recorder.of(events, "TOOL_CALL_RESULT") if e["toolCallId"] == "d1"]

    async def test_a_pause_that_reaches_the_front_keeps_the_marker(self) -> None:
        events = await Recorder.stream("member_pause_front", self._member_pause_under_delegation(), pause_ids=[])

        assert StreamValidator.violations(events) == []
        assert self._delegation_results(events) == ["Member 'Alice' requires human input before continuing."]

    async def test_a_member_answering_after_the_resume_replaces_the_marker_with_its_answer(self) -> None:
        team, alice, _ = self._cast()
        events = await Recorder.stream(
            "member_resume_answer",
            [
                *self._member_pause_under_delegation(),
                AgnoStreamAdapter.resume,
                alice.continued(),
                alice.content("sunny"),
                alice.completed("sunny"),
                team.completed("done"),
            ],
        )

        assert StreamValidator.violations(events) == []
        assert self._delegation_results(events) == ["sunny"]
        assert [
            (e["type"], e.get("outcome", {}).get("type"))
            for e in Recorder.of(events, "SUBAGENT_STARTED", "SUBAGENT_FINISHED")
        ] == [("SUBAGENT_STARTED", None), ("SUBAGENT_FINISHED", None)]

    async def test_a_member_failing_after_the_resume_closes_its_delegation(self) -> None:
        team, alice, _ = self._cast()
        events = await Recorder.stream(
            "member_resume_error",
            [
                *self._member_pause_under_delegation(),
                AgnoStreamAdapter.resume,
                alice.failed(ModelProviderError("Internal server error", status_code=500)),
                team.completed("done"),
            ],
        )

        assert StreamValidator.violations(events) == []
        assert self._delegation_results(events) == []
        assert [e["toolCallId"] for e in Recorder.of(events, "TOOL_CALL_END")] == ["d1"]
        assert [(e["subagentRunId"], e["code"]) for e in Recorder.of(events, "SUBAGENT_ERROR")] == [
            ("m1", "MODEL_UNAVAILABLE")
        ]

    async def test_a_run_ending_with_the_member_never_finished_closes_the_delegation(self) -> None:
        team, _, _ = self._cast()
        events = await Recorder.stream(
            "member_resume_no_finish",
            [*self._member_pause_under_delegation(), AgnoStreamAdapter.resume, team.completed("done")],
        )

        assert StreamValidator.violations(events) == []
        assert [e["toolCallId"] for e in Recorder.of(events, "TOOL_CALL_END")] == ["d1"]
        assert [e["type"] for e in events if e.get("subagentRunId") == "m1"] == [
            "SUBAGENT_STARTED",
            "SUBAGENT_FINISHED",
        ]

    async def test_a_tool_merely_quoting_the_marker_is_not_held(self) -> None:
        team, _, _ = self._cast()
        result = "The doc says: requires human input."
        events = await Recorder.stream(
            "marker_outside_pause",
            [
                team.started(),
                team.tool_started(Speaker.tool("c1", tool_args={})),
                team.tool_completed(Speaker.tool("c1", tool_args={}, result=result), result),
                team.content("so"),
                team.completed("done"),
            ],
        )

        assert StreamValidator.violations(events) == []
        kinds = [e["type"] for e in events]
        assert [e["content"] for e in Recorder.of(events, "TOOL_CALL_RESULT")] == [result]
        assert kinds.index("TOOL_CALL_RESULT") < kinds.index("TEXT_MESSAGE_START")

    async def test_subagent_error_then_parent_completes(self) -> None:
        team, alice, _ = self._cast()
        events = await Recorder.stream(
            "subagent_error",
            [
                team.started(),
                alice.started(),
                alice.content("partial"),
                alice.tool_started(Speaker.tool("c1", "t")),
                alice.failed(RuntimeError("model refused")),
                team.content("recovered"),
                team.completed(),
            ],
        )

        assert StreamValidator.violations(events) == []
        assert [(e["type"], e.get("code"), e.get("message")) for e in events if e["type"].startswith("SUBAGENT_")] == [
            ("SUBAGENT_STARTED", None, None),
            ("SUBAGENT_ERROR", "UNKNOWN", "model refused"),
        ]
        assert [(e["type"], e.get("subagentRunId")) for e in events if e.get("toolCallId") == "c1"][:2] == [
            ("TOOL_CALL_START", "m1"),
            ("TOOL_CALL_END", "m1"),
        ]
        assert events[-1]["type"] == "RUN_FINISHED"

    async def test_parallel_members_interleave_without_cross_closing(self) -> None:
        team, alice, bob = self._cast()
        events = await Recorder.stream(
            "parallel",
            [
                team.started(),
                alice.started(),
                bob.started(),
                alice.content("a1"),
                bob.content("b1"),
                alice.content("a2"),
                alice.completed(),
                bob.content("b2"),
                bob.completed(),
                team.completed(),
            ],
        )

        assert StreamValidator.violations(events) == []
        messages = {e["subagentRunId"]: e["messageId"] for e in Recorder.of(events, "TEXT_MESSAGE_START")}
        assert sorted(messages) == ["m1", "m2"]
        assert [
            (e["subagentRunId"], e.get("delta"), e["messageId"] == messages[e["subagentRunId"]])
            for e in Recorder.of(events, "TEXT_MESSAGE_CONTENT", "TEXT_MESSAGE_END")
        ] == [
            ("m1", "a1", True),
            ("m2", "b1", True),
            ("m1", "a2", True),
            ("m1", None, True),
            ("m2", "b2", True),
            ("m2", None, True),
        ]

    async def test_top_level_error_abandons_open_invocations(self) -> None:
        team, alice, _ = self._cast()
        events = await Recorder.stream(
            "run_error",
            [
                team.started(),
                alice.started(),
                alice.tool_started(Speaker.tool("c1", "t")),
                alice.content("partial"),
                team.failed(ModelProviderError("Connection error.")),
            ],
        )

        assert StreamValidator.violations(events) == []
        assert (events[-1]["type"], events[-1]["code"], events[-1]["message"]) == (
            "RUN_ERROR",
            "MODEL_UNAVAILABLE",
            "Connection error.",
        )
        assert Recorder.of(events, "SUBAGENT_FINISHED", "SUBAGENT_ERROR", "TOOL_CALL_END", "TOOL_CALL_RESULT") == []
        assert [e["type"] for e in events if e["type"].startswith("TEXT_MESSAGE")] == [
            "TEXT_MESSAGE_START",
            "TEXT_MESSAGE_CONTENT",
            "TEXT_MESSAGE_END",
        ]

    async def test_open_tool_call_and_orphan_reasoning_are_closed_before_run_finished(self) -> None:
        team, _, _ = self._cast()
        events = await Recorder.stream(
            "closures",
            [
                team.started(),
                team.reasoning_delta("orphan"),
                team.tool_started(Speaker.tool("c1", "t")),
                team.completed(),
            ],
        )

        assert StreamValidator.violations(events) == []
        (result,) = Recorder.of(events, "TOOL_CALL_RESULT")
        assert json.loads(result["content"]) == {"error": "tool call did not complete before its run ended"}
        kinds = [e["type"] for e in events]
        assert kinds.index("REASONING_END") < kinds.index("TOOL_CALL_START") < kinds.index("TOOL_CALL_END")
        assert kinds[-1] == "RUN_FINISHED"


@pytest.mark.idempotency
class TestToolCallTracking:
    """A tool call is opened once and closed once, by whoever opened it."""

    async def test_external_tool_started_before_pause_is_closed_once_not_reopened(self) -> None:
        """If agno streams an external tool's start before pausing, the pause closes it, never re-opens it."""
        team = Speaker("r1", name="Crew", ident="crew", team=True)
        external = Speaker.tool("ext1", "ask_user", tool_args={}, external_execution_required=True)
        events = await Recorder.stream(
            "hitl_external_started",
            [team.started(), team.tool_started(Speaker.tool("ext1", "ask_user")), team.paused([external])],
            pause_ids=["ext1"],
        )

        assert StreamValidator.violations(events) == []
        assert [e["type"] for e in events if e.get("toolCallId") == "ext1"] == ["TOOL_CALL_START", "TOOL_CALL_END"]

    async def test_completed_call_leaves_tracking_and_member_close_spares_the_parent(self) -> None:
        """A member finishing fails its own unfinished call; the leader's is failed by the run's end only."""
        team = Speaker("r1", name="Crew", ident="crew", team=True)
        alice = Speaker("m1", name="Alice", ident="alice", parent="r1")
        events = await Recorder.stream(
            "tool_tracking",
            [
                team.started(),
                *Recorder.tool(team, "c-done"),
                team.tool_started(Speaker.tool("c-parent", "t")),
                alice.started(),
                alice.tool_started(Speaker.tool("c-member", "t")),
                alice.completed(),
                team.content("between"),
                team.completed(),
            ],
        )

        assert StreamValidator.violations(events) == []
        assert [
            (e["type"], e.get("toolCallId"), e.get("subagentRunId"))
            for e in Recorder.of(events, "TOOL_CALL_END", "SUBAGENT_FINISHED", "TEXT_MESSAGE_START")
        ] == [
            ("TOOL_CALL_END", "c-done", None),
            ("TOOL_CALL_END", "c-member", "m1"),
            ("SUBAGENT_FINISHED", None, "m1"),
            ("TEXT_MESSAGE_START", None, None),
            ("TOOL_CALL_END", "c-parent", None),
        ]
        assert [(e["toolCallId"], e["content"]) for e in Recorder.of(events, "TOOL_CALL_RESULT")] == [
            ("c-done", "ok"),
            ("c-member", json.dumps({"error": "tool call did not complete before its run ended"})),
            ("c-parent", json.dumps({"error": "tool call did not complete before its run ended"})),
        ]


@pytest.mark.property
class TestAnyStreamConforms:
    """Whatever agno interleaves and however the run ends, the stream the client gets is well formed."""

    @settings(max_examples=100, deadline=None)
    @given(data=st.data())
    def test_random_runs_end_as_conforming_streams(self, data: st.DataObject) -> None:
        team = Speaker("r1", name="Crew", ident="crew", team=True)
        speakers = {
            "r1": team,
            "a": Speaker("a", name="A", ident="a-id", parent="r1"),
            "b": Speaker("b", name="B", ident="b-id", parent="r1"),
            "w": Speaker("w", name="W", ident="w-id", parent="a"),
        }
        parents = {"a": "r1", "b": "r1", "w": "a"}
        running, done, thinking = {"r1"}, set(), set()
        open_tools: dict[str, list[str]] = {run_id: [] for run_id in speakers}
        agno_events: list[Any] = [team.started()]
        for index in range(data.draw(st.integers(min_value=0, max_value=30))):
            actions = [
                ("start", run_id)
                for run_id, parent in parents.items()
                if run_id not in running | done and parent in running
            ]
            for run_id in sorted(running):
                actions.extend((kind, run_id) for kind in ("text", "think", "step", "empty", "cite", "tool"))
                if run_id not in thinking:
                    # agno opens a run's reasoning itself only when none is in progress
                    actions.append(("native", run_id))
                if open_tools[run_id]:
                    actions.extend((("tool-ok", run_id), ("tool-ko", run_id)))
                if run_id != "r1" and not any(parents[child] == run_id for child in running - {"r1"}):
                    actions.extend((("finish", run_id), ("fail", run_id)))
            kind, run_id = data.draw(st.sampled_from(actions))
            speaker = speakers[run_id]
            if kind in {"think", "step", "native"}:
                thinking.add(run_id)
            elif kind not in {"empty", "cite", "tool-ok", "tool-ko"}:
                thinking.discard(run_id)
            match kind:
                case "start":
                    running.add(run_id)
                    agno_events.append(speaker.started())
                case "text":
                    agno_events.append(speaker.content(f"t{index}"))
                case "think":
                    agno_events.append(speaker.content(reasoning_content=f"r{index}"))
                case "step":
                    agno_events.append(speaker.reasoning_step(f"s{index}"))
                case "native":
                    agno_events.extend((speaker.reasoning_started(), speaker.reasoning_delta(f"n{index}")))
                case "empty":
                    agno_events.append(speaker.content(""))
                case "cite":
                    agno_events.append(Recorder.source(speaker, f"https://s.io/{index % 3}"))
                case "tool":
                    open_tools[run_id].append(f"{run_id}-t{index}")
                    agno_events.append(speaker.tool_started(Speaker.tool(f"{run_id}-t{index}")))
                case "tool-ok":
                    call = open_tools[run_id].pop(0)
                    agno_events.append(speaker.tool_completed(Speaker.tool(call, result="ok"), "done"))
                case "tool-ko":
                    call = open_tools[run_id].pop()
                    failed = Speaker.tool(call, result="kaboom", tool_call_error=True)
                    agno_events.extend((speaker.tool_completed(failed, "done"), speaker.tool_failed(failed, "kaboom")))
                case "finish":
                    running.discard(run_id)
                    done.add(run_id)
                    agno_events.append(speaker.completed(f"{run_id} done"))
                case _:
                    running.discard(run_id)
                    done.add(run_id)
                    agno_events.append(speaker.failed(ModelProviderError("Overloaded")))
        ending = data.draw(st.sampled_from(["completed", "failed", "paused"]))
        pause_ids = None
        if ending == "completed":
            agno_events.append(team.completed("final"))
        elif ending == "failed":
            agno_events.append(team.failed(ModelProviderError("Overloaded")))
        else:
            pause_ids = [*open_tools["r1"][:1], "ask-1"]  # in the order they were made, as agno lists them
            agno_events.append(
                team.paused([Speaker.tool(call, "ask_user", external_execution_required=True) for call in pause_ids])
            )

        events = asyncio.run(Recorder.stream("property", agno_events, pause_ids=pause_ids))

        assert StreamValidator.violations(events) == []
        assert events[-1]["type"] == ("RUN_ERROR" if ending == "failed" else "RUN_FINISHED")


@pytest.mark.validation
class TestValidatorIsNotVacuous:
    """The instrument itself: one defect at a time in a conforming stream, each caught by its own rule."""

    @staticmethod
    def _stream(edits: list[tuple[Any, ...]]) -> list[dict[str, Any]]:
        """A conforming stream using every event family once, then edited.

        Args:
            edits: ``("set", index, fields)``, ``("unset", index, key)``, ``("drop", index)`` or
                ``("insert", index, event)``, applied in order.

        Returns:
            The edited stream.
        """
        events: list[dict[str, Any]] = [
            {"type": "RUN_STARTED", "threadId": "t", "runId": "r", "protocolVersion": "1.0"},
            {"type": "SUBAGENT_STARTED", "subagentRunId": "m1", "name": "a"},
            {"type": "TEXT_MESSAGE_START", "messageId": "x1", "subagentRunId": "m1"},
            {"type": "TEXT_MESSAGE_CONTENT", "messageId": "x1", "delta": "hi", "subagentRunId": "m1"},
            {"type": "TEXT_MESSAGE_END", "messageId": "x1", "subagentRunId": "m1"},
            {"type": "TOOL_CALL_START", "toolCallId": "c1", "toolCallName": "t", "subagentRunId": "m1"},
            {"type": "TOOL_CALL_END", "toolCallId": "c1", "subagentRunId": "m1"},
            {"type": "TOOL_CALL_RESULT", "toolCallId": "c1", "content": "ok", "subagentRunId": "m1"},
            {"type": "REASONING_START", "messageId": "g1"},
            {"type": "REASONING_MESSAGE_START", "messageId": "g1"},
            {"type": "REASONING_MESSAGE_CONTENT", "messageId": "g1", "delta": "x"},
            {"type": "REASONING_MESSAGE_END", "messageId": "g1"},
            {"type": "REASONING_END", "messageId": "g1"},
            {"type": "ACTIVITY_SNAPSHOT", "messageId": "sources-1", "content": {"sources": []}, "replace": True},
            {"type": "SUBAGENT_FINISHED", "subagentRunId": "m1"},
            {"type": "RUN_FINISHED", "threadId": "t", "runId": "r"},
        ]
        for operation, index, *payload in edits:
            if operation == "set":
                events[index] = {**events[index], **payload[0]}
            elif operation == "unset":
                events[index] = {key: value for key, value in events[index].items() if key != payload[0]}
            elif operation == "drop":
                del events[index]
            else:
                events.insert(index, payload[0])
        return events

    @pytest.mark.parametrize(
        ("edits", "expected"),
        [
            pytest.param([], [], id="conforming"),
            pytest.param(
                [("insert", 16, {"type": "RUN_ERROR", "message": "late", "code": "UNKNOWN"})],
                [],
                id="error-after-finish-is-allowed",
            ),
            pytest.param(
                [
                    ("insert", 16, {"type": "RUN_STARTED", "threadId": "t", "runId": "r2", "protocolVersion": "1.0"}),
                    ("insert", 17, {"type": "RUN_FINISHED", "threadId": "t", "runId": "r2"}),
                ],
                [],
                id="a-next-run-is-allowed",
            ),
            pytest.param(
                [
                    ("drop", 15),
                    ("drop", 14),
                    ("drop", 12),
                    ("drop", 11),
                    ("drop", 7),
                    ("drop", 6),
                    ("drop", 4),
                    ("insert", 9, {"type": "RUN_ERROR", "message": "x", "code": "UNKNOWN"}),
                ],
                [],
                id="an-error-may-leave-everything-open",
            ),
            pytest.param(
                [("insert", 1, {"type": "THINKING_START"})], ["#1 retired type THINKING_START"], id="retired-type"
            ),
            pytest.param([("drop", 0)], ["#0 stream starts with SUBAGENT_STARTED"], id="no-run-started"),
            pytest.param(
                [
                    ("insert", 16, {"type": "TEXT_MESSAGE_START", "messageId": "late"}),
                    ("insert", 17, {"type": "TEXT_MESSAGE_END", "messageId": "late"}),
                ],
                ["#16 TEXT_MESSAGE_START after RUN_FINISHED", "#17 TEXT_MESSAGE_END after RUN_FINISHED"],
                id="event-after-finish",
            ),
            pytest.param([("drop", 15)], ["stream has no terminal event"], id="no-terminal"),
            pytest.param([("set", 2, {"name": None})], ["#2 TEXT_MESSAGE_START: null field ['name']"], id="null-field"),
            pytest.param(
                [("set", 3, {"timestamp": 1.5})],
                ["#3 TEXT_MESSAGE_CONTENT: non-integer timestamp"],
                id="fractional-timestamp",
            ),
            pytest.param(
                [("unset", 0, "protocolVersion")], ["#0 RUN_STARTED protocolVersion=None"], id="no-protocol-version"
            ),
            pytest.param(
                [("set", 13, {"subagentRunId": "ghost"})],
                ["#13 ACTIVITY_SNAPSHOT: attributed to unannounced/closed subagent ghost"],
                id="unannounced-subagent",
            ),
            pytest.param(
                [
                    ("drop", 13),
                    (
                        "insert",
                        14,
                        {
                            "type": "ACTIVITY_SNAPSHOT",
                            "messageId": "sources-1",
                            "content": {"sources": []},
                            "replace": True,
                            "subagentRunId": "m1",
                        },
                    ),
                ],
                ["#14 ACTIVITY_SNAPSHOT: attributed to unannounced/closed subagent m1"],
                id="closed-subagent",
            ),
            pytest.param(
                [
                    ("insert", 15, {"type": "SUBAGENT_STARTED", "subagentRunId": "m1", "name": "a"}),
                    ("insert", 16, {"type": "SUBAGENT_FINISHED", "subagentRunId": "m1"}),
                ],
                ["#15 subagent id m1 reused"],
                id="subagent-id-reused",
            ),
            pytest.param(
                [("set", 1, {"parentSubagentRunId": "p0"})],
                ["#1 parent p0 cited before announced"],
                id="parent-not-announced",
            ),
            pytest.param(
                [("insert", 15, {"type": "SUBAGENT_ERROR", "subagentRunId": "m9", "message": "x", "code": "UNKNOWN"})],
                ["#15 SUBAGENT_ERROR for inactive m9"],
                id="end-of-inactive-subagent",
            ),
            pytest.param(
                [("set", 14, {"outcome": {"type": "weird"}})],
                ["#14 unknown subagent outcome {'type': 'weird'}"],
                id="unknown-outcome",
            ),
            pytest.param([("drop", 14)], ["#14 RUN_FINISHED with open subagent: ['m1']"], id="open-subagent"),
            pytest.param(
                [
                    ("insert", 5, {"type": "TEXT_MESSAGE_START", "messageId": "x1", "subagentRunId": "m1"}),
                    ("insert", 6, {"type": "TEXT_MESSAGE_END", "messageId": "x1", "subagentRunId": "m1"}),
                ],
                ["#5 message id x1 reused"],
                id="message-id-reused",
            ),
            pytest.param(
                [("drop", 2)],
                ["#2 TEXT_MESSAGE_CONTENT on unopened message x1", "#3 TEXT_MESSAGE_END on unopened message x1"],
                id="content-on-unopened-message",
            ),
            pytest.param(
                [("unset", 4, "subagentRunId")],
                ["#4 TEXT_MESSAGE_END: attribution None != opener m1"],
                id="end-lost-its-attribution",
            ),
            pytest.param(
                [
                    ("insert", 2, {"type": "SUBAGENT_STARTED", "subagentRunId": "m2", "name": "b"}),
                    ("set", 5, {"subagentRunId": "m2"}),
                    ("insert", 16, {"type": "SUBAGENT_FINISHED", "subagentRunId": "m2"}),
                ],
                ["#5 TEXT_MESSAGE_END: attribution m2 != opener m1"],
                id="end-attributed-to-a-sibling",
            ),
            pytest.param([("drop", 4)], ["#14 RUN_FINISHED with open text: ['x1']"], id="open-text"),
            pytest.param(
                [
                    ("insert", 8, {"type": "TOOL_CALL_START", "toolCallId": "c1", "subagentRunId": "m1"}),
                    ("insert", 9, {"type": "TOOL_CALL_END", "toolCallId": "c1", "subagentRunId": "m1"}),
                ],
                ["#8 tool call id c1 reused"],
                id="tool-call-id-reused",
            ),
            pytest.param(
                [("set", 6, {"toolCallId": "other"})],
                [
                    "#6 TOOL_CALL_END on unopened tool call other",
                    "#7 result for a tool call not started and ended: c1",
                    "#15 RUN_FINISHED with open tool: ['c1']",
                ],
                id="end-of-unopened-tool-call",
            ),
            pytest.param(
                [("drop", 6), ("insert", 7, {"type": "TOOL_CALL_END", "toolCallId": "c1", "subagentRunId": "m1"})],
                ["#6 result for a tool call not started and ended: c1"],
                id="result-before-end",
            ),
            pytest.param(
                [("set", 7, {"toolCallId": "c9"})],
                ["#7 result for a tool call not started and ended: c9"],
                id="result-of-unknown-call",
            ),
            pytest.param([("drop", 7), ("drop", 6)], ["#13 RUN_FINISHED with open tool: ['c1']"], id="open-tool-call"),
            pytest.param([("drop", 8)], ["#11 REASONING_END for unopened span"], id="reasoning-end-without-start"),
            pytest.param(
                [("insert", 10, {"type": "REASONING_MESSAGE_START", "messageId": "g1"})],
                ["#10 reasoning message id reused"],
                id="reasoning-message-id-reused",
            ),
            pytest.param(
                [("drop", 9)],
                [
                    "#9 REASONING_MESSAGE_CONTENT on unopened reasoning message",
                    "#10 REASONING_MESSAGE_END on unopened reasoning message",
                ],
                id="content-on-unopened-reasoning",
            ),
            pytest.param(
                [("drop", 12), ("drop", 11)],
                [
                    "#13 RUN_FINISHED with open reasoning message: ['g1']",
                    "#13 RUN_FINISHED with open reasoning span: ['g1']",
                ],
                id="open-reasoning",
            ),
            pytest.param(
                [("set", 13, {"content": "text"})],
                ["#13 activity content is not an object"],
                id="activity-not-an-object",
            ),
            pytest.param(
                [("unset", 13, "replace")], ["#13 activity replace not explicit"], id="activity-without-replace"
            ),
            pytest.param(
                [("set", 13, {"messageId": "x1"})],
                ["#13 activity id collides with a text/reasoning message"],
                id="activity-id-collision",
            ),
        ],
    )
    def test_each_rule_catches_its_defect_and_only_that(
        self, edits: list[tuple[Any, ...]], expected: list[str]
    ) -> None:
        assert StreamValidator.violations(self._stream(edits)) == expected
