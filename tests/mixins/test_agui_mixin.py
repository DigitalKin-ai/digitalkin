"""``AgUiMixin``: what each agent event becomes on the AG-UI stream (``docs/agui_events.md``).

Every assertion reads the frames a consumer decodes (``Wire``: dump + protobuf ``Struct`` round trip)
and compares whole events, so an extra, missing, renamed or ``null`` field fails. The run identity,
the per-event translation, the missing-id rule, tool calls, subagents and run endings each have a
class; the SDK-owned pipeline state itself is covered in ``test_agui_run_state.py``.
"""

from __future__ import annotations

import copy
import json
import logging
import time
import uuid
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.mixins.agui_mixin import AgUiMixin, AgUiRunState
from digitalkin.models.events import (
    BaseAgentRunEvent,
    ModelInfo,
    ReasoningCompletedEvent,
    ReasoningContentDeltaEvent,
    ReasoningStartedEvent,
    ReasoningStepEvent,
    RunCompletedEvent,
    RunContentEvent,
    RunErrorCode,
    RunErrorEvent,
    RunStartedEvent,
    SubagentErrorEvent,
    SubagentFinishedEvent,
    SubagentStartedEvent,
    TextMessageCompletedEvent,
    TextMessageStartedEvent,
    ToolCallCompletedEvent,
    ToolCallErrorEvent,
    ToolCallStartedEvent,
    ToolInfo,
)
from tests.mixins.agui_harness import Docs, Front, Wire

if TYPE_CHECKING:
    from digitalkin.models.module.module_context import ModuleContext

pytestmark = [pytest.mark.comp_mixins]

CLIENT_THREAD = "missions:01kpwyz1xm5t0xc847mwkr1tm0"
CLIENT_RUN = "01kpwyz3xpncrkccnsa5a9g5fh"
AGNO_RUN = "97882532-f1df-4ada-bde3-c760f8be8e13"
AGNO_THREAD = "agno-session-id"
BIG = 2**53 + 1


class _Trigger(AgUiMixin):
    """A trigger as a module writes it: the dispatch table is built per subclass."""


async def _open(ctx: ModuleContext, wire: Wire) -> tuple[_Trigger, int]:
    """Start a run and return the trigger with the wire position after its two opening frames."""
    trigger = _Trigger()
    await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
    assert wire.types == ["RUN_STARTED", "STATE_SNAPSHOT"]
    return trigger, len(wire.frames)


@pytest.mark.contract
class TestRunIdentity:
    """A primed id wins, else the event's, else a fresh uuid4; ``RUN_FINISHED`` echoes ``RUN_STARTED``."""

    @pytest.mark.parametrize(
        ("primed", "expected"),
        [
            ((CLIENT_THREAD, CLIENT_RUN), (CLIENT_THREAD, CLIENT_RUN)),
            (("", CLIENT_RUN), (AGNO_THREAD, CLIENT_RUN)),
            ((CLIENT_THREAD, ""), (CLIENT_THREAD, AGNO_RUN)),
            (("", ""), (AGNO_THREAD, AGNO_RUN)),
        ],
        ids=["both-primed", "run-primed-only", "thread-primed-only", "unprimed"],
    )
    async def test_each_id_resolves_on_its_own_and_is_echoed_by_every_ending(
        self, ctx: ModuleContext, wire: Wire, primed: tuple[str, str], expected: tuple[str, str]
    ) -> None:
        trigger = _Trigger()
        trigger._thread_id, trigger._run_id = primed

        await trigger.send_message(ctx, RunStartedEvent(run_id=AGNO_RUN, thread_id=AGNO_THREAD))
        # agno closes with its own run id; the client can only correlate on the id it was given first
        await trigger.send_message(ctx, RunCompletedEvent(run_id="agno-closing-id"))

        assert wire.events[0] == {
            "type": "RUN_STARTED",
            "threadId": expected[0],
            "runId": expected[1],
            "protocolVersion": "1.0",
        }
        assert wire.events[-1] == {"type": "RUN_FINISHED", "threadId": expected[0], "runId": expected[1]}
        assert (ctx.agui_run.thread_id, ctx.agui_run.run_id) == expected
        Front().replay(wire)

    async def test_ids_are_minted_once_when_nobody_gives_any(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger = _Trigger()

        await trigger.send_message(ctx, RunStartedEvent())
        await trigger.send_message(ctx, RunCompletedEvent())

        started, finished = wire.events[0], wire.events[-1]
        assert uuid.UUID(started["threadId"]).version == uuid.UUID(started["runId"]).version == 4
        assert started["threadId"] != started["runId"]
        assert (finished["threadId"], finished["runId"]) == (started["threadId"], started["runId"])
        Front().replay(wire)

    async def test_a_cancel_echoes_the_resolved_ids_not_the_events(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger = _Trigger()
        trigger._thread_id, trigger._run_id = CLIENT_THREAD, CLIENT_RUN
        await trigger.send_message(ctx, RunStartedEvent(run_id=AGNO_RUN, thread_id=AGNO_THREAD))

        await ctx.agui_run.cancel(ctx, "signal_service_cancel")

        assert wire.events[-1] == {
            "type": "RUN_FINISHED",
            "threadId": CLIENT_THREAD,
            "runId": CLIENT_RUN,
            "outcome": {"type": "cancelled"},
        }

    async def test_a_later_run_started_does_not_replace_the_primed_ids(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger = _Trigger()
        trigger._thread_id, trigger._run_id = CLIENT_THREAD, CLIENT_RUN
        await trigger.send_message(ctx, RunStartedEvent(run_id=AGNO_RUN, thread_id=AGNO_THREAD))
        await trigger.send_message(ctx, RunCompletedEvent(run_id=AGNO_RUN))

        await trigger.send_message(ctx, RunStartedEvent(run_id="another-run", thread_id="another-thread"))

        assert [(e["threadId"], e["runId"]) for e in wire.of("RUN_STARTED")] == [(CLIENT_THREAD, CLIENT_RUN)] * 2

    async def test_a_run_finished_never_leaves_with_an_empty_id(self, ctx: ModuleContext, wire: Wire) -> None:
        """``No event leaves with an empty or invented id`` covers the run-level ids too."""
        await _Trigger().send_message(ctx, RunCompletedEvent())

        assert [event for event in wire.events if not event["threadId"] or not event["runId"]] == []


@pytest.mark.contract
class TestTranslation:
    """One agent event in, the exact AG-UI event(s) out: ids, attribution, labels and nothing else."""

    @pytest.mark.parametrize(
        ("event", "expected"),
        [
            pytest.param(
                TextMessageStartedEvent(
                    message_id="m1",
                    name="Alice",
                    subagent_run_id="s1",
                    metadata={"source": "agent", "parent_run_id": "team-r1"},
                    model=ModelInfo(name="claude-sonnet-4.5", requested_name="claude-opus-4-5"),
                ),
                [
                    {
                        "type": "TEXT_MESSAGE_START",
                        "messageId": "m1",
                        "role": "assistant",
                        "name": "Alice",
                        "subagentRunId": "s1",
                        "metadata": {
                            "digitalkin": {"source": "agent", "parent_run_id": "team-r1"},
                            "model": "claude-sonnet-4.5",
                            "requestedModel": "claude-opus-4-5",
                        },
                    }
                ],
                id="text-start-after-fallback",
            ),
            pytest.param(
                TextMessageStartedEvent(message_id="m1", model=ModelInfo(name="claude-opus-4-5")),
                [
                    {
                        "type": "TEXT_MESSAGE_START",
                        "messageId": "m1",
                        "role": "assistant",
                        "metadata": {"model": "claude-opus-4-5"},
                    }
                ],
                id="text-start-requested-model-answered",
            ),
            pytest.param(
                TextMessageStartedEvent(message_id="m1", metadata={}, subagent_run_id=""),
                [{"type": "TEXT_MESSAGE_START", "messageId": "m1", "role": "assistant"}],
                id="text-start-bare",
            ),
            pytest.param(
                RunContentEvent(message_id="m1", content="héllo\n ", subagent_run_id="s1", metadata={"k": "v"}),
                [
                    {
                        "type": "TEXT_MESSAGE_CONTENT",
                        "messageId": "m1",
                        "delta": "héllo\n ",
                        "subagentRunId": "s1",
                        "metadata": {"digitalkin": {"k": "v"}},
                    }
                ],
                id="text-content",
            ),
            pytest.param(
                TextMessageCompletedEvent(message_id="m1", subagent_run_id="s1"),
                [{"type": "TEXT_MESSAGE_END", "messageId": "m1", "subagentRunId": "s1"}],
                id="text-end",
            ),
            pytest.param(
                ReasoningStartedEvent(
                    reasoning_id="rs1",
                    subagent_run_id="s1",
                    model=ModelInfo(name="claude-sonnet-4.5", requested_name="claude-opus-4-5"),
                ),
                [
                    {
                        "type": "REASONING_START",
                        "messageId": "rs1",
                        "subagentRunId": "s1",
                        "metadata": {"model": "claude-sonnet-4.5", "requestedModel": "claude-opus-4-5"},
                    },
                    {
                        "type": "REASONING_MESSAGE_START",
                        "messageId": "rs1",
                        "role": "reasoning",
                        "subagentRunId": "s1",
                        "metadata": {"model": "claude-sonnet-4.5", "requestedModel": "claude-opus-4-5"},
                    },
                ],
                id="reasoning-start",
            ),
            pytest.param(
                ReasoningContentDeltaEvent(reasoning_id="rs1", delta="think"),
                [{"type": "REASONING_MESSAGE_CONTENT", "messageId": "rs1", "delta": "think"}],
                id="reasoning-delta",
            ),
            pytest.param(
                ReasoningStepEvent(reasoning_id="rs1", delta="step 2", subagent_run_id="s1"),
                [{"type": "REASONING_MESSAGE_CONTENT", "messageId": "rs1", "delta": "step 2", "subagentRunId": "s1"}],
                id="reasoning-step",
            ),
            pytest.param(
                ReasoningCompletedEvent(reasoning_id="rs1", subagent_run_id="s1"),
                [
                    {"type": "REASONING_MESSAGE_END", "messageId": "rs1", "subagentRunId": "s1"},
                    {"type": "REASONING_END", "messageId": "rs1", "subagentRunId": "s1"},
                ],
                id="reasoning-end",
            ),
            pytest.param(
                SubagentStartedEvent(
                    name="writer",
                    subagent_run_id="s2",
                    parent_subagent_run_id="s1",
                    parent_tool_call_id="call_7",
                    metadata={"role": "member"},
                ),
                [
                    {
                        "type": "SUBAGENT_STARTED",
                        "subagentRunId": "s2",
                        "name": "writer",
                        "parentSubagentRunId": "s1",
                        "parentToolCallId": "call_7",
                        "metadata": {"digitalkin": {"role": "member"}},
                    }
                ],
                id="subagent-start-nested",
            ),
            pytest.param(
                SubagentStartedEvent(name="writer", subagent_run_id="s1"),
                [{"type": "SUBAGENT_STARTED", "subagentRunId": "s1", "name": "writer"}],
                id="subagent-start-top-level",
            ),
            pytest.param(
                SubagentFinishedEvent(subagent_run_id="s1", result="done"),
                [{"type": "SUBAGENT_FINISHED", "subagentRunId": "s1", "result": "done"}],
                id="subagent-finished",
            ),
            pytest.param(
                SubagentFinishedEvent(subagent_run_id="s1", outcome="suspended"),
                [{"type": "SUBAGENT_FINISHED", "subagentRunId": "s1", "outcome": {"type": "suspended"}}],
                id="subagent-suspended",
            ),
            pytest.param(
                SubagentErrorEvent(subagent_run_id="s1", message="boom", code=RunErrorCode.MODEL_TIMEOUT),
                [{"type": "SUBAGENT_ERROR", "subagentRunId": "s1", "message": "boom", "code": "MODEL_TIMEOUT"}],
                id="subagent-error",
            ),
            pytest.param(
                SubagentErrorEvent(subagent_run_id="s1", message="boom", metadata={"k": 1}),
                [
                    {
                        "type": "SUBAGENT_ERROR",
                        "subagentRunId": "s1",
                        "message": "boom",
                        "code": "UNKNOWN",
                        "metadata": {"digitalkin": {"k": 1}},
                    }
                ],
                id="subagent-error-unmapped",
            ),
        ],
    )
    async def test_event_reaches_the_wire_exactly(
        self, ctx: ModuleContext, wire: Wire, event: BaseAgentRunEvent, expected: list[dict[str, Any]]
    ) -> None:
        await _Trigger().send_message(ctx, event)

        assert wire.events == expected
        assert [frame["protocol"] for frame in wire.frames] == [f"agui_{e['type'].lower()}" for e in expected]

    async def test_a_subagent_error_is_not_a_run_error(self, ctx: ModuleContext, wire: Wire) -> None:
        """One delegated agent failing does not end the parent's run: the run stays open and can finish."""
        trigger, mark = await _open(ctx, wire)
        await trigger.send_message(ctx, SubagentStartedEvent(name="writer", subagent_run_id="s1"))
        await trigger.send_message(ctx, SubagentStartedEvent(name="reader", subagent_run_id="s2"))

        await trigger.send_message(ctx, SubagentErrorEvent(subagent_run_id="s2", message="oops"))

        assert wire.since(mark).types[-2:] == ["SUBAGENT_ERROR", "STATE_DELTA"]
        assert wire.deltas()[-1] == [
            {"op": "replace", "path": "/subagents/s2/status", "value": "failed"},
            {"op": "replace", "path": "/subagents/s2/error", "value": "oops"},
        ]
        assert ctx.agui_run.open is True
        assert ctx.agui_run.state["run"] == {"status": "running", "error": None, "heartbeatAt": None}
        assert ctx.agui_run.state["subagents"]["s1"]["status"] == "running"
        assert "RUN_ERROR" not in wire.types


@pytest.mark.validation
class TestMissingIds:
    """An event whose id is missing never leaves: dropped, logged with its content, state untouched."""

    @pytest.mark.parametrize(
        "event",
        [
            TextMessageStartedEvent(message_id=""),
            RunContentEvent(content="hi"),
            RunContentEvent(content="hi", message_id=""),
            TextMessageCompletedEvent(message_id=""),
            ReasoningStartedEvent(),
            ReasoningStartedEvent(reasoning_id=""),
            ReasoningContentDeltaEvent(delta="x"),
            ReasoningStepEvent(delta="x", reasoning_id=""),
            ReasoningCompletedEvent(),
            SubagentStartedEvent(name="a"),
            SubagentStartedEvent(name="a", subagent_run_id=""),
            SubagentFinishedEvent(result="done"),
            SubagentErrorEvent(message="boom"),
            ToolCallStartedEvent(tool=ToolInfo(tool_name="search", tool_args={"q": "x"})),
            ToolCallStartedEvent(tool=ToolInfo(tool_name="search", tool_call_id="")),
            ToolCallCompletedEvent(tool=ToolInfo(tool_name="search", result="ok")),
            ToolCallErrorEvent(tool=ToolInfo(tool_name="search", tool_call_id=""), error_message="boom"),
        ],
        ids=lambda event: event.event + ("-empty" if '""' in event.model_dump_json(exclude_none=True) else "-absent"),
    )
    async def test_dropped_logged_and_followed_by_a_valid_event(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any, event: BaseAgentRunEvent
    ) -> None:
        trigger, mark = await _open(ctx, wire)
        before = json.dumps(ctx.agui_run.state, sort_keys=True)

        await trigger.send_message(ctx, event)

        assert wire.since(mark).frames == []
        assert json.dumps(ctx.agui_run.state, sort_keys=True) == before
        assert ctx.agui_run.messages == {}
        size = len(event.model_dump_json(exclude_none=True))
        assert sdk_log.messages(logging.WARNING) == [
            f"Event {event.event.value} dropped: it has no id (subagent run {event.subagent_run_id!r}, {size} bytes)"
        ]

        await trigger.send_message(ctx, TextMessageStartedEvent(message_id="m-after"))
        assert wire.since(mark).types == ["TEXT_MESSAGE_START"]

    @pytest.mark.parametrize(
        "event",
        [
            RunContentEvent(content="", message_id="m1"),
            RunContentEvent(content=None, message_id="m1"),
            RunContentEvent(content=""),
            ReasoningContentDeltaEvent(delta="", reasoning_id="rs1"),
            ReasoningStepEvent(delta=""),
            ToolCallStartedEvent(tool=None),
            ToolCallCompletedEvent(tool=None, content="orphan result"),
            ToolCallErrorEvent(tool=None, error_message="orphan error"),
        ],
        ids=lambda event: event.event,
    )
    async def test_an_empty_delta_or_toolless_event_carries_nothing(
        self, ctx: ModuleContext, wire: Wire, event: BaseAgentRunEvent
    ) -> None:
        """A 1.x client rejects an empty ``delta``; nothing is emitted for it, not even a start."""
        trigger, mark = await _open(ctx, wire)

        await trigger.send_message(ctx, event)

        assert wire.since(mark).frames == []

    async def test_a_tool_call_without_a_name_opens_nothing(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger, mark = await _open(ctx, wire)

        await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_args={"q": 1})))

        assert wire.since(mark).frames == []
        assert ctx.agui_run.state["tools"] == {}

    @pytest.mark.parametrize(
        "closing",
        [
            ToolCallCompletedEvent(tool=ToolInfo(tool_call_id="c1", result="ok")),
            ToolCallErrorEvent(tool=ToolInfo(tool_call_id="c1"), error_message="boom"),
        ],
        ids=["completed", "error"],
    )
    async def test_a_call_whose_start_was_dropped_is_never_closed(
        self, ctx: ModuleContext, wire: Wire, closing: BaseAgentRunEvent
    ) -> None:
        """``tool_name`` is optional on ``ToolInfo``: the mixin drops such a start, so it must not close it either.

        ``a 1.x client fails the run on a continuation or close of a message it never saw opened``.
        """
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_args={"q": 1})))

        await trigger.send_message(ctx, closing)

        Front().replay(wire)


@pytest.mark.contract
class TestToolCalls:
    """``TOOL_CALL_START`` / ``ARGS`` / ``END`` / ``RESULT`` and the ``tools.<id>`` state entry."""

    async def test_start_sends_the_whole_args_json_then_the_state_entry(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger, mark = await _open(ctx, wire)
        args = {"query": "prix café", "limit": BIG, "filters": {"tags": ["a", None], "ratio": 0.1}}
        before = time.time_ns() // 1_000_000

        await trigger.send_message(
            ctx,
            ToolCallStartedEvent(
                tool=ToolInfo(
                    tool_call_id="call/1~a",
                    tool_name="rag__search",
                    tool_args=args,
                    tool_display_name="Document search",
                    function_display_name="Search documents",
                ),
                subagent_run_id="s1",
                metadata={"name": "ArchetypeAda"},
                model=ModelInfo(name="claude-sonnet-4.5", requested_name="claude-opus-4-5"),
            ),
        )

        after = time.time_ns() // 1_000_000
        start, sent_args, delta = copy.deepcopy(wire.since(mark).events)
        assert start == {
            "type": "TOOL_CALL_START",
            "toolCallId": "call/1~a",
            "toolCallName": "rag__search",
            "subagentRunId": "s1",
            "metadata": {
                "digitalkin": {"name": "ArchetypeAda"},
                "model": "claude-sonnet-4.5",
                "requestedModel": "claude-opus-4-5",
                "toolDisplayName": "Document search",
                "functionDisplayName": "Search documents",
            },
        }
        # the args travel as one JSON string: an int above 2**53 survives the Struct, a float does not get it
        assert json.loads(sent_args.pop("delta")) == args
        assert sent_args == {
            "type": "TOOL_CALL_ARGS",
            "toolCallId": "call/1~a",
            "subagentRunId": "s1",
            "metadata": {"digitalkin": {"name": "ArchetypeAda"}},
        }
        (operation,) = delta["delta"]
        started_at = operation["value"].pop("startedAt")
        assert operation == {
            "op": "add",
            "path": "/tools/call~11~0a",
            "value": {
                "name": "rag__search",
                "toolDisplayName": "Document search",
                "functionDisplayName": "Search documents",
                "status": "running",
                "subagentRunId": "s1",
                "error": None,
            },
        }
        assert before <= started_at <= after
        assert type(ctx.agui_run.state["tools"]["call/1~a"]["startedAt"]) is int

    @pytest.mark.parametrize(
        ("labels", "metadata", "state"),
        [
            (
                {"tool_display_name": "Ask form"},
                {"toolDisplayName": "Ask form"},
                {"toolDisplayName": "Ask form", "functionDisplayName": None},
            ),
            (
                {"function_display_name": "Create"},
                {"functionDisplayName": "Create"},
                {"toolDisplayName": None, "functionDisplayName": "Create"},
            ),
            ({}, None, {"toolDisplayName": None, "functionDisplayName": None}),
        ],
        ids=["tool-label-only", "function-label-only", "no-label"],
    )
    async def test_an_absent_label_is_not_sent_and_null_in_state(
        self,
        ctx: ModuleContext,
        wire: Wire,
        labels: dict[str, str],
        metadata: dict[str, str] | None,
        state: dict[str, str | None],
    ) -> None:
        trigger, mark = await _open(ctx, wire)

        await trigger.send_message(
            ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_name="ask_form", **labels))
        )

        start = wire.since(mark).events[0]
        expected = {"type": "TOOL_CALL_START", "toolCallId": "c1", "toolCallName": "ask_form"}
        assert start == (expected if metadata is None else {**expected, "metadata": metadata})
        entry = wire.deltas()[-1][0]["value"]
        assert {key: entry[key] for key in state} == state
        assert entry["subagentRunId"] is None

    @pytest.mark.parametrize(
        ("tool_args", "expected"),
        [
            ('{"q": "raw, already JSON"}', ['{"q": "raw, already JSON"}']),
            ("not json at all", ["not json at all"]),
            ({}, []),
            ("", []),
            (None, []),
        ],
        ids=["json-string", "plain-string", "empty-dict", "empty-string", "none"],
    )
    async def test_string_args_pass_verbatim_and_empty_args_send_no_frame(
        self, ctx: ModuleContext, wire: Wire, tool_args: Any, expected: list[str]
    ) -> None:
        trigger, _ = await _open(ctx, wire)

        await trigger.send_message(
            ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_name="t", tool_args=tool_args))
        )

        assert [event["delta"] for event in wire.of("TOOL_CALL_ARGS")] == expected
        assert ctx.agui_run.state["tools"]["c1"]["status"] == "running"

    @pytest.mark.parametrize(
        ("result", "content", "expected"),
        [
            ('{"hits": 3}', "ignored event content", '{"hits": 3}'),
            (None, "from the event", "from the event"),
            ("", "from the event", "from the event"),
            (None, None, None),
            ("", "", None),
        ],
        ids=["tool-result-wins", "event-content", "empty-result-falls-back", "no-result", "both-empty"],
    )
    async def test_completion_ends_the_call_then_sends_its_result_if_any(
        self, ctx: ModuleContext, wire: Wire, result: str | None, content: str | None, expected: str | None
    ) -> None:
        """No result is the human-in-the-loop shape: ``START`` / ``ARGS`` / ``END`` only."""
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(
            ctx,
            ToolCallStartedEvent(tool=ToolInfo(tool_call_id="other", tool_name="t"), subagent_run_id=None),
        )
        await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_name="t")))
        mark = len(wire.frames)

        await trigger.send_message(
            ctx,
            ToolCallCompletedEvent(
                tool=ToolInfo(tool_call_id="c1", tool_name="t", result=result), content=content, metadata={"k": "v"}
            ),
        )

        authored = {"metadata": {"digitalkin": {"k": "v"}}}
        closing = [{"type": "TOOL_CALL_END", "toolCallId": "c1", **authored}]
        if expected is not None:
            closing.append({
                "type": "TOOL_CALL_RESULT",
                "messageId": "<uuid4>",
                "toolCallId": "c1",
                "content": expected,
                "role": "tool",
                **authored,
            })
        closing.append({
            "type": "STATE_DELTA",
            "delta": [{"op": "replace", "path": "/tools/c1/status", "value": "completed"}],
        })
        assert wire.since(mark).scrubbed() == closing
        assert ctx.agui_run.state["tools"]["other"]["status"] == "running"
        assert ctx.agui_run.state["tools"]["c1"]["error"] is None

    @pytest.mark.parametrize(
        ("error_message", "content", "state_error"),
        [
            ("[TOOL_TIMEOUT] took too long", {"error": "[TOOL_TIMEOUT] took too long"}, "[TOOL_TIMEOUT] took too long"),
            (None, {"error": "Tool call failed"}, "Tool call failed"),
            ("", {"error": "Tool call failed"}, "Tool call failed"),
            ("{bad", {"error": "{bad"}, "{bad"),
            ('{"detail": "no error key"}', {"error": '{"detail": "no error key"}'}, '{"detail": "no error key"}'),
            ('["error", "in a list"]', {"error": '["error", "in a list"]'}, '["error", "in a list"]'),
            (
                '{"error": "[X] boom", "metadata": {"module_id": "m", "success": false, "duration_ms": 1.5}}',
                {"error": "[X] boom", "metadata": {"module_id": "m", "success": False, "duration_ms": 1.5}},
                "[X] boom",
            ),
        ],
        ids=["plain", "none", "empty", "brace-not-json", "json-without-error", "json-list", "module-tool-json"],
    )
    async def test_failure_is_one_error_object_in_the_result_and_in_state(
        self, ctx: ModuleContext, wire: Wire, error_message: str | None, content: dict[str, Any], state_error: str
    ) -> None:
        """``TOOL_CALL_RESULT`` has no error flag: ``content`` is ``{"error": ...}`` once, never JSON in JSON."""
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(
            ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_name="t"), subagent_run_id="s1")
        )
        mark = len(wire.frames)

        await trigger.send_message(
            ctx,
            ToolCallErrorEvent(
                tool=ToolInfo(tool_call_id="c1", tool_name="t"), error_message=error_message, subagent_run_id="s1"
            ),
        )

        end, result, delta = wire.since(mark).scrubbed()
        assert end == {"type": "TOOL_CALL_END", "toolCallId": "c1", "subagentRunId": "s1"}
        assert json.loads(result.pop("content")) == content
        assert result == {
            "type": "TOOL_CALL_RESULT",
            "messageId": "<uuid4>",
            "toolCallId": "c1",
            "role": "tool",
            "subagentRunId": "s1",
        }
        assert delta["delta"] == [
            {"op": "replace", "path": "/tools/c1/status", "value": "failed"},
            {"op": "replace", "path": "/tools/c1/error", "value": state_error},
        ]
        assert ctx.agui_run.open is True

    @pytest.mark.parametrize(
        "closing",
        [
            ToolCallCompletedEvent(tool=ToolInfo(tool_call_id="unknown", tool_name="t", result="ok")),
            ToolCallErrorEvent(tool=ToolInfo(tool_call_id="unknown", tool_name="t"), error_message="boom"),
        ],
        ids=["completed", "error"],
    )
    async def test_closing_a_call_the_state_never_saw_patches_nothing(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any, closing: BaseAgentRunEvent
    ) -> None:
        """A patch on ``/tools/<unknown>`` would be a ``replace`` of a missing member: the front fails on it.

        So does the close itself: ``a 1.x client fails the run on a continuation or close of a message it never
        saw opened``. The run never opened the call, so nothing is sent and the drop is logged.
        """
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="known", tool_name="t")))
        mark = len(wire.frames)

        await trigger.send_message(ctx, closing)

        assert wire.since(mark).frames == []
        assert set(ctx.agui_run.state["tools"]) == {"known"}
        assert ctx.agui_run.state["tools"]["known"]["status"] == "running"
        (dropped,) = sdk_log.messages(logging.WARNING)
        assert "tool call unknown dropped: AG-UI run r1 never opened that call" in dropped
        Front().replay(wire)

    async def test_two_results_never_share_a_message_id(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger, _ = await _open(ctx, wire)
        for call in ("c1", "c2"):
            await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id=call, tool_name="t")))
            await trigger.send_message(
                ctx, ToolCallCompletedEvent(tool=ToolInfo(tool_call_id=call, tool_name="t", result="ok"))
            )

        first, second = (event["messageId"] for event in wire.of("TOOL_CALL_RESULT"))
        assert first != second
        Front().replay(wire)


@pytest.mark.contract
class TestSubagentState:
    """``subagents.<id>`` follows the delegation: running, then completed, suspended or failed."""

    @pytest.mark.parametrize(
        ("closing", "patch"),
        [
            (
                SubagentFinishedEvent(subagent_run_id="s/2", result="done"),
                [{"op": "replace", "path": "/subagents/s~12/status", "value": "completed"}],
            ),
            (
                SubagentFinishedEvent(subagent_run_id="s/2", outcome="suspended"),
                [{"op": "replace", "path": "/subagents/s~12/status", "value": "suspended"}],
            ),
            (
                SubagentErrorEvent(
                    subagent_run_id="s/2", message="[MODEL_TIMEOUT] slow", code=RunErrorCode.MODEL_TIMEOUT
                ),
                [
                    {"op": "replace", "path": "/subagents/s~12/status", "value": "failed"},
                    {"op": "replace", "path": "/subagents/s~12/error", "value": "[MODEL_TIMEOUT] slow"},
                ],
            ),
        ],
        ids=["completed", "suspended", "failed"],
    )
    async def test_only_the_closing_subagent_changes(
        self, ctx: ModuleContext, wire: Wire, closing: BaseAgentRunEvent, patch: list[dict[str, Any]]
    ) -> None:
        trigger, _ = await _open(ctx, wire)
        before = time.time_ns() // 1_000_000
        for run_id, name in (("s1", "reader"), ("s/2", "writer"), ("s3", "critic")):
            await trigger.send_message(ctx, SubagentStartedEvent(name=name, subagent_run_id=run_id))
        mark = len(wire.frames)
        opened = copy.deepcopy(wire.deltas()[-2])
        started_at = opened[0]["value"].pop("startedAt")
        assert opened == [
            {"op": "add", "path": "/subagents/s~12", "value": {"name": "writer", "status": "running", "error": None}}
        ]
        assert before <= started_at <= time.time_ns() // 1_000_000

        await trigger.send_message(ctx, closing)

        assert wire.since(mark).deltas() == [patch]
        statuses = {run_id: entry["status"] for run_id, entry in ctx.agui_run.state["subagents"].items()}
        assert statuses == {"s1": "running", "s/2": patch[0]["value"], "s3": "running"}
        front = Front().replay(wire)
        assert front.state == ctx.agui_run.state

    @pytest.mark.parametrize(
        "closing",
        [
            SubagentFinishedEvent(subagent_run_id="never-started"),
            SubagentErrorEvent(subagent_run_id="never-started", message="x"),
        ],
        ids=["finished", "error"],
    )
    async def test_closing_an_unknown_subagent_patches_nothing(
        self, ctx: ModuleContext, wire: Wire, closing: BaseAgentRunEvent
    ) -> None:
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(ctx, SubagentStartedEvent(name="reader", subagent_run_id="s1"))
        mark = len(wire.frames)

        await trigger.send_message(ctx, closing)

        assert wire.since(mark).deltas() == []
        assert set(ctx.agui_run.state["subagents"]) == {"s1"}


@pytest.mark.lifecycle
class TestRunEndings:
    """How a run closes: completed, failed with its code and hint, or cancelled; once."""

    async def test_completion_patches_the_status_then_finishes(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger, mark = await _open(ctx, wire)

        await trigger.send_message(ctx, RunCompletedEvent(run_id="r1", metadata={"name": "ArchetypeAda"}))

        assert wire.since(mark).events == [
            {"type": "STATE_DELTA", "delta": [{"op": "replace", "path": "/run/status", "value": "completed"}]},
            {
                "type": "RUN_FINISHED",
                "threadId": "t1",
                "runId": "r1",
                "metadata": {"digitalkin": {"name": "ArchetypeAda"}},
            },
        ]
        assert ctx.agui_run.open is False
        assert AgUiRunState._open == {}

    @pytest.mark.parametrize(
        ("code", "hint"),
        [pytest.param(code, hint, id=code) for code, hint in Docs.retryable().items() if code != "RUN_CANCELLED"],
    )
    @pytest.mark.parametrize("with_run", [True, False], ids=["run-open", "no-run-state"])
    async def test_run_error_carries_the_documented_code_and_retry_hint(
        self, ctx: ModuleContext, wire: Wire, code: str, hint: bool | None, *, with_run: bool
    ) -> None:
        """The hint is ``docs/gateway_protocol.md``'s column: in ``metadata``, absent when the SDK cannot tell."""
        trigger, mark = await _open(ctx, wire) if with_run else (_Trigger(), 0)

        await trigger.send_message(
            ctx, RunErrorEvent(error_type=RunErrorCode(code), content=f"[{code}] detail", metadata={"k": "v"})
        )

        metadata: dict[str, Any] = {"digitalkin": {"k": "v"}}
        if hint is not None:
            metadata["retryable"] = hint
        error = {"type": "RUN_ERROR", "message": f"[{code}] detail", "code": code, "metadata": metadata}
        patch = [
            {"op": "replace", "path": "/run/status", "value": "failed"},
            {"op": "replace", "path": "/run/error", "value": f"[{code}] detail"},
        ]
        assert wire.since(mark).events == ([{"type": "STATE_DELTA", "delta": patch}, error] if with_run else [error])

    @pytest.mark.parametrize("content", [None, ""])
    async def test_run_error_without_text_and_without_hint_has_no_metadata(
        self, ctx: ModuleContext, wire: Wire, content: str | None
    ) -> None:
        trigger, _ = await _open(ctx, wire)

        await trigger.send_message(ctx, RunErrorEvent(content=content))

        assert wire.events[-1] == {"type": "RUN_ERROR", "message": "Agent run failed", "code": "UNKNOWN"}
        assert ctx.agui_run.state["run"] == {"status": "failed", "error": "Agent run failed", "heartbeatAt": None}

    async def test_run_error_closes_nothing_the_run_left_open(self, ctx: ModuleContext, wire: Wire) -> None:
        """Per AG-UI 1.0 the front treats every open message, tool call and subagent as abandoned."""
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(ctx, SubagentStartedEvent(name="writer", subagent_run_id="s1"))
        await trigger.send_message(ctx, TextMessageStartedEvent(message_id="m1", subagent_run_id="s1"))
        await trigger.send_message(ctx, ReasoningStartedEvent(reasoning_id="rs1"))
        await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_name="t")))
        mark = len(wire.frames)

        await trigger.send_message(ctx, RunErrorEvent(error_type=RunErrorCode.MODEL_UNAVAILABLE, content="down"))

        assert wire.since(mark).types == ["STATE_DELTA", "RUN_ERROR"]
        assert ctx.agui_run.state["tools"]["c1"]["status"] == "running"
        assert ctx.agui_run.state["subagents"]["s1"]["status"] == "running"
        front = Front().replay(wire)
        assert (front.terminal, front.state) == ("RUN_ERROR", ctx.agui_run.state)

    async def test_agent_side_cancel_ends_as_cancelled_never_as_an_error(self, ctx: ModuleContext, wire: Wire) -> None:
        """Agno's ``run_cancelled_error`` did not fail: open work is closed, then ``RUN_FINISHED`` cancelled."""
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(ctx, TextMessageStartedEvent(message_id="m1"))
        await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_name="t")))
        mark = len(wire.frames)

        await trigger.send_message(
            ctx, RunErrorEvent(error_type=RunErrorCode.RUN_CANCELLED, content="cancelled", metadata={"k": "v"})
        )

        assert wire.since(mark).types == [
            "TEXT_MESSAGE_END",
            "TOOL_CALL_END",
            "TOOL_CALL_RESULT",
            "STATE_DELTA",
            "RUN_FINISHED",
        ]
        assert wire.events[-1] == {
            "type": "RUN_FINISHED",
            "threadId": "t1",
            "runId": "r1",
            "outcome": {"type": "cancelled"},
        }
        assert ctx.agui_run.state["run"] == {"status": "cancelled", "error": None, "heartbeatAt": None}
        assert Front().replay(wire).terminal == "RUN_FINISHED"

    async def test_agent_side_cancel_without_run_state_echoes_the_primed_ids(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        trigger = _Trigger()
        trigger._thread_id, trigger._run_id = CLIENT_THREAD, CLIENT_RUN

        await trigger.send_message(ctx, RunErrorEvent(error_type=RunErrorCode.RUN_CANCELLED, content="cancelled"))

        assert wire.events == [
            {"type": "RUN_FINISHED", "threadId": CLIENT_THREAD, "runId": CLIENT_RUN, "outcome": {"type": "cancelled"}}
        ]

    async def test_agent_side_cancel_with_no_run_and_no_id_invents_none(self, ctx: ModuleContext, wire: Wire) -> None:
        """``No event leaves with an empty or invented id``: no run was started, there is no id to echo."""
        await _Trigger().send_message(ctx, RunErrorEvent(error_type=RunErrorCode.RUN_CANCELLED, content="cancelled"))

        assert wire.of("RUN_FINISHED") == []

    @pytest.mark.parametrize("ending", ["failed", "cancelled"])
    async def test_a_late_completion_never_rewrites_how_the_run_ended(
        self, ctx: ModuleContext, wire: Wire, ending: str
    ) -> None:
        """Whatever a late ``RUN_COMPLETED`` emits, the state keeps the first ending and is not patched again."""
        trigger, _ = await _open(ctx, wire)
        if ending == "failed":
            await trigger.send_message(ctx, RunErrorEvent(error_type=RunErrorCode.MODEL_TIMEOUT, content="slow"))
        else:
            await ctx.agui_run.cancel(ctx, "signal_service_cancel")
        ended = copy.deepcopy(ctx.agui_run.state)
        mark = len(wire.frames)

        await trigger.send_message(ctx, RunCompletedEvent(run_id="r1"))

        assert wire.since(mark).deltas() == []
        assert ctx.agui_run.state == ended
        assert ended["run"]["status"] == ending

    @pytest.mark.parametrize(
        "late",
        [
            RunErrorEvent(error_type=RunErrorCode.MODEL_TIMEOUT, content="late failure"),
            RunErrorEvent(error_type=RunErrorCode.RUN_CANCELLED, content="late cancel"),
        ],
        ids=["late-error", "late-cancel"],
    )
    async def test_a_completed_run_takes_no_second_ending(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any, late: RunErrorEvent
    ) -> None:
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(ctx, RunCompletedEvent(run_id="r1"))
        mark = len(wire.frames)

        await trigger.send_message(ctx, late)

        assert wire.since(mark).frames == []
        assert ctx.agui_run.state["run"] == {"status": "completed", "error": None, "heartbeatAt": None}
        assert [m for m in sdk_log.messages() if "already closed (completed" in m]
        assert [m for m in sdk_log.messages() if late.content in m] == []

    @pytest.mark.parametrize("ending", ["failed", "cancelled"])
    async def test_a_failed_or_cancelled_run_takes_no_run_finished(
        self, ctx: ModuleContext, wire: Wire, ending: str
    ) -> None:
        """``fail`` and ``cancel`` close the run once; a 1.x client rejects any event after a terminal one."""
        trigger, _ = await _open(ctx, wire)
        if ending == "failed":
            await trigger.send_message(ctx, RunErrorEvent(error_type=RunErrorCode.MODEL_TIMEOUT, content="slow"))
        else:
            await ctx.agui_run.cancel(ctx, "signal_service_cancel")
        mark = len(wire.frames)

        await trigger.send_message(ctx, RunCompletedEvent(run_id="r1"))

        assert wire.since(mark).frames == []
        Front().replay(wire)

    @pytest.mark.parametrize(
        "event",
        [
            RunStartedEvent(run_id="r1", thread_id="t1", subagent_run_id="member-1"),
            RunCompletedEvent(run_id="r1", subagent_run_id="member-1"),
            RunErrorEvent(content="x", subagent_run_id="member-1"),
        ],
        ids=lambda event: event.event,
    )
    async def test_run_level_events_never_carry_an_attribution(
        self, ctx: ModuleContext, wire: Wire, event: BaseAgentRunEvent
    ) -> None:
        """``Run-level events never carry it``; ``RUN_ERROR`` is a closed object in AG-UI 1.0."""
        trigger = _Trigger()
        trigger._thread_id, trigger._run_id = "t1", "r1"

        await trigger.send_message(ctx, event)

        assert [key for key in wire.events[0] if "ubagent" in key] == []

    async def test_a_resumed_run_starts_from_a_fresh_snapshot(self, ctx: ModuleContext, wire: Wire) -> None:
        """The resume after a pause is a new run: ``RUN_STARTED`` + a snapshot holding nothing of the last one."""
        trigger, _ = await _open(ctx, wire)
        await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_name="ask_form")))
        await trigger.send_message(ctx, SubagentStartedEvent(name="writer", subagent_run_id="s1"))
        first = ctx.agui_run
        mark = len(wire.frames)

        await trigger.send_message(ctx, RunStartedEvent(run_id="r2", thread_id="t1"))

        started, snapshot = wire.since(mark).events
        assert started["type"] == "RUN_STARTED"
        assert snapshot == {
            "type": "STATE_SNAPSHOT",
            "snapshot": {
                "run": {"status": "running", "error": None, "heartbeatAt": None},
                "tools": {},
                "subagents": {},
                "interrupts": [],
            },
        }
        assert ctx.agui_run is not first
        assert first.open is False
        assert AgUiRunState._open == {"task-1": ctx.agui_run}
        assert set(first.state["tools"]) == {"c1"}


@pytest.mark.security
class TestDropLogsCarryNoContent:
    """A dropped event is logged by its ids and its size: its text, arguments and results are personal data."""

    @pytest.mark.parametrize(
        ("before", "event"),
        [
            ("open", RunContentEvent(content="PRIVATE-TEXT", message_id="")),
            ("open", ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_args={"q": "PRIVATE-TEXT"}))),
            (
                "open",
                ToolCallCompletedEvent(tool=ToolInfo(tool_call_id="unknown", tool_name="t", result="PRIVATE-TEXT")),
            ),
            (
                "open",
                ToolCallErrorEvent(tool=ToolInfo(tool_call_id="unknown", tool_name="t"), error_message="PRIVATE-TEXT"),
            ),
            ("failed", RunCompletedEvent(run_id="r1", final_content="PRIVATE-TEXT")),
            ("nothing", RunCompletedEvent(final_content="PRIVATE-TEXT")),
            ("nothing", RunErrorEvent(error_type=RunErrorCode.RUN_CANCELLED, content="PRIVATE-TEXT")),
        ],
        ids=[
            "without-id",
            "without-tool-name",
            "completed-never-opened",
            "error-never-opened",
            "finished-after-failure",
            "finished-without-ids",
            "cancelled-without-ids",
        ],
    )
    async def test_the_log_names_the_dropped_event_and_its_size_never_its_content(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any, before: str, event: BaseAgentRunEvent
    ) -> None:
        trigger = _Trigger()
        if before != "nothing":
            trigger, _ = await _open(ctx, wire)
        if before == "failed":
            await trigger.send_message(ctx, RunErrorEvent(error_type=RunErrorCode.MODEL_TIMEOUT, content="slow"))
        mark = len(wire.frames)

        await trigger.send_message(ctx, event)

        assert wire.since(mark).frames == []
        logged = sdk_log.messages()
        assert [m for m in logged if f"{len(event.model_dump_json(exclude_none=True))} bytes" in m]
        assert [m for m in logged if "PRIVATE-TEXT" in m] == []
