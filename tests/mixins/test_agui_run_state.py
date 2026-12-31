"""``AgUiRunState``: the SDK-owned pipeline state, its patches, its endings and its token usage.

The front only renders this state: ``STATE_SNAPSHOT`` after ``RUN_STARTED``, then one ``STATE_DELTA``
(RFC 6902 ``add``/``replace``) per change. ``Front`` applies those patches with its own JSON Pointer
code, so "the front ends up with the SDK's state" is checked against an independent implementation.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import TYPE_CHECKING, Any

import pytest
from ag_ui.core.events import TokenUsage
from hypothesis import given, settings
from hypothesis import strategies as st

from digitalkin.mixins.agui_mixin import AgUiMixin, AgUiRunState
from digitalkin.models.events import (
    ReasoningCompletedEvent,
    ReasoningStartedEvent,
    RunCompletedEvent,
    RunErrorCode,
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
from tests.mixins.agui_harness import Contexts, Front, FrontError, Wire

if TYPE_CHECKING:
    from digitalkin.models.module.module_context import ModuleContext

pytestmark = [pytest.mark.comp_mixins]

INITIAL = {
    "run": {"status": "running", "error": None, "heartbeatAt": None},
    "tools": {},
    "subagents": {},
}


class _Trigger(AgUiMixin):
    """A trigger as a module writes it."""


class _Usage:
    """Token counts as the LiteLLM cost callback reports them."""

    @staticmethod
    def of(model: str, input_tokens: int, output_tokens: int, provider: str | None = None) -> TokenUsage:
        return TokenUsage(
            provider=provider,
            model=model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            total_tokens=input_tokens + output_tokens,
        )


async def _started(ctx: ModuleContext) -> _Trigger:
    trigger = _Trigger()
    await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
    return trigger


@pytest.mark.contract
class TestStatePatches:
    """``snapshot`` replaces the front's state, ``update`` sends the patch that reproduces the change."""

    async def test_the_snapshot_is_the_documented_empty_pipeline(self, ctx: ModuleContext, wire: Wire) -> None:
        run = AgUiRunState()

        await run.snapshot(ctx)

        assert wire.events == [{"type": "STATE_SNAPSHOT", "snapshot": INITIAL}]

    async def test_add_then_replace_with_escaped_ids_in_one_delta(self, ctx: ModuleContext, wire: Wire) -> None:
        """``~`` is escaped before ``/``: the other order turns ``a/b`` into ``a~01b``."""
        run = AgUiRunState()

        await run.update(
            ctx,
            (("tools", "a/b~c"), {"status": "running", "error": None}),
            (("tools", "a/b~c", "status"), "failed"),
            (("tools", "~1"), {"status": "running"}),
            (("run", "error"), None),
        )

        assert wire.events == [
            {
                "type": "STATE_DELTA",
                "delta": [
                    {"op": "add", "path": "/tools/a~1b~0c", "value": {"status": "running", "error": None}},
                    {"op": "replace", "path": "/tools/a~1b~0c/status", "value": "failed"},
                    {"op": "add", "path": "/tools/~01", "value": {"status": "running"}},
                    {"op": "replace", "path": "/run/error", "value": None},
                ],
            }
        ]
        assert run.state["tools"] == {"a/b~c": {"status": "failed", "error": None}, "~1": {"status": "running"}}

    async def test_the_state_does_not_alias_the_value_it_was_given(self, ctx: ModuleContext, wire: Wire) -> None:
        run = AgUiRunState()
        entry = {"status": "running"}
        listed = {"s1": {"status": "running"}}

        await run.update(ctx, (("tools", "c1"), entry), (("subagents",), listed))
        entry["status"] = "mutated by the caller"
        listed["s2"] = {"status": "running"}

        assert run.state["tools"]["c1"] == {"status": "running"}
        assert run.state["subagents"] == {"s1": {"status": "running"}}

    async def test_a_later_snapshot_carries_everything_patched_so_far(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger = await _started(ctx)
        await trigger.send_message(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c1", tool_name="t")))
        await trigger.send_message(ctx, SubagentStartedEvent(name="writer", subagent_run_id="s1"))
        await trigger.send_message(
            ctx, ToolCallErrorEvent(tool=ToolInfo(tool_call_id="c1", tool_name="t"), error_message="boom")
        )
        patched = Front().replay(wire).state

        await ctx.agui_run.snapshot(ctx)

        assert wire.events[-1]["snapshot"] == patched == ctx.agui_run.state
        assert patched["tools"]["c1"]["status"] == "failed"

    async def test_the_front_refuses_a_patch_the_state_does_not_back(self, ctx: ModuleContext, wire: Wire) -> None:
        """Guards the oracle itself: a ``replace`` of a missing member must not replay silently."""
        await _started(ctx)
        await ctx.agui_run.update(ctx, (("tools", "c1"), {"status": "running"}))
        wire.frames[-1]["event"]["delta"][0]["op"] = "replace"

        with pytest.raises(FrontError, match="replace of a missing member"):
            Front().replay(wire)


@pytest.mark.property
class TestStatePatchProperty:
    """Whatever ids and values go through ``update``, the front's patched copy equals the SDK's state."""

    IDS = st.text(alphabet=st.sampled_from("ab/~01 é."), max_size=4)
    VALUES = st.one_of(
        st.none(),
        st.text(max_size=5),
        st.integers(min_value=-(2**53), max_value=2**53),
        st.dictionaries(
            st.sampled_from(["status", "error", "name"]), st.one_of(st.none(), st.text(max_size=3)), max_size=3
        ),
    )

    @given(
        steps=st.lists(
            st.lists(st.tuples(st.sampled_from(["tools", "subagents"]), IDS, VALUES), min_size=1, max_size=4),
            min_size=1,
            max_size=6,
        )
    )
    @settings(max_examples=150, deadline=None, database=None)
    def test_replayed_patches_reproduce_the_state(self, steps: list[list[tuple[str, str, Any]]]) -> None:
        wire = Wire()
        ctx = Contexts.build(wire)

        async def scenario() -> AgUiRunState:
            run = (await _started(ctx), ctx.agui_run)[1]
            for step in steps:
                known = {(section, key) for section in ("tools", "subagents") for key in run.state[section]}
                await run.update(ctx, *(((section, key), value) for section, key, value in step))
                operations = wire.deltas()[-1]
                assert len(operations) == len(step)
                for (section, key, _), operation in zip(step, operations, strict=True):
                    assert operation["op"] == ("replace" if (section, key) in known else "add")
                    known.add((section, key))
            return run

        run = asyncio.run(scenario())

        assert len(wire.deltas()) == len(steps)
        assert Front().replay(wire).state == run.state


@pytest.mark.lifecycle
class TestFail:
    """``fail`` closes the run once: the state says failed, then ``RUN_ERROR``; nothing else is closed."""

    async def test_patch_then_run_error_with_merged_metadata_and_usage(self, ctx: ModuleContext, wire: Wire) -> None:
        run = AgUiRunState("t1", "r1", "task-1")
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 3, 2), time.time())

        await run.fail(ctx, "rate limited", RunErrorCode.MODEL_RATE_LIMITED, metadata={"digitalkin": {"k": 1}})

        assert wire.events == [
            {
                "type": "STATE_DELTA",
                "delta": [
                    {"op": "replace", "path": "/run/status", "value": "failed"},
                    {"op": "replace", "path": "/run/error", "value": "rate limited"},
                ],
            },
            {
                "type": "RUN_ERROR",
                "message": "rate limited",
                "code": "MODEL_RATE_LIMITED",
                "metadata": {"digitalkin": {"k": 1}, "retryable": True},
                "usage": [{"model": "claude", "inputTokens": 3, "outputTokens": 2, "totalTokens": 5}],
            },
        ]
        assert (run.open, AgUiRunState._open) == (False, {})

    async def test_a_false_hint_is_sent_as_false_not_dropped(self, ctx: ModuleContext, wire: Wire) -> None:
        await AgUiRunState().fail(ctx, "refused", RunErrorCode.MODEL_CONTENT_FILTERED)

        assert wire.events[-1] == {
            "type": "RUN_ERROR",
            "message": "refused",
            "code": "MODEL_CONTENT_FILTERED",
            "metadata": {"retryable": False},
        }

    async def test_only_the_first_ending_is_sent_and_later_ones_are_logged(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any
    ) -> None:
        run = AgUiRunState("t1", "r1")
        await run.fail(ctx, "first", RunErrorCode.MODEL_TIMEOUT)
        mark = len(wire.frames)

        await run.fail(ctx, "late", RunErrorCode.MODULE_FAILED)
        await run.cancel(ctx, "signal_service_cancel")

        assert wire.since(mark).frames == []
        assert [(event["message"], event["code"]) for event in wire.of("RUN_ERROR")] == [("first", "MODEL_TIMEOUT")]
        assert run.state["run"] == {"status": "failed", "error": "first", "heartbeatAt": None}
        dropped = [message for message in sdk_log.messages(logging.INFO) if "already closed (failed)" in message]
        assert dropped == [
            "AG-UI run already closed (failed); dropping RUN_ERROR code=MODULE_FAILED message=late",
            "AG-UI run already closed (failed); dropping the cancel (signal_service_cancel)",
        ]

    async def test_a_wire_outage_still_leaves_the_run_closed_and_unregistered(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        run = AgUiRunState("t1", "r1", "task-1")
        wire.fail_on = "agui_state_delta"

        with pytest.raises(ConnectionError):
            await run.fail(ctx, "boom", RunErrorCode.MODULE_FAILED)

        wire.fail_on = None
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 1, 1), time.time())
        await run.fail(ctx, "again", RunErrorCode.MODULE_FAILED)
        assert (run.open, run.usage, AgUiRunState._open, wire.frames) == (False, [], {}, [])


@pytest.mark.lifecycle
class TestCancel:
    """A user stop closes what the run left open, then ``RUN_FINISHED`` with the ``cancelled`` outcome."""

    async def test_everything_still_open_is_closed_in_order_and_nothing_else(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        trigger = await _started(ctx)
        send = trigger.send_message
        await send(ctx, SubagentStartedEvent(name="done", subagent_run_id="s-done"))
        await send(ctx, SubagentFinishedEvent(subagent_run_id="s-done", result="ok"))
        await send(ctx, SubagentStartedEvent(name="lead", subagent_run_id="s1"))
        await send(ctx, SubagentStartedEvent(name="broken", subagent_run_id="s-broken"))
        await send(ctx, SubagentErrorEvent(subagent_run_id="s-broken", message="its own failure"))
        await send(ctx, SubagentStartedEvent(name="writer", subagent_run_id="s2", parent_subagent_run_id="s1"))
        await send(ctx, TextMessageStartedEvent(message_id="m-closed"))
        await send(ctx, TextMessageCompletedEvent(message_id="m-closed"))
        await send(ctx, TextMessageStartedEvent(message_id="m1", subagent_run_id="s2"))
        await send(ctx, ReasoningStartedEvent(reasoning_id="rs-closed", subagent_run_id="s1"))
        await send(ctx, ReasoningCompletedEvent(reasoning_id="rs-closed", subagent_run_id="s1"))
        await send(ctx, ReasoningStartedEvent(reasoning_id="rs1"))
        await send(ctx, TextMessageStartedEvent(message_id="m3", subagent_run_id="s1"))
        await send(ctx, ReasoningStartedEvent(reasoning_id="rs2", subagent_run_id="s2"))
        await send(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c-done", tool_name="t")))
        await send(ctx, ToolCallCompletedEvent(tool=ToolInfo(tool_call_id="c-done", tool_name="t", result="ok")))
        await send(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c/1", tool_name="t"), subagent_run_id="s2"))
        await send(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c-failed", tool_name="t")))
        await send(ctx, ToolCallErrorEvent(tool=ToolInfo(tool_call_id="c-failed", tool_name="t"), error_message="x"))
        await send(ctx, ToolCallStartedEvent(tool=ToolInfo(tool_call_id="c3", tool_name="t")))
        mark = len(wire.frames)

        await ctx.agui_run.cancel(ctx, "signal_service_cancel")

        cancelled = {"content": '{"error": "run cancelled"}', "role": "tool", "messageId": "<uuid4>"}
        assert wire.since(mark).scrubbed() == [
            {"type": "TEXT_MESSAGE_END", "messageId": "m1", "subagentRunId": "s2"},
            {"type": "REASONING_MESSAGE_END", "messageId": "rs1"},
            {"type": "REASONING_END", "messageId": "rs1"},
            {"type": "TEXT_MESSAGE_END", "messageId": "m3", "subagentRunId": "s1"},
            {"type": "REASONING_MESSAGE_END", "messageId": "rs2", "subagentRunId": "s2"},
            {"type": "REASONING_END", "messageId": "rs2", "subagentRunId": "s2"},
            {"type": "TOOL_CALL_END", "toolCallId": "c/1", "subagentRunId": "s2"},
            {"type": "TOOL_CALL_RESULT", "toolCallId": "c/1", "subagentRunId": "s2", **cancelled},
            {"type": "TOOL_CALL_END", "toolCallId": "c3"},
            {"type": "TOOL_CALL_RESULT", "toolCallId": "c3", **cancelled},
            {"type": "SUBAGENT_ERROR", "subagentRunId": "s2", "message": "run cancelled", "code": "RUN_CANCELLED"},
            {"type": "SUBAGENT_ERROR", "subagentRunId": "s1", "message": "run cancelled", "code": "RUN_CANCELLED"},
            {
                "type": "STATE_DELTA",
                "delta": [
                    {"op": "replace", "path": "/tools/c~11/status", "value": "failed"},
                    {"op": "replace", "path": "/tools/c~11/error", "value": "run cancelled"},
                    {"op": "replace", "path": "/tools/c3/status", "value": "failed"},
                    {"op": "replace", "path": "/tools/c3/error", "value": "run cancelled"},
                    {"op": "replace", "path": "/subagents/s2/status", "value": "failed"},
                    {"op": "replace", "path": "/subagents/s2/error", "value": "run cancelled"},
                    {"op": "replace", "path": "/subagents/s1/status", "value": "failed"},
                    {"op": "replace", "path": "/subagents/s1/error", "value": "run cancelled"},
                    {"op": "replace", "path": "/run/status", "value": "cancelled"},
                ],
            },
            {"type": "RUN_FINISHED", "threadId": "t1", "runId": "r1", "outcome": {"type": "cancelled"}},
        ]
        front = Front().replay(wire)
        assert (front.terminal, front.state) == ("RUN_FINISHED", ctx.agui_run.state)
        state = ctx.agui_run.state
        assert {call: (tool["status"], tool["error"]) for call, tool in state["tools"].items()} == {
            "c-done": ("completed", None),
            "c/1": ("failed", "run cancelled"),
            "c-failed": ("failed", "x"),
            "c3": ("failed", "run cancelled"),
        }
        assert {run: (sub["status"], sub["error"]) for run, sub in state["subagents"].items()} == {
            "s-done": ("completed", None),
            "s1": ("failed", "run cancelled"),
            "s-broken": ("failed", "its own failure"),
            "s2": ("failed", "run cancelled"),
        }
        assert state["run"] == {"status": "cancelled", "error": None, "heartbeatAt": None}
        assert ctx.agui_run.messages == {}
        first, second = (event["messageId"] for event in wire.since(mark).of("TOOL_CALL_RESULT"))
        assert first != second

    async def test_an_idle_run_only_patches_its_status_and_finishes(self, ctx: ModuleContext, wire: Wire) -> None:
        run = AgUiRunState("t1", "r1")

        await run.cancel(ctx, "signal_service_stop")

        assert wire.events == [
            {"type": "STATE_DELTA", "delta": [{"op": "replace", "path": "/run/status", "value": "cancelled"}]},
            {"type": "RUN_FINISHED", "threadId": "t1", "runId": "r1", "outcome": {"type": "cancelled"}},
        ]

    async def test_a_second_cancel_and_a_late_failure_send_nothing(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any
    ) -> None:
        trigger = await _started(ctx)
        await trigger.send_message(ctx, TextMessageStartedEvent(message_id="m1"))
        await ctx.agui_run.cancel(ctx, "signal_service_stop")
        mark = len(wire.frames)

        await ctx.agui_run.cancel(ctx, "shutdown")
        await ctx.agui_run.fail(ctx, "late", RunErrorCode.RUN_INTERRUPTED)

        assert wire.since(mark).frames == []
        assert wire.types.count("TEXT_MESSAGE_END") == wire.types.count("RUN_FINISHED") == 1
        assert ctx.agui_run.state["run"]["status"] == "cancelled"
        assert [message for message in sdk_log.messages(logging.INFO) if "already closed (cancelled)" in message] == [
            "AG-UI run already closed (cancelled); dropping the cancel (shutdown)",
            "AG-UI run already closed (cancelled); dropping RUN_ERROR code=RUN_INTERRUPTED message=late",
        ]

    async def test_work_opened_before_the_run_state_existed_is_not_invented(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        """Only what this run registered is closed: no ``*_END`` for an id the stream never opened."""
        trigger = _Trigger()
        await trigger.send_message(ctx, TextMessageStartedEvent(message_id="before-any-run"))
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
        mark = len(wire.frames)

        await ctx.agui_run.cancel(ctx, "signal_service_cancel")

        assert wire.since(mark).types == ["STATE_DELTA", "RUN_FINISHED"]


@pytest.mark.contract
class TestRunUsage:
    """A run's terminal event carries the token usage of its task's LLM calls made while it was open."""

    async def test_usage_is_summed_per_provider_and_model_for_this_task_only(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        trigger = await _started(ctx)
        now = time.time()
        AgUiRunState.record_usage("task-other", _Usage.of("claude", 999, 999), now)
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 100, 10, "anthropic"), now)
        AgUiRunState.record_usage("task-1", _Usage.of("gemini", 7, 1), now)
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 50, 5, "anthropic"), now)
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 4, 4, "bedrock"), now)

        await trigger.send_message(ctx, RunCompletedEvent(run_id="r1"))
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 1, 1, "anthropic"), time.time())

        assert wire.events[-1]["usage"] == [
            {"provider": "anthropic", "model": "claude", "inputTokens": 150, "outputTokens": 15, "totalTokens": 165},
            {"model": "gemini", "inputTokens": 7, "outputTokens": 1, "totalTokens": 8},
            {"provider": "bedrock", "model": "claude", "inputTokens": 4, "outputTokens": 4, "totalTokens": 8},
        ]
        assert AgUiRunState._open == {}

    @pytest.mark.parametrize("ending", ["fail", "cancel"])
    async def test_a_failed_or_cancelled_run_reports_its_usage_too(
        self, ctx: ModuleContext, wire: Wire, ending: str
    ) -> None:
        run = AgUiRunState("t1", "r1", "task-1")
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 3, 2), time.time())
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 30, 20), time.time())

        if ending == "fail":
            await run.fail(ctx, "x", RunErrorCode.MODEL_TIMEOUT)
        else:
            await run.cancel(ctx, "signal_service_cancel")

        assert wire.events[-1]["usage"] == [
            {"model": "claude", "inputTokens": 33, "outputTokens": 22, "totalTokens": 55}
        ]
        assert AgUiRunState._open == {}

    @pytest.mark.parametrize("task_id", ["task-1", None], ids=["task-without-calls", "run-without-task"])
    async def test_no_reported_call_means_no_usage_field(
        self, ctx: ModuleContext, wire: Wire, task_id: str | None
    ) -> None:
        run = AgUiRunState("t1", "r1", task_id)
        AgUiRunState.record_usage("task-of-someone-else", _Usage.of("claude", 1, 1), time.time())

        await run.cancel(ctx, "signal_service_cancel")

        assert "usage" not in wire.events[-1]
        assert run.usage == []

    def test_two_runs_of_one_mission_count_their_own_task(self) -> None:
        """A HITL resume and a new message can run at once on one mission: each task counts its own calls."""
        resume = AgUiRunState("missions:m", "r1", "task-resume")
        message = AgUiRunState("missions:m", "r2", "task-message")

        AgUiRunState.record_usage("task-message", _Usage.of("claude", 1, 1), time.time())
        AgUiRunState.record_usage("task-resume", _Usage.of("gemini", 2, 2), time.time())
        AgUiRunState.record_usage("task-resume", _Usage.of("gemini", 3, 3), time.time())

        assert [usage.total_tokens for usage in message.close() or []] == [2]
        assert [usage.total_tokens for usage in resume.close() or []] == [10]

    def test_a_replaced_run_closing_late_does_not_unregister_its_successor(self, sdk_log: Any) -> None:
        """Second writer in between: the old run of a task closes after the new one registered."""
        old = AgUiRunState("t1", "r1", "task-1")
        new = AgUiRunState("t1", "r2", "task-1")

        assert old.close() is None
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 5, 5), time.time() - 10)

        assert AgUiRunState._open == {"task-1": new}
        assert AgUiRunState._closed_at == {}
        assert [usage.total_tokens for usage in new.usage] == [10]
        assert old.usage == []
        assert [message for message in sdk_log.messages() if "AGUI-USAGE-LATE" in message] == []

    def test_only_a_call_started_before_the_close_is_reported_late(self, sdk_log: Any) -> None:
        run = AgUiRunState("t1", "r1", "task-late")
        started_before = time.time() - 1
        run.close()
        closed_at = AgUiRunState._closed_at["task-late"]

        AgUiRunState.record_usage("task-late", _Usage.of("summary", 2, 2), closed_at)
        AgUiRunState.record_usage("task-late", _Usage.of("claude", 1, 1), started_before)
        AgUiRunState.record_usage("task-late", _Usage.of("summary", 4, 4), closed_at + 5)
        AgUiRunState.record_usage("task-without-run", _Usage.of("tool", 3, 3), started_before)

        late = [message for message in sdk_log.messages(logging.INFO) if "AGUI-USAGE-LATE" in message]
        assert len(late) == 1
        assert late[0].startswith("[VALIDATE AGUI-USAGE-LATE] usage of claude (2 tokens) reported ")
        assert run.usage == []

    def test_the_memory_of_closed_runs_is_bounded_and_evicts_the_oldest(self, sdk_log: Any) -> None:
        for index in range(1025):
            AgUiRunState("t", "r", f"task-{index}").close()

        assert len(AgUiRunState._closed_at) == 1024
        assert "task-0" not in AgUiRunState._closed_at
        assert next(iter(AgUiRunState._closed_at)) == "task-1"
        assert list(AgUiRunState._closed_at)[-1] == "task-1024"
        AgUiRunState.record_usage("task-0", _Usage.of("claude", 1, 1), 0.0)
        AgUiRunState.record_usage("task-1", _Usage.of("gemini", 1, 1), 0.0)
        late = [message for message in sdk_log.messages() if "AGUI-USAGE-LATE" in message]
        assert [message.split(" (")[0] for message in late] == ["[VALIDATE AGUI-USAGE-LATE] usage of gemini"]

    def test_closing_twice_reports_the_same_usage_and_stamps_once(self) -> None:
        run = AgUiRunState("t1", "r1", "task-1")
        AgUiRunState.record_usage("task-1", _Usage.of("claude", 1, 2), time.time())

        first = run.close()
        stamp = AgUiRunState._closed_at["task-1"]
        second = run.close()

        assert json.loads(json.dumps([usage.model_dump(exclude_none=True) for usage in first or []])) == [
            {"model": "claude", "input_tokens": 1, "output_tokens": 2, "total_tokens": 3}
        ]
        assert second == first
        assert AgUiRunState._closed_at == {"task-1": stamp}
