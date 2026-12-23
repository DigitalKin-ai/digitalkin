"""AG-UI event streaming mixin for DigitalKin modules.

This mixin provides utilities to convert framework-agnostic agent events
into AG-UI protocol events and send them through the module context callbacks.

The mixin receives events with all necessary info (including IDs) and emits the
corresponding AG-UI protocol events. Event-sequence bookkeeping belongs in the adapter;
the only state kept here is the SDK-owned pipeline view (``AgUiRunState``) mirrored to
the front as ``STATE_SNAPSHOT`` + ``STATE_DELTA``. See ``docs/agui_events.md``.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from typing import TYPE_CHECKING, Any, ClassVar

from ag_ui.core import PROTOCOL_VERSION, RunFinishedCancelledOutcome, SubagentFinishedSuspendedOutcome
from ag_ui.core.events import ActivitySnapshotEvent, StateDeltaEvent, StateSnapshotEvent, TokenUsage
from ag_ui.core.events import CustomEvent as AgUiCustomEvent
from ag_ui.core.events import ReasoningEndEvent as AgUiReasoningEndEvent
from ag_ui.core.events import ReasoningMessageContentEvent as AgUiReasoningMessageContentEvent
from ag_ui.core.events import ReasoningMessageEndEvent as AgUiReasoningMessageEndEvent
from ag_ui.core.events import ReasoningMessageStartEvent as AgUiReasoningMessageStartEvent
from ag_ui.core.events import ReasoningStartEvent as AgUiReasoningStartEvent
from ag_ui.core.events import RunErrorEvent as AgUiRunErrorEvent
from ag_ui.core.events import RunFinishedEvent as AgUiRunFinishedEvent
from ag_ui.core.events import RunStartedEvent as AgUiRunStartedEvent
from ag_ui.core.events import SubagentErrorEvent as AgUiSubagentErrorEvent
from ag_ui.core.events import SubagentFinishedEvent as AgUiSubagentFinishedEvent
from ag_ui.core.events import SubagentStartedEvent as AgUiSubagentStartedEvent
from ag_ui.core.events import TextMessageContentEvent as AgUiTextMessageContentEvent
from ag_ui.core.events import TextMessageEndEvent as AgUiTextMessageEndEvent
from ag_ui.core.events import TextMessageStartEvent as AgUiTextMessageStartEvent
from ag_ui.core.events import ToolCallArgsEvent as AgUiToolCallArgsEvent
from ag_ui.core.events import ToolCallEndEvent as AgUiToolCallEndEvent
from ag_ui.core.events import ToolCallResultEvent as AgUiToolCallResultEvent
from ag_ui.core.events import ToolCallStartEvent as AgUiToolCallStartEvent
from ag_ui.core.token_usage import aggregate_token_usage
from pydantic import BaseModel, ValidationError

from digitalkin.logger import logger
from digitalkin.models.events import (
    AgentRunEvent,
    BaseAgentRunEvent,
    CustomEvent,
    MissionTitle,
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
    SourceCitation,
    SubagentErrorEvent,
    SubagentFinishedEvent,
    SubagentStartedEvent,
    TextMessageCompletedEvent,
    TextMessageStartedEvent,
    ToolCallCompletedEvent,
    ToolCallErrorEvent,
    ToolCallStartedEvent,
)
from digitalkin.models.module.ag_ui import (
    AgUiActivitySnapshotOutput,
    AgUiCustomEventOutput,
    AgUiOutput,
    AgUiReasoningEndOutput,
    AgUiReasoningMessageContentOutput,
    AgUiReasoningMessageEndOutput,
    AgUiReasoningMessageStartOutput,
    AgUiReasoningStartOutput,
    AgUiRunErrorOutput,
    AgUiRunFinishedOutput,
    AgUiRunStartedOutput,
    AgUiStateDeltaOutput,
    AgUiStateSnapshotOutput,
    AgUiSubagentErrorOutput,
    AgUiSubagentFinishedOutput,
    AgUiSubagentStartedOutput,
    AgUiTextMessageContentOutput,
    AgUiTextMessageEndOutput,
    AgUiTextMessageStartOutput,
    AgUiToolCallArgsOutput,
    AgUiToolCallEndOutput,
    AgUiToolCallResultOutput,
    AgUiToolCallStartOutput,
)
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import MissionRecord
from digitalkin.models.settings.agui import get_agui_settings

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from digitalkin.models.module.ag_ui import AgUiEventOutput
    from digitalkin.models.module.module_context import ModuleContext


class AgUiRunState:
    """SDK-owned pipeline state of one task's AG-UI run.

    The front only renders it: ``snapshot`` replaces its state, ``update`` sends the
    matching JSON Patch. Shape: ``run`` (status, error, heartbeatAt), ``tools`` keyed by id
    (name, toolDisplayName, functionDisplayName, status, subagentRunId, startedAt, error),
    ``subagents`` keyed by id (name, status, startedAt, error).

    It is also the single writer of the run's ``sources`` activity messages: one per owner
    (the agent, or each subagent), so a subagent's list never replaces its parent's.

    A run started for a task collects the token usage the LiteLLM cost callback reports for that
    task (:meth:`record_usage`) and sends it on its terminal event.
    """

    _open: ClassVar[dict[str, AgUiRunState]] = {}
    _closed_at: ClassVar[dict[str, float]] = {}

    def __init__(self, thread_id: str = "", run_id: str = "", task_id: str | None = None) -> None:
        """Start a running run with an empty pipeline.

        Args:
            thread_id: AG-UI thread of the run, echoed on the ``RUN_FINISHED`` a cancel sends.
            run_id: AG-UI run id, echoed likewise.
            task_id: Task whose LLM calls count toward this run's usage; None counts none.
        """
        self.open = True
        self.thread_id = thread_id
        self.run_id = run_id
        self.task_id = task_id
        # Text and reasoning messages started and not yet ended: id -> (kind, subagent_run_id).
        self.messages: dict[str, tuple[str, str | None]] = {}
        self.usage: list[TokenUsage] = []
        if task_id is not None:
            AgUiRunState._open[task_id] = self
        self.sources_id = str(uuid.uuid4())
        self.sources: dict[str | None, dict[str, dict[str, str]]] = {}
        self.title_task: asyncio.Task[None] | None = None
        self.state: dict[str, Any] = {
            "run": {"status": "running", "error": None, "heartbeatAt": None},
            "tools": {},
            "subagents": {},
        }

    async def snapshot(self, context: ModuleContext) -> None:
        """Emit the full state as ``STATE_SNAPSHOT``.

        Args:
            context: Module context whose callbacks carry the event.
        """
        await context.callbacks.send_message(
            AgUiOutput(root=AgUiStateSnapshotOutput(event=StateSnapshotEvent(snapshot=self.state)))
        )

    async def update(self, context: ModuleContext, *changes: tuple[tuple[str, ...], Any]) -> None:
        """Set each ``(key path, value)`` in the state and emit them as one ``STATE_DELTA``.

        Args:
            context: Module context whose callbacks carry the event.
            *changes: Key path into the state and the value to set there.
        """
        ops = []
        for keys, value in changes:
            node = self.state
            for key in keys[:-1]:
                node = node[key]
            ops.append({
                "op": "replace" if keys[-1] in node else "add",
                "path": "/" + "/".join(key.replace("~", "~0").replace("/", "~1") for key in keys),
                "value": value,
            })
            node[keys[-1]] = value.copy() if isinstance(value, dict | list) else value
        await context.callbacks.send_message(
            AgUiOutput(root=AgUiStateDeltaOutput(event=StateDeltaEvent.model_validate({"delta": ops})))
        )

    async def title(
        self,
        context: ModuleContext,
        mission_title: Callable[[ModuleContext], Awaitable[str | None]],
    ) -> None:
        """Title the mission once: emit a ``mission_title`` custom event and record it.

        A mission that has a title, or has used all its attempts, is left alone. An empty result,
        an invalid title, a raising hook or one slower than ``mission_title_timeout`` (15 s) counts
        as one attempt; the attempt that reaches ``mission_title_attempts`` (3) emits a null title so
        the back knows none will come. A title, or that null, found after the run closed is neither
        emitted nor recorded. Runs as ``title_task`` alongside the run and never raises.

        Args:
            context: Module context whose callbacks carry the event.
            mission_title: The mixin's ``mission_title`` hook.
        """
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            record = await context.storage.read("mission", "mission")
            mission = record.data if record is not None and isinstance(record.data, MissionRecord) else MissionRecord()
            settings = get_agui_settings()
            if mission.title or mission.title_attempts >= settings.mission_title_attempts:
                return
            attempts = mission.title_attempts + 1
            try:
                title = MissionTitle(
                    title=await asyncio.wait_for(mission_title(context), settings.mission_title_timeout) or None
                )
            except Exception:
                logger.exception(
                    "Mission title hook failed (attempt %d/%d)",
                    attempts,
                    settings.mission_title_attempts,
                    extra=context.session.current_ids(),
                )
                title = MissionTitle(title=None)
            if title.title is None:
                if attempts < settings.mission_title_attempts:
                    await context.storage.upsert("mission", "mission", {"title": None, "title_attempts": attempts})
                    return
                logger.info(
                    "Mission title still empty after %d attempts, emitting a null title",
                    attempts,
                    extra=context.session.current_ids(),
                )
            if not self.open:
                return
            await context.callbacks.send_message(
                AgUiOutput(
                    root=AgUiCustomEventOutput(
                        event=AgUiCustomEvent(name="mission_title", value=title.model_dump(mode="json"))
                    )
                )
            )
            await context.storage.upsert("mission", "mission", {"title": title.title, "title_attempts": attempts})
        except Exception:
            logger.exception("Mission title failed", extra=context.session.current_ids())

    @classmethod
    def record_usage(cls, task_id: str, usage: TokenUsage, started_at: float) -> None:
        """Count one LLM call toward the open run of the task that made it.

        A call made after the run closed (a session summary, say) belongs to no run. One that
        started while the run was open but was reported after it closed is missing from its usage
        and is logged.

        Args:
            task_id: Task the call was made in.
            usage: The call's token counts.
            started_at: When the call started, epoch seconds.
        """
        run = cls._open.get(task_id)
        if run is not None:
            run.usage.append(usage)
            return
        closed_at = cls._closed_at.get(task_id)
        if closed_at is not None and started_at < closed_at:
            # TODO(validate): AGUI-USAGE-LATE litellm's success callback lands before the terminal event;
            # a call it reports after the run closed is missing from that run's usage
            logger.info(
                "[VALIDATE AGUI-USAGE-LATE] usage of %s (%s tokens) reported %.3f s after its run closed",
                usage.model,
                usage.total_tokens,
                time.time() - closed_at,
                extra={"task_id": task_id},
            )

    def close(self) -> list[TokenUsage] | None:
        """Mark the run closed and stop counting usage toward it.

        Returns:
            The run's usage, one entry per provider and model, or None when no call reported any.
        """
        self.open = False
        if self.task_id is not None and AgUiRunState._open.get(self.task_id) is self:
            del AgUiRunState._open[self.task_id]
            closed = AgUiRunState._closed_at
            closed[self.task_id] = time.time()
            while len(closed) > 1024:  # ruff: ignore[magic-value-comparison] — bound of the late-usage memory
                del closed[next(iter(closed))]
        return aggregate_token_usage(self.usage) or None

    @staticmethod
    def error_fields(code: RunErrorCode, fields: dict[str, Any]) -> dict[str, Any]:
        """Add the ``retryable`` hint of ``code`` to a ``RUN_ERROR``'s ``metadata``.

        The hint rides in ``metadata``, beside the ``digitalkin`` key and the model labels.

        Args:
            code: The error code; no hint is added when the SDK cannot tell.
            fields: Event fields, updated in place.

        Returns:
            ``fields``.
        """
        if code.retryable is not None:
            fields["metadata"] = {**(fields.get("metadata") or {}), "retryable": code.retryable}
        return fields

    async def fail(
        self,
        context: ModuleContext,
        message: str,
        code: RunErrorCode,
        **fields: Any,
    ) -> None:
        """Close the run once: record it failed with ``message`` in state, then emit ``RUN_ERROR``.

        Nothing still open is closed: per AG-UI 1.0, ``RUN_ERROR`` abandons it.

        Args:
            context: Module context whose callbacks carry the events.
            message: Human-readable error.
            code: ``RUN_ERROR`` code; its ``retryable`` hint is sent unless the SDK cannot tell.
            **fields: Extra AG-UI event fields (metadata).
        """
        if not self.open:
            logger.info(
                "AG-UI run already closed (%s); dropping RUN_ERROR code=%s message=%s",
                self.state["run"]["status"],
                code.value,
                message,
                extra=context.session.current_ids(),
            )
            return
        if self.title_task is not None:
            self.title_task.cancel()
        usage = self.close()
        await self.update(context, (("run", "status"), "failed"), (("run", "error"), message))
        await context.callbacks.send_message(
            AgUiOutput(
                root=AgUiRunErrorOutput(
                    event=AgUiRunErrorEvent(message=message, code=code, usage=usage, **self.error_fields(code, fields))
                )
            )
        )

    async def cancel(self, context: ModuleContext, reason: str) -> None:
        """Close the run once as stopped by the user: ``RUN_FINISHED`` with the ``cancelled`` outcome.

        ``RUN_FINISHED`` requires everything the run opened to be closed first: open text and
        reasoning messages end, running tool calls end with an error result, running subagents
        end with ``SUBAGENT_ERROR`` ``RUN_CANCELLED``.

        Args:
            context: Module context whose callbacks carry the events.
            reason: Cancellation reason, logged.
        """
        if not self.open:
            logger.info(
                "AG-UI run already closed (%s); dropping the cancel (%s)",
                self.state["run"]["status"],
                reason,
                extra=context.session.current_ids(),
            )
            return
        if self.title_task is not None:
            self.title_task.cancel()
        send = context.callbacks.send_message
        for message_id, (kind, owner) in self.messages.items():
            if kind == "reasoning":
                await send(
                    AgUiOutput(
                        root=AgUiReasoningMessageEndOutput(
                            event=AgUiReasoningMessageEndEvent(message_id=message_id, subagent_run_id=owner)
                        )
                    )
                )
                await send(
                    AgUiOutput(
                        root=AgUiReasoningEndOutput(
                            event=AgUiReasoningEndEvent(message_id=message_id, subagent_run_id=owner)
                        )
                    )
                )
            else:
                await send(
                    AgUiOutput(
                        root=AgUiTextMessageEndOutput(
                            event=AgUiTextMessageEndEvent(message_id=message_id, subagent_run_id=owner)
                        )
                    )
                )
        self.messages.clear()
        changes: list[tuple[tuple[str, ...], Any]] = []
        for tool_call_id, tool in self.state["tools"].items():
            if tool["status"] != "running":
                continue
            owner = tool.get("subagentRunId")
            await send(
                AgUiOutput(
                    root=AgUiToolCallEndOutput(
                        event=AgUiToolCallEndEvent(tool_call_id=tool_call_id, subagent_run_id=owner)
                    )
                )
            )
            await send(
                AgUiOutput(
                    root=AgUiToolCallResultOutput(
                        event=AgUiToolCallResultEvent(
                            message_id=str(uuid.uuid4()),
                            tool_call_id=tool_call_id,
                            content=json.dumps({"error": "run cancelled"}),
                            role="tool",
                            subagent_run_id=owner,
                        )
                    )
                )
            )
            changes += [
                (("tools", tool_call_id, "status"), "failed"),
                (("tools", tool_call_id, "error"), "run cancelled"),
            ]
        for subagent_run_id, subagent in reversed(self.state["subagents"].items()):
            if subagent["status"] != "running":
                continue
            await send(
                AgUiOutput(
                    root=AgUiSubagentErrorOutput(
                        event=AgUiSubagentErrorEvent(
                            subagent_run_id=subagent_run_id, message="run cancelled", code=RunErrorCode.RUN_CANCELLED
                        )
                    )
                )
            )
            changes += [
                (("subagents", subagent_run_id, "status"), "failed"),
                (("subagents", subagent_run_id, "error"), "run cancelled"),
            ]
        usage = self.close()
        logger.info("AG-UI run cancelled (%s)", reason, extra=context.session.current_ids())
        await self.update(context, *changes, (("run", "status"), "cancelled"))
        await send(
            AgUiOutput(
                root=AgUiRunFinishedOutput(
                    event=AgUiRunFinishedEvent(
                        thread_id=self.thread_id,
                        run_id=self.run_id,
                        outcome=RunFinishedCancelledOutcome(),
                        usage=usage,
                    )
                )
            )
        )

    async def cite(self, context: ModuleContext, citation: SourceCitation, owner: str | None) -> None:
        """Merge one source into ``owner``'s list and re-snapshot that list when it changed.

        Deduplicated on the URL without fragment; a later citation of a known URL only fills
        the fields it lacked. Over ``max_sources`` (50) per run, all owners counted, or once the
        run has ended, the source is dropped; a title is cut to ``max_source_title_chars`` (300)
        and a description to ``max_source_description_chars`` (1000) characters.

        Args:
            context: Module context whose callbacks carry the event.
            citation: The validated source (http/https only).
            owner: ``subagent_run_id`` of the invocation that cited it, None or empty for the agent.
        """
        url = str(citation.url)
        if not self.open:
            # TODO(validate): AGUI-SOURCES-AFTER-END a source cited after the terminal event is dropped, not snapshotted
            logger.warning(
                "[VALIDATE AGUI-SOURCES-AFTER-END] dropped source cited after the run ended (%s): %s %.300r %.300r",
                self.state["run"]["status"],
                url,
                citation.title,
                citation.description,
                extra=context.session.current_ids(),
            )
            return
        if owner is not None and not owner:
            # TODO(validate): AGUI-SOURCES-EMPTY-OWNER a source cited with subagent_run_id "" joins the agent's list
            logger.info(
                "[VALIDATE AGUI-SOURCES-EMPTY-OWNER] source %s cited with subagent_run_id '' joins the agent's list",
                url,
                extra=context.session.current_ids(),
            )
            owner = None
        settings = get_agui_settings()
        key = url.split("#", 1)[0]
        entries = self.sources.setdefault(owner, {})
        entry = entries.get(key)
        changed = entry is None
        if entry is None:
            if sum(len(listed) for listed in self.sources.values()) >= settings.max_sources:
                logger.warning(
                    "dropped source over the per-run cap: %s %.300r %.300r",
                    url,
                    citation.title,
                    citation.description,
                    extra=context.session.current_ids(),
                )
                return
            entry = entries[key] = {"url": url}
        for field, limit, value in (
            ("title", settings.max_source_title_chars, citation.title),
            ("description", settings.max_source_description_chars, citation.description),
        ):
            if value and field not in entry:
                if len(value) > limit:
                    logger.info(
                        "truncated %s of %s to %d chars: %.2000r",
                        field,
                        url,
                        limit,
                        value,
                        extra=context.session.current_ids(),
                    )
                entry[field] = value[:limit]
                changed = True
        if not changed:
            return
        await context.callbacks.send_message(
            AgUiOutput(
                root=AgUiActivitySnapshotOutput(
                    event=ActivitySnapshotEvent(
                        message_id=f"sources-{self.sources_id}-{owner}" if owner else f"sources-{self.sources_id}",
                        activity_type="sources",
                        content={"sources": [dict(listed) for listed in entries.values()]},
                        replace=True,
                        subagent_run_id=owner,
                    )
                )
            )
        )

    @staticmethod
    def now_ms() -> int:
        """Wall-clock epoch milliseconds, the unit of every ``*At`` field.

        Returns:
            Current time in epoch milliseconds.
        """
        return time.time_ns() // 1_000_000


class AgUiMixin:
    """Mixin for converting agent events to AG-UI protocol and sending them.

    Each handler reads IDs from the event and emits the corresponding AG-UI event(s),
    plus the ``STATE_DELTA`` that keeps ``context.agui_run`` in sync. The adapter is
    responsible for generating IDs and managing event lifecycle (start/complete sequences).
    ``TriggerHandler`` includes it through ``BaseMixin``.
    """

    def __init__(self) -> None:
        """Initialize AG-UI mixin."""
        super().__init__()
        self._thread_id: str = ""
        self._run_id: str = ""

    async def _send_agui(  # ruff: ignore[no-self-use]
        self,
        context: ModuleContext,
        output: AgUiEventOutput,
    ) -> None:

        await context.callbacks.send_message(AgUiOutput(root=output))

    async def send_message(
        self,
        context: ModuleContext,
        event: BaseAgentRunEvent,
    ) -> None:
        """Convert agent event to AG-UI protocol and send via context callbacks.

        Args:
            context: Module context containing the callbacks strategy.
            event: Agent run event to process and convert.
        """
        context.callbacks.logger.debug(
            "AG-UI event: %s thread_id=%s run_id=%s",
            event.event,
            self._thread_id,
            self._run_id,
            extra=context.session.current_ids(),
        )

        handler = self._agui_dispatch.get(event.event)
        if handler is not None:
            await handler(self, context, event)

    async def mission_title(  # ruff: ignore[no-self-use]
        self,
        context: ModuleContext,  # ruff: ignore[unused-method-argument]
    ) -> str | None:
        """Title to propose for the mission, emitted once as a ``mission_title`` custom event.

        Override it in the trigger to name the mission; without an override no title task runs.
        Called as a background task on each ``RUN_STARTED`` until the mission has a title, so it
        runs alongside the agent; the ``RUN_FINISHED`` of a completed run waits for it, a HITL
        pause does not, and ``RUN_ERROR``, a user stop or the next ``RUN_STARTED`` cancels it.
        Return None while the conversation does not say enough: after ``mission_title_attempts``
        (3) such runs the SDK emits a null title and stops asking. A call slower than
        ``mission_title_timeout`` (15 s) counts as None.

        Args:
            context: Module context of the run being started.

        Returns:
            The title to emit, already cleaned, or None (or an empty string) when there is not
            enough context yet.
        """
        return None

    _agui_dispatch: ClassVar[dict[str, Any]] = {}

    def __init_subclass__(cls, **kwargs: Any) -> None:
        """Build dispatch table from unbound method references."""
        super().__init_subclass__(**kwargs)
        cls._agui_dispatch = {
            AgentRunEvent.RUN_STARTED: cls._handle_run_started,
            AgentRunEvent.TEXT_MESSAGE_STARTED: cls._handle_text_message_started,
            AgentRunEvent.RUN_CONTENT: cls._handle_run_content,
            AgentRunEvent.TEXT_MESSAGE_COMPLETED: cls._handle_text_message_completed,
            AgentRunEvent.RUN_COMPLETED: cls._handle_run_completed,
            AgentRunEvent.RUN_ERROR: cls._handle_run_error,
            AgentRunEvent.SUBAGENT_STARTED: cls._handle_subagent_started,
            AgentRunEvent.SUBAGENT_FINISHED: cls._handle_subagent_finished,
            AgentRunEvent.SUBAGENT_ERROR: cls._handle_subagent_error,
            AgentRunEvent.TOOL_CALL_STARTED: cls._handle_tool_call_started,
            AgentRunEvent.TOOL_CALL_COMPLETED: cls._handle_tool_call_completed,
            AgentRunEvent.TOOL_CALL_ERROR: cls._handle_tool_call_error,
            AgentRunEvent.REASONING_STARTED: cls._handle_reasoning_started,
            AgentRunEvent.REASONING_CONTENT_DELTA: cls._handle_reasoning_delta,
            AgentRunEvent.REASONING_STEP: cls._handle_reasoning_step,
            AgentRunEvent.REASONING_COMPLETED: cls._handle_reasoning_completed,
            AgentRunEvent.CUSTOM: cls._handle_custom,
        }

    @staticmethod
    def _authored(event: BaseAgentRunEvent) -> dict[str, Any]:
        """Author fields shared by every AG-UI event this mixin emits.

        ``subagent_run_id`` is the attribution a client groups on. ``metadata`` is namespaced
        under ``digitalkin`` because AG-UI reserves the ``ag-ui`` key for itself and leaves the
        rest of the object to the application; a client merges it onto the message (or, for a
        tool call, onto the tool call) with last-write-wins per key.

        Run-level events take :meth:`_unattributed` instead: AG-UI treats RUN_STARTED /
        RUN_FINISHED / RUN_ERROR as unattributable.

        Args:
            event: The DigitalKin event being converted.

        Returns:
            Keyword arguments to splat into the AG-UI event constructor.
        """
        fields: dict[str, Any] = {}
        if event.metadata:
            fields["metadata"] = {"digitalkin": event.metadata}
        if event.subagent_run_id:
            fields["subagent_run_id"] = event.subagent_run_id
        return fields

    @staticmethod
    def _unattributed(context: ModuleContext, event: BaseAgentRunEvent) -> dict[str, Any]:
        """Fields of a run-level event: its ``metadata`` under ``digitalkin``, never a ``subagent_run_id``.

        The AG-UI run-level events have no ``subagentRunId``: one set on the event is dropped and logged.

        Args:
            context: Module context carrying the correlation ids.
            event: The run-level DigitalKin event being converted.

        Returns:
            Keyword arguments to splat into the AG-UI run event constructor.
        """
        if event.subagent_run_id:
            # TODO(validate): AGUI-RUN-UNATTRIBUTED RUN_STARTED / RUN_FINISHED / RUN_ERROR never carry subagent_run_id
            logger.warning(
                "[VALIDATE AGUI-RUN-UNATTRIBUTED] dropped subagent_run_id %s of run-level %s",
                event.subagent_run_id,
                event.event,
                extra=context.session.current_ids(),
            )
        return {"metadata": {"digitalkin": event.metadata}} if event.metadata else {}

    @staticmethod
    def _with_model(authored: dict[str, Any], model: ModelInfo | None) -> dict[str, Any]:
        """Add the model labels to an event's ``metadata``, beside ``digitalkin``.

        ``model`` is the model that answered. ``requestedModel`` is only sent when a LiteLLM
        fallback replaced the requested model, so its presence alone tells a fallback happened.

        Args:
            authored: Fields from :meth:`_authored`, updated in place.
            model: The model of the event, or None to send no model label.

        Returns:
            ``authored``.
        """
        if model is None:
            return authored
        labels = {"model": model.name}
        if model.requested_name is not None:
            labels["requestedModel"] = model.requested_name
        authored.setdefault("metadata", {}).update(labels)
        return authored

    @staticmethod
    def _unidentified(context: ModuleContext, event: BaseAgentRunEvent) -> None:
        """Log an event dropped because the id its AG-UI counterpart requires is missing.

        An empty or invented id fails the run on an AG-UI 1.x client (a continuation or close
        for a message that was never opened), so the event is not emitted.

        Args:
            context: Module context carrying the correlation ids.
            event: The dropped event.
        """
        # Identity and size only: the event may carry conversation text, tool arguments or results.
        logger.warning(
            "dropped %s without id (subagent %r, %d bytes)",
            event.event.value,
            event.subagent_run_id,
            len(event.model_dump_json(exclude_none=True)),
            extra=context.session.current_ids(),
        )

    # ── Private Event Handlers ───────────────────────────────────────────────

    async def _handle_run_started(
        self,
        context: ModuleContext,
        event: RunStartedEvent,
    ) -> None:
        """Handle run started event - emit AG-UI RunStarted and the state snapshot, then start the title task."""
        if not self._run_id:
            self._run_id = event.run_id or str(uuid.uuid4())
        if not self._thread_id:
            self._thread_id = event.thread_id or str(uuid.uuid4())

        context.callbacks.logger.info(
            "[agui-mixin] RUN_STARTED thread_id=%s run_id=%s event_run_id=%s event_thread_id=%s metadata=%s",
            self._thread_id,
            self._run_id,
            event.run_id,
            event.thread_id,
            event.metadata,
            extra=context.session.current_ids(),
        )

        output = AgUiRunStartedOutput(
            event=AgUiRunStartedEvent(
                thread_id=self._thread_id,
                run_id=self._run_id,
                protocol_version=PROTOCOL_VERSION,
                **self._unattributed(context, event),
            )
        )
        await self._send_agui(context, output)
        previous = context.agui_run
        if previous is not None and previous.title_task is not None:
            previous.title_task.cancel()
        if previous is not None and previous.open:
            previous.close()
        context.agui_run = AgUiRunState(self._thread_id, self._run_id, context.session.job_id)
        await context.agui_run.snapshot(context)
        if type(self).mission_title is not AgUiMixin.mission_title:
            context.agui_run.title_task = asyncio.create_task(context.agui_run.title(context, self.mission_title))

    async def _handle_text_message_started(
        self,
        context: ModuleContext,
        event: TextMessageStartedEvent,
    ) -> None:
        """Handle text message started event - emit AG-UI TextMessageStart."""
        if not event.message_id:
            self._unidentified(context, event)
            return
        # ``name`` labels the bubble with the step that owns it, so a client can attribute a
        # member's message when several stream at once. Typed on TextMessageStartEvent since
        # ag-ui-protocol 0.1.18, which is this package's floor.
        output = AgUiTextMessageStartOutput(
            event=AgUiTextMessageStartEvent(
                message_id=event.message_id,
                role="assistant",
                name=event.name,
                **self._with_model(self._authored(event), event.model),
            )
        )
        await self._send_agui(context, output)
        if context.agui_run is not None:
            context.agui_run.messages[event.message_id] = ("text", event.subagent_run_id)

    async def _handle_run_content(
        self,
        context: ModuleContext,
        event: RunContentEvent,
    ) -> None:
        """Handle run content event - emit AG-UI TextMessageContent."""
        content = event.content
        if not content:
            return

        if not event.message_id:
            self._unidentified(context, event)
            return

        output = AgUiTextMessageContentOutput(
            event=AgUiTextMessageContentEvent(
                message_id=event.message_id,
                delta=content,
                **self._authored(event),
            )
        )
        await self._send_agui(context, output)

    async def _handle_text_message_completed(
        self,
        context: ModuleContext,
        event: TextMessageCompletedEvent,
    ) -> None:
        """Handle text message completed event - emit AG-UI TextMessageEnd."""
        if not event.message_id:
            self._unidentified(context, event)
            return
        output = AgUiTextMessageEndOutput(
            event=AgUiTextMessageEndEvent(message_id=event.message_id, **self._authored(event)),
        )
        await self._send_agui(context, output)
        if context.agui_run is not None:
            context.agui_run.messages.pop(event.message_id, None)

    async def _handle_run_completed(
        self,
        context: ModuleContext,
        event: RunCompletedEvent,
    ) -> None:
        """Handle run completed event - emit AG-UI RunFinished.

        A run that already ended (failed, cancelled, paused) takes no second terminal event, and
        no ``RUN_FINISHED`` leaves without a thread and run id: both are dropped and logged.
        """
        run_id = self._run_id or event.run_id
        context.callbacks.logger.info(
            "[agui-mixin] RUN_FINISHED thread_id=%s event_run_id=%s self._run_id=%s resolved=%s metadata=%s",
            self._thread_id,
            event.run_id,
            self._run_id,
            run_id,
            event.metadata,
            extra=context.session.current_ids(),
        )
        run = context.agui_run
        if run is not None and not run.open:
            # TODO(validate): AGUI-RUN-ONE-TERMINAL a RUN_COMPLETED after RUN_ERROR or a cancel sends no RUN_FINISHED
            logger.info(
                "[VALIDATE AGUI-RUN-ONE-TERMINAL] AG-UI run already closed (%s); dropping RUN_FINISHED of run %s "
                "(%d bytes)",
                run.state["run"]["status"],
                event.run_id,
                len(event.model_dump_json(exclude_none=True)),
                extra=context.session.current_ids(),
            )
            return
        if not self._thread_id or not run_id:
            # TODO(validate): AGUI-RUN-FINISHED-ID a RUN_COMPLETED with no RUN_STARTED before it leaves no RUN_FINISHED
            logger.warning(
                "[VALIDATE AGUI-RUN-FINISHED-ID] dropped RUN_FINISHED without thread or run id (%r, %r), %d bytes",
                self._thread_id,
                run_id,
                len(event.model_dump_json(exclude_none=True)),
                extra=context.session.current_ids(),
            )
            return
        usage = None
        if run is not None:
            if run.title_task is not None:
                await run.title_task
            usage = run.close()
            await run.update(context, (("run", "status"), "completed"))
        output = AgUiRunFinishedOutput(
            event=AgUiRunFinishedEvent(
                thread_id=self._thread_id,
                run_id=run_id,
                usage=usage,
                **self._unattributed(context, event),
            )
        )
        await self._send_agui(context, output)

    async def _handle_run_error(
        self,
        context: ModuleContext,
        event: RunErrorEvent,
    ) -> None:
        """Handle run error event - mark the run failed and emit AG-UI RunError.

        An agent run cancelled from inside (agno's ``run_cancelled_error``) did not fail: it ends
        as ``RUN_FINISHED`` cancelled, like a user stop.
        """
        error_msg = event.content or "Agent run failed"
        code = RunErrorCode(event.error_type)
        run = context.agui_run
        if run is not None and code == RunErrorCode.RUN_CANCELLED:
            await run.cancel(context, error_msg)
            return
        if run is not None:
            await run.fail(context, error_msg, code, **self._unattributed(context, event))
            return
        if code == RunErrorCode.RUN_CANCELLED:
            if not self._thread_id or not self._run_id:
                # TODO(validate): AGUI-CANCEL-NO-INVENTED-ID an agent cancel with no run nor id sends no RUN_FINISHED
                logger.warning(
                    "[VALIDATE AGUI-CANCEL-NO-INVENTED-ID] dropped cancelled RUN_FINISHED without thread or run id "
                    "(thread=%r run=%r), %d bytes",
                    self._thread_id,
                    self._run_id,
                    len(event.model_dump_json(exclude_none=True)),
                    extra=context.session.current_ids(),
                )
                return
            finished = AgUiRunFinishedOutput(
                event=AgUiRunFinishedEvent(
                    thread_id=self._thread_id,
                    run_id=self._run_id,
                    outcome=RunFinishedCancelledOutcome(),
                )
            )
            await self._send_agui(context, finished)
            return
        fields = AgUiRunState.error_fields(code, self._unattributed(context, event))
        output = AgUiRunErrorOutput(event=AgUiRunErrorEvent(message=error_msg, code=code, **fields))
        await self._send_agui(context, output)

    async def _handle_subagent_started(
        self,
        context: ModuleContext,
        event: SubagentStartedEvent,
    ) -> None:
        """Handle subagent started event - emit AG-UI SubagentStarted."""
        if not event.subagent_run_id:
            self._unidentified(context, event)
            return
        output = AgUiSubagentStartedOutput(
            event=AgUiSubagentStartedEvent(
                subagent_run_id=event.subagent_run_id,
                name=event.name,
                parent_subagent_run_id=event.parent_subagent_run_id,
                parent_tool_call_id=event.parent_tool_call_id,
                metadata={"digitalkin": event.metadata} if event.metadata else None,
            )
        )
        await self._send_agui(context, output)
        if context.agui_run is not None:
            await context.agui_run.update(
                context,
                (
                    ("subagents", event.subagent_run_id),
                    {"name": event.name, "status": "running", "startedAt": AgUiRunState.now_ms(), "error": None},
                ),
            )

    async def _handle_subagent_finished(
        self,
        context: ModuleContext,
        event: SubagentFinishedEvent,
    ) -> None:
        """Handle subagent finished event - emit AG-UI SubagentFinished."""
        if not event.subagent_run_id:
            self._unidentified(context, event)
            return
        output = AgUiSubagentFinishedOutput(
            event=AgUiSubagentFinishedEvent(
                subagent_run_id=event.subagent_run_id,
                result=event.result,
                outcome=SubagentFinishedSuspendedOutcome() if event.outcome == "suspended" else None,
                metadata={"digitalkin": event.metadata} if event.metadata else None,
            )
        )
        await self._send_agui(context, output)
        run = context.agui_run
        if run is not None and event.subagent_run_id in run.state["subagents"]:
            await run.update(context, (("subagents", event.subagent_run_id, "status"), event.outcome or "completed"))

    async def _handle_subagent_error(
        self,
        context: ModuleContext,
        event: SubagentErrorEvent,
    ) -> None:
        """Handle subagent error event - emit AG-UI SubagentError.

        Deliberately not a RUN_ERROR: AG-UI treats that as terminal for the whole stream, and
        one delegated agent failing does not end the parent's run.
        """
        if not event.subagent_run_id:
            self._unidentified(context, event)
            return
        output = AgUiSubagentErrorOutput(
            event=AgUiSubagentErrorEvent(
                subagent_run_id=event.subagent_run_id,
                message=event.message,
                code=event.code,
                metadata={"digitalkin": event.metadata} if event.metadata else None,
            )
        )
        await self._send_agui(context, output)
        run = context.agui_run
        if run is not None and event.subagent_run_id in run.state["subagents"]:
            await run.update(
                context,
                (("subagents", event.subagent_run_id, "status"), "failed"),
                (("subagents", event.subagent_run_id, "error"), event.message),
            )

    async def _handle_tool_call_started(
        self,
        context: ModuleContext,
        event: ToolCallStartedEvent,
    ) -> None:
        """Handle tool call started event - emit AG-UI ToolCallStart; a call without a name is dropped."""
        tool = event.tool
        if not tool:
            return
        if not tool.tool_name:
            logger.warning(
                "dropped %s of tool call %s without a tool name (%d bytes)",
                event.event,
                tool.tool_call_id,
                len(event.model_dump_json(exclude_none=True)),
                extra=context.session.current_ids(),
            )
            return
        tool_call_id = tool.tool_call_id
        if not tool_call_id:
            self._unidentified(context, event)
            return

        # Labels ride in metadata beside the ``digitalkin`` key; absent labels stay absent.
        authored = self._with_model(self._authored(event), event.model)
        labels = {
            key: label
            for key, label in (
                ("toolDisplayName", tool.tool_display_name),
                ("functionDisplayName", tool.function_display_name),
            )
            if label is not None
        }
        if labels:
            authored.setdefault("metadata", {}).update(labels)
        start_output = AgUiToolCallStartOutput(
            event=AgUiToolCallStartEvent(
                tool_call_id=tool_call_id,
                tool_call_name=tool.tool_name,
                **authored,
            )
        )
        await self._send_agui(context, start_output)

        if tool.tool_args:
            args_str = json.dumps(tool.tool_args) if isinstance(tool.tool_args, dict) else str(tool.tool_args)
            args_output = AgUiToolCallArgsOutput(
                event=AgUiToolCallArgsEvent(
                    tool_call_id=tool_call_id,
                    delta=args_str,
                    **self._authored(event),
                )
            )
            await self._send_agui(context, args_output)

        if context.agui_run is not None:
            await context.agui_run.update(
                context,
                (
                    ("tools", tool_call_id),
                    {
                        "name": tool.tool_name,
                        "toolDisplayName": tool.tool_display_name,
                        "functionDisplayName": tool.function_display_name,
                        "status": "running",
                        "subagentRunId": event.subagent_run_id,
                        "startedAt": AgUiRunState.now_ms(),
                        "error": None,
                    },
                ),
            )

    async def _handle_tool_call_completed(
        self,
        context: ModuleContext,
        event: ToolCallCompletedEvent,
    ) -> None:
        """Handle tool call completed event - emit AG-UI ToolCallEnd and ToolCallResult."""
        tool = event.tool
        if not tool:
            return
        tool_call_id = tool.tool_call_id
        if not tool_call_id:
            self._unidentified(context, event)
            return
        run = context.agui_run
        if run is not None and tool_call_id not in run.state["tools"]:
            # TODO(validate): AGUI-TOOL-NEVER-OPENED a call this run never opened (start dropped) is never closed
            logger.warning(
                "[VALIDATE AGUI-TOOL-NEVER-OPENED] dropped %s of tool call %s this run never opened (%d bytes)",
                event.event,
                tool_call_id,
                len(event.model_dump_json(exclude_none=True)),
                extra=context.session.current_ids(),
            )
            return

        # A call that paused the run has ended already: only its result is left to send.
        running = run is None or run.state["tools"][tool_call_id]["status"] == "running"
        if running:
            end_output = AgUiToolCallEndOutput(
                event=AgUiToolCallEndEvent(tool_call_id=tool_call_id, **self._authored(event))
            )
            await self._send_agui(context, end_output)

        result_content = tool.result or str(event.content or "")
        if result_content:
            result_msg_id = str(uuid.uuid4())
            result_output = AgUiToolCallResultOutput(
                event=AgUiToolCallResultEvent(
                    message_id=result_msg_id,
                    tool_call_id=tool_call_id,
                    content=result_content,
                    role="tool",
                    **self._authored(event),
                )
            )
            await self._send_agui(context, result_output)

        if run is not None and running:
            await run.update(context, (("tools", tool_call_id, "status"), "completed"))

    async def _handle_tool_call_error(
        self,
        context: ModuleContext,
        event: ToolCallErrorEvent,
    ) -> None:
        """Handle tool call error event - emit AG-UI ToolCallEnd + an error ToolCallResult, mark it failed.

        ``TOOL_CALL_RESULT`` has no error flag, so the failure is carried by its
        ``{"error": ...}`` content and by ``tools/<id>/status = failed`` in state. A module tool's
        failure already arrives as that JSON and is sent as is.
        """
        tool = event.tool
        if not tool:
            return
        tool_call_id = tool.tool_call_id
        if not tool_call_id:
            self._unidentified(context, event)
            return
        run = context.agui_run
        if run is not None and tool_call_id not in run.state["tools"]:
            # TODO(validate): AGUI-TOOL-NEVER-OPENED a call this run never opened (start dropped) is never closed
            logger.warning(
                "[VALIDATE AGUI-TOOL-NEVER-OPENED] dropped %s of tool call %s this run never opened (%d bytes)",
                event.event,
                tool_call_id,
                len(event.model_dump_json(exclude_none=True)),
                extra=context.session.current_ids(),
            )
            return
        error_msg = event.error_message or "Tool call failed"
        content = json.dumps({"error": error_msg})
        if error_msg.startswith("{"):
            try:
                body = json.loads(error_msg)
            except ValueError:
                body = None
            if isinstance(body, dict) and "error" in body:
                content, error_msg = error_msg, str(body["error"])
                # TODO(validate): AGUI-TOOL-ERROR-ONE-WRAP a failed module tool's result is its JSON, not JSON in JSON
                logger.debug(
                    "[VALIDATE AGUI-TOOL-ERROR-ONE-WRAP] tool %s error result sent unwrapped",
                    tool_call_id,
                    extra=context.session.current_ids(),
                )
        output = AgUiToolCallEndOutput(event=AgUiToolCallEndEvent(tool_call_id=tool_call_id, **self._authored(event)))
        await self._send_agui(context, output)
        result_output = AgUiToolCallResultOutput(
            event=AgUiToolCallResultEvent(
                message_id=str(uuid.uuid4()),
                tool_call_id=tool_call_id,
                content=content,
                role="tool",
                **self._authored(event),
            )
        )
        await self._send_agui(context, result_output)

        if run is not None:
            await run.update(
                context,
                (("tools", tool_call_id, "status"), "failed"),
                (("tools", tool_call_id, "error"), error_msg),
            )

    async def _handle_reasoning_started(
        self,
        context: ModuleContext,
        event: ReasoningStartedEvent,
    ) -> None:
        """Handle reasoning started event - emit AG-UI ReasoningStart + ReasoningMessageStart."""
        reasoning_id = event.reasoning_id
        if not reasoning_id:
            self._unidentified(context, event)
            return

        start_output = AgUiReasoningStartOutput(
            event=AgUiReasoningStartEvent(
                message_id=reasoning_id, **self._with_model(self._authored(event), event.model)
            ),
        )
        await self._send_agui(context, start_output)

        message_start_output = AgUiReasoningMessageStartOutput(
            event=AgUiReasoningMessageStartEvent(
                message_id=reasoning_id, role="reasoning", **self._with_model(self._authored(event), event.model)
            )
        )
        await self._send_agui(context, message_start_output)
        if context.agui_run is not None:
            context.agui_run.messages[reasoning_id] = ("reasoning", event.subagent_run_id)

    async def _handle_reasoning_delta(
        self,
        context: ModuleContext,
        event: ReasoningContentDeltaEvent,
    ) -> None:
        """Handle reasoning content delta event - emit AG-UI ReasoningMessageContent."""
        delta = event.delta
        if not delta:
            return

        reasoning_id = event.reasoning_id
        if not reasoning_id:
            self._unidentified(context, event)
            return

        output = AgUiReasoningMessageContentOutput(
            event=AgUiReasoningMessageContentEvent(message_id=reasoning_id, delta=delta, **self._authored(event))
        )
        await self._send_agui(context, output)

    async def _handle_reasoning_step(
        self,
        context: ModuleContext,
        event: ReasoningStepEvent,
    ) -> None:
        """Handle reasoning step event - emit AG-UI ReasoningMessageContent."""
        delta = event.delta
        if not delta:
            return

        reasoning_id = event.reasoning_id
        if not reasoning_id:
            self._unidentified(context, event)
            return

        output = AgUiReasoningMessageContentOutput(
            event=AgUiReasoningMessageContentEvent(message_id=reasoning_id, delta=delta, **self._authored(event))
        )
        await self._send_agui(context, output)

    async def _handle_reasoning_completed(
        self,
        context: ModuleContext,
        event: ReasoningCompletedEvent,
    ) -> None:
        """Handle reasoning completed event - emit AG-UI ReasoningMessageEnd + ReasoningEnd."""
        reasoning_id = event.reasoning_id
        if not reasoning_id:
            self._unidentified(context, event)
            return

        message_end_output = AgUiReasoningMessageEndOutput(
            event=AgUiReasoningMessageEndEvent(message_id=reasoning_id, **self._authored(event))
        )
        await self._send_agui(context, message_end_output)

        end_output = AgUiReasoningEndOutput(
            event=AgUiReasoningEndEvent(message_id=reasoning_id, **self._authored(event)),
        )
        await self._send_agui(context, end_output)
        if context.agui_run is not None:
            context.agui_run.messages.pop(reasoning_id, None)

    async def _handle_custom(
        self,
        context: ModuleContext,
        event: CustomEvent,
    ) -> None:
        """Handle custom event - emit AG-UI CustomEvent; ``source_citation`` feeds the run's sources activity.

        A pydantic ``value`` is sent as its JSON form, null fields included, like a dict value.
        """
        value = event.value
        if event.name == "source_citation":
            run = context.agui_run
            try:
                citation = value if isinstance(value, SourceCitation) else SourceCitation.model_validate(value)
            except ValidationError as exc:
                logger.warning("Dropped source citation %.2000r: %s", value, exc, extra=context.session.current_ids())
                return
            if run is None:
                logger.warning(
                    "Dropped source citation %s: no AG-UI run open", citation.url, extra=context.session.current_ids()
                )
                return
            await run.cite(context, citation, event.subagent_run_id)
            return
        if isinstance(value, BaseModel):
            value = value.model_dump(mode="json")
            # TODO(validate): AGUI-CUSTOM-KEEPS-NULLS a model CUSTOM value keeps its null fields (null mission title)
            logger.debug(
                "[VALIDATE AGUI-CUSTOM-KEEPS-NULLS] CUSTOM %s model value sent with its null fields: %.2000s",
                event.name,
                value,
                extra=context.session.current_ids(),
            )
        output = AgUiCustomEventOutput(
            event=AgUiCustomEvent(name=event.name, value=value, **self._authored(event)),
        )
        await self._send_agui(context, output)
