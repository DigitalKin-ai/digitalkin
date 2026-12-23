"""Convert Agno streaming events into framework-agnostic DigitalKin events."""

from __future__ import annotations

import json
import logging
import uuid
from typing import TYPE_CHECKING, Any, Literal, TypeAlias

from pydantic import ValidationError

if TYPE_CHECKING:
    from collections.abc import Callable

    from agno.run.agent import BaseAgentRunEvent as _AgentBase
    from agno.run.agent import ReasoningCompletedEvent as _AgentReasoningCompleted
    from agno.run.agent import ReasoningContentDeltaEvent as _AgentReasoningContentDelta
    from agno.run.agent import ReasoningStartedEvent as _AgentReasoningStarted
    from agno.run.agent import ReasoningStepEvent as _AgentReasoningStep
    from agno.run.agent import RunCompletedEvent as _AgentRunCompleted
    from agno.run.agent import RunContentEvent as _AgentRunContent
    from agno.run.agent import RunContinuedEvent as _AgentRunContinued
    from agno.run.agent import RunErrorEvent as _AgentRunError
    from agno.run.agent import RunPausedEvent as _AgentRunPaused
    from agno.run.agent import RunStartedEvent as _AgentRunStarted
    from agno.run.agent import ToolCallCompletedEvent as _AgentToolCallCompleted
    from agno.run.agent import ToolCallErrorEvent as _AgentToolCallError
    from agno.run.agent import ToolCallStartedEvent as _AgentToolCallStarted
    from agno.run.team import BaseTeamRunEvent as _TeamBase
    from agno.run.team import ReasoningCompletedEvent as _TeamReasoningCompleted
    from agno.run.team import ReasoningContentDeltaEvent as _TeamReasoningContentDelta
    from agno.run.team import ReasoningStartedEvent as _TeamReasoningStarted
    from agno.run.team import ReasoningStepEvent as _TeamReasoningStep
    from agno.run.team import RunCompletedEvent as _TeamRunCompleted
    from agno.run.team import RunContentEvent as _TeamRunContent
    from agno.run.team import RunContinuedEvent as _TeamRunContinued
    from agno.run.team import RunErrorEvent as _TeamRunError
    from agno.run.team import RunPausedEvent as _TeamRunPaused
    from agno.run.team import RunStartedEvent as _TeamRunStarted
    from agno.run.team import ToolCallCompletedEvent as _TeamToolCallCompleted
    from agno.run.team import ToolCallErrorEvent as _TeamToolCallError
    from agno.run.team import ToolCallStartedEvent as _TeamToolCallStarted

    from digitalkin.community.agno.toolkits.base import DkToolkit

    AgnoRunEvent: TypeAlias = _AgentBase | _TeamBase
    AgnoRunStartedEvent: TypeAlias = _AgentRunStarted | _TeamRunStarted
    AgnoRunContentEvent: TypeAlias = _AgentRunContent | _TeamRunContent
    AgnoRunCompletedEvent: TypeAlias = _AgentRunCompleted | _TeamRunCompleted
    AgnoRunErrorEvent: TypeAlias = _AgentRunError | _TeamRunError
    AgnoRunPausedEvent: TypeAlias = _AgentRunPaused | _TeamRunPaused
    AgnoRunContinuedEvent: TypeAlias = _AgentRunContinued | _TeamRunContinued
    AgnoReasoningStartedEvent: TypeAlias = _AgentReasoningStarted | _TeamReasoningStarted
    AgnoReasoningContentDeltaEvent: TypeAlias = _AgentReasoningContentDelta | _TeamReasoningContentDelta
    AgnoReasoningStepEvent: TypeAlias = _AgentReasoningStep | _TeamReasoningStep
    AgnoReasoningCompletedEvent: TypeAlias = _AgentReasoningCompleted | _TeamReasoningCompleted
    AgnoToolCallStartedEvent: TypeAlias = _AgentToolCallStarted | _TeamToolCallStarted
    AgnoToolCallCompletedEvent: TypeAlias = _AgentToolCallCompleted | _TeamToolCallCompleted
    AgnoToolCallErrorEvent: TypeAlias = _AgentToolCallError | _TeamToolCallError

from digitalkin.models.events import (
    AgentRunEvent,
    BaseAgentRunEvent,
    CustomEvent,
    MissionTitle,
    MissionTitleEvent,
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
    SourceCitationEvent,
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
from digitalkin.modules.tool_error import ToolError

logger = logging.getLogger(__name__)


# Agno closes a delegation with this text when its member pauses, and swaps in the real result
# only inside its own run on continue: the stream never carries a correction.
_MEMBER_PAUSE_MARKER = "requires human input"


class AgnoStreamAdapter:
    """Stateful Agno→DigitalKin event converter.

    Auto-wraps ``run_content`` deltas in TextMessage/Reasoning lifecycle
    events and tracks HITL pause state. One adapter serves one stream: its
    dedup state (citations, closed tool calls, completed runs) is reset on each
    top-level ``run_started``, so it must not be shared across concurrent streams.
    """

    def __init__(self, toolkits: dict[str, DkToolkit] | None = None) -> None:
        """Initialize the AgnoStreamAdapter.

        Args:
            toolkits: Function name -> owning toolkit, used to label tool calls for users.
        """
        self._toolkits = toolkits or {}
        # Text and reasoning sequences are tracked per run, not globally. Agno drains parallel
        # member runs through one shared asyncio.Queue, so two members streaming at once
        # interleave their deltas on the wire; a single message slot would splice both speakers
        # into one bubble. Keyed by run id ("" for events carrying none), each entry holds the
        # sequence id and the metadata of whoever opened it.
        self._messages: dict[str, tuple[str, dict[str, Any] | None]] = {}
        self._reasonings: dict[str, tuple[str, dict[str, Any] | None]] = {}

        self._closed_tool_call_ids: set[str] = set()
        # Tool calls started but not yet completed: id -> (run key, opener metadata, tool). AG-UI
        # refuses RUN_FINISHED (and a subagent's close) while one of its tool calls is still open.
        self._open_tool_calls: dict[str, tuple[str, dict[str, Any] | None, ToolInfo]] = {}
        # Providers repeat the same citations on every delta and again on completion.
        self._cited_urls: set[str] = set()

        self._active_run_id: str | None = None
        self._completed_run_ids: set[str] = set()
        # Delegations in flight, keyed by the child's run id — which is exactly the
        # ``subagent_run_id`` every event that child produces carries. Value is its display
        # name and the metadata of the event that opened it.
        self._subagents: dict[str, tuple[str, dict[str, Any] | None]] = {}
        # Delegations closed on a member's pause, kept off the wire until their members are done.
        # Each one's tool result gets its members' answers in place of their markers as they come.
        self._held_delegations: list[ToolCallCompletedEvent] = []
        # Reasoning each run's last reasoning_step carried: agno sends the reasoning so far, not a delta.
        self._reasoning_steps: dict[str, str] = {}

        self._is_paused: bool = False
        self._paused_tool_executions: list[Any] = []
        self._paused_requirements: list[Any] = []
        # External calls announced by a pause, with their opener's attribution: id -> (tool, subagent, metadata).
        self._paused_calls: dict[str, tuple[ToolInfo, str | None, dict[str, Any] | None]] = {}

        self._dispatch: dict[Any, Callable[..., list[BaseAgentRunEvent]]] | None = None
        self._team_event: type | None = None

        self._last_metadata: dict[str, Any] | None = None
        self._run_key: str = ""
        # Model of each run, keyed like the sequences: the configured one from its run_started,
        # replaced by the model that actually answered once the model reports it (a LiteLLM
        # fallback). Stamped on every message, reasoning phase and tool call the run opens.
        self._models: dict[str, ModelInfo] = {}

    @property
    def is_paused(self) -> bool:
        """Whether the last stream ended on a run_paused event (external tool HITL)."""
        return self._is_paused

    @property
    def paused_tool_executions(self) -> list[Any]:
        """Agno ``ToolExecution`` objects awaiting external execution (HITL)."""
        return list(self._paused_tool_executions)

    @property
    def paused_requirements(self) -> list[Any]:
        """Agno ``RunRequirement`` objects carried by the paused run."""
        return list(self._paused_requirements)

    def set_toolkits(self, toolkits: dict[str, DkToolkit]) -> None:
        """Replace the function -> toolkit map, e.g. after ``load_manager`` enlarged the tool list.

        Args:
            toolkits: Function name -> owning toolkit, used to label tool calls for users.
        """
        self._toolkits = toolkits

    def resume(self) -> None:
        """Forget the pause: the same stream goes on, as when a load is resolved in-process.

        Open delegations stay open across the continue, so a pause nobody outside the run ever
        waited on leaves no trace on the wire. Call before :meth:`flush`, which would close them.
        """
        self._is_paused = False
        self._paused_tool_executions = []
        self._paused_requirements = []

    def settle_paused(self, tools: list[Any]) -> list[BaseAgentRunEvent]:
        """Give the front the result of paused calls the runner resolved itself (``load_manager``).

        Their start and end went out with the pause. Call before :meth:`flush`, which closes the
        delegations they are attributed to.

        Args:
            tools: The Agno tool executions, their result written.

        Returns:
            One ToolCallCompletedEvent per call the pause announced.
        """
        events: list[BaseAgentRunEvent] = []
        for tool in tools:
            paused = self._paused_calls.pop(tool.tool_call_id, None)
            if paused is None:
                continue
            info, subagent_run_id, metadata = paused
            # TODO(validate): AGUI-LOAD-RESULT a load_manager call gets its result, so it never reads as pending
            logger.info(
                "[VALIDATE AGUI-LOAD-RESULT] tool call %s (%s) resolved in-process, result of %d chars",
                tool.tool_call_id,
                info.tool_name,
                len(tool.result),
            )
            events.append(
                ToolCallCompletedEvent(
                    event=AgentRunEvent.TOOL_CALL_COMPLETED,
                    tool=info.model_copy(update={"result": tool.result}),
                    content=None,
                    subagent_run_id=subagent_run_id,
                    timestamp=None,
                    metadata=metadata,
                )
            )
        return events

    def _subagent_of(self, run_key: str) -> str | None:
        """The delegation that owns a run, or None when the top-level agent does.

        Args:
            run_key: Run the event belongs to.

        Returns:
            ``run_key`` when it names a delegation in flight, else None.
        """
        return run_key if run_key in self._subagents else None

    @staticmethod
    def _build_metadata(agno_event: AgnoRunEvent, *, is_team: bool) -> dict[str, Any]:
        """Extract identity info from a raw Agno event.

        Team leader events carry ``team_id``/``team_name``; agent events carry
        ``agent_id``/``agent_name``. Member events set ``parent_run_id`` to the
        team's run id so the client can group deltas by speaker.

        ``run_id`` is intentionally absent: it is already carried by the typed
        event fields (``RunStartedEvent.run_id`` etc.) and must not be
        duplicated in ``metadata``.

        Args:
            agno_event: Raw Agno event (Pydantic model or equivalent).
            is_team: Whether the event originates from a team-level context.

        Returns:
            Dict with ``source``, ``name``, ``id`` and ``parent_run_id`` —
            ready to hand to the ``metadata`` field of a DigitalKin event.
        """
        data = agno_event.__dict__
        if is_team:
            return {
                "source": "team",
                "name": data.get("team_name"),
                "id": data.get("team_id"),
                "parent_run_id": data.get("parent_run_id"),
            }
        return {
            "source": "agent",
            "name": data.get("agent_name"),
            "id": data.get("agent_id"),
            "parent_run_id": data.get("parent_run_id"),
        }

    def _build_dispatch(self) -> dict[Any, Callable[..., list[BaseAgentRunEvent]]]:
        """Import Agno enums lazily and populate the dispatch table.

        Also caches ``BaseTeamRunEvent`` in ``self._team_event`` for source detection: agno sends
        ``event`` as the enum's plain string value, so only the event's class tells a team apart.

        Returns:
            Dispatch table mapping Agno event enum members to handlers.

        Raises:
            ImportError: If the optional 'agno' dependency is not installed.
        """
        try:
            from agno.run.agent import RunEvent  # pylint: disable=C0415
            from agno.run.team import BaseTeamRunEvent, TeamRunEvent  # pylint: disable=C0415
        except ImportError as exc:
            message = "The 'agno' package is required to use AgnoStreamAdapter. Install it with: pip install agno"
            raise ImportError(message) from exc

        self._team_event = BaseTeamRunEvent

        handler_by_name: dict[str, Callable[..., list[BaseAgentRunEvent]]] = {
            "run_started": self._handle_run_started,
            "run_content": self._handle_run_content,
            "run_completed": self._handle_run_completed,
            "run_error": self._handle_run_error,
            "run_paused": self._handle_run_paused,
            "run_continued": self._handle_run_continued,
            "reasoning_started": self._handle_reasoning_started,
            "reasoning_content_delta": self._handle_reasoning_content_delta,
            "reasoning_step": self._handle_reasoning_step,
            "reasoning_completed": self._handle_reasoning_completed,
            "tool_call_started": self._handle_tool_call_started,
            "tool_call_completed": self._handle_tool_call_completed,
            "tool_call_error": self._handle_tool_call_error,
            "custom_event": self._handle_custom_event,
        }
        dispatch = {
            enum_cls[name]: handler
            for enum_cls in (RunEvent, TeamRunEvent)
            for name, handler in handler_by_name.items()
        }
        # Agent-only: agno's Team has no compaction.
        dispatch[RunEvent.compaction_started] = dispatch[RunEvent.compaction_completed] = self._handle_compaction
        self._dispatch = dispatch
        return dispatch

    def to_digitalkin_events(self, agno_event: AgnoRunEvent) -> list[BaseAgentRunEvent]:
        """Convert one Agno event into one or more DigitalKin events.

        Args:
            agno_event: Event from Agno's streaming API.

        Returns:
            List of DigitalKin events (may be empty).

        Raises:
            ImportError: If the optional 'agno' dependency is not installed.
        """
        dispatch = self._dispatch if self._dispatch is not None else self._build_dispatch()

        event_type = agno_event.event
        logger.debug("Converting Agno event: %s", event_type)

        handler = dispatch.get(event_type)
        if handler is None:
            logger.debug("Skipping unhandled Agno event type: %s", event_type)
            return []

        is_team = self._team_event is not None and isinstance(agno_event, self._team_event)
        self._last_metadata = self._build_metadata(agno_event, is_team=is_team)
        # Whatever sequence this event opens or closes belongs to its own run. Falling back to
        # the run in progress (rather than a shared "" bucket) keeps an event that arrives
        # without a run id attached to the run it actually came from, so its sequence can still
        # be closed by that run's completion.
        self._run_key = agno_event.__dict__.get("run_id") or self._active_run_id or ""
        self._track_model(agno_event, is_run_start=handler == self._handle_run_started)

        # agno stamps its events with ``created_at`` (Unix seconds), never ``timestamp``; a bare
        # ``CustomEvent`` built from keyword arguments carries none.
        return handler(agno_event, agno_event.__dict__.get("created_at"))

    def _track_model(self, agno_event: AgnoRunEvent, *, is_run_start: bool) -> None:
        """Record the model of the event's run.

        A run_started names the configured model. A content event whose ``model_provider_data``
        carries :attr:`ModelInfo.PROVIDER_DATA_KEY` names the model that answered the LLM call it
        streams, which differs from the configured one after a fallback; later sequences of the
        run carry it until another call reports otherwise.

        Args:
            agno_event: The Agno event being converted.
            is_run_start: Whether it is a run_started (top-level or a member's).
        """
        data = agno_event.__dict__
        configured = data.get("model")
        if is_run_start and isinstance(configured, str) and configured:
            self._models[self._run_key] = ModelInfo(name=configured)
            return
        provider_data = data.get("model_provider_data")
        reported = provider_data.get(ModelInfo.PROVIDER_DATA_KEY) if isinstance(provider_data, dict) else None
        if isinstance(reported, dict) and reported.get("name"):
            self._models[self._run_key] = ModelInfo.model_validate(reported)

    # ── Run Lifecycle Handlers ───────────────────────────────────────────

    def _handle_run_started(self, agno_event: AgnoRunStartedEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.run_started.

        Nested runs (a team member's own run, or a team invoked from a
        workflow) carry a non-empty ``parent_run_id``. The AG-UI protocol
        only accepts a single ``RUN_STARTED`` per stream, so we drop
        nested ones — content/tool events from members still propagate
        and carry ``metadata.parent_run_id`` for client-side routing.

        Returns:
            List containing a RunStartedEvent, or empty for duplicates / nested runs.
        """
        parent_run_id = agno_event.parent_run_id
        run_id = agno_event.run_id
        if (self._last_metadata or {}).get("source") == "team":
            # TODO(validate): AGNO-TEAM-SOURCE a Team's events (leader, or a team delegated to) carry source=team
            # with the team's name and id
            logger.info("[VALIDATE AGNO-TEAM-SOURCE] team run %s: %s", run_id, self._last_metadata)

        if parent_run_id:
            # A nested run is a delegation, not a second AG-UI run: surface it as a
            # named step so the client can show progress, and close the parent's open
            # bubble so the member's content lands in its own labelled message.
            if not run_id:
                logger.info("[agno-adapter] DROP nested run_started without run_id parent_run_id=%s", parent_run_id)
                return []

            return self._open_subagent(run_id, parent_run_id, timestamp)

        if run_id and run_id == self._active_run_id:
            logger.info("[agno-adapter] DROP duplicate run_started run_id=%s", run_id)
            return []

        logger.info(
            "[agno-adapter] EMIT run_started run_id=%s session_id=%s active_was=%s metadata=%s",
            run_id,
            agno_event.session_id,
            self._active_run_id,
            self._last_metadata,
        )
        # TODO(validate): AGNO-EVENT-TIMESTAMP converted events carry agno's created_at as timestamp, never None
        logger.info("[VALIDATE AGNO-EVENT-TIMESTAMP] run %s started at %s", run_id, timestamp)
        self._cited_urls.clear()
        self._closed_tool_call_ids.clear()
        self._paused_calls.clear()
        self._completed_run_ids.clear()
        self._reasoning_steps.clear()
        self._active_run_id = run_id
        return [
            RunStartedEvent(
                event=AgentRunEvent.RUN_STARTED,
                run_id=run_id,
                thread_id=agno_event.session_id,
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        ]

    def _open_subagent(self, run_id: str, parent_run_id: str, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Announce a delegation, and close its parent's bubble so its content lands apart.

        Args:
            run_id: The child's run id, which every event it produces carries.
            parent_run_id: The run that delegated.
            timestamp: Timestamp to stamp on the events.

        Returns:
            Any closing events, then a SubagentStartedEvent.
        """
        # Close the parent's own sequences so its bubble does not stay open across the
        # delegation. Only the parent's — a sibling member may be mid-stream, and closing
        # its message here would truncate it.
        events: list[BaseAgentRunEvent] = self._close_content(parent_run_id, timestamp)
        events.extend(self._close_reasoning(parent_run_id, timestamp))

        # Attribution is by id, so the name is a plain label — no need to disambiguate
        # members that share one, as the step-based scheme required.
        name = (self._last_metadata or {}).get("name") or "member"
        self._subagents[run_id] = (name, self._last_metadata)

        logger.info(
            "[agno-adapter] SUBAGENT_STARTED name=%s subagent_run_id=%s parent_run_id=%s",
            name,
            run_id,
            parent_run_id,
        )
        events.append(
            SubagentStartedEvent(
                event=AgentRunEvent.SUBAGENT_STARTED,
                subagent_run_id=run_id,
                name=name,
                # A member of a team that is itself a member: the parent delegation owns it.
                parent_subagent_run_id=parent_run_id if parent_run_id in self._subagents else None,
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events

    def _handle_run_continued(self, agno_event: AgnoRunContinuedEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.run_continued: a member picking up where a pause left it.

        Resuming after the user answered is a new stream, so the delegation closed as
        ``suspended`` opens again under the same id. A continue within the stream finds it still
        open. The top-level run has its RUN_STARTED from the runner.

        Returns:
            The delegation's opening events, or empty when there is nothing to reopen.
        """
        parent_run_id = agno_event.parent_run_id
        run_id = agno_event.run_id
        if not parent_run_id or not run_id or run_id in self._subagents:
            return []
        return self._open_subagent(run_id, parent_run_id, timestamp)

    def _handle_run_completed(self, agno_event: AgnoRunCompletedEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.run_completed.

        Mirrors ``_handle_run_started``: nested runs are silently dropped
        so the outer run's ``RUN_COMPLETED`` stays the single top-level
        closure on the stream.

        Returns:
            List of closing events followed by a RunCompletedEvent,
            or empty for nested / duplicate events.
        """
        parent_run_id = agno_event.parent_run_id
        run_id = agno_event.run_id
        citations = self._citations(agno_event, timestamp)

        if parent_run_id:
            # Close this member's own text/reasoning bubble, then the matching step. Siblings
            # still streaming keep theirs open.
            events: list[BaseAgentRunEvent] = citations
            events.extend(self._close_content(self._run_key, timestamp))
            events.extend(self._close_reasoning(self._run_key, timestamp))
            events.extend(self._close_tool_calls(timestamp, self._run_key))

            subagent = self._subagents.pop(run_id, None) if run_id else None
            if subagent is not None and run_id:
                content = agno_event.content
                events.append(
                    SubagentFinishedEvent(
                        event=AgentRunEvent.SUBAGENT_FINISHED,
                        subagent_run_id=run_id,
                        result=str(content) if content else None,
                        timestamp=timestamp,
                        metadata=subagent[1],
                    )
                )
                self._settle_held_delegations(str(content) if content else "")
                if not self._subagents:
                    events.extend(self._release_held_delegations(timestamp))
            logger.info(
                "[agno-adapter] SUBAGENT_FINISHED name=%s subagent_run_id=%s parent_run_id=%s closed=%d",
                subagent[0] if subagent else None,
                run_id,
                parent_run_id,
                len(events),
            )
            return events

        if run_id and run_id in self._completed_run_ids and run_id != self._active_run_id:
            logger.info("[agno-adapter] DROP duplicate run_completed run_id=%s", run_id)
            return []

        logger.info(
            "[agno-adapter] EMIT run_completed run_id=%s active_run_id=%s",
            run_id,
            self._active_run_id,
        )

        # AG-UI refuses RUN_FINISHED while any message, reasoning or step is still open, so
        # everything still running when the top-level run ends is force-closed here.
        events = citations
        events.extend(self._close_all_content(timestamp))
        events.extend(self._close_all_reasoning(timestamp))
        events.extend(self._close_tool_calls(timestamp, None))
        events.extend(self._release_held_delegations(timestamp))
        events.extend(self._close_subagents(timestamp))

        if run_id:
            self._completed_run_ids.add(run_id)
        self._active_run_id = None

        content = agno_event.content
        events.append(
            RunCompletedEvent(
                event=AgentRunEvent.RUN_COMPLETED,
                run_id=run_id,
                final_content=str(content) if content else None,
                usage=None,
                message_id=None,
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events

    @staticmethod
    def _error_code(error_type: str | None, content: str | None, shown: str | None) -> RunErrorCode:  # ruff: ignore[too-many-return-statements] - one return per mapped slug
        """Map agno's ``error_type`` to a :class:`RunErrorCode`.

        ``SafeLiteLLM`` already raises with a code; agno's own slugs are translated; anything else
        (an exception class name) becomes ``UNKNOWN`` and is logged with its text.

        Args:
            error_type: agno's error type: a code, an agno slug, a class name, or None.
            content: The raw error text, matched for a provider's cause: a mask cannot hide the cause word.
            shown: The redacted error text, the only one logged.

        Returns:
            The code to emit.
        """
        if error_type is None:
            return RunErrorCode.UNKNOWN
        try:
            return RunErrorCode(error_type)
        except ValueError:
            pass
        match error_type:
            case "input_check_error":
                return RunErrorCode.INPUT_REJECTED
            case "output_check_error":
                return RunErrorCode.OUTPUT_REJECTED
            case "run_cancelled_error":
                return RunErrorCode.RUN_CANCELLED
            case "model_authentication_error":
                return RunErrorCode.MODEL_AUTHENTICATION_FAILED
            case "model_provider_error":
                # agno's event drops the status code (rate limits and overflows included), so the provider's
                # wording is all that is left; a failure that names no cause gets no retryable hint
                from agno.exceptions import ModelProviderError

                text = str(content).lower()
                code = next(
                    (
                        candidate
                        for candidate, patterns in (
                            (RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED, ModelProviderError.CONTEXT_WINDOW_PATTERNS),
                            (RunErrorCode.MODEL_OVERLOADED, ("overloaded",)),
                            (
                                RunErrorCode.MODEL_RATE_LIMITED,
                                (
                                    "rate limit",
                                    "rate_limit",
                                    "ratelimit",
                                    "too many requests",
                                    "resource_exhausted",
                                    "resource exhausted",
                                    "quota",
                                ),
                            ),
                            # Gemini's 504 is a DEADLINE_EXCEEDED status
                            (RunErrorCode.MODEL_TIMEOUT, ("timed out", "timeout", "deadline_exceeded")),
                            (RunErrorCode.MODEL_NOT_FOUND, ("not_found", "not found", "does not exist")),
                            (
                                RunErrorCode.MODEL_PERMISSION_DENIED,
                                # Anthropic's 403 is a permission_error
                                ("permission_denied", "permission denied", "permission_error", "forbidden"),
                            ),
                            (
                                RunErrorCode.MODEL_REQUEST_INVALID,
                                # Gemini's 400 is INVALID_ARGUMENT; Anthropic's 413 (request over the byte limit)
                                # is request_too_large, a 400 for litellm and so for SafeLiteLLM too
                                (
                                    "invalid_request",
                                    "bad request",
                                    "badrequest",
                                    "invalid_argument",
                                    "request_too_large",
                                ),
                            ),
                            (
                                RunErrorCode.MODEL_UNAVAILABLE,
                                # Gemini's 500 INTERNAL says "An internal error has occurred"
                                (
                                    "unavailable",
                                    "internal server error",
                                    "internal error",
                                    "bad gateway",
                                    "connection",
                                    "server error",
                                ),
                            ),
                        )
                        if any(pattern in text for pattern in patterns)
                    ),
                    RunErrorCode.UNKNOWN,
                )
                # TODO(validate): RUN-ERROR-CODE-AGNO-PROVIDER a native agno model's failure reaches RUN_ERROR with
                # the code its wording names (Anthropic permission_error / request_too_large, Gemini INVALID_ARGUMENT
                # / INTERNAL / DEADLINE_EXCEEDED included); one that names no cause is UNKNOWN
                logger.warning("[VALIDATE RUN-ERROR-CODE-AGNO-PROVIDER] %s: %s", code.value, shown)
                return code
            case _:
                # TODO(validate): RUN-ERROR-CODE-UNMAPPED no agno error type reaches the client unmapped;
                # extend the enum for any that do
                logger.warning("[VALIDATE RUN-ERROR-CODE-UNMAPPED] %s: %s", error_type, shown)
                return RunErrorCode.UNKNOWN

    def _handle_run_error(self, agno_event: AgnoRunErrorEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.run_error.

        Returns:
            List containing a RunErrorEvent.
        """
        raw = agno_event.content
        run_id = agno_event.run_id
        # A provider's failure text can quote a key, a token or a URL query string: only its redacted form leaves
        # the adapter. The code is still read from the raw text.
        content = ToolError.redact(raw) if raw else None
        if content is not None and content != raw:
            # TODO(validate): AGNO-RUN-ERROR-REDACT RUN_ERROR and SUBAGENT_ERROR content and the RUN-ERROR-CODE logs
            # carry the provider's failure text redacted, and its code is the one the raw text names
            logger.info("[VALIDATE AGNO-RUN-ERROR-REDACT] run %s failure text masked (%d chars)", run_id, len(content))

        if run_id and run_id in self._subagents:
            # One child failing must not end the parent's run: AG-UI treats RUN_ERROR as
            # terminal for the whole stream, so a member's failure gets its own event.
            events = self._close_content(run_id, timestamp)
            events.extend(self._close_reasoning(run_id, timestamp))
            events.extend(self._close_tool_calls(timestamp, run_id))
            subagent = self._subagents.pop(run_id)
            logger.info("[agno-adapter] SUBAGENT_ERROR name=%s subagent_run_id=%s", subagent[0], run_id)
            events.append(
                SubagentErrorEvent(
                    event=AgentRunEvent.SUBAGENT_ERROR,
                    subagent_run_id=run_id,
                    message=content or "subagent run failed",
                    code=self._error_code(agno_event.error_type, raw, content),
                    timestamp=timestamp,
                    metadata=subagent[1],
                )
            )
            self._settle_held_delegations("")
            if not self._subagents:
                events.extend(self._release_held_delegations(timestamp))
            return events

        # An error ends the stream: leave nothing half-open, or the client renders as many
        # dangling bubbles as there were runs in flight.
        events = self._close_all_content(timestamp)
        events.extend(self._close_all_reasoning(timestamp))
        # AG-UI 1.0: after RUN_ERROR a consumer treats every open invocation and tool call as
        # abandoned and expects no close; a synthetic SUBAGENT_FINISHED would read as success.
        if self._subagents or self._open_tool_calls:
            logger.info(
                "abandoned on RUN_ERROR: subagents=%s tool_calls=%s",
                [(run, name) for run, (name, _) in self._subagents.items()],
                [(call, tool.tool_name) for call, (_, _, tool) in self._open_tool_calls.items()],
            )
            self._subagents.clear()
            self._open_tool_calls.clear()
        self._held_delegations.clear()
        events.append(
            RunErrorEvent(
                event=AgentRunEvent.RUN_ERROR,
                error_type=self._error_code(agno_event.error_type, raw, content),
                content=content,
                error_details=None,
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events

    # ── Reasoning Handlers (native Agno reasoning models) ───────────────

    def _handle_reasoning_started(
        self, agno_event: AgnoReasoningStartedEvent, timestamp: Any
    ) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.reasoning_started.

        Returns:
            List with an optional TextMessageCompletedEvent and a ReasoningStartedEvent.
        """
        _ = agno_event
        events: list[BaseAgentRunEvent] = self._close_content(self._run_key, timestamp)

        reasoning_id = str(uuid.uuid4())
        self._reasonings[self._run_key] = (reasoning_id, self._last_metadata)
        logger.debug("Reasoning started, id=%s", reasoning_id)
        events.append(
            ReasoningStartedEvent(
                event=AgentRunEvent.REASONING_STARTED,
                model=self._models.get(self._run_key),
                reasoning_id=reasoning_id,
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events

    def _handle_reasoning_content_delta(
        self, agno_event: AgnoReasoningContentDeltaEvent, timestamp: Any
    ) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.reasoning_content_delta.

        Returns:
            List containing a ReasoningContentDeltaEvent.
        """
        delta = agno_event.reasoning_content
        if not delta:
            return []
        events: list[BaseAgentRunEvent] = []
        open_reasoning = self._reasonings.get(self._run_key)
        if open_reasoning is None:
            events.extend(self._close_content(self._run_key, timestamp))
            open_reasoning = (str(uuid.uuid4()), self._last_metadata)
            self._reasonings[self._run_key] = open_reasoning
            logger.info("reasoning delta opened sequence %s", open_reasoning[0])
            events.append(
                ReasoningStartedEvent(
                    event=AgentRunEvent.REASONING_STARTED,
                    model=self._models.get(self._run_key),
                    reasoning_id=open_reasoning[0],
                    subagent_run_id=self._subagent_of(self._run_key),
                    timestamp=timestamp,
                    metadata=self._last_metadata,
                )
            )
        events.append(
            ReasoningContentDeltaEvent(
                event=AgentRunEvent.REASONING_CONTENT_DELTA,
                delta=delta,
                reasoning_id=open_reasoning[0],
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events

    def _handle_reasoning_step(self, agno_event: AgnoReasoningStepEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle ``RunEvent.reasoning_step`` — emitted by Agno's ``ReasoningTools``.

        Unlike the native reasoning events (``reasoning_started`` /
        ``reasoning_content_delta`` / ``reasoning_completed``), a
        ``reasoning_step`` may arrive without a preceding
        ``reasoning_started``. This happens when the LLM calls tool-based
        reasoning (``think`` / ``analyze`` from ``ReasoningTools``) rather
        than using the model's built-in extended thinking.

        To comply with the AG-UI protocol — which requires every
        ``REASONING_MESSAGE_CONTENT`` to be wrapped in a
        ``REASONING_START`` … ``REASONING_END`` lifecycle — we auto-open
        a reasoning sequence here if none is active. The sequence is
        auto-closed by the next non-reasoning event (``_handle_run_content``,
        ``_handle_tool_call_started``, etc.) or by ``flush()``.

        A ``ReasoningTools`` step carries the run's reasoning so far: the text an earlier step
        already sent is cut, so each step reaches the front once.

        Returns:
            Optionally a ``ReasoningStartedEvent`` followed by the
            ``ReasoningStepEvent``; empty when the step brings no new text.
        """
        content = agno_event.reasoning_content
        if not content:
            return []
        sent = self._reasoning_steps.get(self._run_key, "")
        self._reasoning_steps[self._run_key] = content
        if sent and content.startswith(sent):
            # TODO(validate): AGNO-REASONING-STEP-DELTA a ReasoningTools step reaches the front once, without
            # the steps sent before it
            # Lengths only: the reasoning is conversation content, and logging it whole grows with every step.
            logger.info(
                "[VALIDATE AGNO-REASONING-STEP-DELTA] run %s step repeats, cut %d of %d chars",
                self._run_key,
                len(sent),
                len(content),
            )
            content = content[len(sent) :]
            if not content:
                return []

        events: list[BaseAgentRunEvent] = self._close_content(self._run_key, timestamp)

        open_reasoning = self._reasonings.get(self._run_key)
        if open_reasoning is None:
            open_reasoning = (str(uuid.uuid4()), self._last_metadata)
            self._reasonings[self._run_key] = open_reasoning
            # TODO(validate): AGNO-REASONING-STEP-OPENER a reasoning sequence a step opens starts under the
            # identity it ends with
            logger.info(
                "[VALIDATE AGNO-REASONING-STEP-OPENER] reasoning %s opened by a step of %s",
                open_reasoning[0],
                self._last_metadata,
            )
            events.append(
                ReasoningStartedEvent(
                    event=AgentRunEvent.REASONING_STARTED,
                    model=self._models.get(self._run_key),
                    reasoning_id=open_reasoning[0],
                    subagent_run_id=self._subagent_of(self._run_key),
                    timestamp=timestamp,
                    metadata=self._last_metadata,
                )
            )

        events.append(
            ReasoningStepEvent(
                event=AgentRunEvent.REASONING_STEP,
                delta=content,
                reasoning_id=open_reasoning[0],
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events

    def _handle_reasoning_completed(
        self, agno_event: AgnoReasoningCompletedEvent, timestamp: Any
    ) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.reasoning_completed.

        Returns:
            List containing a ReasoningCompletedEvent if reasoning was active.
        """
        _ = agno_event
        logger.debug("Reasoning completed")
        return self._close_reasoning(self._run_key, timestamp)

    # ── Tool Call Handlers ──────────────────────────────────────────────

    def _tool_info(self, tool: Any, tool_args: dict[str, Any] | str | None, result: str | None) -> ToolInfo:
        """Build the ToolInfo of one call: technical name plus the user-facing labels.

        ``tool_name`` stays the LLM function name (HITL, loader and frontend-tool dispatch match
        on it). The labels come from the toolkit owning the function; a function no toolkit owns
        (an AG-UI frontend tool, a team member) gets its humanized name and no function label.

        Args:
            tool: The Agno tool execution carrying ``tool_call_id``, ``tool_name`` and ``tool_args``.
            tool_args: Arguments to forward on the event.
            result: Tool result to forward on the event.

        Returns:
            The ToolInfo carried by the tool-call event.
        """
        name = tool.tool_name
        toolkit = self._toolkits.get(name) if name else None
        labels: tuple[str | None, str | None] = (
            toolkit.display_labels(name, tool.tool_args)
            if toolkit is not None
            else (ToolInfo.humanize(name) if name else None, None)
        )
        return ToolInfo(
            tool_call_id=tool.tool_call_id,
            tool_name=name,
            tool_args=tool_args,
            result=result,
            tool_display_name=labels[0],
            function_display_name=labels[1],
        )

    def _handle_tool_call_started(
        self, agno_event: AgnoToolCallStartedEvent, timestamp: Any
    ) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.tool_call_started.

        Returns:
            List of any needed closing events and a ToolCallStartedEvent.
        """
        # Only this run's sequences: a member calling a tool must not truncate a sibling's
        # message.
        events: list[BaseAgentRunEvent] = self._close_reasoning(self._run_key, timestamp)
        events.extend(self._close_content(self._run_key, timestamp))

        tool = agno_event.tool
        tool_info = None
        if tool:
            tool_info = self._tool_info(tool, tool.tool_args, None)
            if tool.tool_call_id:
                self._open_tool_calls[tool.tool_call_id] = (self._run_key, self._last_metadata, tool_info)
        events.append(
            ToolCallStartedEvent(
                event=AgentRunEvent.TOOL_CALL_STARTED,
                model=self._models.get(self._run_key),
                tool=tool_info,
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events

    def _handle_tool_call_completed(
        self, agno_event: AgnoToolCallCompletedEvent, timestamp: Any
    ) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.tool_call_completed.

        Returns:
            List containing a ToolCallCompletedEvent.
        """
        tool = agno_event.tool
        tool_call_id = tool.tool_call_id if tool else None
        if tool_call_id:
            self._closed_tool_call_ids.add(tool_call_id)
            self._open_tool_calls.pop(tool_call_id, None)

        content = agno_event.content
        if tool is not None and tool.tool_call_error:
            # Agno flags a raised tool on the completed event, then sends a tool_call_error
            # that the closed-id check drops — so the failure is surfaced here. Its text is the str() of an
            # in-process tool's exception: redacted like a module tool's failure, for the front, the run state
            # and the log alike.
            error = ToolError.redact(str(tool.result)) if tool.result else None
            # TODO(validate): AGNO-TOOL-ERROR-REDACT an in-process tool's failure reaches the front, the run state and
            # the log without a credential
            logger.info(
                "[VALIDATE AGNO-TOOL-ERROR-REDACT] tool %s (id=%s) failed: %s", tool.tool_name, tool_call_id, error
            )
            return [
                ToolCallErrorEvent(
                    event=AgentRunEvent.TOOL_CALL_ERROR,
                    tool=self._tool_info(tool, tool.tool_args, error),
                    error_message=error,
                    subagent_run_id=self._subagent_of(self._run_key),
                    timestamp=timestamp,
                    metadata=self._last_metadata,
                )
            ]
        completed = ToolCallCompletedEvent(
            event=AgentRunEvent.TOOL_CALL_COMPLETED,
            tool=self._tool_info(tool, tool.tool_args, tool.result) if tool else None,
            content=str(content) if content else None,
            subagent_run_id=self._subagent_of(self._run_key),
            timestamp=timestamp,
            metadata=self._last_metadata,
        )
        if self._is_paused and tool is not None and _MEMBER_PAUSE_MARKER in str(tool.result or "").lower():
            # Whether anyone is really waiting is only known later: the runner may resolve the
            # pause itself. Same order as any delegation then: the member finishes, the call closes.
            self._held_delegations.append(completed)
            return []
        return [completed]

    def _handle_run_paused(self, agno_event: AgnoRunPausedEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle ``RunEvent.run_paused`` — HITL pause on external tool execution.

        Agno suppresses tool_call_started/completed for tools with
        ``external_execution=True``; we re-emit them so the front sees
        the call.

        Returns:
            Synthesized tool-call events for the paused external tools.
        """
        # A member's pause reaches the team as a run_paused of its own, ahead of the team's, and
        # only suspends that member: its siblings stream on and the delegation call stays open.
        run_key = self._run_key if agno_event.parent_run_id else None
        events: list[BaseAgentRunEvent]
        if run_key is None:
            events = self._close_all_reasoning(timestamp)
            events.extend(self._close_all_content(timestamp))
        else:
            events = self._close_reasoning(run_key, timestamp)
            events.extend(self._close_content(run_key, timestamp))

        tools = agno_event.tools or []
        requirements = agno_event.requirements or []

        self._is_paused = True
        self._paused_tool_executions = list(tools)
        self._paused_requirements = list(requirements)

        # Only synthesize for external tools; server-side ones already streamed.
        seen_ids: set[str] = set()
        for tool_exec in tools:
            # A resolved one is on the paused run too, when a member pauses again after the
            # user answered: announcing it would ask the same question twice.
            if not tool_exec.external_execution_required or tool_exec.result is not None:
                continue
            tool_call_id = tool_exec.tool_call_id
            if not tool_call_id or tool_call_id in seen_ids:
                continue
            seen_ids.add(tool_call_id)
            tool_info = self._tool_info(tool_exec, tool_exec.tool_args, None)
            self._closed_tool_call_ids.add(tool_call_id)
            opened = self._open_tool_calls.pop(tool_call_id, None)
            if opened is not None:
                # Agno already streamed its start: close that call, never open the id twice.
                self._paused_calls[tool_call_id] = (opened[2], self._subagent_of(opened[0]), opened[1])
                events.append(
                    ToolCallCompletedEvent(
                        event=AgentRunEvent.TOOL_CALL_COMPLETED,
                        tool=opened[2],
                        content=None,
                        subagent_run_id=self._subagent_of(opened[0]),
                        timestamp=timestamp,
                        metadata=opened[1],
                    )
                )
                continue
            logger.debug(
                "Synthesizing tool-call events for external_execution tool %s (id=%s)",
                tool_info.tool_name,
                tool_call_id,
            )
            subagent_run_id = self._subagent_of(self._run_key)
            self._paused_calls[tool_call_id] = (tool_info, subagent_run_id, None)
            events.extend((
                ToolCallStartedEvent(
                    event=AgentRunEvent.TOOL_CALL_STARTED,
                    model=self._models.get(self._run_key),
                    tool=tool_info,
                    subagent_run_id=subagent_run_id,
                    timestamp=timestamp,
                    metadata=None,
                ),
                ToolCallCompletedEvent(
                    event=AgentRunEvent.TOOL_CALL_COMPLETED,
                    tool=tool_info,
                    content=None,
                    subagent_run_id=subagent_run_id,
                    timestamp=timestamp,
                    metadata=None,
                ),
            ))
        # Any other call still open cannot complete across the pause.
        events.extend(self._close_tool_calls(timestamp, run_key))
        return events

    def _handle_tool_call_error(self, agno_event: AgnoToolCallErrorEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.tool_call_error.

        Returns:
            List containing a ToolCallErrorEvent, or empty if already closed.
        """
        tool = agno_event.tool
        tool_call_id = tool.tool_call_id if tool else None

        if tool_call_id and tool_call_id in self._closed_tool_call_ids:
            logger.debug("Skipping duplicate ToolCallError for tool %s", tool_call_id)
            return []

        tool_info = None
        if tool:
            tool_info = self._tool_info(tool, None, None)

        if tool_call_id:
            self._closed_tool_call_ids.add(tool_call_id)
            self._open_tool_calls.pop(tool_call_id, None)

        # agno puts the text in ``error``, the str() of the tool's exception; ``content`` stays None.
        error = ToolError.redact(agno_event.error) if agno_event.error else None
        # TODO(validate): AGNO-TOOL-ERROR-TEXT a tool_call_error that arrives alone reaches the front with agno's text
        logger.info(
            "[VALIDATE AGNO-TOOL-ERROR-TEXT] [VALIDATE AGNO-TOOL-ERROR-REDACT] tool call %s failed alone: %s",
            tool_call_id,
            error,
        )
        return [
            ToolCallErrorEvent(
                event=AgentRunEvent.TOOL_CALL_ERROR,
                tool=tool_info,
                error_message=error,
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        ]

    def flush(self) -> list[BaseAgentRunEvent]:
        """Emit closing events for any active sequences at end of stream.

        A stream that ended paused closes its delegations as ``suspended``. Only the caller knows
        whether a pause really goes out to the client: one it resolves itself goes through
        :meth:`resume` instead, and never reaches this.

        Returns:
            List of closing events (empty if nothing is active).
        """
        if self._messages:
            logger.debug("Flushing %d active content sequence(s)", len(self._messages))
        if self._reasonings:
            logger.debug("Flushing %d active reasoning sequence(s)", len(self._reasonings))
        if self._subagents:
            logger.debug("Flushing %d open subagent(s)", len(self._subagents))
        events: list[BaseAgentRunEvent] = self._close_all_content(None)
        events.extend(self._close_all_reasoning(None))
        events.extend(self._close_tool_calls(None, None))
        if self._is_paused:
            # The pause goes out to the client: the marker is true, nothing replaces it.
            events.extend(self._held_delegations)
            self._held_delegations = []
        events.extend(self._release_held_delegations(None))
        # The stream ends here but each open delegation may continue under the same id on resume.
        # TODO(validate): AGUI-SUBAGENT-SUSPENDED open subagents close as suspended on a HITL pause
        if self._is_paused and self._subagents:
            logger.info(
                "[VALIDATE AGUI-SUBAGENT-SUSPENDED] suspending on pause: %s",
                [(run, name) for run, (name, _) in self._subagents.items()],
            )
        events.extend(self._close_subagents(None, outcome="suspended" if self._is_paused else None))
        return events

    def _release_held_delegations(self, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Close the delegations held across a pause, with what their members really returned.

        Args:
            timestamp: Timestamp to stamp on the closing events.

        Returns:
            One ToolCallCompletedEvent per held delegation, empty when none is held.
        """
        events: list[BaseAgentRunEvent] = []
        for event in self._held_delegations:
            result = event.tool.result if event.tool is not None else None
            # TODO(validate): AGNO-HELD-DELEGATION-RESULT a delegation held across an in-process pause closes with
            # every member's answer, those given before the pause included, and no pause marker
            logger.info(
                "[VALIDATE AGNO-HELD-DELEGATION-RESULT] held delegation %s closes with a %d-char result",
                event.tool.tool_call_id if event.tool is not None else None,
                len(result or ""),
            )
            events.append(event.model_copy(update={"content": result, "timestamp": timestamp}))
        self._held_delegations = []
        return events

    def _settle_held_delegations(self, answer: str) -> None:
        """Put the answer of the member that just ended in place of its pause marker in each held delegation.

        The replacement ``AgnoHitlRunner._settle_delegation`` makes in the leader's own run, so a held
        delegation's result reads as the leader reads it, the answers given before the pause kept. A
        member that ended without an answer leaves nothing in place of its marker.

        Args:
            answer: What the member of ``self._last_metadata`` returned; empty when it returned nothing.
        """
        name = (self._last_metadata or {}).get("name")
        for event in self._held_delegations:
            if event.tool is not None and event.tool.result:
                event.tool.result = (
                    event.tool.result.replace(
                        f"Member '{name}' requires human input before continuing.", answer
                    ).replace(
                        f"Agent {name}: Requires human input before continuing.",
                        f"Agent {name}: {answer}" if answer else "",
                    )
                    or None
                )

    def _close_reasoning(self, run_key: str, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Close one run's reasoning sequence.

        The closing event carries the metadata of whoever *opened* the sequence, so a
        consumer filtering on ``parent_run_id`` keeps start and end together.

        Args:
            run_key: Run whose sequence to close.
            timestamp: Timestamp to stamp on the closing event.

        Returns:
            List of closing events (empty if that run has no open reasoning).
        """
        open_reasoning = self._reasonings.pop(run_key, None)
        if open_reasoning is None:
            return []

        return [
            ReasoningCompletedEvent(
                event=AgentRunEvent.REASONING_COMPLETED,
                reasoning_id=open_reasoning[0],
                subagent_run_id=self._subagent_of(run_key),
                timestamp=timestamp,
                metadata=open_reasoning[1],
            )
        ]

    def _close_all_reasoning(self, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Close every open reasoning sequence, innermost first.

        Args:
            timestamp: Timestamp to stamp on the closing events.

        Returns:
            List of closing events, empty when none is open.
        """
        return [
            event for run_key in reversed(list(self._reasonings)) for event in self._close_reasoning(run_key, timestamp)
        ]

    def _close_subagents(self, timestamp: Any, outcome: Literal["suspended"] | None = None) -> list[BaseAgentRunEvent]:
        """Close every delegation still in flight, innermost first.

        AG-UI refuses RUN_FINISHED while any subagent is still active, so nothing may be
        left open when the top-level run ends.

        Args:
            timestamp: Timestamp to stamp on the closing events.
            outcome: ``suspended`` when the stream pauses for outside input; None means success.

        Returns:
            List of SubagentFinishedEvent, empty when none is open.
        """
        events: list[BaseAgentRunEvent] = [
            SubagentFinishedEvent(
                event=AgentRunEvent.SUBAGENT_FINISHED,
                subagent_run_id=run_id,
                result=None,
                outcome=outcome,
                timestamp=timestamp,
                metadata=metadata,
            )
            for run_id, (_, metadata) in reversed(list(self._subagents.items()))
        ]
        self._subagents.clear()
        return events

    def _close_tool_calls(self, timestamp: Any, run_key: str | None) -> list[BaseAgentRunEvent]:
        """Close tool calls that never completed, as errors attributed to whoever opened them.

        Args:
            timestamp: Timestamp to stamp on the closing events.
            run_key: Close only this run's calls; None closes every open call.

        Returns:
            One ToolCallErrorEvent per closed call.
        """
        closing = [call for call, (key, _, _) in self._open_tool_calls.items() if run_key is None or key == run_key]
        events: list[BaseAgentRunEvent] = []
        for call in closing:
            key, metadata, tool = self._open_tool_calls.pop(call)
            logger.info("closing unfinished tool call %s (%s)", call, tool.tool_name)
            self._closed_tool_call_ids.add(call)
            events.append(
                ToolCallErrorEvent(
                    event=AgentRunEvent.TOOL_CALL_ERROR,
                    tool=tool,
                    error_message="tool call did not complete before its run ended",
                    subagent_run_id=self._subagent_of(key),
                    timestamp=timestamp,
                    metadata=metadata,
                )
            )
        return events

    def _close_content(self, run_key: str, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Close one run's text message sequence.

        The closing event carries the metadata of whoever *opened* the message, so a
        consumer filtering on ``parent_run_id`` keeps start and end together.

        Args:
            run_key: Run whose sequence to close.
            timestamp: Timestamp to stamp on the closing event.

        Returns:
            List of closing events (empty if that run has no open message).
        """
        open_message = self._messages.pop(run_key, None)
        if open_message is None:
            return []

        return [
            TextMessageCompletedEvent(
                event=AgentRunEvent.TEXT_MESSAGE_COMPLETED,
                message_id=open_message[0],
                subagent_run_id=self._subagent_of(run_key),
                timestamp=timestamp,
                metadata=open_message[1],
            )
        ]

    def _close_all_content(self, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Close every open text message, innermost first.

        Args:
            timestamp: Timestamp to stamp on the closing events.

        Returns:
            List of closing events, empty when none is open.
        """
        return [
            event for run_key in reversed(list(self._messages)) for event in self._close_content(run_key, timestamp)
        ]

    def _source_event(self, payload: Any, timestamp: Any) -> SourceCitationEvent | None:
        """Validate one source payload into a ``source_citation`` event.

        Args:
            payload: ``{url, title?, description?}`` as received.
            timestamp: Event timestamp.

        Returns:
            The event, or None when the payload is invalid (logged and dropped).
        """
        try:
            citation = SourceCitation.model_validate(payload)
        except ValidationError as exc:
            logger.warning("Dropped source citation %r: %s", payload, exc)
            return None
        return SourceCitationEvent(
            event=AgentRunEvent.CUSTOM,
            name="source_citation",
            value=citation,
            subagent_run_id=self._subagent_of(self._run_key),
            timestamp=timestamp,
            metadata=self._last_metadata,
        )

    def _citations(
        self, agno_event: AgnoRunContentEvent | AgnoRunCompletedEvent, timestamp: Any
    ) -> list[BaseAgentRunEvent]:
        """Convert the model-native ``citations.urls`` not yet emitted in this run.

        Returns:
            One SourceCitationEvent per new URL.
        """
        citations = agno_event.citations
        if citations is None or not citations.urls:
            return []
        events: list[BaseAgentRunEvent] = []
        for cite in citations.urls:
            if not cite.url:
                logger.warning("Dropped source citation without url: title=%r", cite.title)
                continue
            if cite.url in self._cited_urls:
                continue
            self._cited_urls.add(cite.url)
            event = self._source_event({"url": cite.url, "title": cite.title}, timestamp)
            if event is not None:
                events.append(event)
        return events

    def _handle_custom_event(self, agno_event: AgnoRunEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.custom_event — agno stores the tool's kwargs as attributes.

        Returns:
            A SourceCitationEvent for ``source_citation``, a generic CustomEvent otherwise,
            or empty when the event is unnamed or its source is invalid.
        """
        data = agno_event.__dict__
        name = data.get("name")
        if not name:
            logger.debug("Skipping unnamed agno custom event: %r", data)
            return []
        if name == "source_citation":
            event = self._source_event(data.get("value"), timestamp)
            return [event] if event is not None else []
        return [
            CustomEvent(
                event=AgentRunEvent.CUSTOM,
                name=name,
                value=data.get("value"),
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        ]

    def _handle_compaction(self, agno_event: AgnoRunEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Forward agno's CompactionStarted / CompactionCompleted as ``compaction_*`` custom events.

        Returns:
            One CustomEvent; a completed fold's value carries ``messages_compacted``,
            ``tokens_before``, ``tokens_after`` and ``archived``.
        """
        data = agno_event.__dict__
        completed = data.get("event") == "CompactionCompleted"
        return [
            CustomEvent(
                event=AgentRunEvent.CUSTOM,
                name="compaction_completed" if completed else "compaction_started",
                value={
                    key: data.get(key) for key in ("messages_compacted", "tokens_before", "tokens_after", "archived")
                }
                if completed
                else {},
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        ]

    def _handle_run_content(self, agno_event: AgnoRunContentEvent, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Handle RunEvent.run_content — the core state machine.

        Non-empty content opens or extends its sequence; empty strings close it.

        Returns:
            DigitalKin events for this chunk.
        """
        events = self._citations(agno_event, timestamp)

        reasoning_content = agno_event.reasoning_content
        content = agno_event.content

        if reasoning_content is not None:
            events.extend(self._process_reasoning_content(reasoning_content, timestamp))

        if content is not None:
            events.extend(self._process_text_content(content, timestamp))

        if reasoning_content is None and content is None:
            logger.debug("run_content with no content, skipping")

        return events

    def _process_reasoning_content(self, reasoning_content: str, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Process reasoning_content from a run_content event.

        Returns:
            List of reasoning lifecycle and content events.
        """
        if not reasoning_content:
            return self._close_reasoning(self._run_key, timestamp)

        events: list[BaseAgentRunEvent] = self._close_content(self._run_key, timestamp)

        open_reasoning = self._reasonings.get(self._run_key)
        if open_reasoning is None:
            open_reasoning = (str(uuid.uuid4()), self._last_metadata)
            logger.debug("Reasoning auto-started, id=%s", open_reasoning[0])
            events.append(
                ReasoningStartedEvent(
                    event=AgentRunEvent.REASONING_STARTED,
                    model=self._models.get(self._run_key),
                    reasoning_id=open_reasoning[0],
                    subagent_run_id=self._subagent_of(self._run_key),
                    timestamp=timestamp,
                    metadata=self._last_metadata,
                )
            )
            self._reasonings[self._run_key] = open_reasoning

        events.append(
            ReasoningContentDeltaEvent(
                event=AgentRunEvent.REASONING_CONTENT_DELTA,
                delta=reasoning_content,
                reasoning_id=open_reasoning[0],
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events

    def _process_text_content(self, content: str, timestamp: Any) -> list[BaseAgentRunEvent]:
        """Process text content from a run_content event.

        Returns:
            List of text message lifecycle and content events.
        """
        if not content:
            return self._close_content(self._run_key, timestamp)

        events: list[BaseAgentRunEvent] = self._close_reasoning(self._run_key, timestamp)
        if events:
            logger.debug("Reasoning auto-completed (text content arrived)")

        open_message = self._messages.get(self._run_key)
        if open_message is None:
            # ``name`` is a display label; ``subagent_run_id`` is what actually attributes the
            # bubble, so members sharing a name no longer need disambiguating.
            meta = self._last_metadata or {}
            open_message = (str(uuid.uuid4()), self._last_metadata)
            events.append(
                TextMessageStartedEvent(
                    event=AgentRunEvent.TEXT_MESSAGE_STARTED,
                    model=self._models.get(self._run_key),
                    message_id=open_message[0],
                    name=meta.get("name") if meta.get("parent_run_id") else None,
                    subagent_run_id=self._subagent_of(self._run_key),
                    timestamp=timestamp,
                    metadata=self._last_metadata,
                )
            )
            self._messages[self._run_key] = open_message

        events.append(
            RunContentEvent(
                event=AgentRunEvent.RUN_CONTENT,
                content=str(content),
                message_id=open_message[0],
                reasoning_content=None,
                content_type=None,
                subagent_run_id=self._subagent_of(self._run_key),
                timestamp=timestamp,
                metadata=self._last_metadata,
            )
        )
        return events
