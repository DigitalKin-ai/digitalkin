"""HITL runner for Agno agents and teams with AG-UI frontend tools.

Pauses on external tool calls, persists the run via storage, and
resumes via ``acontinue_run`` once the front replies.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import time
from typing import TYPE_CHECKING, Any, ClassVar
from uuid import uuid4

from ag_ui.core.events import RunFinishedSuccessOutcome
from ag_ui.core.types import (
    AssistantMessage as AgUiAssistantMessage,
)
from ag_ui.core.types import (
    ContentPart,
    DataSource,
    ImagePart,
    TextPart,
    ToolMessage,
    UserMessage,
)
from ag_ui.core.types import (
    FunctionCall as AgUiFunctionCall,
)
from ag_ui.core.types import (
    ToolCall as AgUiToolCall,
)
from agno.db.base import SessionType
from agno.media import Image
from agno.models.message import Message as AgnoMessage
from agno.run.agent import RunCompletedEvent as AgentRunCompleted
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.run.team import RunCompletedEvent as TeamRunCompleted
from agno.run.team import TeamRunOutput
from agno.team import Team
from agno.utils.team import get_member_id
from pydantic import BaseModel, ConfigDict, Field

from digitalkin.community.agno.db import StorageDb
from digitalkin.community.agno.models import AgUiRunInput, PauseInfo
from digitalkin.community.agno.toolkits.connection import ConnectionCatalog
from digitalkin.models.settings.agui import get_agui_settings

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Coroutine

    from ag_ui.core.types import Message as AgUiMessage
    from ag_ui.core.types import Tool as AgUiTool
    from agno.agent import Agent

    from digitalkin.community.agno.toolkits.base import DkToolkit
    from digitalkin.community.agno.toolkits.registry.loader.kit import LoadManager
    from digitalkin.models.events import BaseAgentRunEvent
    from digitalkin.models.module import ModuleContext
    from digitalkin.services.storage import StorageStrategy

logger = logging.getLogger(__name__)

_PAUSED_RUNS_COLLECTION = "paused_runs"
_AWAITING_STATUS = "awaiting_tool_result"


class PausedRunRecord(BaseModel):
    """Snapshot of an Agno run paused on external tool execution."""

    model_config = ConfigDict(extra="allow")

    thread_id: str
    run_id: str
    pending_tool_call_ids: list[str] = Field(default_factory=list)
    payload: dict[str, Any] = Field(default_factory=dict, description="RunOutput.to_dict()")
    loader_instructions: str | None = None
    """The connection list the paused run's stored system message holds."""


HITL_STORAGE_CONFIG: dict[str, type[BaseModel]] = {_PAUSED_RUNS_COLLECTION: PausedRunRecord}
"""Storage config fragment for the ``paused_runs`` collection."""


class PausedRunStore:
    """Storage wrapper for the ``paused_runs`` collection."""

    COLLECTION: ClassVar[str] = _PAUSED_RUNS_COLLECTION

    def __init__(self, storage: StorageStrategy) -> None:
        """Initialize the store.

        Args:
            storage: The module's storage strategy. The ``paused_runs``
                collection must be registered with :class:`PausedRunRecord`
                (see :data:`HITL_STORAGE_CONFIG`).
        """
        self._storage = storage

    async def save(
        self, run_output: RunOutput | TeamRunOutput, thread_id: str, loader_instructions: str | None = None
    ) -> PauseInfo:
        """Serialize and store a paused ``RunOutput`` or ``TeamRunOutput``.

        Args:
            run_output: The paused Agno run (``is_paused=True``).
            thread_id: AG-UI thread identifier (the record key).
            loader_instructions: The ``load_manager`` instructions the run's system message holds.

        Returns:
            A :class:`PauseInfo` describing what was persisted.
        """
        # Use run_output.tools (not requirements): Agno only emits a
        # RunRequirement for the last tool in each paused batch.
        seen: set[str] = set()
        pending: list[str] = []
        for tool in run_output.tools or []:
            tid = tool.tool_call_id
            # Skip tools already resolved in-process (e.g. a load_manager call handled by the
            # runner): only genuinely unresolved external tools go to the front.
            if tid and tid not in seen and tool.external_execution_required and tool.result is None:
                seen.add(tid)
                pending.append(tid)
        payload = run_output.to_dict()
        # History messages are re-fetched from the session by continue_run; events are not replayed.
        messages = payload.get("messages") or []
        history = [m for m in messages if m.get("from_history")]
        if history:
            payload["messages"] = [m for m in messages if not m.get("from_history")]
        events = payload.pop("events", None) or []
        logger.info(
            "thread_id=%s dropped %d history message(s) %s and %d event(s)",
            thread_id,
            len(history),
            [(m.get("id"), m.get("role")) for m in history],
            len(events),
        )
        record = PausedRunRecord(
            thread_id=thread_id,
            run_id=run_output.run_id or "",
            pending_tool_call_ids=pending,
            payload=payload,
            loader_instructions=loader_instructions,
        )
        await self._storage.upsert(
            collection=self.COLLECTION,
            record_id=thread_id,
            data=record.model_dump(),
        )
        logger.info(
            "PausedRunStore: saved thread_id=%s run_id=%s pending=%s",
            thread_id,
            record.run_id,
            pending,
        )
        return PauseInfo(
            thread_id=thread_id,
            run_id=record.run_id,
            pending_tool_call_ids=pending,
        )

    async def load(self, thread_id: str) -> PausedRunRecord | None:
        """Fetch the paused run record for a thread, or ``None``.

        Args:
            thread_id: AG-UI thread identifier.

        Returns:
            The :class:`PausedRunRecord` if one exists, else ``None``.
        """
        record = await self._storage.read(collection=self.COLLECTION, record_id=thread_id)
        if record is None:
            return None
        return PausedRunRecord.model_validate(record.data)

    async def delete(self, thread_id: str) -> None:
        """Remove the paused run record for a thread."""
        await self._storage.remove(collection=self.COLLECTION, record_id=thread_id)


class HitlEvents:
    """AG-UI message conversion and event emission for the HITL flow."""

    @staticmethod
    def agno_messages_to_agui(agno_messages: list[AgnoMessage]) -> list[AgUiMessage]:  # ruff: ignore[complex-structure]
        """Convert Agno messages into AG-UI messages.

        Drops system/developer/reasoning; reshapes assistant ``tool_calls``
        into AG-UI :class:`~ag_ui.core.types.ToolCall` objects.

        Args:
            agno_messages: Value of ``RunOutput.messages`` at pause time.

        Returns:
            AG-UI :class:`~ag_ui.core.types.Message` instances.
        """
        result: list[AgUiMessage] = []
        for msg in agno_messages:
            content = msg.content
            if isinstance(content, list):
                texts: list[str] = []
                for part in content:
                    if isinstance(part, dict) and part.get("type") == "text":
                        texts.append(part.get("text") or "")
                    else:
                        logger.info(
                            "agno message %s (%s): non-text part not converted: %.500r",
                            msg.id,
                            msg.role,
                            part,
                        )
                content = " ".join(texts)

            if msg.role == "user":
                result.append(UserMessage(id=msg.id, content=content or ""))
            elif msg.role == "assistant":
                agui_tool_calls: list[AgUiToolCall] = []
                for tc in msg.tool_calls or []:
                    tc_id = tc.get("id")
                    func = tc.get("function")
                    if not tc_id or not isinstance(func, dict) or not func.get("name"):
                        logger.info("Dropped agno tool call without id or function name on %s: %.500r", msg.id, tc)
                        continue
                    func_args = func.get("arguments")
                    if not isinstance(func_args, str):
                        func_args = json.dumps(func_args) if func_args is not None else "{}"
                    agui_tool_calls.append(
                        AgUiToolCall(id=tc_id, function=AgUiFunctionCall(name=func["name"], arguments=func_args))
                    )
                result.append(
                    AgUiAssistantMessage(id=msg.id, content=content or None, tool_calls=agui_tool_calls or None)
                )
            elif msg.role == "tool":
                if not msg.tool_call_id:
                    logger.info("Dropped agno tool message %s without tool_call_id: %.500r", msg.id, content)
                    continue
                result.append(ToolMessage(id=msg.id, tool_call_id=msg.tool_call_id, content=content or ""))
        return result

    @staticmethod
    async def emit_messages_snapshot(
        context: ModuleContext,
        messages: list[AgUiMessage],
    ) -> None:
        """Emit an AG-UI ``MessagesSnapshot`` event.

        Typically called just before :func:`emit_awaiting_tool_result` on a
        paused run so the front has an authoritative view of the conversation
        (including the assistant message carrying the frontend ``tool_calls``,
        which cannot be reconstructed from the streamed tool-call events alone).

        Args:
            context: Current module context.
            messages: List of AG-UI messages, typically produced by
                :func:`agno_messages_to_agui` from ``RunOutput.messages``.
        """
        if not messages:
            return

        from ag_ui.core.events import MessagesSnapshotEvent as AgUiMessagesSnapshotEvent

        from digitalkin.models.module.ag_ui import (
            AgUiMessagesSnapshotOutput,
            AgUiOutput,
        )

        output = AgUiOutput(
            root=AgUiMessagesSnapshotOutput(
                event=AgUiMessagesSnapshotEvent(messages=messages),
            )
        )
        await context.callbacks.send_message(output)
        logger.info("emit_messages_snapshot: sent %d message(s)", len(messages))

    @staticmethod
    async def emit_awaiting_tool_result(
        context: ModuleContext,
        *,
        thread_id: str,
        run_id: str,
        pending_tool_call_ids: list[str],
    ) -> None:
        """Emit an AG-UI ``RunFinished`` for a run that stopped on frontend tool calls.

        Per AG-UI 1.0 such a run is completed, not interrupted: the success outcome names the
        unanswered calls in ``pendingToolCallIds`` and the front answers them with ``ToolMessage``s
        in the next run's input. The legacy ``result.status="awaiting_tool_result"`` is kept for
        existing clients. When an AG-UI run is open, its state first moves the tools to
        ``awaiting_input`` and the run to ``completed``.

        Args:
            context: Current module context.
            thread_id: AG-UI thread identifier.
            run_id: Run identifier to echo back in the finished event.
            pending_tool_call_ids: The ``tool_call_id`` values the front must
                execute and resolve — echoed in ``result.pending_tool_call_ids``
                so the front can match them.
        """
        from ag_ui.core.events import RunFinishedEvent as AgUiRunFinishedEvent

        from digitalkin.models.module.ag_ui import (
            AgUiOutput,
            AgUiRunFinishedOutput,
        )

        run = context.agui_run
        usage = None
        if run is not None and run.open:
            usage = run.close()
            tools = run.state["tools"]
            await run.update(
                context,
                *((("tools", tid, "status"), "awaiting_input") for tid in pending_tool_call_ids if tid in tools),
                (("run", "status"), "completed"),
            )
        # TODO(validate): AGUI-PENDING-TOOLS the front pauses on success + pendingToolCallIds and resumes
        logger.info(
            "[VALIDATE AGUI-PENDING-TOOLS] run %s of thread %s finishes as success, pending %s",
            run_id,
            thread_id,
            pending_tool_call_ids,
        )
        output = AgUiOutput(
            root=AgUiRunFinishedOutput(
                event=AgUiRunFinishedEvent(
                    thread_id=thread_id,
                    run_id=run_id,
                    outcome=(
                        RunFinishedSuccessOutcome(pending_tool_call_ids=pending_tool_call_ids)
                        if pending_tool_call_ids
                        else None
                    ),
                    usage=usage,
                    result={
                        "status": _AWAITING_STATUS,
                        "pending_tool_call_ids": pending_tool_call_ids,
                    },
                )
            )
        )
        await context.callbacks.send_message(output)


class AgnoHitlRunner:
    """Runs an Agno agent or team and persists/resumes paused runs on external tools.

    A ``Team`` host round-trips ``TeamRunOutput``; a member's ``load_manager`` pause, which Agno
    lifts onto the team run as a requirement tagged with the member id, is resolved with that
    member's own :class:`LoadManager`.
    """

    MAX_AUTO_CONTINUES: ClassVar[int] = 100
    """In-process ``load_manager`` continues of one run: a long task loads many tools, a reload loop
    never ends, and each continue also resets Agno's ``tool_call_limit``. Past it the run ends on
    RUN_ERROR ``AUTO_CONTINUE_LIMIT``."""

    def __init__(
        self,
        *,
        agent: Agent | Team,
        storage: StorageStrategy | None = None,
        store: PausedRunStore | None = None,
        dependency_key: str = "agui_tools",
        tool_loader: LoadManager | None = None,
    ) -> None:
        """Initialize the runner.

        Args:
            agent: Agno agent or team built with ``tools=make_tools_factory(...)``
                and ``cache_callables=False``.
            storage: If provided without ``store``, a :class:`PausedRunStore`
                is built automatically.
            store: Pre-built paused-run store; wins over ``storage``.
            dependency_key: Agno dependencies key carrying the AG-UI tool
                list (must match :func:`make_tools_factory`).
            tool_loader: The :class:`LoadManager` bound to the agent's tool list.
                When present, a ``load_manager`` pause is resolved and the run
                auto-continues instead of surfacing to the front. When omitted, the
                runner locates it in ``agent.tools`` itself — otherwise a
                ``load_manager`` pause would surface to the front as a frontend tool no
                client implements, wedging the thread.

        Raises:
            ValueError: If neither ``storage`` nor ``store`` is provided.
        """
        if store is None:
            if storage is None:
                msg = "AgnoHitlRunner requires either `storage` or `store`."
                raise ValueError(msg)
            store = PausedRunStore(storage)
        if tool_loader is None:
            # vars(): test fakes may not carry a tools attribute at all.
            tool_loader = self._find_loader(vars(agent).get("tools"))
        self._agent = agent
        self._requests: set[asyncio.Task[None]] = set()
        self._run_output_cls: type[RunOutput | TeamRunOutput] = TeamRunOutput if isinstance(agent, Team) else RunOutput
        self._store = store
        self._dependency_key = dependency_key
        self._tool_loader = tool_loader
        # Set while a continue is in flight, so _restore_tools can put the factory back.
        self._tools_factory: Any = None

    def _resolve_tools_for_continue(self, agui_tools: list[AgUiTool] | None) -> None:
        """Hand Agno a concrete tool list for the ``acontinue_run`` about to be issued.

        A Team's async ``acontinue_run`` never resolves a callable ``tools`` factory, so the
        continued leader would run with an empty function map and every call — not just the
        freshly loaded one — would come back as "the requested tool does not exist".

        Args:
            agui_tools: Frontend tools to merge in, exactly as the factory would.
        """
        from digitalkin.community.agno.agui_tools import AguiTools

        factory = vars(self._agent).get("tools")
        if not callable(factory) or isinstance(factory, list):
            return
        if self._tools_factory is None:
            self._tools_factory = factory
        self._agent.tools = [
            *factory(None),
            *[AguiTools.agui_tool_to_external_function(tool) for tool in agui_tools or []],
        ]

    def _restore_tools(self) -> None:
        """Put the tools factory back after a continue, if one was swapped out.

        The factory is the steady state: it merges each turn's AG-UI frontend tools on the
        next run, so leaving the resolved list in place would freeze this turn's set.
        """
        if self._tools_factory is not None:
            self._agent.tools = self._tools_factory
            self._tools_factory = None

    @staticmethod
    def _find_loader(tools: Any) -> LoadManager | None:
        """Locate the LoadManager in an agent's tools so its pauses auto-resolve.

        Args:
            tools: ``agent.tools`` — the tools list, or a ``make_tools_factory`` callable.

        Returns:
            The first LoadManager found, or ``None`` when no loader is wired.
        """
        # Lazy import: importing the toolkits package here would load it with every
        # ``digitalkin.community.agno`` import (same convention as the rest of community.agno).
        from digitalkin.community.agno.toolkits.registry.loader.kit import LoadManager

        return LoadManager.find(tools)

    def _toolkit_map(self) -> dict[str, DkToolkit]:
        """Map each function of the agent's live DkToolkits to its toolkit, to label tool calls.

        Built from the current tool list, so a toolkit loaded by ``load_manager`` is labelled on
        the auto-continue that follows. Team members' tools are not listed and fall back to
        humanized names in the adapter.

        Returns:
            Function name -> owning toolkit.
        """
        from digitalkin.community.agno.toolkits.base import DkToolkit

        tools = vars(self._agent).get("tools")
        if callable(tools) and not isinstance(tools, list):
            # Labels are cosmetic: a custom factory that needs a real run context must not fail the run.
            try:
                tools = tools(None)
            except Exception:
                logger.warning(
                    "AgnoHitlRunner: tools factory failed without a run context, tool labels fall back",
                    exc_info=True,
                )
                return {}
        if not isinstance(tools, list):
            return {}
        return {
            name: tool
            for tool in tools
            if isinstance(tool, DkToolkit)
            for name in (*tool.functions, *tool.async_functions)
        }

    async def run(
        self,
        message: str,
        *,
        send: Callable[[BaseAgentRunEvent], Coroutine[Any, Any, None]],
        thread_id: str,
        agui_tools: list[AgUiTool] | None = None,
        images: list[Any] | None = None,
    ) -> PauseInfo | None:
        """Stream a fresh Agno run.

        Args:
            message: User prompt.
            send: Async callback for each digitalkin event.
            thread_id: AG-UI thread identifier (storage key on pause).
            agui_tools: Frontend tools declared by the AG-UI client.
            images: Optional multimodal inputs.

        Returns:
            ``None`` on completion; a :class:`PauseInfo` if paused.
        """
        logger.info("AgnoHitlRunner.run: starting (thread_id=%s, msg_len=%d)", thread_id, len(message))

        run_id = str(uuid4())
        stream = self._agent.arun(
            message,
            images=images,
            stream=True,
            stream_events=True,
            yield_run_output=True,
            run_id=run_id,
            dependencies={self._dependency_key: agui_tools or []},
        )
        db, session_id = self._agent.db, self._agent.session_id
        if isinstance(db, StorageDb) and session_id is not None:
            stream = self._keeping_request(
                stream,
                run_id,
                [{"id": str(uuid4()), "role": "user", "content": message, "created_at": int(time.time())}],
            )
        try:
            return await self._drive(
                stream=stream,
                send=send,
                thread_id=thread_id,
                run_output_cls=self._run_output_cls,
                agui_tools=agui_tools,
            )
        finally:
            # A failed or cancelled run still leaves its request stored before the turn ends.
            await asyncio.gather(*self._requests)

    async def _keeping_request(self, stream: Any, run_id: str, messages: list[dict[str, Any]]) -> AsyncIterator[Any]:
        """Forward a run's events, storing the user's request as soon as the run has started or resumed.

        Stored on the first event, once Agno has loaded the session for this run, so the run's own
        history never holds it twice (a continue of the run leaves it out, see :meth:`_continue_stream`),
        and in a task beside the stream so the first event is not delayed. A
        run cut by a timeout, a cancel or a crash, or saved as an error (left out of the history by Agno),
        leaves the request for the next run of the mission; the save of a completed run drops it.

        Args:
            stream: The Agno event stream of the run.
            run_id: The run's id; the request is stored as ``<run_id>:request``.
            messages: The user's request; on a resume, the run's own messages up to the answers given.

        Yields:
            The stream's events, unchanged.
        """
        owner = "team_id" if isinstance(self._agent, Team) else "agent_id"
        kept = False
        async for event in stream:
            if not kept:
                kept = True
                now = int(time.time())
                # Off the critical path: the event goes out now; the store runs beside the stream and
                # survives a cancel of the run (a separate task), which is the case it exists for.
                task = asyncio.create_task(
                    self._agent.db.keep_request(  # type: ignore[union-attr]
                        {
                            "session_id": self._agent.session_id,
                            "session_type": (SessionType.TEAM if owner == "team_id" else SessionType.AGENT).value,
                            owner: self._agent.id,
                            "user_id": self._agent.user_id,
                            "created_at": now,
                            "updated_at": now,
                            "runs": [],
                        },
                        {
                            "run_id": f"{run_id}:request",
                            owner: self._agent.id,
                            "session_id": self._agent.session_id,
                            "user_id": self._agent.user_id,
                            "status": RunStatus.completed.value,
                            "created_at": now,
                            "messages": messages,
                        },
                    )
                )
                self._requests.add(task)
                task.add_done_callback(self._requests.discard)
            yield event

    async def continue_paused_run(  # ruff: ignore[complex-structure, too-many-branches, too-many-locals, too-many-statements]
        self,
        thread_id: str,
        tool_results: dict[str, str],
        *,
        send: Callable[[BaseAgentRunEvent], Coroutine[Any, Any, None]],
        run_id: str | None = None,
        agui_tools: list[AgUiTool] | None = None,
        user_message: str | None = None,
        user_images: list[Image] | None = None,
    ) -> PauseInfo | None:
        """Resume a previously paused run with tool results.

        Args:
            thread_id: AG-UI thread identifier (storage key).
            tool_results: ``tool_call_id`` → serialized result. Every
                pending tool must be resolved.
            send: Digitalkin-event callback.
            run_id: AG-UI run id for this resume turn.
            agui_tools: Frontend tool definitions (re-send the original list).
            user_message: A user message sent with the tool results, given to the model after them.
            user_images: Images of that user message.

        Returns:
            ``None`` on completion or missing record; a new
            :class:`PauseInfo` on re-pause.
        """
        record = await self._store.load(thread_id)
        if record is None:
            logger.warning("continue_paused_run: no paused record for thread_id=%s", thread_id)
            return None

        run_output = self._run_output_cls.from_dict(record.payload)
        logger.info(
            "continue_paused_run: resuming thread_id=%s run_id=%s with %d result(s)",
            thread_id,
            record.run_id,
            len(tool_results),
        )

        # AG-UI requires RUN_STARTED first; Agno emits RunContinued on resume.
        from digitalkin.models.events import AgentRunEvent, RunStartedEvent

        await send(
            RunStartedEvent(
                event=AgentRunEvent.RUN_STARTED,
                run_id=run_id,
                thread_id=thread_id,
                timestamp=None,
                metadata=None,
            )
        )

        # Write results onto run_output.tools: after to_dict/from_dict the
        # requirements' ToolExecution instances differ from run_output.tools[].
        for tool in run_output.tools or []:
            if tool.tool_call_id and tool.tool_call_id in tool_results:
                tool.result = tool_results[tool.tool_call_id]

        # Keep requirements in sync (unused by acontinue_run, useful for debug).
        for req in run_output.requirements or []:
            tool_exec = req.tool_execution
            if tool_exec is not None and req.needs_external_execution and tool_exec.tool_call_id in tool_results:
                req.set_external_execution_result(tool_results[tool_exec.tool_call_id])

        # Agno continues on the stored system message: give it this turn's connection list.
        offered = self._tool_loader.instructions if self._tool_loader is not None else None
        listed = record.loader_instructions
        system = next((message for message in run_output.messages or [] if message.role == "system"), None)
        if offered != listed and system is not None and isinstance(system.content, str):
            if listed and listed in system.content:
                system.content = system.content.replace(listed, offered or "")
            elif offered:
                system.content = f"{system.content}\n{offered}"
            # TODO(validate): HITL-RESUME-CONNECTIONS a resumed run reads the connections of its own turn
            logger.info(
                "[VALIDATE HITL-RESUME-CONNECTIONS] thread_id=%s connection list refreshed (%d -> %d chars)",
                thread_id,
                len(listed or ""),
                len(offered or ""),
            )

        # Agno appends each answered call's tool message after the run's messages on continue, so a
        # user message placed there would precede them. Write the tool messages first (Agno skips a
        # call that already has one), then the user message, closing the paused tool-call turn. A tool
        # that answered media in that turn is followed by Agno's own user message carrying it: the
        # results go before it, next to the other ones.
        messages = run_output.messages or []
        turn = next((i for i in reversed(range(len(messages))) if messages[i].role == "assistant"), None)
        calls = [call["id"] for call in messages[turn].tool_calls or []] if turn is not None else []
        tail = messages[turn + 1 :] if turn is not None else []
        unanswered = [call for call in calls if all(message.tool_call_id != call for message in tail)]
        # Answered by the front, or in-process before the pause (a load_manager call of the same turn).
        executions = {
            tool.tool_call_id: tool
            for tool in run_output.tools or []
            if tool.external_execution_required and tool.result is not None
        }
        # What a resume cut or failed leaves to the next turn. Without the answered call, that turn reads a
        # request for the form with no trace of it, and the model asks for the form again.
        kept = messages[:turn]
        answered = False
        if turn is not None and calls and set(unanswered) <= executions.keys():
            answered = True
            at = next((i for i, message in enumerate(tail, turn + 1) if message.role != "tool"), len(messages))
            kept = [
                *messages[:at],
                *(
                    AgnoMessage(
                        role=self._agent.model.tool_message_role,  # type: ignore[union-attr]
                        content=executions[call].result,
                        tool_call_id=call,
                        tool_name=executions[call].tool_name,
                        tool_args=executions[call].tool_args,
                    )
                    for call in unanswered
                ),
                *messages[at:],
            ]
        if user_message is not None:
            kept.append(AgnoMessage(role="user", content=user_message, images=user_images or None))
            # TODO(validate): HITL-RESUME-USER-MESSAGE the model reads the user message after the tool results
            if answered:
                run_output.messages = kept
                logger.info(
                    "[VALIDATE HITL-RESUME-USER-MESSAGE] thread_id=%s user message (%d chars) after tool results %s",
                    thread_id,
                    len(user_message),
                    calls,
                )
            else:
                logger.warning(
                    "[VALIDATE HITL-RESUME-USER-MESSAGE] thread_id=%s user message (%d chars) dropped, the paused "
                    "turn's tool calls %s are not all answered here (%s)",
                    thread_id,
                    len(user_message),
                    calls,
                    sorted(tool_results),
                )

        if isinstance(self._agent, Team):
            # A Team's acontinue_run never resolves a tools factory; _drive restores it after.
            self._resolve_tools_for_continue(agui_tools)
        stream = self._continue_stream(run_output, agui_tools)
        # vars(): test fakes may carry no db.
        if isinstance(vars(self._agent).get("db"), StorageDb) and self._agent.session_id is not None:
            # The turn's own messages, as text: media would push older turns out of the session's size cap.
            stream = self._keeping_request(
                stream,
                record.run_id,
                [
                    {
                        key: value
                        for key, value in message.to_dict().items()
                        if key not in {"images", "audio", "videos", "files", "audio_output"}
                    }
                    for message in kept
                    if message.role != "system" and not message.from_history
                ],
            )
        try:
            pause_info = await self._drive(
                stream=stream,
                send=send,
                thread_id=thread_id,
                run_output_cls=self._run_output_cls,
                agui_tools=agui_tools,
                continuing=run_output,
            )
        finally:
            # A failed or cancelled resume still leaves the user's answers stored before the turn ends.
            await asyncio.gather(*self._requests)

        if pause_info is None:
            await self._store.delete(thread_id)
            logger.info("continue_paused_run: thread_id=%s completed, record cleared", thread_id)
        return pause_info

    async def try_resume(
        self,
        input_data: AgUiRunInput,
        *,
        send: Callable[[BaseAgentRunEvent], Coroutine[Any, Any, None]],
        message: str | None = None,
        images: list[Any] | None = None,
    ) -> tuple[bool, PauseInfo | None]:
        """Try to resume a paused run from an AG-UI input.

        Every pending tool call must be answered in one input: a partial set answers RUN_STARTED then
        RUN_ERROR ``TOOL_RESULTS_PARTIAL`` and keeps the paused run. A new user message with no tool
        result drops the paused run.

        The user messages placed after the tool results reach the model after them, as one message.

        Args:
            input_data: The AG-UI run input.
            send: Digitalkin-event callback.
            message: Override the text of the last of those user messages.
            images: Images of that last message; the inline image parts of the others are appended to
                them, and its own ones without ``message``.

        Returns:
            ``(False, None)`` if no resume should happen, ``(True, None)``
            on completion, or ``(True, PauseInfo)`` on re-pause.
        """
        thread_id = input_data.thread_id
        if not thread_id:
            return False, None

        record = await self._store.load(thread_id)
        if record is None:
            return False, None

        messages = input_data.messages
        pending = set(record.pending_tool_call_ids)

        tool_results: dict[str, str] = {}
        for msg in messages:
            if isinstance(msg, ToolMessage) and msg.tool_call_id in pending:
                tool_results[msg.tool_call_id] = self._content_text(msg.id, msg.content, None)

        if not tool_results:
            last = messages[-1] if messages else None
            if isinstance(last, UserMessage):
                logger.info(
                    "try_resume: dropping stale paused record for thread_id=%s (new user message)",
                    thread_id,
                )
                await self._store.delete(thread_id)
            return False, None

        # All tool calls must resolve in one shot; otherwise emit RUN_ERROR
        # and keep the record so the client can retry.
        missing = pending - set(tool_results.keys())
        if missing:
            from digitalkin.models.events import AgentRunEvent, RunErrorCode, RunErrorEvent, RunStartedEvent

            input_run_id = input_data.run_id
            logger.warning(
                "try_resume: partial tool results for thread_id=%s — resolved %d/%d, missing=%s",
                thread_id,
                len(tool_results),
                len(pending),
                sorted(missing),
            )
            await send(
                RunStartedEvent(
                    event=AgentRunEvent.RUN_STARTED,
                    run_id=input_run_id,
                    thread_id=thread_id,
                    timestamp=None,
                    metadata=None,
                )
            )
            await send(
                RunErrorEvent(
                    event=AgentRunEvent.RUN_ERROR,
                    error_type=RunErrorCode.TOOL_RESULTS_PARTIAL,
                    content=(
                        f"Partial tool results: {len(tool_results)}/{len(pending)} "
                        f"resolved, missing {sorted(missing)}. The agent is paused on "
                        f"{len(pending)} frontend tool call(s); all pending ToolMessages "
                        "must be provided in a single RunAgentInput for the run to "
                        "resume. The paused state has been preserved — retry once all "
                        "tool results are available."
                    ),
                    error_details=None,
                    timestamp=None,
                    metadata=None,
                )
            )
            return True, None

        logger.info(
            "try_resume: resuming thread_id=%s with %d tool result(s)",
            thread_id,
            len(tool_results),
        )
        answered = max(i for i, m in enumerate(messages) if isinstance(m, ToolMessage) and m.tool_call_id in pending)
        # Several when an earlier resume was stopped: its user message comes back before the new one.
        sent = [m for m in messages[answered + 1 :] if isinstance(m, UserMessage)]
        user_images = list(images or [])
        texts = [
            message if message is not None and m is sent[-1] else self._content_text(m.id, m.content, user_images)
            for m in sent
        ]
        pause_info = await self.continue_paused_run(
            thread_id=thread_id,
            tool_results=tool_results,
            send=send,
            run_id=input_data.run_id,
            agui_tools=input_data.tools,
            user_message="\n\n".join(texts) if sent else None,
            user_images=user_images,
        )
        return True, pause_info

    async def handle_agui_input(
        self,
        input_data: AgUiRunInput,
        *,
        send: Callable[[BaseAgentRunEvent], Coroutine[Any, Any, None]],
        context: ModuleContext | None = None,
        message: str | None = None,
        images: list[Any] | None = None,
    ) -> PauseInfo | None:
        """Dispatch an AG-UI ``RunAgentInput`` (resume / abandon / fresh).

        When a run pauses and ``context`` is provided, the awaiting
        ``RunFinished`` event is emitted automatically.

        Args:
            input_data: The run input (``thread_id``, ``run_id``, ``messages``, ``tools``).
            send: Digitalkin-event callback.
            context: If provided, emit the awaiting ``RunFinished`` on pause.
            message: Override the user prompt (default: last ``UserMessage``).
            images: Optional multimodal inputs; inline image parts of the last user message
                are appended to them.

        Returns:
            ``None`` on completion or no actionable input; a :class:`PauseInfo`
            on pause.
        """
        # Before a resume too: the resumed run reads the same instructions and tools as the one it continues.
        if self._tool_loader is not None:
            entries = ConnectionCatalog.from_context(input_data.context)
            self._tool_loader.offer_connections(entries)
            await self._tool_loader.restore_connections(entries)
        resumed, pause_info = await self.try_resume(input_data=input_data, send=send, message=message, images=images)
        if resumed:
            if pause_info is not None and context is not None:
                await HitlEvents.emit_awaiting_tool_result(
                    context,
                    thread_id=pause_info.thread_id,
                    run_id=pause_info.run_id,
                    pending_tool_call_ids=pause_info.pending_tool_call_ids,
                )
            return pause_info

        if message is None:
            user_messages = [m for m in input_data.messages if isinstance(m, UserMessage)]
            if not user_messages:
                logger.warning("handle_agui_input: no user message in input, nothing to do")
                return None
            images = images or []
            message = self._content_text(user_messages[-1].id, user_messages[-1].content, images)

        pause_info = await self.run(
            message=message,
            send=send,
            thread_id=input_data.thread_id,
            agui_tools=input_data.tools,
            images=images or None,
        )
        if pause_info is not None and context is not None:
            await HitlEvents.emit_awaiting_tool_result(
                context,
                thread_id=pause_info.thread_id,
                run_id=pause_info.run_id,
                pending_tool_call_ids=pause_info.pending_tool_call_ids,
            )
        return pause_info

    @staticmethod
    def _content_text(message_id: str, content: str | list[ContentPart], images: list[Image] | None) -> str:
        """Text the model receives from an AG-UI message content.

        Inline (``data``) image parts go to ``images`` when given, bounded before decoding. Every
        other part is logged and not passed on: the SDK never fetches a ``url`` source and a
        ``file`` source is a provider handle, never a URL.

        Args:
            message_id: Id of the message the content belongs to, for the drop log.
            content: The message content.
            images: Collects decoded inline images; ``None`` drops them.

        Returns:
            The text parts joined by a space.
        """
        if isinstance(content, str):
            return content
        texts: list[str] = []
        for part in content:
            if isinstance(part, TextPart):
                texts.append(part.text)
                continue
            source = part.source
            if (
                images is not None
                and isinstance(part, ImagePart)
                and isinstance(source, DataSource)
                and len(source.value) <= get_agui_settings().max_inline_b64_chars
            ):
                try:
                    images.append(
                        Image(content=base64.b64decode(source.value, validate=True), mime_type=source.mime_type)
                    )
                    continue
                except binascii.Error as exc:
                    logger.info("Inline image %s of message %s is not valid base64: %s", part.id, message_id, exc)
            logger.info(
                "message %s: %s part %s (%s source, %s, %d chars) not passed to the model",
                message_id,
                part.type,
                part.id,
                source.type,
                source.mime_type,
                len(source.value),
            )
        return " ".join(texts)

    async def _drive(  # ruff: ignore[complex-structure] - one loop over the stream, its pause and its continues
        self,
        *,
        stream: Any,
        send: Callable[[BaseAgentRunEvent], Coroutine[Any, Any, None]],
        thread_id: str,
        run_output_cls: type[RunOutput | TeamRunOutput],
        agui_tools: list[AgUiTool] | None = None,
        continuing: RunOutput | TeamRunOutput | None = None,
    ) -> PauseInfo | None:
        """Drain an Agno stream, forward events, and persist or auto-continue on pause.

        A ``load_manager`` pause (dynamic tool load) is resolved in-process and the run
        auto-continues with the enlarged tool list; a frontend-tool pause is persisted and
        surfaced. The loop is bounded so a model that keeps calling ``load_manager`` cannot spin
        forever.

        Args:
            stream: The Agno event stream to drain.
            send: Digitalkin-event callback for each forwarded event.
            thread_id: AG-UI thread identifier (storage key on a frontend pause).
            run_output_cls: The ``RunOutput``/``TeamRunOutput`` class used to spot the terminal run object.
            agui_tools: Frontend tools to re-pass to Agno on an auto-continue.
            continuing: The paused run this stream continues, ``None`` on a fresh run.

        Returns:
            :class:`PauseInfo` on a frontend pause, ``None`` on completion.
        """
        from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter

        # One adapter across auto-continues: they are one AG-UI run, so it must remember the
        # delegations in flight and every id it has closed.
        adapter = AgnoStreamAdapter()
        try:
            for _ in range(self.MAX_AUTO_CONTINUES):
                # A toolkit loaded by ``load_manager`` is labelled on the continue that follows.
                adapter.set_toolkits(self._toolkit_map())
                final_run_output: RunOutput | TeamRunOutput | None = None

                async for raw_event in stream:
                    if isinstance(raw_event, run_output_cls):
                        final_run_output = raw_event
                        continue
                    if continuing is not None:
                        self._settle_delegation(continuing, raw_event)
                    for event in adapter.to_digitalkin_events(raw_event):
                        await send(event)

                paused_run = final_run_output if adapter.is_paused else None
                if paused_run is None or not paused_run.is_paused:
                    for event in adapter.flush():
                        await send(event)
                    return None

                # Resolve any load_manager calls in-process; if the pause has nothing left for the
                # front, auto-continue so discover -> load -> use reads as a single turn. Before the
                # flush, which would tell the front every open delegation waits on the user.
                loaded = await self._load_paused_tools(paused_run)
                for event in adapter.settle_loads(paused_run):
                    await send(event)
                if loaded and not self._pending_external(paused_run):
                    # Agno caches the tools-factory output per run, so a continue would re-resolve
                    # from the stale pre-load cache and miss the just-loaded tool. Invalidate it.
                    from agno.utils.callables import aclear_callable_cache  # pyright: ignore[reportMissingImports]

                    await aclear_callable_cache(self._agent, kind="tools")
                    # ...and hand the continue a resolved list, because a Team never re-invokes the
                    # factory on acontinue_run at all. See _resolve_tools_for_continue.
                    self._resolve_tools_for_continue(agui_tools)
                    adapter.resume()
                    continuing = paused_run
                    stream = self._continue_stream(paused_run, agui_tools)
                    continue

                for event in adapter.flush():
                    await send(event)
                pause_info = await self._store.save(
                    run_output=paused_run,
                    thread_id=thread_id,
                    loader_instructions=self._tool_loader.instructions if self._tool_loader is not None else None,
                )
                # Attach AG-UI-shaped messages so the front can materialise the tool_call.
                pause_info.new_messages = HitlEvents.agno_messages_to_agui(paused_run.messages or [])
                return pause_info

            logger.warning("AgnoHitlRunner: auto-continue limit reached for thread_id=%s", thread_id)
            from digitalkin.models.events import AgentRunEvent, RunErrorCode, RunErrorEvent

            await send(
                RunErrorEvent(
                    event=AgentRunEvent.RUN_ERROR,
                    error_type=RunErrorCode.AUTO_CONTINUE_LIMIT,
                    content=(
                        "The run was stopped after too many consecutive in-process tool "
                        "loads (load_manager). Send a new message to continue."
                    ),
                    error_details=None,
                    timestamp=None,
                    metadata=None,
                )
            )
            return None
        finally:
            # The swapped-in list is only valid for the continues issued above; the factory is
            # the steady state every later run resolves from.
            self._restore_tools()

    @staticmethod
    def _settle_delegation(run_output: RunOutput | TeamRunOutput, event: Any) -> None:
        """Replace Agno's pause marker with the answer of the member that just finished.

        Agno does this itself only when the pause holds member requirements alone. With a
        team-level one (a frontend tool answered in the same pause, or still on the run from an
        earlier one) it drops the member's result and the leader reads the marker: it then reports
        a member waiting on a human, which never was. The leader's messages are built from
        ``run_output`` after the member's events, so correcting it here reaches the model.

        Args:
            run_output: The run being continued.
            event: The Agno event just received.
        """
        if not isinstance(event, AgentRunCompleted | TeamRunCompleted):
            return
        if event.parent_run_id != run_output.run_id or not event.content:
            return
        name = event.agent_name if isinstance(event, AgentRunCompleted) else event.team_name
        answer = str(event.content)
        settled = {
            f"Member '{name}' requires human input before continuing.": answer,
            f"Agent {name}: Requires human input before continuing.": f"Agent {name}: {answer}",
        }

        def settle(text: str) -> str:
            for marker, result in settled.items():
                text = text.replace(marker, result)
            return text

        for message in run_output.messages or []:
            if message.role == "tool" and isinstance(message.content, str):
                message.content = settle(message.content)
        for tool in run_output.tools or []:
            if isinstance(tool.result, str):
                tool.result = settle(tool.result)

    async def _continue_stream(
        self, run_output: RunOutput | TeamRunOutput, agui_tools: list[AgUiTool] | None
    ) -> AsyncIterator[Any]:
        """Stream the host's ``acontinue_run`` for a paused run, its kept request out of the history.

        Agno leaves the continued run out of the history it reads, not the run's kept request
        (``<run_id>:request``), whose message the run already holds: a ``StorageDb`` leaves it out of
        the sessions it reads while the continue streams. The stored copy stays until the run
        completes.

        Args:
            run_output: The paused run, its tool results already written.
            agui_tools: Frontend tools to re-pass to Agno.

        Yields:
            The Agno events.
        """
        db = vars(self._agent).get("db")  # vars(): test fakes may not carry a db attribute at all
        # Only a StorageDb keeps a request.
        hidden = db.continued_requests if isinstance(db, StorageDb) else None
        request = "" if hidden is None else f"{run_output.run_id}:request"
        if hidden is not None:
            hidden.add(request)
        try:
            # The run output is a TeamRunOutput exactly when the host is a Team.
            async for event in self._agent.acontinue_run(  # type: ignore[call-overload]
                run_response=run_output,
                stream=True,
                stream_events=True,
                yield_run_output=True,
                dependencies={self._dependency_key: agui_tools or []},
            ):
                yield event
        finally:
            if hidden is not None:
                hidden.discard(request)

    async def _load_paused_tools(self, run_output: RunOutput | TeamRunOutput) -> bool:
        """Resolve ``load_manager`` calls in a paused run, writing each tool result in place.

        The host's own calls run with the host's loader; on a Team, each member requirement
        runs with that member's own loader.

        Args:
            run_output: The paused Agno run.

        Returns:
            ``True`` if at least one ``load_manager`` call was handled, else ``False`` (no
            loader wired, or the pause carries only frontend tools).
        """
        handled = False
        if self._tool_loader is not None:
            loader_tool = self._tool_loader.tool_name
            for tool in run_output.tools or []:
                if tool.external_execution_required and tool.result is None and tool.tool_name == loader_tool:
                    result = await self._tool_loader.run_paused(tool.tool_args or {})
                    tool.result = result
                    self._resolve_requirement(run_output, tool.tool_call_id, result)
                    handled = True
        # A members factory has nothing to resolve: its members are built per run.
        if not isinstance(self._agent, Team) or not isinstance(self._agent.members, list):
            return handled
        members = {get_member_id(member): member for member in self._agent.members}
        for requirement in run_output.requirements or []:
            member = members.get(requirement.member_agent_id) if requirement.member_agent_id else None
            loader = self._find_loader(member.tools) if member is not None else None
            if loader is not None and await loader.resolve_requirement(requirement):
                logger.info("AgnoHitlRunner: resolved load_manager for member %s", requirement.member_agent_id)
                handled = True
        return handled

    @staticmethod
    def _resolve_requirement(run_output: RunOutput | TeamRunOutput, tool_call_id: str | None, result: str) -> None:
        """Mark the paused run's requirement for ``tool_call_id`` as externally executed.

        Agno gates ``acontinue_run`` on ``RunRequirement.is_resolved()``, never on
        ``tools[].result``: ``needs_external_execution`` stays True until the requirement's own
        ``external_execution_result`` is set. Writing only the tool result therefore leaves the
        run "still paused" — the continue re-pauses immediately without a model call, the loaded
        tool is never used, and the turn dead-ends on a pause with nothing left for the front to
        resolve. The frontend resume path (:meth:`continue_paused_run`) already syncs
        requirements; the in-process load path must do the same.

        Args:
            run_output: The paused Agno run whose requirements mirror ``run_output.tools``.
            tool_call_id: The resolved tool call's id; ``None``/empty matches nothing.
            result: The tool result to record on the requirement.
        """
        if not tool_call_id:
            return
        for requirement in run_output.requirements or []:
            tool_execution = requirement.tool_execution
            if (
                tool_execution is not None
                and tool_execution.tool_call_id == tool_call_id
                and requirement.needs_external_execution
            ):
                requirement.set_external_execution_result(result)

    @staticmethod
    def _pending_external(run_output: RunOutput | TeamRunOutput) -> bool:
        """Report whether the paused run still needs the front, team members included.

        Args:
            run_output: The paused Agno run (after :meth:`_load_paused_tools`).

        Returns:
            ``True`` if a host frontend tool call or a member requirement remains unresolved.
        """
        return any(tool.external_execution_required and tool.result is None for tool in run_output.tools or []) or any(
            requirement.member_agent_id is not None and not requirement.is_resolved()
            for requirement in run_output.requirements or []
        )
