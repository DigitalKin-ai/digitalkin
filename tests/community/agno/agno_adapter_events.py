"""Real agno objects and comparable renderings shared by the agno adapter and HITL tests.

Nothing here stands in for agno: every event is agno's own dataclass, stamped the way agno stamps
it (identity fields, ``event`` as the enum *value*, no ``timestamp`` attribute). The only stand-ins
are the two true outside boundaries: the LLM (:class:`ScriptedModel`) and the storage backend
(:class:`WireStorage`, which keeps every record as serialized protobuf like the storage service).
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

from agno.models.base import Model
from agno.models.message import Citations, UrlCitation
from agno.models.response import ModelResponse, ToolExecution
from agno.run import agent as agent_events
from agno.run import team as team_events
from agno.utils.events import error_type_of
from google.protobuf import json_format
from google.protobuf.struct_pb2 import Struct

from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG
from digitalkin.models.events import (
    CustomEvent,
    ReasoningCompletedEvent,
    ReasoningContentDeltaEvent,
    ReasoningStartedEvent,
    ReasoningStepEvent,
    RunCompletedEvent,
    RunContentEvent,
    RunErrorEvent,
    RunStartedEvent,
    SourceCitationEvent,
    SubagentErrorEvent,
    SubagentFinishedEvent,
    SubagentStartedEvent,
    TextMessageCompletedEvent,
    TextMessageStartedEvent,
    ToolCallCompletedEvent,
    ToolCallErrorEvent,
    ToolCallStartedEvent,
)
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.services.storage.grpc_storage import GrpcStorage
from digitalkin.services.storage.storage_strategy import StorageRecord, StorageStrategy

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from agno.models.message import Message
    from pydantic import BaseModel

    from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
    from digitalkin.models.events import BaseAgentRunEvent
    from digitalkin.models.services.storage import Visibility


class Speaker:
    """One agno run (an agent's or a team's) emitting real agno events under its own identity.

    agno stamps ``run_id``, ``parent_run_id``, ``session_id`` and the agent or team id and name on
    every event of a run; a member's events carry the delegating run in ``parent_run_id``.
    """

    def __init__(
        self,
        run_id: str | None,
        *,
        name: str | None = None,
        ident: str | None = None,
        parent: str | None = None,
        team: bool = False,
        session: str | None = "s1",
    ) -> None:
        """Bind the identity agno repeats on each event.

        Args:
            run_id: The run's id.
            name: Agent or team name.
            ident: Agent or team id.
            parent: Run that delegated to this one; None for the top-level run.
            team: Emit ``agno.run.team`` events instead of ``agno.run.agent`` ones.
            session: Session id.
        """
        self.run_id = run_id
        self.events = team_events if team else agent_events
        self.identity: dict[str, Any] = {
            "run_id": run_id,
            "parent_run_id": parent,
            "session_id": session,
            ("team_id" if team else "agent_id"): ident,
            ("team_name" if team else "agent_name"): name,
        }

    def started(self, model: str = "") -> Any:
        """``RunStarted``; agno puts the configured model id in ``model``.

        Returns:
            The agno event.
        """
        return self.events.RunStartedEvent(**self.identity, model=model)

    def content(self, text: Any = None, **fields: Any) -> Any:
        """``RunContent`` carrying a text delta and any of agno's other content fields.

        Returns:
            The agno event.
        """
        return self.events.RunContentEvent(**self.identity, content=text, **fields)

    def completed(self, content: Any = None, **fields: Any) -> Any:
        """``RunCompleted`` with the run's final content.

        Returns:
            The agno event.
        """
        return self.events.RunCompletedEvent(**self.identity, content=content, **fields)

    def failed(self, exc: BaseException) -> Any:
        """``RunError`` exactly as agno builds it from an exception: its text and ``error_type_of``.

        Returns:
            The agno event.
        """
        return self.events.RunErrorEvent(**self.identity, content=str(exc), error_type=error_type_of(exc))

    def paused(self, tools: list[ToolExecution] | None = None, requirements: list[Any] | None = None) -> Any:
        """``RunPaused`` listing the run's tools and requirements.

        Returns:
            The agno event.
        """
        return self.events.RunPausedEvent(**self.identity, tools=tools, requirements=requirements)

    def continued(self) -> Any:
        """``RunContinued``, the first event of a continued run.

        Returns:
            The agno event.
        """
        return self.events.RunContinuedEvent(**self.identity)

    def tool_started(self, tool: ToolExecution | None) -> Any:
        """``ToolCallStarted``.

        Returns:
            The agno event.
        """
        return self.events.ToolCallStartedEvent(**self.identity, tool=tool)

    def tool_completed(self, tool: ToolExecution | None, content: Any = None) -> Any:
        """``ToolCallCompleted``; agno repeats the result in ``content``.

        Returns:
            The agno event.
        """
        return self.events.ToolCallCompletedEvent(**self.identity, tool=tool, content=content)

    def tool_failed(self, tool: ToolExecution | None, error: str | None = None) -> Any:
        """``ToolCallError`` as agno builds it: the text is in ``error``, ``content`` stays None.

        Returns:
            The agno event.
        """
        return self.events.ToolCallErrorEvent(**self.identity, tool=tool, error=error)

    def reasoning_started(self) -> Any:
        """``ReasoningStarted``.

        Returns:
            The agno event.
        """
        return self.events.ReasoningStartedEvent(**self.identity)

    def reasoning_delta(self, text: str | None) -> Any:
        """``ReasoningContentDelta``.

        Returns:
            The agno event.
        """
        return self.events.ReasoningContentDeltaEvent(**self.identity, reasoning_content=text or "")

    def reasoning_step(self, text: str) -> Any:
        """``ReasoningStep`` as ``ReasoningTools`` emits it.

        Returns:
            The agno event.
        """
        return self.events.ReasoningStepEvent(**self.identity, reasoning_content=text)

    def reasoning_completed(self) -> Any:
        """``ReasoningCompleted``.

        Returns:
            The agno event.
        """
        return self.events.ReasoningCompletedEvent(**self.identity)

    def custom(self, **attributes: Any) -> Any:
        """``CustomEvent``: agno stores a tool's keyword arguments as attributes.

        Returns:
            The agno event.
        """
        return self.events.CustomEvent(**self.identity, **attributes)

    def other(self, kind: str, **fields: Any) -> Any:
        """Any other event class of the run's module, by class name.

        Returns:
            The agno event.
        """
        return vars(self.events)[kind](**self.identity, **fields)

    @staticmethod
    def tool(call_id: str | None, name: str | None = "search", **fields: Any) -> ToolExecution:
        """A real agno ``ToolExecution``.

        Returns:
            The tool execution.
        """
        return ToolExecution(tool_call_id=call_id, tool_name=name, **fields)

    @staticmethod
    def cited(*urls: tuple[str | None, str | None]) -> Citations:
        """Model-native citations, as agno's ``Citations`` with ``UrlCitation`` entries.

        Returns:
            The citations.
        """
        return Citations(urls=[UrlCitation(url=url, title=title) for url, title in urls])


class Trace:
    """Render DigitalKin events as rows a test compares whole.

    Generated ids become ``M1``, ``M2`` (text messages) and ``R1``, ``R2`` (reasoning) in order of
    first appearance, so a full sequence can be asserted exactly. A real agno run draws its run
    and session ids at random: ``anonymous`` renders those as ``run-1``, ``run-2`` and
    ``thread-1`` the same way.
    """

    def __init__(self, *, anonymous: bool = False) -> None:
        """Start with no id seen.

        Args:
            anonymous: Alias run and thread ids too, for runs whose ids agno generates.
        """
        self._aliases: dict[str, str] = {}
        self._anonymous = anonymous

    def _run(self, raw: str | None, prefix: str = "run-") -> str | None:
        return self._alias(prefix, raw) if self._anonymous else raw

    def _alias(self, prefix: str, raw: str | None) -> str | None:
        if raw is None:
            return None
        if raw not in self._aliases:
            self._aliases[raw] = f"{prefix}{sum(alias.startswith(prefix) for alias in self._aliases.values()) + 1}"
        return self._aliases[raw]

    def row(self, event: BaseAgentRunEvent) -> tuple[Any, ...]:
        """One event as ``(kind, subject, ..., attribution)``.

        Returns:
            The row.

        Raises:
            TypeError: For an event type the adapter is not expected to produce.
        """
        sub = self._run(event.subagent_run_id)
        match event:
            case RunStartedEvent():
                return ("run_started", self._run(event.run_id), self._run(event.thread_id, "thread-"))
            case TextMessageStartedEvent():
                return ("text_start", self._alias("M", event.message_id), event.name, sub)
            case RunContentEvent():
                return ("text", self._alias("M", event.message_id), event.content, sub)
            case TextMessageCompletedEvent():
                return ("text_end", self._alias("M", event.message_id), sub)
            case ReasoningStartedEvent():
                return ("reasoning_start", self._alias("R", event.reasoning_id), sub)
            case ReasoningContentDeltaEvent():
                return ("reasoning", self._alias("R", event.reasoning_id), event.delta, sub)
            case ReasoningStepEvent():
                return ("reasoning_step", self._alias("R", event.reasoning_id), event.delta, sub)
            case ReasoningCompletedEvent():
                return ("reasoning_end", self._alias("R", event.reasoning_id), sub)
            case ToolCallStartedEvent():
                return ("tool_start", event.tool.tool_call_id if event.tool else None, sub)
            case ToolCallCompletedEvent():
                return ("tool_end", event.tool.tool_call_id if event.tool else None, event.content, sub)
            case ToolCallErrorEvent():
                return ("tool_error", event.tool.tool_call_id if event.tool else None, event.error_message, sub)
            case SubagentStartedEvent():
                return ("subagent_start", sub, event.name, self._run(event.parent_subagent_run_id))
            case SubagentFinishedEvent():
                return ("subagent_end", sub, event.result, event.outcome)
            case SubagentErrorEvent():
                return ("subagent_error", sub, event.message, event.code)
            case RunCompletedEvent():
                return ("run_completed", self._run(event.run_id), event.final_content)
            case RunErrorEvent():
                return ("run_error", event.error_type, event.content)
            case SourceCitationEvent():
                return ("source", str(event.value.url), event.value.title, sub)
            case CustomEvent():
                return ("custom", event.name, event.value, sub)
        msg = f"unexpected event {event!r}"
        raise TypeError(msg)

    def rows(self, events: list[BaseAgentRunEvent]) -> list[tuple[Any, ...]]:
        """Rows of already converted events.

        Returns:
            One row per event.
        """
        return [self.row(event) for event in events]

    def feed(self, adapter: AgnoStreamAdapter, *agno_events: Any) -> list[tuple[Any, ...]]:
        """Convert agno events in order and render what the adapter emitted.

        Returns:
            One row per DigitalKin event.
        """
        return [self.row(event) for agno_event in agno_events for event in adapter.to_digitalkin_events(agno_event)]

    def flush(self, adapter: AgnoStreamAdapter) -> list[tuple[Any, ...]]:
        """Render the adapter's end-of-stream closing events.

        Returns:
            One row per closing event.
        """
        return [self.row(event) for event in adapter.flush()]


class ScriptedModel(Model):
    """The LLM boundary: every reply is computed from the messages and tool names agno sends it."""

    def __init__(self, script: Callable[[list[Message], list[str]], ModelResponse]) -> None:
        """Bind the script.

        Args:
            script: ``(messages, tool names) -> reply``.
        """
        super().__init__(id="scripted", name="scripted", provider="test")
        self._script = script

    def _reply(self, messages: list[Message], tools: list[dict[str, Any]] | None) -> ModelResponse:
        return self._script(messages, [tool["function"]["name"] for tool in tools or [] if "function" in tool])

    def invoke(self, *_args: Any, **kwargs: Any) -> ModelResponse:
        """Answer one non-streamed call.

        Returns:
            The scripted reply.
        """
        return self._reply(kwargs["messages"], kwargs.get("tools"))

    async def ainvoke(self, *_args: Any, **kwargs: Any) -> ModelResponse:
        """Answer one non-streamed async call.

        Returns:
            The scripted reply.
        """
        return self._reply(kwargs["messages"], kwargs.get("tools"))

    def invoke_stream(self, *_args: Any, **kwargs: Any) -> Any:
        """Answer one streamed call in a single chunk.

        Yields:
            The scripted reply.
        """
        yield self._reply(kwargs["messages"], kwargs.get("tools"))

    async def ainvoke_stream(self, *_args: Any, **kwargs: Any) -> AsyncIterator[ModelResponse]:  # type: ignore[override]
        """Answer one streamed async call in a single chunk.

        Yields:
            The scripted reply.
        """
        yield self._reply(kwargs["messages"], kwargs.get("tools"))

    def _parse_provider_response(self, response: Any, **_kwargs: Any) -> ModelResponse:
        return response

    def _parse_provider_response_delta(self, response: Any) -> ModelResponse:
        return response


class WireStorage(StorageStrategy):
    """Storage backend double keeping each record as serialized protobuf, like the storage service.

    The public ``StorageStrategy`` API runs unchanged (schema validation, per-record locks); a
    payload is written through ``Struct.update`` and read back with ``GrpcStorage``'s own
    conversion, so every number crosses a double and every record comes back as its model.
    """

    def __init__(self, config: dict[str, type[BaseModel]], mission_id: str = "missions:m1") -> None:
        """Start empty.

        Args:
            config: Collection name -> record model.
            mission_id: Mission context every record is written under.
        """
        super().__init__(mission_id, "setups:s1", "setup_versions:v1", config)
        self.blobs: dict[tuple[str, str, str], bytes] = {}

    def _load(self, context: str, collection: str, record_id: str) -> StorageRecord | None:
        blob = self.blobs.get((context, collection, record_id))
        if blob is None:
            return None
        payload = {key: GrpcStorage._from_struct_value(value) for key, value in Struct.FromString(blob).fields.items()}
        return StorageRecord(
            context=context,
            collection=collection,
            record_id=record_id,
            data=self._validate_data(collection, payload),
        )

    def _save(self, context: str, collection: str, record_id: str, data: BaseModel) -> StorageRecord:
        struct = Struct()
        struct.update(data.model_dump(mode="json"))
        self.blobs[context, collection, record_id] = struct.SerializeToString()
        record = self._load(context, collection, record_id)
        assert record is not None
        return record

    async def _store(self, record: StorageRecord) -> StorageRecord:
        return self._save(record.context, record.collection, record.record_id, record.data)

    async def _read(self, collection: str, record_id: str, context: str, storage_id: str = "") -> StorageRecord | None:
        _ = storage_id
        return self._load(context, collection, record_id)

    async def _update(
        self, collection: str, record_id: str, data: BaseModel, context: str, visibility: Visibility
    ) -> StorageRecord | None:
        _ = visibility
        if (context, collection, record_id) not in self.blobs:
            return None
        return self._save(context, collection, record_id, data)

    async def _remove(self, collection: str, record_id: str, context: str) -> bool:
        return self.blobs.pop((context, collection, record_id), None) is not None

    async def _list(
        self,
        collection: str,
        context: str,
        visibilities: list[Visibility] | None = None,
        record_id: str = "",
        limit: int = 0,
        offset: int = 0,
    ) -> list[StorageRecord]:
        _ = visibilities
        records = [
            record
            for stored_context, stored_collection, stored_id in list(self.blobs)
            if stored_context == context and stored_collection == collection and record_id in {"", stored_id}
            if (record := self._load(context, collection, stored_id)) is not None
        ]
        return records[offset : offset + (limit or 100)]

    async def _remove_collection(self, collection: str, context: str) -> bool:
        for key in [key for key in self.blobs if key[:2] == (context, collection)]:
            del self.blobs[key]
        return True

    def stored(self, collection: str, record_id: str) -> Any:
        """The record's payload as the backend holds it, or None when absent.

        Returns:
            The validated record model, or None.
        """
        record = self._load(self.mission_id, collection, record_id)
        return None if record is None else record.data


class Wire:
    """A real ``ModuleContext`` whose outputs are recorded as the client receives them.

    Each output takes the hop ``ModuleRunner`` gives it (``model_dump(mode="json")`` into a
    protobuf ``Struct``) and is read back as JSON. Storage is a :class:`WireStorage`; the other
    services are never reached by the code under test.
    """

    def __init__(self, storage: StorageStrategy | None = None) -> None:
        """Build the context.

        Args:
            storage: Storage backend; a ``WireStorage`` with the HITL collection when omitted.
        """
        self.outputs: list[dict[str, Any]] = []
        self.storage = storage if storage is not None else WireStorage(dict(HITL_STORAGE_CONFIG))
        self.context = ModuleContext(
            communication=Mock(),
            cost=Mock(),
            filesystem=Mock(),
            graph=Mock(),
            identity=Mock(),
            knowledge=Mock(),
            registry=Mock(),
            secret=Mock(),
            storage=self.storage,
            user_profile=Mock(),
            session={
                "job_id": "task-1",
                "mission_id": "missions:m1",
                "setup_id": "setups:s1",
                "setup_version_id": "setup_versions:v1",
            },
            callbacks={"send_message": self.send_message, "logger": logging.getLogger("digitalkin.tests.wire")},
        )

    async def send_message(self, output: Any) -> None:
        """Record one module output after its ``Struct`` hop.

        Args:
            output: The output model the module sends.
        """
        struct = Struct()
        struct.update(output.model_dump(mode="json"))
        self.outputs.append(json_format.MessageToDict(struct)["root"])

    @property
    def events(self) -> list[dict[str, Any]]:
        """The AG-UI event of each output, in order."""
        return [output["event"] for output in self.outputs]
