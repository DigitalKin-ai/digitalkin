"""Test doubles of the two outside boundaries of the mixins: the wire and the front.

``Wire`` stands where ``ModuleRunner._on_output`` stands: every output is dumped and pushed through a
real protobuf ``Struct``, so a test reads what a consumer reads, not the Python objects the SDK built.
``Front`` is an independent AG-UI 1.x consumer: it replays a wire, applies the JSON Patches itself and
refuses what ``@ag-ui/client`` 1.x refuses. Neither shares code with ``digitalkin.mixins``.
"""

from __future__ import annotations

import asyncio
import copy
import datetime as dt
import logging
import re
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ag_ui.core.events import Event
from google.protobuf import json_format, struct_pb2
from pydantic import TypeAdapter

from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.services.filesystem import FileMetadata
from digitalkin.models.services.storage import DataType, FileHistory, MissionRecord, Visibility
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.storage_strategy import StorageRecord, StorageStrategy

if TYPE_CHECKING:
    from digitalkin.services.filesystem.filesystem_strategy import FilesystemStrategy


class Wire:
    """Recorder plugged as ``callbacks.send_message``; keeps each frame as its consumer decodes it."""

    def __init__(self) -> None:
        self.frames: list[dict[str, Any]] = []
        self.fail_on: str | None = None

    async def send(self, output: Any) -> None:
        """Serialise like ``ModuleRunner._on_output`` and decode like the gateway reader.

        Raises:
            ConnectionError: When the frame's protocol is the one ``fail_on`` names (a Redis outage).
        """
        data = output.model_dump(mode="json")
        if self.fail_on is not None and data["root"]["protocol"] == self.fail_on:
            msg = f"wire down on {self.fail_on}"
            raise ConnectionError(msg)
        struct = struct_pb2.Struct()
        struct.update(data)
        decoded = struct_pb2.Struct.FromString(struct.SerializeToString())
        self.frames.append(json_format.MessageToDict(decoded)["root"])

    @property
    def events(self) -> list[dict[str, Any]]:
        """The ``event`` object of every frame, in order."""
        return [frame["event"] for frame in self.frames]

    @property
    def types(self) -> list[str]:
        """The AG-UI ``type`` of every frame, in order."""
        return [frame["event"]["type"] for frame in self.frames]

    def of(self, event_type: str) -> list[dict[str, Any]]:
        """Events of one AG-UI type, in order."""
        return [event for event in self.events if event["type"] == event_type]

    def deltas(self) -> list[list[dict[str, Any]]]:
        """The patch of every ``STATE_DELTA``, in order."""
        return [event["delta"] for event in self.of("STATE_DELTA")]

    def scrubbed(self) -> list[dict[str, Any]]:
        """Events with the SDK-minted ``TOOL_CALL_RESULT.messageId`` checked (uuid4) and masked.

        Returns:
            The events, comparable with ``==``.
        """
        events = copy.deepcopy(self.events)
        for event in events:
            if event["type"] == "TOOL_CALL_RESULT":
                assert uuid.UUID(event["messageId"]).version == 4
                event["messageId"] = "<uuid4>"
        return events

    def since(self, mark: int) -> Wire:
        """A wire holding only the frames recorded after ``mark`` frames."""
        tail = Wire()
        tail.frames = self.frames[mark:]
        return tail


class FrontError(AssertionError):
    """The front refused a frame, as an AG-UI 1.x client fails its run."""


class Front:
    """Independent AG-UI 1.x consumer of one stream.

    Holds the state a front renders (snapshot + patches), the messages, tool calls and subagents it
    saw opened, and the terminal event. ``replay`` raises ``FrontError`` on the first frame a 1.x
    client would reject.
    """

    def __init__(self) -> None:
        self.run_ids: tuple[str, str] = ("", "")
        self._reset()

    def _reset(self) -> None:
        self.state: Any = None
        self.messages: dict[str, str | None] = {}
        self.reasoning_phases: dict[str, str | None] = {}
        self.reasoning_messages: dict[str, str | None] = {}
        self.tool_calls: dict[str, str | None] = {}
        self.ended_tool_calls: set[str] = set()
        self.subagents: dict[str, str] = {}
        self.terminal: str | None = None
        self.started = 0

    @staticmethod
    def _pointer(path: str) -> list[str]:
        if not path.startswith("/"):
            msg = f"JSON pointer must start with '/': {path!r}"
            raise FrontError(msg)
        return [token.replace("~1", "/").replace("~0", "~") for token in path[1:].split("/")]

    def _patch(self, operation: dict[str, Any]) -> None:
        if set(operation) != {"op", "path", "value"}:
            msg = f"patch op must be exactly op/path/value: {operation}"
            raise FrontError(msg)
        *parents, last = self._pointer(operation["path"])
        node = self.state
        for token in parents:
            if not isinstance(node, dict) or token not in node:
                msg = f"patch path {operation['path']!r} crosses a missing member {token!r}"
                raise FrontError(msg)
            node = node[token]
        if operation["op"] == "replace":
            if last not in node:
                msg = f"replace of a missing member: {operation['path']!r}"
                raise FrontError(msg)
        elif operation["op"] != "add":
            msg = f"only add/replace are documented, got {operation['op']!r}"
            raise FrontError(msg)
        node[last] = copy.deepcopy(operation["value"])

    def _open(self, registry: dict[str, Any], key: str, owner: str | None, kind: str) -> None:
        if not key:
            msg = f"{kind} opened with an empty id"
            raise FrontError(msg)
        if key in registry:
            msg = f"{kind} {key!r} opened twice"
            raise FrontError(msg)
        if owner is not None and self.subagents.get(owner) != "running":
            msg = f"{kind} {key!r} attributed to subagent {owner!r}, which is not running"
            raise FrontError(msg)
        registry[key] = owner

    @staticmethod
    def _known(registry: dict[str, Any], key: str, owner: str | None, kind: str) -> None:
        if key not in registry:
            msg = f"{kind} {key!r} continued or closed but never opened"
            raise FrontError(msg)
        if registry[key] != owner:
            msg = f"{kind} {key!r} opened by {registry[key]!r} but continued by {owner!r}"
            raise FrontError(msg)

    def _nulls(self, value: Any, path: str) -> None:
        if value is None:
            msg = f"optional field sent as null instead of absent: {path}"
            raise FrontError(msg)
        if isinstance(value, dict):
            for key, child in value.items():
                self._nulls(child, f"{path}.{key}")
        if isinstance(value, list):
            for index, child in enumerate(value):
                self._nulls(child, f"{path}[{index}]")

    def feed(self, frame: dict[str, Any]) -> None:
        """Consume one frame.

        Raises:
            FrontError: When an AG-UI 1.x client would fail the run on it.
        """
        event = frame["event"]
        kind = event["type"]
        if frame["protocol"] != f"agui_{kind.lower()}":
            msg = f"protocol {frame['protocol']!r} does not name event type {kind!r}"
            raise FrontError(msg)
        TypeAdapter(Event).validate_python(event)
        application_data = {"snapshot", "delta", "value", "content"} if kind != "TEXT_MESSAGE_CONTENT" else set()
        self._nulls({key: value for key, value in event.items() if key not in application_data}, kind)
        owner = event.get("subagentRunId")
        if owner is not None and not owner:
            msg = f"{kind} carries an empty subagentRunId"
            raise FrontError(msg)
        if kind == "RUN_STARTED":
            if self.started and self.terminal is None:
                msg = "RUN_STARTED while the previous run is still open"
                raise FrontError(msg)
            if not event["threadId"] or not event["runId"]:
                msg = "RUN_STARTED with an empty id"
                raise FrontError(msg)
            if owner is not None:
                msg = "run-level event carries a subagentRunId"
                raise FrontError(msg)
            self._reset()
            self.started = 1
            self.run_ids = (event["threadId"], event["runId"])
            return
        if not self.started:
            msg = f"{kind} before any RUN_STARTED"
            raise FrontError(msg)
        if self.terminal is not None:
            msg = f"{kind} after the terminal {self.terminal}"
            raise FrontError(msg)
        if kind == "STATE_SNAPSHOT":
            self.state = copy.deepcopy(event["snapshot"])
        elif kind == "STATE_DELTA":
            if self.state is None:
                msg = "STATE_DELTA before any STATE_SNAPSHOT"
                raise FrontError(msg)
            for operation in event["delta"]:
                self._patch(operation)
        elif kind == "TEXT_MESSAGE_START":
            self._open(self.messages, event["messageId"], owner, "text message")
        elif kind == "TEXT_MESSAGE_CONTENT":
            self._known(self.messages, event["messageId"], owner, "text message")
            if not event["delta"]:
                msg = "TEXT_MESSAGE_CONTENT with an empty delta"
                raise FrontError(msg)
        elif kind == "TEXT_MESSAGE_END":
            self._known(self.messages, event["messageId"], owner, "text message")
            del self.messages[event["messageId"]]
        elif kind == "REASONING_START":
            self._open(self.reasoning_phases, event["messageId"], owner, "reasoning phase")
        elif kind == "REASONING_MESSAGE_START":
            self._known(self.reasoning_phases, event["messageId"], owner, "reasoning phase")
            self._open(self.reasoning_messages, event["messageId"], owner, "reasoning message")
        elif kind == "REASONING_MESSAGE_CONTENT":
            self._known(self.reasoning_messages, event["messageId"], owner, "reasoning message")
        elif kind == "REASONING_MESSAGE_END":
            self._known(self.reasoning_messages, event["messageId"], owner, "reasoning message")
            del self.reasoning_messages[event["messageId"]]
        elif kind == "REASONING_END":
            self._known(self.reasoning_phases, event["messageId"], owner, "reasoning phase")
            if event["messageId"] in self.reasoning_messages:
                msg = "REASONING_END before its REASONING_MESSAGE_END"
                raise FrontError(msg)
            del self.reasoning_phases[event["messageId"]]
        elif kind == "TOOL_CALL_START":
            self._open(self.tool_calls, event["toolCallId"], owner, "tool call")
        elif kind == "TOOL_CALL_ARGS":
            self._known(self.tool_calls, event["toolCallId"], owner, "tool call")
            if event["toolCallId"] in self.ended_tool_calls:
                msg = "TOOL_CALL_ARGS after TOOL_CALL_END"
                raise FrontError(msg)
        elif kind == "TOOL_CALL_END":
            self._known(self.tool_calls, event["toolCallId"], owner, "tool call")
            if event["toolCallId"] in self.ended_tool_calls:
                msg = f"tool call {event['toolCallId']!r} ended twice"
                raise FrontError(msg)
            self.ended_tool_calls.add(event["toolCallId"])
        elif kind == "TOOL_CALL_RESULT":
            self._known(self.tool_calls, event["toolCallId"], owner, "tool call")
            if event["toolCallId"] not in self.ended_tool_calls:
                msg = "TOOL_CALL_RESULT before TOOL_CALL_END"
                raise FrontError(msg)
            if not event["messageId"] or event["role"] != "tool":
                msg = "TOOL_CALL_RESULT needs a message id and the tool role"
                raise FrontError(msg)
        elif kind == "SUBAGENT_STARTED":
            if event["subagentRunId"] in self.subagents:
                msg = f"subagent id {event['subagentRunId']!r} reused within a run"
                raise FrontError(msg)
            parent = event.get("parentSubagentRunId")
            if parent is not None and parent not in self.subagents:
                msg = f"nested subagent announced before its parent {parent!r}"
                raise FrontError(msg)
            self.subagents[event["subagentRunId"]] = "running"
        elif kind in {"SUBAGENT_FINISHED", "SUBAGENT_ERROR"}:
            if self.subagents.get(event["subagentRunId"]) != "running":
                msg = f"{kind} for a subagent that is not running: {event['subagentRunId']!r}"
                raise FrontError(msg)
            self.subagents[event["subagentRunId"]] = kind
        elif kind == "RUN_FINISHED":
            if owner is not None:
                msg = "run-level event carries a subagentRunId"
                raise FrontError(msg)
            left = {
                "text messages": list(self.messages),
                "reasoning": list(self.reasoning_phases),
                "tool calls": [call for call in self.tool_calls if call not in self.ended_tool_calls],
                "subagents": [run for run, status in self.subagents.items() if status == "running"],
            }
            if any(left.values()):
                msg = f"RUN_FINISHED with something still open: {left}"
                raise FrontError(msg)
            if (event["threadId"], event["runId"]) != self.run_ids:
                msg = f"RUN_FINISHED ids {(event['threadId'], event['runId'])} differ from RUN_STARTED {self.run_ids}"
                raise FrontError(msg)
            self.terminal = kind
        elif kind == "RUN_ERROR":
            if owner is not None:
                msg = "run-level event carries a subagentRunId"
                raise FrontError(msg)
            self.terminal = kind

    def replay(self, wire: Wire) -> Front:
        """Consume every frame of ``wire``.

        Returns:
            The front, for chaining.
        """
        for frame in wire.frames:
            self.feed(frame)
        return self


class StructStorage(StorageStrategy):
    """Storage backend double: every payload crosses a protobuf ``Struct`` both ways, as with ``GrpcStorage``.

    It keeps the backend's refusals (an update of an absent record finds nothing, a create of an
    existing one fails), yields to the loop on every call like a network hop, and records the calls.
    ``failing`` maps an operation (``read``, ``update``, ``store``) to the error it raises; ``gates`` holds an
    operation inside the backend until its event is set, ``arrived`` telling when a call got there.
    """

    def __init__(self, mission_id: str = "missions:m1") -> None:
        super().__init__(
            mission_id, "setups:s1", "setup_versions:sv1", {"mission": MissionRecord, "file_history": FileHistory}
        )
        self.rows: dict[tuple[str, str, str], bytes] = {}
        self.kinds: dict[tuple[str, str, str], DataType] = {}
        self.dates: dict[tuple[str, str, str], tuple[dt.datetime | None, dt.datetime | None]] = {}
        self.ticks = 0
        self.calls: list[tuple[str, str]] = []
        self.failing: dict[str, Exception] = {}
        self.gates: dict[str, asyncio.Event] = {}
        self.arrived = asyncio.Event()

    async def _hop(self, operation: str, record_id: str) -> None:
        self.calls.append((operation, record_id))
        await asyncio.sleep(0)
        if operation in self.gates:
            self.arrived.set()
            await self.gates[operation].wait()
        if operation in self.failing:
            raise self.failing[operation]

    def _record(self, context: str, collection: str, record_id: str) -> StorageRecord:
        payload = json_format.MessageToDict(struct_pb2.Struct.FromString(self.rows[context, collection, record_id]))
        return StorageRecord(
            context=context,
            collection=collection,
            record_id=record_id,
            data=self.config[collection].model_validate(payload),
            data_type=self.kinds.get((context, collection, record_id), DataType.OUTPUT),
            storage_id=f"storage:{collection}-{record_id}",
            creation_date=self.dates.get((context, collection, record_id), (None, None))[0],
            update_date=self.dates.get((context, collection, record_id), (None, None))[1],
        )

    def _write(self, context: str, collection: str, record_id: str, data: Any) -> StorageRecord:
        struct = struct_pb2.Struct()
        struct.update(data.model_dump(mode="json"))
        self.rows[context, collection, record_id] = struct.SerializeToString()
        # One tick per write, so records order by their last write like the service's timestamps.
        self.ticks += 1
        now = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(seconds=self.ticks)
        created = self.dates.get((context, collection, record_id), (now, now))[0] or now
        self.dates[context, collection, record_id] = (created, now)
        return self._record(context, collection, record_id)

    async def _store(self, record: StorageRecord) -> StorageRecord:
        await self._hop("store", record.record_id)
        # CreateRecord is an UPSERT on the storage service (storage.repository.ts): an existing key is replaced.
        self.kinds[record.context, record.collection, record.record_id] = record.data_type
        return self._write(record.context, record.collection, record.record_id, record.data)

    async def _read(self, collection: str, record_id: str, context: str, storage_id: str = "") -> StorageRecord | None:
        await self._hop("read", record_id)
        if (context, collection, record_id) not in self.rows:
            return None
        return self._record(context, collection, record_id)

    async def _update(
        self,
        collection: str,
        record_id: str,
        data: Any,
        context: str,
        visibility: Visibility = Visibility.UNSPECIFIED,
    ) -> StorageRecord | None:
        await self._hop("update", record_id)
        if (context, collection, record_id) not in self.rows:
            return None
        return self._write(context, collection, record_id, data)

    async def _remove(self, collection: str, record_id: str, context: str) -> bool:
        await self._hop("remove", record_id)
        self.dates.pop((context, collection, record_id), None)
        return self.rows.pop((context, collection, record_id), None) is not None

    async def _list(
        self,
        collection: str,
        context: str,
        visibilities: list[Visibility] | None = None,
        record_id: str = "",
        limit: int = 0,
        offset: int = 0,
    ) -> list[StorageRecord]:
        await self._hop("list", record_id)
        keys = [key for key in self.rows if key[:2] == (context, collection) and (not record_id or key[2] == record_id)]
        return [self._record(*key) for key in keys[offset : offset + (limit or 20)]]

    async def _remove_collection(self, collection: str, context: str) -> bool:
        for key in [key for key in self.rows if key[:2] == (context, collection)]:
            del self.rows[key]
        return True

    def stored(self, collection: str, record_id: str) -> Any:
        """The payload the backend holds, decoded, or None; reads the rows without counting a call.

        Returns:
            The typed payload.
        """
        if (self.mission_id, collection, record_id) not in self.rows:
            return None
        return self._record(self.mission_id, collection, record_id).data

    def count(self, operation: str) -> int:
        """Backend calls of one operation so far.

        Returns:
            The number of calls.
        """
        return sum(1 for called, _ in self.calls if called == operation)


class Docs:
    """Readers of the documented contract, so expectations come from ``docs/`` and not from the code."""

    @staticmethod
    def retryable() -> dict[str, bool | None]:
        """The ``retryable`` column of the ``RUN_ERROR`` code table in ``docs/gateway_protocol.md``.

        Returns:
            Code value to its documented hint; None where the table shows a dash.
        """
        text = (Path(__file__).parents[2] / "docs" / "gateway_protocol.md").read_text(encoding="utf-8")
        rows = re.findall(r"^\| `([A-Z_]+)` \|.*?\| (`true`|`false`|—) \| [^|]*\|$", text, flags=re.MULTILINE)
        return {code: {"`true`": True, "`false`": False, "—": None}[hint] for code, hint in rows}


class Contexts:
    """Builders of the real ``ModuleContext`` the mixins receive."""

    @staticmethod
    def build(
        wire: Wire | None = None,
        *,
        job_id: str = "task-1",
        mission_id: str = "missions:m1",
        storage: StorageStrategy | None = None,
        filesystem: FilesystemStrategy | None = None,
    ) -> ModuleContext:
        """A real ``ModuleContext`` over a backend-shaped storage; only the wire is recorded.

        Returns:
            The context; services the mixins never touch are left unset.
        """
        return ModuleContext(
            communication=None,  # type: ignore[arg-type]
            cost=None,  # type: ignore[arg-type]
            filesystem=filesystem,  # type: ignore[arg-type]
            graph=None,  # type: ignore[arg-type]
            identity=None,  # type: ignore[arg-type]
            knowledge=None,  # type: ignore[arg-type]
            registry=None,  # type: ignore[arg-type]
            secret=None,  # type: ignore[arg-type]
            storage=storage or StructStorage(mission_id),
            user_profile=None,  # type: ignore[arg-type]
            session={
                "job_id": job_id,
                "mission_id": mission_id,
                "setup_id": "setups:s1",
                "setup_version_id": "setup_versions:sv1",
            },
            callbacks={
                "send_message": (wire or Wire()).send,
                "logger": logging.getLogger("tests.mixins.callbacks"),
            },
        )

    @staticmethod
    def files(*ids: str) -> list[FileMetadata]:
        """File entries as a setup form submits them.

        Returns:
            One ``FileMetadata`` per id.
        """
        return [FileMetadata(id=file_id, name=f"{file_id}.txt", content_type="text/plain") for file_id in ids]
