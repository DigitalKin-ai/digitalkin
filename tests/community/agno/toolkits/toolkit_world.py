"""Real-object harness shared by the agno toolkit tests.

Everything the SDK decides stays real: ``ModuleContext``, its tool cache and tool functions,
``DefaultRegistry``, ``DefaultStorage``, ``ModuleToolkit``. Only the remote tool module is faked
(:class:`ScriptedCommunication`), and it speaks protobuf: every frame it yields is a
``google.protobuf.Struct``, so numbers reach the SDK as floats and keys as the wire carries them.
"""

import asyncio
import json
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Annotated, Any, Literal

from google.protobuf import json_format, struct_pb2
from pydantic import BaseModel, Field, TypeAdapter

from digitalkin.community.agno.module_toolkit import ModuleToolkit
from digitalkin.community.agno.toolkits import LoadManager
from digitalkin.models.module.loaded_tools import LOADED_TOOLS_STORAGE_CONFIG, LoadedToolStore
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.tool_cache import ToolCache, ToolDefinition, ToolModuleInfo
from digitalkin.models.services.registry import ModuleInfo, RegistryModuleStatus, RegistryModuleType, SetupInfo
from digitalkin.services.communication.communication_strategy import CommunicationStrategy
from digitalkin.services.cost.default_cost import DefaultCost
from digitalkin.services.filesystem.default_filesystem import DefaultFilesystem
from digitalkin.services.graph import DefaultGraph
from digitalkin.services.identity.default_identity import DefaultIdentity
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.secret.default_secret import DefaultSecret
from digitalkin.services.storage.default_storage import DefaultStorage
from digitalkin.services.user_profile import DefaultUserProfile


class SearchDocuments(BaseModel):
    """Search the indexed documents."""

    protocol: Literal["search_documents"] = "search_documents"
    query: str = Field(description="What to look for.")
    limit: int = Field(default=5, description="Maximum number of hits.")


class ReadDocument(BaseModel):
    """Read one document by id."""

    protocol: Literal["read_document"] = "read_document"
    document_id: str = Field(description="The document to read.")


class DeleteDocument(BaseModel):
    """Delete one document by id."""

    protocol: Literal["delete_document"] = "delete_document"
    document_id: str = Field(description="The document to delete.")


class Wire:
    """Frames as the wire carries them."""

    @staticmethod
    def struct(frame: dict[str, Any]) -> struct_pb2.Struct:
        """Encode a frame as the ``Struct`` a remote module streams.

        Args:
            frame: The frame as a plain dict.

        Returns:
            The protobuf Struct.
        """
        message = struct_pb2.Struct()
        message.update(frame)
        return message

    @staticmethod
    def received(frame: dict[str, Any]) -> dict[str, Any]:
        """What a consumer reads after the frame crossed the wire (numbers are floats).

        Args:
            frame: The frame as the emitter built it.

        Returns:
            ``MessageToDict`` of the frame's Struct.
        """
        return json_format.MessageToDict(Wire.struct(frame))

    @staticmethod
    def input_schema(*triggers: type[BaseModel]) -> dict[str, Any]:
        """The discriminated-union input schema a module of these triggers serves.

        Args:
            triggers: The trigger input models, each with a ``protocol`` literal.

        Returns:
            ``{"json_schema": <schema with $defs>}`` as ``get_module_schemas(llm_format=True)`` answers.
        """
        union: Any = triggers[0]
        for trigger in triggers[1:]:
            union |= trigger
        return {"json_schema": TypeAdapter(Annotated[union, Field(discriminator="protocol")]).json_schema()}


class ScriptedCommunication(CommunicationStrategy):
    """The remote tool module: replays scripted frames as protobuf Structs and records each call."""

    def __init__(
        self,
        frames: list[dict[str, Any]] | None = None,
        *,
        raises: BaseException | None = None,
        hang: bool = False,
        input_schema: dict[str, Any] | None = None,
        schema_error: BaseException | None = None,
    ) -> None:
        """Script the module.

        Args:
            frames: Frames streamed by every call, in order.
            raises: Raised after the frames, as a call cut mid-stream.
            hang: Never return after the frames (a stuck module).
            input_schema: The ``input`` schema answered by ``get_module_schemas``.
            schema_error: Raised by ``get_module_schemas`` instead of answering.
        """
        super().__init__("missions:m1", "setups:agent", "setup_versions:v1")
        self.frames = frames or []
        self.raises = raises
        self.hang = hang
        self.input_schema = input_schema if input_schema is not None else Wire.input_schema(SearchDocuments)
        self.schema_error = schema_error
        self.calls: list[dict[str, Any]] = []
        self.schema_calls: list[dict[str, Any]] = []
        self.closed_streams = 0

    async def close(self) -> None:
        """Nothing to release."""

    async def get_module_schemas(
        self, module_address: str, module_port: int, *, module_id: str, llm_format: bool = False
    ) -> dict[str, dict]:
        """Record the fetch and answer the scripted schema.

        Returns:
            The module's schemas.

        Raises:
            BaseException: The scripted ``schema_error``.
        """
        self.schema_calls.append({
            "address": module_address,
            "port": module_port,
            "module_id": module_id,
            "llm_format": llm_format,
        })
        if self.schema_error is not None:
            raise self.schema_error
        return {"input": self.input_schema, "output": {}, "setup": {}, "secret": {}, "cost": {}}

    async def call_module(
        self,
        module_address: str,
        module_port: int,
        input_data: dict | Any,
        setup_id: str,
        mission_id: str,
        callback: Callable[[Any], Awaitable[None]] | None = None,
        metadata: dict[str, str] | None = None,
    ) -> AsyncGenerator[Any, None]:
        """Record the call, then stream the scripted frames as Structs.

        Yields:
            One ``Struct`` per scripted frame.

        Raises:
            BaseException: The scripted ``raises``, after the frames.
        """
        self.calls.append({
            "address": module_address,
            "port": module_port,
            "input": input_data,
            "setup_id": setup_id,
            "mission_id": mission_id,
            "metadata": metadata,
        })
        try:
            for frame in self.frames:
                await asyncio.sleep(0)
                yield Wire.struct(frame)
            if self.raises is not None:
                raise self.raises
            if self.hang:
                await asyncio.Event().wait()
        finally:
            self.closed_streams += 1


class RefusingRegistry(DefaultRegistry):
    """A registry whose reads fail the way ``GrpcRegistry`` documents it: by raising."""

    def __init__(self, *, setup_error: Exception | None = None, module_error: Exception | None = None) -> None:
        """Script the refusals.

        Args:
            setup_error: Raised by ``get_setup``.
            module_error: Raised by ``discover_by_id``.
        """
        super().__init__("missions:m1", "setups:agent", "setup_versions:v1")
        self.setup_error = setup_error
        self.module_error = module_error

    async def get_setup(self, setup_id: str) -> SetupInfo | None:
        """Raise the scripted error, else read the store.

        Returns:
            The stored setup.

        Raises:
            Exception: The scripted ``setup_error``.
        """
        if self.setup_error is not None:
            raise self.setup_error
        return await super().get_setup(setup_id)

    async def discover_by_id(self, module_id: str) -> ModuleInfo:
        """Raise the scripted error, else read the store.

        Returns:
            The stored module.

        Raises:
            Exception: The scripted ``module_error``.
        """
        if self.module_error is not None:
            raise self.module_error
        return await super().discover_by_id(module_id)


class World:
    """One mission: a real ``ModuleContext`` over a registry, a storage and a scripted remote module."""

    MISSION = "missions:m1"
    AGENT_SETUP = "setups:agent"
    VERSION = "setup_versions:v1"

    def __init__(
        self,
        communication: ScriptedCommunication | None = None,
        *,
        registry: DefaultRegistry | None = None,
        callbacks: dict[str, Any] | None = None,
        persistent: bool = True,
        request_metadata: dict[str, str] | None = None,
    ) -> None:
        """Build the context.

        Args:
            communication: The scripted remote module.
            registry: The registry; an empty ``DefaultRegistry`` when omitted.
            callbacks: Context callbacks (``send_message``).
            persistent: Register the ``loaded_tools`` storage collection.
            request_metadata: gRPC metadata of the incoming request.
        """
        ids = (self.MISSION, self.AGENT_SETUP, self.VERSION)
        self.communication = communication or ScriptedCommunication()
        self.registry = registry or DefaultRegistry(*ids)
        self.storage = DefaultStorage(*ids, config={**LOADED_TOOLS_STORAGE_CONFIG} if persistent else {})
        self.sent: list[Any] = []
        self.context = ModuleContext(
            communication=self.communication,
            cost=DefaultCost(*ids, config={}),
            filesystem=DefaultFilesystem(*ids),
            graph=DefaultGraph(*ids),
            identity=DefaultIdentity(*ids),
            knowledge=None,  # type: ignore[arg-type]
            registry=self.registry,
            secret=DefaultSecret(*ids),
            storage=self.storage,
            user_profile=DefaultUserProfile(*ids),
            session={"job_id": "jobs:j1", "mission_id": ids[0], "setup_id": ids[1], "setup_version_id": ids[2]},
            callbacks={"send_message": self._send} if callbacks is None else callbacks,
            tool_cache=ToolCache(),
            request_metadata=request_metadata,
        )

    async def _send(self, message: Any) -> None:
        """Record one message sent on the agent's stream."""
        self.sent.append(message)

    def sent_events(self) -> list[dict[str, Any]]:
        """The AG-UI events sent on the agent's stream, as JSON.

        Returns:
            ``root.event`` of every sent message, in order.
        """
        return [message.model_dump(mode="json")["root"]["event"] for message in self.sent]

    async def add_tool_setup(
        self,
        setup_id: str,
        module_id: str,
        name: str,
        *,
        module_type: RegistryModuleType = RegistryModuleType.TOOL_MODULE,
        port: int = 50061,
    ) -> None:
        """Store one setup and its module in the registry.

        Args:
            setup_id: The setup id.
            module_id: The module the setup configures.
            name: The setup's name, which becomes the tool name.
            module_type: The module's family.
            port: The module's port.
        """
        self.registry.add_module(
            ModuleInfo(
                module_id=module_id,
                module_type=module_type,
                address=f"{module_id.rsplit(':', maxsplit=1)[-1]}.internal",
                port=port,
                version="1.2.3",
                module_name=module_id,
                status=RegistryModuleStatus.ACTIVE,
            )
        )
        self.registry.add_setup(SetupInfo(setup_id=setup_id, name=name, module_id=module_id))

    @staticmethod
    def info(
        setup_id: str = "setups:rag",
        module_id: str = "modules:rag",
        tool_name: str = "Document search",
        tools: tuple[ToolDefinition, ...] | None = None,
        *,
        module_name: str = "tool-rag",
        port: int = 50061,
    ) -> ToolModuleInfo:
        """A resolved tool module, as ``resolve_tool`` or a setup's tool cache holds it.

        Returns:
            The ``ToolModuleInfo``.
        """
        return ToolModuleInfo(
            module_id=module_id,
            module_type=RegistryModuleType.TOOL_MODULE,
            address="rag.internal",
            port=port,
            version="1.2.3",
            module_name=module_name,
            setup_id=setup_id,
            tool_name=tool_name,
            tools=list(
                tools
                if tools is not None
                else ToolModuleInfo.extract_tools_from_schema(
                    Wire.input_schema(SearchDocuments, ReadDocument)["json_schema"]
                )
            ),
        )


class LoadRig:
    """A bound ``LoadManager`` in a mission whose registry holds several setups."""

    def __init__(
        self,
        *,
        registry: RefusingRegistry | None = None,
        persistent: bool = True,
        input_schema: dict[str, Any] | None = None,
        schema_error: BaseException | None = None,
    ) -> None:
        """Build the mission and bind the loader to an empty live tool list."""
        self.remote = ScriptedCommunication(
            [{"root": {"protocol": "search_documents", "hits": ["doc-7"]}}, {"root": {"protocol": "stream.end"}}],
            input_schema=Wire.input_schema(SearchDocuments, ReadDocument) if input_schema is None else input_schema,
            schema_error=schema_error,
        )
        self.world = World(self.remote, registry=registry, persistent=persistent)
        self.base_tools: list[Any] = []
        self.loader = LoadManager(context=self.world.context)
        self.loader.bind_tools(self.base_tools)

    async def populate(self) -> "LoadRig":
        """Fill the registry: two tool setups of one module, another tool, a service and a kin.

        Returns:
            This rig.
        """
        await self.world.add_tool_setup("setups:crm", "modules:crm", "CRM", port=50071)
        await self.world.add_tool_setup("setups:rag", "modules:rag", "Document search", port=50061)
        await self.world.add_tool_setup("setups:rag-eu", "modules:rag", "Document search EU", port=50061)
        await self.world.add_tool_setup(
            "setups:notes", "modules:notes", "Notes", module_type=RegistryModuleType.SERVICE, port=50081
        )
        await self.world.add_tool_setup(
            "setups:kin", "modules:kin", "Assistant", module_type=RegistryModuleType.ARCHETYPE, port=50091
        )
        await self.world.add_tool_setup(
            "setups:untyped", "modules:untyped", "Untyped", module_type=RegistryModuleType.UNSPECIFIED, port=50095
        )
        self.world.registry.add_setup(SetupInfo(setup_id="setups:orphan", name="Orphan", module_id="modules:gone"))
        self.world.registry.add_setup(SetupInfo(setup_id="setups:no-module", name="No module", module_id=None))
        return self

    async def load(self, setup_id: str) -> dict[str, Any]:
        """Run a paused ``load_manager`` call for one setup.

        Returns:
            The decoded envelope.
        """
        return json.loads(await self.loader.run_paused({"action": {"action": "tool", "setup_id": setup_id}}))

    async def persisted(self) -> list[str]:
        """The setup ids the mission's storage holds as loaded.

        Returns:
            The persisted ids.
        """
        return await LoadedToolStore(self.world.storage).list_setup_ids()

    def loaded_setups(self) -> list[str]:
        """The setups of the toolkits now in the live tool list.

        Returns:
            Their setup ids, in list order.
        """
        return [tool.tool_module_info.setup_id for tool in self.base_tools if isinstance(tool, ModuleToolkit)]


__all__ = [
    "DeleteDocument",
    "LoadRig",
    "ReadDocument",
    "RefusingRegistry",
    "ScriptedCommunication",
    "SearchDocuments",
    "Wire",
    "World",
]
