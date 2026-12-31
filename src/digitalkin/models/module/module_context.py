"""Define the module context used in the triggers."""

import asyncio
from collections.abc import AsyncGenerator, Callable
from datetime import tzinfo
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from google.protobuf import json_format

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.logger import logger
from digitalkin.models.module.loaded_tools import LoadedToolStore
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.module.request_metadata import RequestMetadata
from digitalkin.models.module.tool_cache import ToolCache, ToolDefinition, ToolModuleInfo
from digitalkin.models.module.utility import StreamCancelledOutput, StreamErrorOutput, StreamFrame
from digitalkin.models.settings.module import get_module_settings
from digitalkin.services.communication.communication_strategy import CommunicationStrategy
from digitalkin.services.communication.exceptions import ToolCallError
from digitalkin.services.cost.cost_strategy import CostStrategy
from digitalkin.services.filesystem.filesystem_strategy import FilesystemStrategy
from digitalkin.services.graph.client.knowledge_graph import KnowledgeGraph
from digitalkin.services.graph.graph_strategy import GraphStrategy
from digitalkin.services.identity.identity_strategy import IdentityStrategy
from digitalkin.services.knowledge.knowledge_strategy import KnowledgeStrategy
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError
from digitalkin.services.registry.registry_strategy import RegistryStrategy
from digitalkin.services.secret.secret_strategy import SecretStrategy
from digitalkin.services.setup.setup_strategy import SetupStrategy
from digitalkin.services.storage.storage_strategy import StorageStrategy
from digitalkin.services.task_manager.task_manager_strategy import TaskManagerStrategy
from digitalkin.services.user_profile.user_profile_strategy import UserProfileStrategy

if TYPE_CHECKING:
    from digitalkin.mixins.agui_mixin import AgUiRunState


class Session(SimpleNamespace):
    """Session data container; job_id, mission_id, setup_id and setup_version_id are mandatory."""

    job_id: str
    mission_id: str
    setup_id: str
    setup_version_id: str
    timezone: tzinfo

    def __init__(
        self,
        job_id: str,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        **kwargs: dict[str, Any],
    ) -> None:
        """Init Module Session.

        Timezone comes from ``ModuleSettings.timezone`` (env
        ``DIGITALKIN_MODULE_TIMEZONE``).

        Raises:
            ValueError: If mandatory args are missing.
        """
        if not setup_id:
            msg = "setup_id is mandatory"
            raise ValueError(msg)
        if not setup_version_id:
            msg = "setup_version_id is mandatory"
            raise ValueError(msg)
        if not mission_id:
            msg = "mission_id is mandatory"
            raise ValueError(msg)
        if not job_id:
            msg = "job_id is mandatory"
            raise ValueError(msg)

        self.job_id = job_id
        self.mission_id = mission_id
        self.setup_id = setup_id
        self.setup_version_id = setup_version_id
        self.timezone = ZoneInfo(get_module_settings().timezone)

        super().__init__(**kwargs)

    def current_ids(self) -> dict[str, str]:
        """Return current session ids as a dictionary.

        Returns:
            A dictionary containing the current session ids.
        """
        return {
            "job_id": self.job_id,
            "mission_id": self.mission_id,
            "setup_id": self.setup_id,
            "setup_version_id": self.setup_version_id,
        }


class ModuleContext:
    """ModuleContext provides a container for strategies and resources used by a module.

    This context object is designed to be passed to module components, providing them with
    access to shared strategies and resources. Additional attributes may be set dynamically.
    """

    # services list
    communication: CommunicationStrategy
    cost: CostStrategy
    filesystem: FilesystemStrategy
    graph: KnowledgeGraph
    identity: IdentityStrategy
    knowledge: KnowledgeStrategy
    registry: RegistryStrategy
    secret: SecretStrategy
    setup: SetupStrategy | None
    storage: StorageStrategy
    task_manager: TaskManagerStrategy | None
    user_profile: UserProfileStrategy

    session: Session
    callbacks: SimpleNamespace
    metadata: SimpleNamespace
    helpers: SimpleNamespace
    state: SimpleNamespace
    shared: dict[str, Any]
    tool_cache: ToolCache
    request_metadata: RequestMetadata
    agui_run: "AgUiRunState | None"

    def __init__(  # All service strategies are mandatory constructor args # ruff: ignore[too-many-arguments, too-many-positional-arguments]
        self,
        communication: CommunicationStrategy,
        cost: CostStrategy,
        filesystem: FilesystemStrategy,
        graph: GraphStrategy,
        identity: IdentityStrategy,
        knowledge: KnowledgeStrategy,
        registry: RegistryStrategy,
        secret: SecretStrategy,
        storage: StorageStrategy,
        user_profile: UserProfileStrategy,
        session: dict[str, Any],
        metadata: dict[str, Any] | None = None,
        helpers: dict[str, Any] | None = None,
        callbacks: dict[str, Any] | None = None,
        tool_cache: ToolCache | None = None,
        request_metadata: dict[str, str] | None = None,
        borrowed: frozenset[str] | None = None,
        shared: dict[str, Any] | None = None,
        task_manager: TaskManagerStrategy | None = None,
        setup: SetupStrategy | None = None,
    ) -> None:
        """Register mandatory services, session, metadata and callbacks.

        Args:
            communication: CommunicationStrategy.
            cost: CostStrategy.
            filesystem: FilesystemStrategy.
            graph: GraphStrategy, wrapped as ``self.graph``, a ``KnowledgeGraph`` (the strategy stays at
                ``self.graph.port``).
            identity: IdentityStrategy.
            knowledge: KnowledgeStrategy.
            registry: RegistryStrategy.
            secret: SecretStrategy.
            storage: StorageStrategy.
            user_profile: UserProfileStrategy.
            task_manager: Optional, injected by SingleJobManager (RedisTaskManager).
            setup: Optional setup service, borrowed from the servicer (shared channel).
            metadata: Static facts about the module; ``BaseModule`` sets ``name`` (the module's ``name``).
            helpers: dict different user defined helpers.
            session: dict referring the session IDs or informations.
            callbacks: Functions allowing user to agent interaction.
            tool_cache: ToolCache with pre-resolved tool references from setup.
            request_metadata: gRPC request metadata (headers) from the incoming request.
            borrowed: Strategy names that are shared singletons — skip .close() on cleanup.
            shared: Server-lifetime cache shared across all module instances.
        """
        self._borrowed = (borrowed or frozenset()) | frozenset({"task_manager", "setup"})
        self.communication = communication
        self.cost = cost
        self.filesystem = filesystem
        # TODO(validate): GRAPH-CONTEXT-TYPED context.graph is a KnowledgeGraph; the raw strategy is at .port
        logger.info("[VALIDATE GRAPH-CONTEXT-TYPED] context.graph wraps %s in a KnowledgeGraph", type(graph).__name__)
        self.graph = KnowledgeGraph(graph)
        self.identity = identity
        self.knowledge = knowledge
        # Read with the tool ids by rehydrate_loaded_tools; None: not read, or changed since.
        self._loaded_connection_ids: list[str] | None = None
        self.registry = registry
        self.secret = secret
        self.setup = setup
        self.storage = storage
        self.task_manager = task_manager
        self.user_profile = user_profile

        self.metadata = SimpleNamespace(**(metadata or {}))
        self.session = Session(**session)
        self.helpers = SimpleNamespace(**(helpers or {}))
        self.callbacks = SimpleNamespace(**(callbacks or {}))
        self.state = SimpleNamespace()
        self.shared = shared if shared is not None else {}
        self.tool_cache = tool_cache or ToolCache()
        self.request_metadata = RequestMetadata(request_metadata)
        self.agui_run = None

    async def get_module_schemas_by_id(
        self,
        module_id: str,
        *,
        llm_format: bool = False,
    ) -> dict[str, dict]:
        """Get module schemas by ID, discovering address/port from registry.

        Args:
            module_id: Module identifier to look up in registry.
            llm_format: If True, return LLM-optimized schema format.

        Returns:
            Dictionary containing schemas: {"input": ..., "output": ..., "setup": ..., "secret": ..., "cost": ...}
        """
        module_info = await self.registry.discover_by_id(module_id)

        logger.debug(
            "Getting module schemas by ID",
            extra={
                "module_id": module_id,
                "address": module_info.address,
                "port": module_info.port,
            },
        )

        return await self.communication.get_module_schemas(
            module_address=module_info.address,
            module_port=module_info.port,
            module_id=module_id,
            llm_format=llm_format,
        )

    async def get_module_config_schema(self, module_id: str, *, llm_format: bool = False) -> dict[str, Any]:
        """Get a module's config-setup JSON schema by id (discovers address/port, then queries it).

        This is the schema a caller fills as a setup's ``content``; use it to validate ``content``
        before a create/update.

        Args:
            module_id: Module identifier to look up in the registry.
            llm_format: Return the LLM-friendly schema format.

        Returns:
            The config-setup JSON schema, or ``{}`` when the registry holds no address for the module.

        Raises:
            RegistryModuleNotFoundError: When the registry does not know ``module_id``.
        """
        module_info = await self.registry.discover_by_id(module_id)
        if not module_info.address:
            return {}
        return await self.communication.get_module_config_schema(
            module_address=module_info.address,
            module_port=module_info.port,
            module_id=module_id,
            llm_format=llm_format,
        )

    def create_openai_style_tools(self, setup_id: str) -> list[dict[str, Any]]:
        """Create OpenAI-style function calling schemas for a tool module.

        Reads the tool cache only, without registry fallback. Returns one schema
        per ToolDefinition (protocol) in the module. Includes cost information
        both in the description and as separate metadata.

        Args:
            setup_id: Setup ID to look up in the tool cache.

        Returns:
            List of OpenAI-style tool schemas, one per protocol. Empty if not found.
        """
        tool_module_info = self.tool_cache.get(setup_id)
        if not tool_module_info:
            return []

        cost_info = ModuleContext._build_cost_info(tool_module_info.cost_config)
        cost_description = ModuleContext._build_cost_description(tool_module_info.cost_config)

        return [
            {
                "type": "function",
                "function": {
                    "module_id": tool_module_info.module_id,
                    "toolkit_name": tool_module_info.tool_name or "undefined",
                    "name": tool_module_info.slug + "__" + tool_def.name,
                    "description": tool_def.description + cost_description,
                    "parameters": tool_def.parameters_schema,
                },
                "cost_info": cost_info,
            }
            for tool_def in tool_module_info.tools
        ]

    @staticmethod
    def _build_cost_info(cost_config: dict[str, Any]) -> dict[str, Any]:
        """Build cost information structure for tool metadata.

        Args:
            cost_config: Cost configuration dictionary from tool module.

        Returns:
            Structured cost information for LLM consumption.
        """
        if not cost_config:
            return {}

        costs = cost_config.get("costs", cost_config)
        return {
            "costs": {
                name: {
                    "type": config.get("type", ""),
                    "unit": config.get("unit", ""),
                    "rate": config.get("rate", 0),
                    "description": config.get("description", ""),
                }
                for name, config in costs.items()
            }
        }

    @staticmethod
    def _build_cost_description(cost_config: dict[str, Any]) -> str:
        """Build human-readable cost summary for LLM tool description.

        Args:
            cost_config: Cost configuration dictionary from tool module.

        Returns:
            Human-readable cost summary string.
        """
        if not cost_config:
            return ""

        costs = cost_config.get("costs", cost_config)
        parts = []
        for name, config in costs.items():
            rate = config.get("rate", 0)
            unit = config.get("unit", "unit")
            cost_type = config.get("type", "")
            parts.append(f"{name}: ${rate}/{unit} ({cost_type})")

        return f" [Cost: {', '.join(parts)}]" if parts else ""

    def create_tool_functions(
        self,
        slug: str,
    ) -> list[tuple[ToolDefinition, Callable[..., AsyncGenerator[dict, None]]]]:
        """Create tool functions for all protocols in a tool setup.

        Returns an async generator per ToolDefinition that calls the remote tool
        module via gRPC with the protocol auto-injected.

        This method only uses the tool cache (no registry fallback). Use this
        in sync contexts like __init__ methods.

        Args:
            slug: Setup ID to look up in cache.

        Returns:
            List of (ToolDefinition, async_generator_function) tuples. Empty if not found.
        """
        tool_module_info = self.tool_cache.get(slug)
        if not tool_module_info:
            return []

        communication = self.communication
        session = self.session

        result = []
        for tool_def in tool_module_info.tools:
            # Capture tool_def in closure via separate method
            fn = ModuleContext._create_single_tool_function(
                communication, session, tool_module_info, tool_def, self.request_metadata
            )
            result.append((tool_def, fn))

        return result

    async def resolve_tool(self, setup_id: str) -> ToolModuleInfo | None:
        """Resolve a registry ``setup_id`` into a ``ToolModuleInfo`` and cache it.

        On-demand loader for a discovered tool. ``registry.get_setup`` always runs
        first — it is the permission gate, and the cache's ``declared`` layer is shared
        across missions of the same agent setup, so a cache hit must never skip authz.
        The cache only short-circuits the module discovery + schema fetch.
        Permission denials propagate so callers can surface them distinctly.

        The result lands in the cache's mission-scoped ``dynamic`` layer. Pair this with
        :meth:`persist_loaded_tool` to make the load outlive the current turn.

        Args:
            setup_id: The registry setup id to load as an invocable tool.

        Returns:
            The resolved ``ToolModuleInfo`` (also added to the tool cache), or ``None``
            if the setup or its module could not be found.

        Raises:
            PermissionDeniedError: If the registry/communication call is not permitted.
        """
        setup = await self.registry.get_setup(setup_id)
        if setup is None or not setup.module_id:
            logger.warning(
                "resolve_tool: setup '%s' not found or has no module", setup_id, extra=self.session.current_ids()
            )
            return None
        cached = self.tool_cache.get(setup_id)
        if cached is not None:
            if setup_id not in self.tool_cache.dynamic:
                # A hit in the shared ``declared`` layer (another agent of the setup selects it) is
                # still a load for this mission: only the ``dynamic`` layer is re-attached next turn.
                self.tool_cache.add_dynamic(cached)
                # TODO(validate): LOADED-DECLARED-TOOL a loaded tool the setup declares for another agent
                # is attached again on the mission's next turn
                logger.info(
                    "[VALIDATE LOADED-DECLARED-TOOL] resolve_tool: setup '%s' found in the shared declared layer; "
                    "added to the mission's dynamic layer",
                    setup_id,
                    extra=self.session.current_ids(),
                )
            logger.debug(
                "resolve_tool: cache hit for setup '%s' (authz re-checked)", setup_id, extra=self.session.current_ids()
            )
            return cached
        try:
            info = await self.registry.discover_by_id(setup.module_id)
        except RegistryModuleNotFoundError:
            logger.warning(
                "resolve_tool: module '%s' for setup '%s' not found in registry",
                setup.module_id,
                setup_id,
                extra=self.session.current_ids(),
            )
            return None
        if info is None:
            logger.warning(
                "resolve_tool: module '%s' for setup '%s' not found in registry",
                setup.module_id,
                setup_id,
                extra=self.session.current_ids(),
            )
            return None
        tool_info = await ToolModuleInfo.from_module_info(info, setup_id, setup.name, self.communication)
        # Mission-scoped layer, never ``declared``: the declared layer is the object the
        # servicer shares with every other mission of this setup, so writing a runtime
        # load there makes it reappear in unrelated conversations.
        self.tool_cache.add_dynamic(tool_info)
        logger.info(
            "resolve_tool: resolved setup '%s' -> module '%s' (%d tools), cached",
            setup_id,
            setup.module_id,
            len(tool_info.tools),
            extra=self.session.current_ids(),
        )
        return tool_info

    async def persist_loaded_tool(self, setup_id: str) -> bool:
        """Record a runtime-loaded tool so it survives into this mission's next turn.

        Every user message builds a fresh module instance, so the ``dynamic`` cache layer
        and the agent's tool list are both rebuilt from scratch. Persisting the id is what
        turns a load into a property of the *conversation* rather than of the turn.

        Args:
            setup_id: The loaded tool's registry setup id.

        Returns:
            ``True`` if the id was persisted; ``False`` if the module never registered the
            ``loaded_tools`` collection, in which case the load lasts only this turn.
        """
        return await LoadedToolStore(self.storage).save(setup_id)

    async def persist_loaded_connection(self, connection_id: str) -> bool:
        """Record a loaded connection so its tools come back at this mission's next turns.

        Args:
            connection_id: The loaded connection.

        Returns:
            ``True`` if persisted; ``False`` without the ``loaded_tools`` collection, the load then lasting the turn.
        """
        self._loaded_connection_ids = None
        return await LoadedToolStore(self.storage).save_connection(connection_id)

    async def loaded_connection_ids(self) -> list[str]:
        """The connections loaded so far in this mission, as :meth:`rehydrate_loaded_tools` read them this turn.

        Returns:
            Their ids, empty without the ``loaded_tools`` collection.
        """
        if self._loaded_connection_ids is None:
            self._loaded_connection_ids = await LoadedToolStore(self.storage).list_connection_ids()
        return self._loaded_connection_ids

    async def forget_loaded_connection(self, connection_id: str) -> None:
        """Stop restoring a connection at this mission's next turns.

        Tools share the collection: an id that is not a recorded connection is left alone.

        Args:
            connection_id: The unloaded connection.
        """
        self._loaded_connection_ids = None
        await LoadedToolStore(self.storage).forget_connection(connection_id)

    async def rehydrate_loaded_tools(self) -> int:
        """Re-resolve this mission's previously-loaded tools into the ``dynamic`` layer.

        Called once per turn from ``BaseModule.prepare()``, before ``initialize()`` builds
        the agent's toolkits. Ids are re-resolved rather than replayed from a snapshot, so
        each turn re-checks authorization and picks up schema changes; an id that no longer
        resolves — revoked, deleted — is dropped from the mission so it is not retried on
        every subsequent message.

        Returns:
            The number of tools restored into the dynamic layer.
        """
        store = LoadedToolStore(self.storage)
        stored_ids, self._loaded_connection_ids = await store.list_ids()
        setup_ids = [sid for sid in stored_ids if sid not in self.tool_cache.dynamic]
        if not setup_ids:
            return 0

        # Resolve concurrently: each id costs a get_setup + discover + schema fetch, and this
        # sits on the critical path of every user message.
        results = await asyncio.gather(
            *(self.resolve_tool(setup_id) for setup_id in setup_ids),
            return_exceptions=True,
        )

        restored = 0
        for setup_id, result in zip(setup_ids, results, strict=True):
            if isinstance(result, PermissionDeniedError):
                logger.warning(
                    "rehydrate_loaded_tools: access to '%s' was revoked; dropping it from the mission",
                    setup_id,
                    extra=self.session.current_ids(),
                )
                await store.forget(setup_id)
            elif isinstance(result, BaseException):
                # Transient (registry hiccup): keep the id so a later turn can retry.
                logger.warning(
                    "rehydrate_loaded_tools: could not restore '%s': %s",
                    setup_id,
                    result,
                    extra=self.session.current_ids(),
                )
            elif result is None:
                logger.warning(
                    "rehydrate_loaded_tools: '%s' no longer exists; dropping it from the mission",
                    setup_id,
                    extra=self.session.current_ids(),
                )
                await store.forget(setup_id)
            else:
                restored += 1

        logger.info(
            "rehydrate_loaded_tools: restored %d/%d loaded tool(s)",
            restored,
            len(setup_ids),
            extra=self.session.current_ids(),
        )
        return restored

    @staticmethod
    def _create_single_tool_function(
        communication: CommunicationStrategy,
        session: Session,
        tool_module_info: ToolModuleInfo,
        tool_def: ToolDefinition,
        request_metadata: RequestMetadata | None = None,
    ) -> Callable[..., AsyncGenerator[dict, None]]:
        """Create a single tool function for a specific protocol.

        Args:
            communication: Communication strategy for gRPC calls.
            session: Current session with setup_id and mission_id.
            tool_module_info: Tool module information containing address and port.
            tool_def: Tool definition with protocol name.
            request_metadata: Optional request metadata to forward to the called module.

        Returns:
            Async generator function that calls the module with protocol injected.
        """
        protocol = tool_def.name
        grpc_metadata = request_metadata.to_dict() if request_metadata else None

        async def tool_function(
            **kwargs: Any,
        ) -> AsyncGenerator[dict, None]:  # Tool kwargs are dynamically typed
            kwargs["protocol"] = protocol
            outputs = communication.call_module(
                module_address=tool_module_info.address,
                module_port=tool_module_info.port,
                input_data={"root": kwargs},
                setup_id=tool_module_info.setup_id,
                mission_id=session.mission_id,
                metadata=grpc_metadata,
            )
            try:
                async for output_proto in outputs:
                    frame = json_format.MessageToDict(output_proto)
                    kind = StreamFrame.classify(frame)
                    if isinstance(kind, ModuleCodeModel):
                        raise ToolCallError(kind.failure_text())
                    # A fatal stream.error (e.g. SETUP_ACCESS_DENIED) must abort the tool call,
                    # not surface as a benign result — otherwise the parent run never terminates.
                    if isinstance(kind, StreamErrorOutput) and kind.fatal:
                        raise ToolCallError(kind.failure_text())
                    if isinstance(kind, StreamCancelledOutput):
                        logger.info(
                            "tool '%s' was cancelled: %s",
                            tool_function.__name__,
                            kind.reason,
                            extra=session.current_ids(),
                        )
                        raise ToolCallError(kind.failure_text())
                    yield frame
            finally:
                # Closed here, not by the GC: call_module's finally releases the M2M slot and
                # unregisters the dial-back, which must not wait for the error to be released.
                await outputs.aclose()
                # TODO(validate): TOOL-STREAM-CLOSED an aborted (ToolCallError) or abandoned tool call
                # releases its M2M slot and dial-back before the error reaches the caller
                logger.debug(
                    "[VALIDATE TOOL-STREAM-CLOSED] tool '%s' closed its module stream",
                    tool_function.__name__,
                    extra=session.current_ids(),
                )

        tool_function.__name__ = tool_module_info.slug + "__" + tool_def.name
        tool_function.__doc__ = tool_def.description

        return tool_function

    async def cleanup(self) -> None:
        """Close owned service strategies and release their resources.

        Borrowed strategies (shared singletons) are skipped — they are
        closed at server shutdown, not per-request. An AG-UI run left open stops counting usage.
        """
        if self.agui_run is not None and self.agui_run.open:
            logger.warning("AG-UI run still open at cleanup; closing it without a terminal event")
            self.agui_run.close()
        owned = (
            ("task_manager", self.task_manager),
            ("communication", self.communication),
            ("cost", self.cost),
            ("storage", self.storage),
            ("registry", self.registry),
            ("knowledge", self.knowledge),
            ("filesystem", self.filesystem),
            ("graph", self.graph.port),
            ("user_profile", self.user_profile),
            ("secret", self.secret),
            ("identity", self.identity),
        )
        for name, service in owned:
            if service is not None and name not in self._borrowed:
                try:
                    await service.close()
                except Exception:
                    logger.exception("Error closing %s", type(service).__name__)
