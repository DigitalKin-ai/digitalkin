"""Module gRPC server implementation for DigitalKin."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from agentic_mesh_protocol.gateway.v1 import gateway_service_pb2, gateway_service_pb2_grpc
from agentic_mesh_protocol.module.v1 import module_service_pb2, module_service_pb2_grpc

from digitalkin.core.task_manager.module_runner import ModuleRunner
from digitalkin.core.task_manager.redis import RedisClient
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers._base_server import BaseServer
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.interceptors.validation import ValidationServerInterceptor
from digitalkin.grpc_servers.module_servicer import ModuleServicer
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.services.registry import RegistryModuleType
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.settings.redis import get_redis_settings
from digitalkin.models.settings.server.server import get_server_settings
from digitalkin.models.settings.utils.channel import ControlFlow
from digitalkin.modules._base_module import BaseModule
from digitalkin.services.registry import GrpcRegistry
from digitalkin.utils.env_manager import EnvManager

if TYPE_CHECKING:
    from digitalkin.services.registry import RegistryStrategy


class ModuleServer(BaseServer):
    """gRPC server for a DigitalKin module.

    Attributes:
        module_class: The module class being served.
        client_config: Client configuration for services and registry.
        module_servicer: The gRPC servicer handling module requests.
    """

    def __init__(
        self,
        module_class: type[BaseModule],
        client_config: ClientConfig | None = None,
        interceptors: Sequence[Any] | None = None,
    ) -> None:
        """Initialize the module server.

        In remote mode an omitted ``client_config`` is built from the
        environment, so a module no longer declares one to reach the registry
        and the services provider. Local mode keeps it unset: there is no
        registry to register with.

        Args:
            module_class: The module class to serve.
            client_config: Client configuration for services and registry.
            interceptors: Optional gRPC server interceptors.
        """
        if get_server_settings().channel.communication_mode == ControlFlow.ASYNC:
            super().__init__(interceptors=[ValidationServerInterceptor(), *(interceptors or ())])
        else:
            logger.warning("sync server: buf.validate request checks disabled")
            super().__init__(interceptors=interceptors)
        self.module_class = module_class
        if client_config is None and EnvManager.services_mode() == ServicesMode.REMOTE:
            client_config = EnvManager.client_config()
        self.client_config = client_config
        self.registry: RegistryStrategy | None = None
        self.module_servicer: ModuleServicer | None = None
        self._gateway_servicer: GatewayServicer | None = None
        self._gateway_redis_client: RedisClient | None = None

        self._prepare_platform_configs()

    def _register_servicers(self) -> None:
        """Register module and gateway servicers.

        Raises:
            RuntimeError: If server is not created yet.
        """
        if self.server is None:
            msg = "Server must be created before registering servicers"
            raise RuntimeError(msg)

        logger.debug("Registering module servicer for %s", self.module_class.__name__)
        self.module_servicer = ModuleServicer(self.module_class)
        self.register_servicer(
            self.module_servicer,
            module_service_pb2_grpc.add_ModuleServiceServicer_to_server,
            # DESCRIPTOR (not names) is required for grpcurl/Postman reflection.
            # protobuf FileDescriptor structurally satisfies the reflection use (services_by_name)
            # but not the narrower ServiceDescriptor Protocol's value type.
            service_descriptor=module_service_pb2.DESCRIPTOR,  # type: ignore[arg-type]
        )

        if self.client_config is not None:
            self.module_servicer.setup.__post_init__(self.client_config)

        logger.debug("Registered Module servicer")
        self._register_gateway_servicer()

    def _register_gateway_servicer(self) -> None:
        """Register the embedded GatewayServicer.

        The dial-back is the sole orchestrator: when a consumer dials in
        and sends its first reply, the gateway's ``_dial_consumer`` calls
        the injected ``ModuleRunner`` directly. There is no separate
        dispatcher process, queue, or Redis stream for dispatch.

        Raises:
            RuntimeError: If DIGITALKIN_REDIS_URL resolves to an empty URL.
        """
        redis_url = get_redis_settings().pool.url.get_secret_value()
        if not redis_url:
            msg = "DIGITALKIN_REDIS_URL is required. The gateway needs Redis for stream persistence."
            raise RuntimeError(msg)

        redis_client = RedisClient(redis_url)
        self._gateway_redis_client = redis_client  # owner closes it in stop_async; the gateway only borrows
        assert self.module_servicer is not None  # ruff: ignore[assert] — set during registration before this runs
        module_runner = ModuleRunner(redis_client=redis_client, servicer=self.module_servicer)

        self._gateway_servicer = GatewayServicer(
            redis_client=redis_client,
            cache_handler=self._handle_cache_invalidation,
            client_config=self.client_config,
            module_runner=module_runner,
        )

        # Expose the live M2M registry to GrpcCommunication so call_module
        # rendezvouses on this gateway (single-port).
        from digitalkin.services.communication.grpc_communication import GrpcCommunication

        GrpcCommunication.set_m2m_call_registry(self._gateway_servicer.m2m)

        self.register_servicer(
            self._gateway_servicer,
            gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server,
            service_descriptor=gateway_service_pb2.DESCRIPTOR,  # type: ignore[arg-type]  # protobuf FileDescriptor; see above
        )

        listener = SharedRedisListener.singleton_or_none()
        if listener is not None:
            listener.set_cache_invalidator(self._handle_cache_invalidation)

    async def _handle_cache_invalidation(self, scope: str, setup_id: str = "") -> None:
        """Dispatch a cache invalidation by ``CacheScope`` name.

        ``SETUP`` and ``TOOLS`` require a ``setup_id`` — without one they log a
        warning and skip. ``ALL`` is the only full-wipe path.

        Args:
            scope: ``CacheScope`` value name (e.g. ``SETUP``).
            setup_id: Setup identifier for scoped invalidation; ignored by full-wipe scopes.
        """
        match scope:
            case "ALL":
                await self._invalidate_all()
            case "CHANNELS":
                await self._invalidate_channels()
            case "MODELS":
                await self._invalidate_models()
            case "SETUP":
                await self._invalidate_setup(setup_id)
            case "TOOLS":
                await self._invalidate_tools(setup_id)
            case "SHARED":
                await self._invalidate_shared()
            case _:
                logger.warning("Unknown cache scope: %s", scope)
                return
        logger.info("Cache invalidated: %s setup_id=%s", scope, setup_id or "<all>")

    async def _invalidate_all(self) -> None:
        if self.module_servicer is not None:
            self.module_servicer.invalidate_setup_cache()
            self.module_servicer.invalidate_tool_cache()
        await self._invalidate_shared()
        await self._invalidate_models()
        await self._invalidate_channels()

    async def _invalidate_setup(self, setup_id: str = "") -> None:
        if self.module_servicer is None:
            return
        if not setup_id:
            logger.warning("SETUP invalidation received without setup_id — skipping (scoped-only policy)")
            return
        self.module_servicer._setup_cache.pop(setup_id, None)  # ruff: ignore[private-member-access]
        self.module_servicer._setup_inflight.pop(setup_id, None)  # ruff: ignore[private-member-access]

    async def _invalidate_tools(self, setup_id: str = "") -> None:
        if self.module_servicer is None:
            return
        if not setup_id:
            logger.warning("TOOLS invalidation received without setup_id — skipping (scoped-only policy)")
            return
        self.module_servicer._tool_cache_by_setup.pop(setup_id, None)  # ruff: ignore[private-member-access]

    async def _invalidate_shared(self) -> None:
        self.module_class.clear_shared()

    async def _invalidate_models(self) -> None:  # ruff: ignore[no-self-use]
        from digitalkin.models.module.setup_types import SetupModel

        SetupModel.clear_clean_model_cache()

    async def _invalidate_channels(self) -> None:  # ruff: ignore[no-self-use]
        from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper

        # M9: close channels (resets ref_counts, clears stubs + breakers) instead of a bare cache clear.
        await GrpcClientWrapper.close_all_cached_channels()

    def _prepare_platform_configs(self) -> None:
        """Inject the Service Provider client config into module_class for spawned instances.

        Covers the services a module never configures itself because they are platform
        machinery served by that same provider: the registry, and the knowledge base the
        customer connected. The server's address wins, as it did for the registry alone.
        """
        if not self.client_config:
            return

        if "services_config_params" not in self.module_class.__dict__:
            self.module_class.services_config_params = dict(self.module_class.services_config_params)
        for service in ("registry", "knowledge"):
            self.module_class.services_config_params[service] = {"client_config": self.client_config}

    async def _init_and_register(self) -> None:
        """Initialize registry client, health-check, and register.

        Raises:
            RuntimeError: If client_config is missing, the module declares no registry_type,
                module_id is invalid, registry is unreachable, or registration fails.
        """
        if not self.client_config:
            msg = "client_config is required for registry registration"
            raise RuntimeError(msg)

        if self.module_class.registry_type is RegistryModuleType.UNSPECIFIED:
            # The registry refuses an UNSPECIFIED type; fail here, naming the fix, not deep in register().
            msg = (
                f"Module {self.module_class.__name__} declares no registry_type. "
                "Subclass ToolModule or ArchetypeModule, or set registry_type = RegistryModuleType.SERVICE."
            )
            raise RuntimeError(msg)

        self.registry = GrpcRegistry("", "", "", self.client_config)

        if not await self.registry.wait_for_ready():
            msg = "Registry server is unreachable (health check failed after 1s)"
            raise RuntimeError(msg)

        module_id = self.module_class.get_module_id()
        version = self.module_class.metadata.get("version", "0.0.0")

        if not module_id or module_id == "unknown":
            msg = (
                f"Module {self.module_class.__name__} has no valid module_id. "
                "Set DIGITALKIN_MODULE_ID or define metadata['module_id']."
            )
            raise RuntimeError(msg)

        advertise_address, advertise_port = get_server_settings().channel.advertise_address

        logger.info(
            "Registering module with registry at %s:%d version=%s module_id=%s",
            advertise_address,
            advertise_port,
            version,
            module_id,
        )

        result = await self.registry.register(
            module_id=module_id,
            address=advertise_address,
            port=advertise_port,
            version=version,
            module_type=self.module_class.registry_type,
            documentation=self.module_class.build_registry_documentation(),
            schemas=await self.module_class.build_registry_schemas(),
        )

        if not result:
            msg = f"Registry registration failed for module_id={module_id}"
            raise RuntimeError(msg)

        logger.info(
            "Module registered successfully at %s:%d module_id=%s",
            advertise_address,
            advertise_port,
            result.module_id,
        )

    async def start_async(self) -> None:
        """Start the module server.

        Raises:
            RuntimeError: If module_servicer failed to initialize.
        """
        logger.info("Starting module server")
        await super().start_async()

        if self.module_servicer is None:
            msg = "module_servicer was not initialized during server startup"
            raise RuntimeError(msg)

        logger.debug("debug:start_async job_manager type=%s", type(self.module_servicer.job_manager).__name__)
        await self.module_servicer.job_manager.start()

        if self._gateway_servicer is not None:
            await self._gateway_servicer.start()

        if self.client_config is not None:
            await self._init_and_register()

    async def stop_async(self, grace: float | None = None) -> None:  # ruff: ignore[complex-structure, too-many-branches]
        """Stop the module server.

        Order: stop accepting RPCs (health NOT_SERVING, deregister, server stop within ``grace``),
        cancel running tasks (10 s grace), stop the gateway, shut the module servicer down, close the
        gateway Redis client, clear the module's shared state, close the registry, then close channels.

        Args:
            grace: Seconds in-flight RPCs get before they are aborted. Defaults to None: aborted at once.
        """
        if self._health_servicer is not None:
            self._health_servicer.enter_graceful_shutdown()

        if self.registry is not None:
            try:
                module_id = self.module_class.get_module_id()
                if module_id and module_id != "unknown":
                    logger.debug("debug:stop_async deregistering module_id=%s", module_id)
                    await self.registry.deregister(module_id)
            except Exception:
                logger.exception("Failed to deregister from registry")

        logger.debug("debug:stop_async stopping gRPC server grace=%s", grace)
        await self._stop_async(grace)

        if self.module_servicer is not None:
            logger.info(
                "server stopped; cancelling %d running tasks",
                len(self.module_servicer.job_manager.tasks),
            )
            try:
                await self.module_servicer.job_manager.stop()
            except Exception:
                logger.exception("Failed to stop job manager during shutdown")

        if self._gateway_servicer is not None:
            try:
                await self._gateway_servicer.stop()
            except Exception:
                logger.exception("Failed to stop gateway servicer")

        if self.module_servicer is not None:
            try:
                await self.module_servicer.shutdown()
            except Exception:
                logger.exception("Failed to shutdown module servicer resources")

        if self._gateway_redis_client is not None:
            # This server created the gateway's Redis client, so it closes it; the gateway only borrows.
            try:
                await self._gateway_redis_client.close()
            except Exception:
                logger.exception("Failed to close gateway Redis client")

        self.module_class.clear_shared()

        if self.registry is not None:
            try:
                await self.registry.close()
            except Exception:
                logger.exception("Failed to close registry")

        await GrpcClientWrapper.close_all_cached_channels()
        self.server = None
        logger.debug("Module server stopped")
