"""Service Provider definitions."""

from typing import Any, ClassVar

from pydantic import BaseModel, Field, PrivateAttr

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.logger import logger
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.services.storage import MissionRecord
from digitalkin.services.communication import CommunicationStrategy, DefaultCommunication, GrpcCommunication
from digitalkin.services.cost import CostStrategy, DefaultCost, GrpcCost
from digitalkin.services.filesystem import DefaultFilesystem, FilesystemStrategy, GrpcFilesystem
from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphStrategy, GrpcGraph
from digitalkin.services.identity import DefaultIdentity, IdentityStrategy
from digitalkin.services.knowledge import DefaultKnowledge, GrpcKnowledge, KnowledgeStrategy
from digitalkin.services.registry import DefaultRegistry, GrpcRegistry, RegistryStrategy
from digitalkin.services.secret import DefaultSecret, GrpcSecret, SecretStrategy
from digitalkin.services.services_models import ServicesStrategy
from digitalkin.services.storage import DefaultStorage, GrpcStorage, StorageStrategy
from digitalkin.services.user_profile import DefaultUserProfile, GrpcUserProfile, UserProfileStrategy
from digitalkin.utils.env_manager import EnvManager


class ServicesConfig(BaseModel):
    """Service class describing the available services in a Module.

    This class manages the strategy implementations for various services,
    allowing them to be switched between local and remote modes.
    """

    mode: ServicesMode = Field(default=ServicesMode.LOCAL, description="The mode of the services (local or remote)")

    _strategies: dict[str, ServicesStrategy] = PrivateAttr(default_factory=dict)
    _configs: dict[str, dict[str, Any | None]] = PrivateAttr(default_factory=dict)
    _singleton_cache: dict[str, Any] = PrivateAttr(default_factory=dict)

    _valid_strategy_names: ClassVar[set[str]] = {
        "storage",
        "cost",
        "registry",
        "filesystem",
        "graph",
        "identity",
        "communication",
        "knowledge",
        "user_profile",
        "secret",
    }

    def __init__(
        self,
        services_config_strategies: dict[str, ServicesStrategy | None] = {},
        services_config_params: dict[str, dict[str, Any | None] | None] = {},
        mode: ServicesMode = ServicesMode.LOCAL,
        **kwargs: dict[str, Any],
    ) -> None:
        """Initialize the service configuration with optional strategy overrides.

        Args:
            services_config_strategies: Dictionary mapping service names to strategy implementations
            services_config_params: Dictionary mapping service names to configuration parameters
            mode: The mode of the services (local or remote)
            **kwargs: Additional keyword arguments passed to the parent class constructor
        """
        super().__init__(**kwargs)
        self.mode = mode

        # No per-request IDs → safe to share as singletons. The knowledge search carries the
        # mission in the call metadata, not in the strategy, so one client serves every mission.
        self._stateless_strategies: frozenset[str] = frozenset({"registry", "communication", "knowledge"})

        defaults: dict[str, ServicesStrategy] = {
            "storage": ServicesStrategy(local=DefaultStorage, remote=GrpcStorage),
            "cost": ServicesStrategy(local=DefaultCost, remote=GrpcCost),
            "registry": ServicesStrategy(local=DefaultRegistry, remote=GrpcRegistry),
            "filesystem": ServicesStrategy(local=DefaultFilesystem, remote=GrpcFilesystem),
            "graph": ServicesStrategy(local=DefaultGraph, remote=GrpcGraph),
            "identity": ServicesStrategy(local=DefaultIdentity, remote=DefaultIdentity),
            "communication": ServicesStrategy(local=DefaultCommunication, remote=GrpcCommunication),
            "user_profile": ServicesStrategy(local=DefaultUserProfile, remote=GrpcUserProfile),
            "secret": ServicesStrategy(local=DefaultSecret, remote=GrpcSecret),
            "knowledge": ServicesStrategy(local=DefaultKnowledge, remote=GrpcKnowledge),
        }

        # Apply strategy overrides
        for name in self._valid_strategy_names:
            override = services_config_strategies.get(name)
            self._strategies[name] = override if override is not None else defaults[name]
            self._configs[name] = services_config_params.get(name) or {}

        # The SDK-owned `mission` collection (AG-UI mission title) is registered on every
        # module; a module's own entry wins. A new dict, the module's class attribute is shared.
        storage = self._configs["storage"]
        self._configs["storage"] = {**storage, "config": {"mission": MissionRecord, **(storage.get("config") or {})}}

        # Every DefaultGraph of this config shares one in-process database (the old process-wide singleton, now
        # owned by the config, so a server or a test builds its own). A module-supplied `db` wins.
        graph_config = self._configs["graph"]
        if self.mode == ServicesMode.LOCAL and issubclass(self._strategies["graph"].local, DefaultGraph):
            self._configs["graph"] = {"db": EmbeddedGraphDb(), **graph_config}

        # The secret service is backed by the UserProfileService — reuse the
        # user_profile client_config (same host/port) when no dedicated secret
        # config is registered, so GrpcSecret can build its channel.
        if not self._configs.get("secret"):
            self._configs["secret"] = self._configs.get("user_profile") or {}

    @classmethod
    def valid_strategy_names(cls) -> set[str]:
        """Get the list of valid strategy names.

        Returns:
            The set of valid strategy names.
        """
        return cls._valid_strategy_names

    def get_strategy_config(self, name: str) -> dict[str, Any]:
        """Get the configuration for a specific strategy.

        In REMOTE mode, communication also gets the AssociateTask backend, unless the module
        names its own: the user_profile client config, else the environment's.

        Args:
            name: The name of the strategy to retrieve the configuration for

        Returns:
            The configuration for the specified strategy, or empty dict if not found
        """
        config = self._configs.get(name, {})
        # AssociateTask is minted by the backend (same services-provider as user_profile /
        # CheckResourceAccess). Derived per call for the current mode, never written into the
        # module's params (a shared class attribute). Skipped in LOCAL (no backend, and
        # DefaultCommunication takes no such arg).
        if name != "communication" or self.mode != ServicesMode.REMOTE or "gateway_backend_config" in config:
            return config
        backend = self._configs["user_profile"].get("client_config") or EnvManager.client_config()
        # TODO(validate): COMMUNICATION-BACKEND-PER-MODE REMOTE communication dials AssociateTask on this
        # config's user_profile backend, the module's communication params keep no gateway_backend_config
        logger.info(
            "[VALIDATE COMMUNICATION-BACKEND-PER-MODE] REMOTE communication dials AssociateTask on %s:%d; "
            "module communication params %s left as declared",
            backend.host,
            backend.port,
            sorted(config),
        )
        return {**config, "gateway_backend_config": backend}

    def init_strategy(self, name: str, mission_id: str, setup_id: str, setup_version_id: str) -> Any:
        """Initialize a specific strategy.

        Args:
            name: The name of the strategy to initialize
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The setup ID for the strategy
            setup_version_id: The setup version ID for the strategy

        Returns:
            The initialized strategy instance

        Raises:
            ValueError: If the strategy is not found
        """
        strategy = self._strategies.get(name)
        if strategy is None:
            msg = f"Strategy {name} not found in ServicesConfig."
            raise ValueError(msg)

        # Only the stateless strategies are cached: a hit skips building their config.
        cached = self._singleton_cache.get(name)
        if cached is not None:
            return cached

        strategy_class = strategy[self.mode.value]

        # Every remote strategy dials the services provider and takes a required
        # client_config. Modules that registered none get the environment's, so a
        # deployment configures its clients through CLIENT_* instead of repeating
        # the same object under each service name.
        config = self.get_strategy_config(name)
        if issubclass(strategy_class, GrpcClientWrapper) and "client_config" not in config:
            config = {**config, "client_config": EnvManager.client_config()}

        instance = strategy_class(mission_id, setup_id, setup_version_id, **config)
        if name in self._stateless_strategies:
            self._singleton_cache[name] = instance
        return instance

    @property
    def storage(self) -> type[StorageStrategy]:
        """The storage service strategy class for the current mode."""
        return self._strategies["storage"][self.mode.value]

    @property
    def cost(self) -> type[CostStrategy]:
        """The cost service strategy class for the current mode."""
        return self._strategies["cost"][self.mode.value]

    @property
    def registry(self) -> type[RegistryStrategy]:
        """The registry service strategy class for the current mode."""
        return self._strategies["registry"][self.mode.value]

    @property
    def filesystem(self) -> type[FilesystemStrategy]:
        """The filesystem service strategy class for the current mode."""
        return self._strategies["filesystem"][self.mode.value]

    @property
    def graph(self) -> type[GraphStrategy]:
        """The graph service strategy class for the current mode."""
        return self._strategies["graph"][self.mode.value]

    @property
    def identity(self) -> type[IdentityStrategy]:
        """The identity service strategy class for the current mode."""
        return self._strategies["identity"][self.mode.value]

    @property
    def communication(self) -> type[CommunicationStrategy]:
        """The communication service strategy class for the current mode."""
        return self._strategies["communication"][self.mode.value]

    @property
    def user_profile(self) -> type[UserProfileStrategy]:
        """The user_profile service strategy class for the current mode."""
        return self._strategies["user_profile"][self.mode.value]

    @property
    def secret(self) -> type[SecretStrategy]:
        """The secret service strategy class for the current mode."""
        return self._strategies["secret"][self.mode.value]

    @property
    def knowledge(self) -> type[KnowledgeStrategy]:
        """The knowledge service strategy class for the current mode."""
        return self._strategies["knowledge"][self.mode.value]

    async def update_mode(self, mode: ServicesMode) -> None:
        """Update the strategy mode, closing the cached singletons of the previous mode.

        Parameters:
            mode: The new mode to use for all strategies
        """
        self.mode = mode
        for name, instance in self._singleton_cache.items():
            logger.info("closing cached %s singleton", name)
            try:
                await instance.close()
            except Exception:
                logger.exception("Error closing cached %s singleton", name)
        self._singleton_cache.clear()
