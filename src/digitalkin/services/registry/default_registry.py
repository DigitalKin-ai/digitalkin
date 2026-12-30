"""Default registry implementation."""

from typing import Any

from agentic_mesh_protocol.registry.v1 import registry_dto_pb2
from typing_extensions import deprecated

from digitalkin.logger import logger
from digitalkin.models.services.registry import (
    ModuleInfo,
    RegistryModuleStatus,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistrySortBy,
    RegistryVisibility,
    SetupInfo,
    SetupSummary,
)
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError, RegistryServiceError
from digitalkin.services.registry.registry_strategy import RegistryStrategy


@deprecated(
    "DefaultRegistry is deprecated: the local strategies are no longer kept equal to the services; "
    "use the remote strategy (GrpcRegistry)"
)
class DefaultRegistry(RegistryStrategy):
    """Deprecated: no longer kept equal to the registry service; use GrpcRegistry.

    Default registry strategy using in-memory storage.

    The catalog is provisioned before any module registers, as the registry's is: rows are placed
    with ``add_module`` and ``add_setup``; ``register`` only updates a row the catalog holds.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialize with per-instance module and setup stores."""
        super().__init__(*args, **kwargs)
        self._modules: dict[str, ModuleInfo] = {}
        self._setups: dict[str, SetupInfo] = {}
        # The modules provisioned with a visibility other than PUBLIC: ``ModuleInfo`` carries none.
        self._unlisted: set[str] = set()

    async def wait_for_ready(self, deadline: float = 1.0) -> bool:  # ruff: ignore[unused-method-argument, no-self-use]
        """Local registry is always ready (in-memory store).

        Args:
            deadline: Ignored for the local registry.

        Returns:
            Always True — no network dependency.
        """
        return True

    async def discover_by_id(self, module_id: str) -> ModuleInfo:
        """Get module info by ID.

        Args:
            module_id: The module identifier.

        Returns:
            ModuleInfo with module details.

        Raises:
            RegistryModuleNotFoundError: If module not found.
        """
        if module_id not in self._modules:
            raise RegistryModuleNotFoundError(module_id)
        return self._modules[module_id]

    @staticmethod
    def _check_page(limit: int, offset: int) -> None:
        """Refuse the page the registry refuses: a ``limit`` outside 1..100 or a negative ``offset``.

        Args:
            limit: Max results asked for.
            offset: Pagination offset asked for.

        Raises:
            RegistryServiceError: If the page is out of range, as ``GrpcRegistry`` raises on ``INVALID_ARGUMENT``.
        """
        if not 1 <= limit <= 100 or offset < 0:  # ruff: ignore[magic-value-comparison]
            # TODO(validate): REGISTRY-LOCAL-SEARCH-REFUSED a local search outside the registry's page rules is refused
            logger.warning("[VALIDATE REGISTRY-LOCAL-SEARCH-REFUSED] page refused: limit=%d offset=%d", limit, offset)
            msg = f"Search page out of range: limit {limit} (1-100), offset {offset} (>= 0)"
            raise RegistryServiceError(msg)

    async def search(
        self,
        name: str | None = None,
        module_type: str | None = None,
        tags: list[str] | None = None,
        sort_by: RegistrySortBy = RegistrySortBy.UNSPECIFIED,
        limit: int = 20,
        offset: int = 0,
        *,
        descending: bool = False,
    ) -> list[ModuleInfo]:
        """Search the module catalog (module blueprints; needs a setup to be invocable).

        Args:
            name: Case-insensitive free text matched against module name AND documentation.
            module_type: Filter by type (archetype, tool_module, service).
            tags: Match modules carrying at least one of these tags (case-insensitive).
            sort_by: Sort key. Only NAME is ordered here — this store keeps no
                timestamps, so CREATED_AT/UPDATED_AT fall back to insertion order.
            limit: Max results (1-100).
            offset: Pagination offset.
            descending: Sort direction, applied when ``sort_by`` is NAME.

        Returns:
            List of matching PUBLIC modules, the only ones the registry's catalog lists, as trimmed
            ModuleInfo (address/port are never populated by search — resolve via discover_by_id
            when wiring communication).

        Raises:
            KeyError: If ``module_type`` names no ``RegistryModuleType`` member.
            ValueError: If ``module_type`` is UNSPECIFIED, which the registry refuses.
            RegistryServiceError: If ``limit`` is outside 1-100 or ``offset`` is negative.
        """
        self._check_page(limit, offset)
        wanted_type = RegistryModuleType[module_type.upper()] if module_type else None
        if wanted_type is RegistryModuleType.UNSPECIFIED:
            # TODO(validate): REGISTRY-LOCAL-SEARCH-REFUSED a local search by an UNSPECIFIED type is refused
            logger.warning("[VALIDATE REGISTRY-LOCAL-SEARCH-REFUSED] search refused: module_type %s", module_type)
            msg = f"module_type {module_type!r} cannot be used as a search filter"
            raise ValueError(msg)

        results = list(self._modules.values())
        if name:
            needle = name.lower()
            results = [
                m for m in results if needle in m.module_name.lower() or needle in (m.documentation or "").lower()
            ]

        if wanted_type is not None:
            results = [m for m in results if m.module_type is wanted_type]

        if tags:
            wanted = {t.lower() for t in tags}
            results = [m for m in results if wanted & {t.lower() for t in m.tags}]

        # Last, so a module is logged only when this search would have listed it.
        listed = []
        for module in results:
            if module.module_id not in self._unlisted:
                listed.append(module)
                continue
            # TODO(validate): REGISTRY-LOCAL-PUBLIC-ONLY a local module search lists PUBLIC modules only
            logger.debug(
                "[VALIDATE REGISTRY-LOCAL-PUBLIC-ONLY] search withholds the non-PUBLIC module %s", module.module_id
            )
        results = listed

        if sort_by is RegistrySortBy.NAME:
            results.sort(key=lambda m: m.module_name.lower(), reverse=descending)

        page = results[offset : offset + limit]
        if withheld := {m.module_id: f"{m.address}:{m.port}" for m in page if m.address or m.port}:
            # TODO(validate): REGISTRY-LOCAL-SEARCH-NO-ENDPOINT a local search row carries no address/port
            logger.info("[VALIDATE REGISTRY-LOCAL-SEARCH-NO-ENDPOINT] search withholds the endpoints %s", withheld)
        return [m.model_copy(update={"address": "", "port": 0}) for m in page]

    async def register(
        self,
        module_id: str,
        address: str,
        port: int,
        version: str,
        module_type: RegistryModuleType = RegistryModuleType.UNSPECIFIED,
        documentation: str = "",
        schemas: dict[str, dict[str, Any]] | None = None,
    ) -> ModuleInfo | None:
        """Register a module the catalog already holds.

        Registration updates the row's address, port, version and, when given, documentation. The row
        keeps its name, tags, type and status, as the registry's update does.

        Args:
            module_id: Unique module identifier.
            address: Network address.
            port: Network port.
            version: Module version.
            module_type: Declared module type; the registry refuses UNSPECIFIED.
            documentation: Internal documentation for registry index search; empty keeps the row's.
            schemas: JSON schemas keyed by ``RegisterModuleRequest`` field; the seven are required and
                checked, not stored: ``ModuleInfo`` holds no schemas.

        Returns:
            The updated row, or None when the catalog holds no ``module_id``, as the registry answers.

        Raises:
            RegistryServiceError: If ``address`` or ``version`` is empty, ``port`` is outside 1-65535,
                ``module_type`` is UNSPECIFIED or a schema is missing, as ``GrpcRegistry`` raises on
                ``INVALID_ARGUMENT`` (for UNSPECIFIED it raises ``ValueError`` before the call); the row is
                left unchanged.
        """
        if not address or not version or not 0 < port < 65536:  # TCP port range # ruff: ignore[magic-value-comparison]
            # TODO(validate): REGISTRY-LOCAL-ENDPOINT-REFUSED a local registration without a usable endpoint is refused
            logger.warning(
                "[VALIDATE REGISTRY-LOCAL-ENDPOINT-REFUSED] registration refused: module_id=%s address=%r port=%d "
                "version=%r",
                module_id,
                address,
                port,
                version,
            )
            msg = f"Registration of '{module_id}' refused: address and version are required, port must be 1-65535"
            raise RegistryServiceError(msg)
        missing = sorted(
            {
                field.name
                for field in registry_dto_pb2.RegisterModuleRequest.DESCRIPTOR.fields
                if field.name.endswith("_schema")
            }
            - (schemas or {}).keys()
        )
        if module_type is RegistryModuleType.UNSPECIFIED or missing:
            # TODO(validate): REGISTRY-LOCAL-STRICT a local registration refuses what the registry refuses
            logger.warning(
                "[VALIDATE REGISTRY-LOCAL-STRICT] registration of %s refused: module_type %s, missing schemas %s",
                module_id,
                module_type.name,
                missing,
            )
            msg = f"Registration of '{module_id}' refused: module_type {module_type.name}, missing schemas {missing}"
            raise RegistryServiceError(msg)
        existing = self._modules.get(module_id)
        if existing is None:
            logger.warning("[VALIDATE REGISTRY-LOCAL-STRICT] registration of %s refused: not in the catalog", module_id)
            return None
        if module_type is not existing.module_type:
            logger.info(
                "[VALIDATE REGISTRY-LOCAL-STRICT] module %s declared %s, the row keeps %s",
                module_id,
                module_type.name,
                existing.module_type.name,
            )
        self._modules[module_id] = existing.model_copy(
            update={
                "address": address,
                "port": port,
                "version": version,
                "documentation": documentation or existing.documentation,
            }
        )
        # TODO(validate): REGISTRY-LOCAL-KEEPS-TAGS a local re-registration keeps the tags of the row
        logger.info(
            "[VALIDATE REGISTRY-LOCAL-KEEPS-TAGS] module %s registered at %s:%d, tags kept: %s, status kept: %s",
            module_id,
            address,
            port,
            existing.tags,
            existing.status,
        )
        return self._modules[module_id]

    async def heartbeat(self, module_id: str) -> RegistryModuleStatus:
        """Answer a heartbeat with the module's status; the registry writes only its heartbeat time.

        Args:
            module_id: The module identifier.

        Returns:
            The status the row holds, unchanged; UNSPECIFIED when the row holds none.

        Raises:
            RegistryModuleNotFoundError: If module not found.
        """
        if module_id not in self._modules:
            raise RegistryModuleNotFoundError(module_id)
        status = self._modules[module_id].status or RegistryModuleStatus.UNSPECIFIED
        # TODO(validate): REGISTRY-LOCAL-KEEPS-STATUS a local registration or heartbeat leaves the status as it is
        logger.debug("[VALIDATE REGISTRY-LOCAL-KEEPS-STATUS] heartbeat of %s: status kept %s", module_id, status.name)
        return status

    async def deregister(self, module_id: str) -> bool:
        """Deregister a module from the registry.

        Args:
            module_id: The module identifier to deregister.

        Returns:
            True if module was removed, False if not found.
        """
        if module_id in self._modules:
            del self._modules[module_id]
            self._unlisted.discard(module_id)
            return True
        return False

    async def get_setup(self, setup_id: str) -> SetupInfo | None:
        """Get setup info from the in-memory store.

        Args:
            setup_id: The setup identifier.

        Returns:
            SetupInfo if present, None otherwise: an ARCHIVED (deleted) setup has left the catalog.
        """
        setup = self._setups.get(setup_id)
        if setup is not None and setup.status is RegistrySetupStatus.ARCHIVED:
            # TODO(validate): REGISTRY-LOCAL-ARCHIVED-GONE a local read or search of an archived setup finds nothing
            logger.info("[VALIDATE REGISTRY-LOCAL-ARCHIVED-GONE] archived setup %s read as not found", setup_id)
            return None
        return setup

    def add_module(self, module: ModuleInfo, visibility: RegistryVisibility = RegistryVisibility.PUBLIC) -> None:
        """Provision a module row in the in-memory catalog, as the registry holds it before any registration.

        Args:
            module: The row to store, keyed by its module_id; a row of the same id is replaced.
            visibility: The row's visibility; only a PUBLIC module is listed by ``search``.
        """
        self._modules[module.module_id] = module
        if visibility is RegistryVisibility.PUBLIC:
            self._unlisted.discard(module.module_id)
        else:
            self._unlisted.add(module.module_id)

    def add_setup(self, setup: SetupInfo) -> None:
        """Add a setup to the in-memory store (helper for testing).

        Args:
            setup: The setup to store, keyed by its setup_id.
        """
        self._setups[setup.setup_id] = setup

    async def search_setups(  # Filter surface mirrors SearchSetupsRequest 1:1 # ruff: ignore[too-many-arguments, complex-structure]
        self,
        query: str | None = None,
        setup_ids: list[str] | None = None,
        module_ids: list[str] | None = None,
        module_types: list[RegistryModuleType] | None = None,
        statuses: list[RegistrySetupStatus] | None = None,
        visibilities: list[RegistryVisibility] | None = None,
        tags: list[str] | None = None,
        sort_by: RegistrySortBy = RegistrySortBy.UNSPECIFIED,
        limit: int = 20,
        offset: int = 0,
        *,
        descending: bool = False,
    ) -> list[SetupSummary]:
        """Search the setup catalog (configured, invocable module instances).

        Args:
            query: Case-insensitive free text matched against setup name AND documentation.
            setup_ids: Restrict to these setup ids.
            module_ids: Restrict to setups backed by these modules.
            module_types: Filter by backing module type (tool_module, archetype, service).
            statuses: Filter by setup status. None = every status but ARCHIVED, as the registry.
            visibilities: Filter by visibility.
            tags: Match setups carrying at least one of these tags (case-insensitive).
            sort_by: Sort key. Only NAME is ordered here — this store keeps no
                timestamps, so CREATED_AT/UPDATED_AT fall back to insertion order.
            limit: Max results (1-100).
            offset: Pagination offset.
            descending: Sort direction, applied when ``sort_by`` is NAME.

        Returns:
            Matching setups as ``SetupSummary`` (no ``config`` field by construction).

        Raises:
            ValueError: If a type, status or visibility filter holds UNSPECIFIED, which the registry refuses.
            RegistryServiceError: If ``limit`` is outside 1-100 or ``offset`` is negative.
        """
        self._check_page(limit, offset)
        if (
            RegistryModuleType.UNSPECIFIED in (module_types or ())
            or RegistrySetupStatus.UNSPECIFIED in (statuses or ())
            or RegistryVisibility.UNSPECIFIED in (visibilities or ())
        ):
            # TODO(validate): REGISTRY-LOCAL-SEARCH-REFUSED a local setup search by an UNSPECIFIED filter is refused
            logger.warning(
                "[VALIDATE REGISTRY-LOCAL-SEARCH-REFUSED] search_setups refused: module_types=%s statuses=%s "
                "visibilities=%s",
                module_types,
                statuses,
                visibilities,
            )
            msg = "UNSPECIFIED cannot be used as a module type, status or visibility search filter"
            raise ValueError(msg)
        results = list(self._setups.values())
        if setup_ids:
            results = [s for s in results if s.setup_id in setup_ids]
        if module_ids:
            results = [s for s in results if s.module_id in module_ids]
        if module_types:
            results = [s for s in results if s.module_type in module_types]
        if statuses:
            results = [s for s in results if s.status in statuses]
        else:
            for setup in results:
                if setup.status is RegistrySetupStatus.ARCHIVED:
                    logger.debug(
                        "[VALIDATE REGISTRY-LOCAL-ARCHIVED-GONE] search_setups withholds the archived setup %s",
                        setup.setup_id,
                    )
            results = [s for s in results if s.status is not RegistrySetupStatus.ARCHIVED]
        if visibilities:
            results = [s for s in results if s.visibility in visibilities]
        if query:
            needle = query.lower()
            results = [s for s in results if needle in s.name.lower() or needle in (s.documentation or "").lower()]
        if tags:
            wanted = {t.lower() for t in tags}
            results = [s for s in results if wanted & {t.lower() for t in s.tags}]
        if sort_by is RegistrySortBy.NAME:
            results.sort(key=lambda s: s.name.lower(), reverse=descending)
        return [
            SetupSummary(
                setup_id=s.setup_id,
                name=s.name,
                documentation=s.documentation,
                status=s.status,
                visibility=s.visibility,
                organization_id=s.organization_id,
                module_id=s.module_id,
                module_name=s.module_name,
                module_type=s.module_type,
                setup_version_id=s.setup_version_id,
                setup_version=s.setup_version,
                # No structure: this store holds no authored map, and deriving one from
                # ``config`` would serialize configuration VALUES into a search result —
                # the one thing SetupSummary exists to prevent.
                tags=s.tags,
            )
            for s in results[offset : offset + limit]
        ]
