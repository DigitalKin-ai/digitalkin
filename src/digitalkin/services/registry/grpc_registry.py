"""gRPC Registry client implementation.

This module provides a gRPC-based registry client that communicates with
the Service Provider's Registry service.
"""

import math
from enum import Enum
from typing import Any, ClassVar

import grpc
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.module.v1 import module_enums_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from agentic_mesh_protocol.registry.v1 import (
    registry_dto_pb2,
    registry_messages_pb2,
    registry_service_pb2_grpc,
)
from agentic_mesh_protocol.setup.v1 import setup_enums_pb2
from google.protobuf import json_format, struct_pb2
from google.protobuf.internal.enum_type_wrapper import EnumTypeWrapper
from grpc_health.v1 import health_pb2, health_pb2_grpc

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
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
from digitalkin.models.settings.registry import get_registry_settings
from digitalkin.services.registry.exceptions import (
    RegistryModuleNotFoundError,
    RegistryServiceError,
)
from digitalkin.services.registry.registry_strategy import RegistryStrategy


class GrpcRegistry(RegistryStrategy, GrpcClientWrapper, GrpcErrorHandlerMixin):
    """gRPC-based registry client.

    This client communicates with the Service Provider's Registry service
    to perform module discovery, registration, and status management operations.
    """

    service_name: str = "RegistryService"

    # Setups whose nested-config VALIDATE line was already logged: get_setup runs on every tool resolve.
    _nested_config_logged: ClassVar[set[str]] = set()

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        client_config: ClientConfig,
        config: dict[str, Any] | None = None,
    ) -> None:
        """Initialize the gRPC registry client."""
        RegistryStrategy.__init__(self, mission_id, setup_id, setup_version_id, config)
        self.service_name = "RegistryService"
        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(registry_service_pb2_grpc.RegistryServiceStub)
        logger.debug("Channel client 'Registry' initialized successfully")

    async def close(self) -> None:
        """Release this instance's pooled gRPC channel ref."""
        await self.close_channel()

    async def wait_for_ready(self, deadline: float = 1.0) -> bool:
        """Probe the registry via the standard gRPC Health Check service.

        Args:
            deadline: gRPC deadline of the health check, in seconds (sent to the server).

        Returns:
            True if the server responded SERVING, False otherwise.
        """
        if self._channel is None:
            return False
        health_stub = health_pb2_grpc.HealthStub(self._channel)
        try:
            response = await health_stub.Check(
                health_pb2.HealthCheckRequest(service=""),
                timeout=deadline,
            )
        except grpc.aio.AioRpcError:
            return False
        return response.status == health_pb2.HealthCheckResponse.SERVING

    @staticmethod
    def _proto_to_module_info(
        descriptor: registry_messages_pb2.ModuleDescriptor,
    ) -> ModuleInfo:
        """Convert proto ModuleDescriptor to ModuleInfo.

        Args:
            descriptor: Proto ModuleDescriptor message.

        Returns:
            ModuleInfo with mapped fields.
        """
        type_name = module_enums_pb2.ModuleType.Name(descriptor.type).removeprefix("MODULE_TYPE_")
        return ModuleInfo(
            module_id=descriptor.id,
            module_type=RegistryModuleType[type_name],
            address=descriptor.address,
            port=descriptor.port,
            version=descriptor.version,
            module_name=descriptor.name,
            documentation=descriptor.documentation or None,
            tags=list(descriptor.tags),
        )

    @staticmethod
    def _proto_to_setup_info(descriptor: registry_messages_pb2.SetupDescriptor) -> SetupInfo:
        """Convert proto SetupDescriptor to SetupInfo.

        The descriptor no longer carries a ``module_id``: it is read from the resolved ``module``.
        ``config`` is converted at every level: ``dict()`` only converted the top level and left
        nested lists and objects as ``ListValue`` / ``Struct`` containers.

        Args:
            descriptor: Proto SetupDescriptor message.

        Returns:
            SetupInfo with mapped fields.
        """
        visibility_name = common_enums_pb2.Visibility.Name(descriptor.visibility).removeprefix("VISIBILITY_")
        config = {
            key: GrpcRegistry._plain_value(value, descriptor.id, key) for key, value in descriptor.config.fields.items()
        }
        if descriptor.id not in GrpcRegistry._nested_config_logged and any(
            isinstance(value, dict | list) for value in config.values()
        ):
            GrpcRegistry._nested_config_logged.add(descriptor.id)
            # TODO(validate): REGISTRY-PLAIN-CONFIG a setup's nested config reaches SetupInfo as plain dicts and lists
            logger.info("[VALIDATE REGISTRY-PLAIN-CONFIG] setup %s config converted with nested values", descriptor.id)
        return SetupInfo(
            setup_id=descriptor.id,
            name=descriptor.name,
            documentation=descriptor.documentation or None,
            status=GrpcRegistry._setup_status(descriptor.status, descriptor.id),
            visibility=RegistryVisibility[visibility_name],
            organization_id=descriptor.organization_id or None,
            owner_id=descriptor.owner_id or None,
            card_id=descriptor.card_id or None,
            module_id=descriptor.module.id or None,
            module_name=descriptor.module.name or None,
            module_type=RegistryModuleType[
                module_enums_pb2.ModuleType.Name(descriptor.module.type).removeprefix("MODULE_TYPE_")
            ]
            if descriptor.HasField("module")
            else None,
            setup_version_id=descriptor.setup_version_id or None,
            setup_version=descriptor.setup_version or None,
            tags=list(descriptor.tags),
            config=config or None,
        )

    @staticmethod
    def _setup_status(number: int, setup_id: str) -> RegistrySetupStatus:
        """Read a wire setup status by its name.

        A number this protocol pin has no name for (a newer registry) reads as ``UNSPECIFIED``,
        as ``RegistrySetupStatus`` reads any unrecognised value, instead of failing the read.

        Args:
            number: The wire ``SetupStatus`` number.
            setup_id: Setup the status belongs to, for the log.

        Returns:
            The matching member, or ``UNSPECIFIED``.
        """
        value = setup_enums_pb2.SetupStatus.DESCRIPTOR.values_by_number.get(number)
        if value is None:
            # TODO(validate): REGISTRY-UNKNOWN-SETUP-STATUS an unknown setup status number reads as UNSPECIFIED
            logger.warning(
                "[VALIDATE REGISTRY-UNKNOWN-SETUP-STATUS] setup %s has status number %d, unknown to this protocol "
                "pin: read as UNSPECIFIED",
                setup_id,
                number,
            )
            return RegistrySetupStatus.UNSPECIFIED
        return RegistrySetupStatus(value.name)

    @staticmethod
    def _plain_value(value: struct_pb2.Value, setup_id: str, path: str) -> Any:
        """Convert one ``google.protobuf.Value`` to its plain Python value.

        Numbers are floats, as with ``dict()`` and ``MessageToDict`` (a ``Struct`` has no integers).
        A NaN or infinite number is kept, as ``dict()`` kept it, and logged: JSON has no such value,
        so a later serialization silently rewrites it (``null`` from pydantic) or emits invalid JSON.

        Args:
            value: The protobuf value.
            setup_id: Setup the config belongs to, for the log.
            path: Dotted path of ``value`` in the config, for the log.

        Returns:
            A dict, list, float, string, boolean or None.
        """
        match value.WhichOneof("kind"):
            case "struct_value":
                return {
                    key: GrpcRegistry._plain_value(item, setup_id, f"{path}.{key}")
                    for key, item in value.struct_value.fields.items()
                }
            case "list_value":
                return [
                    GrpcRegistry._plain_value(item, setup_id, f"{path}[{index}]")
                    for index, item in enumerate(value.list_value.values)
                ]
            case "number_value":
                if not math.isfinite(value.number_value):
                    logger.warning(
                        "Setup %s config holds a non-finite number at %s: %s", setup_id, path, value.number_value
                    )
                return value.number_value
            case "string_value":
                return value.string_value
            case "bool_value":
                return value.bool_value
            case _:
                return None

    async def discover_by_id(self, module_id: str) -> ModuleInfo:
        """Get module info by ID.

        Args:
            module_id: The module identifier.

        Returns:
            ModuleInfo with module details.

        Raises:
            RegistryModuleNotFoundError: If the registry answers ``NOT_FOUND``.
            PermissionDeniedError: If the caller is not permitted.
            RegistryServiceError: If gRPC call fails or the registry answers another error.
        """
        logger.debug("Discovering module by ID: %s", module_id)

        try:
            response = await self.exec_grpc_query(
                "GetModule",
                registry_dto_pb2.GetModuleRequest(module_id=module_id),
            )
        except PermissionDeniedError:
            raise
        except ServerError as e:
            # Horizon answers an unknown module with the NOT_FOUND status, not the in-band result.
            if isinstance(e.__cause__, grpc.RpcError) and e.__cause__.code() == grpc.StatusCode.NOT_FOUND:
                # TODO(validate): REGISTRY-NOT-FOUND-STATUS an unknown module (NOT_FOUND status) is module-not-found
                logger.warning(
                    "[VALIDATE REGISTRY-NOT-FOUND-STATUS] Module not found in registry (status): %s", module_id
                )
                raise RegistryModuleNotFoundError(module_id) from e
            msg = f"Failed to discover module '{module_id}': {e}"
            logger.error(msg)
            raise RegistryServiceError(msg) from e

        # Raised before handle_grpc_errors, which re-raises every RegistryServiceError as the base class.
        if response.result.WhichOneof("outcome") == "error" and response.result.error.code == "NOT_FOUND":
            # TODO(validate): REGISTRY-MODULE-NOT-FOUND an unknown module raises RegistryModuleNotFoundError
            logger.warning("[VALIDATE REGISTRY-MODULE-NOT-FOUND] Module not found in registry: %s", module_id)
            raise RegistryModuleNotFoundError(module_id)
        async with self.handle_grpc_errors("GetModule", RegistryServiceError):
            self.raise_on_error(response.result, RegistryServiceError)

            descriptor = response.result.module_descriptor
            logger.debug("Module discovered: module_id=%s at %s:%d", descriptor.id, descriptor.address, descriptor.port)
            return self._proto_to_module_info(descriptor)

    @staticmethod
    def _module_summary_to_module_info(summary: registry_messages_pb2.ModuleSummary) -> ModuleInfo:
        """Convert proto ModuleSummary to ModuleInfo (address/port are never populated).

        Args:
            summary: Proto ModuleSummary message.

        Returns:
            ModuleInfo with mapped fields.
        """
        type_name = module_enums_pb2.ModuleType.Name(summary.type).removeprefix("MODULE_TYPE_")
        status_name = module_enums_pb2.ModuleStatus.Name(summary.status).removeprefix("MODULE_STATUS_")
        return ModuleInfo(
            module_id=summary.id,
            module_type=RegistryModuleType[type_name],
            version=summary.version,
            module_name=summary.name,
            documentation=summary.documentation or None,
            status=RegistryModuleStatus[status_name],
            tags=list(summary.tags),
        )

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
            sort_by: Sort key; UNSPECIFIED lets the registry choose.
            limit: Max results (1-100).
            offset: Pagination offset.
            descending: Sort direction.

        Returns:
            List of matching PUBLIC modules (the registry lists no other) as trimmed ModuleInfo
            (address/port are never populated by search — resolve via discover_by_id when wiring
            communication).

        Raises:
            KeyError: If ``module_type`` names no ``RegistryModuleType`` member.
            ValueError: If ``module_type`` is UNSPECIFIED, refused before any call.
            PermissionDeniedError: If the caller is not permitted.
            RegistryServiceError: If gRPC call fails, or the registry refuses the page (limit outside 1-100,
                negative offset); each attempt is bounded by ``DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S`` (10 s).
        """
        logger.debug("Searching modules: name=%s type=%s", name, module_type)

        # Encoded before the error-handler scope: an enum-drift ValueError must reach
        # the caller as-is (permanent condition), not wrapped as a retryable service error.
        module_types = (
            [self._encode_enum(module_enums_pb2.ModuleType, RegistryModuleType[module_type.upper()])]
            if module_type
            else []
        )

        async with self.handle_grpc_errors("SearchModules", RegistryServiceError):
            try:
                response = await self.exec_grpc_query(
                    "SearchModules",
                    registry_dto_pb2.SearchModulesRequest(
                        query=name or "",
                        module_types=module_types,
                        tags=tags or [],
                        pagination=pagination_pb2.PaginationRequest(
                            order="" if sort_by is RegistrySortBy.UNSPECIFIED else sort_by.value,
                            descending=descending,
                            limit=limit,
                            offset=offset,
                        ),
                    ),
                    timeout=get_registry_settings().search_timeout_s,
                )
            except PermissionDeniedError:
                raise
            except ServerError as e:
                msg = f"Failed to search modules: {e}"
                logger.error("%s (deadline %.1fs)", msg, get_registry_settings().search_timeout_s)
                raise RegistryServiceError(msg) from e

            results = self.successful_results("SearchModules", response.results)
            logger.debug("Search returned %d of %d modules", len(results), response.bulk.pagination.total_count)
            return [self._module_summary_to_module_info(result.module_summary) for result in results]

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
        """Register a module with the registry.

        Note: The module must already exist in the registry database; registration
        updates its address/port/version and declares its type.

        Args:
            module_id: Unique module identifier.
            address: Network address.
            port: Network port.
            version: Module version.
            module_type: Declared module type (tool or archetype/kin).
            documentation: Internal documentation for registry index search.
            schemas: JSON schemas keyed by ``RegisterModuleRequest`` field (``input_schema``, ...).

        Returns:
            ModuleInfo if successful, None if the registry answers with an error (e.g. module not found).

        Raises:
            ValueError: If ``module_type`` has no proto counterpart; the registry refuses UNSPECIFIED.
            json_format.ParseError: If a ``schemas`` key is not a ``RegisterModuleRequest`` field.
            PermissionDeniedError: If the caller is not permitted.
            RegistryServiceError: If gRPC call fails.
        """
        logger.info(
            "Registering module with registry: module_id=%s at %s:%d version=%s type=%s",
            module_id,
            address,
            port,
            version,
            module_type.value,
        )
        # Built before the error-handler scope, like the search filters: enum drift and an
        # unknown schema field are permanent conditions.
        request = registry_dto_pb2.RegisterModuleRequest(
            module_id=module_id,
            address=address,
            port=port,
            version=version,
            type=self._encode_enum(module_enums_pb2.ModuleType, module_type),
            documentation=documentation,
        )
        if schemas:
            json_format.ParseDict(schemas, request)

        async with self.handle_grpc_errors("RegisterModule", RegistryServiceError):
            try:
                response = await self.exec_grpc_query("RegisterModule", request)
            except PermissionDeniedError:
                raise
            except ServerError as e:
                msg = f"Failed to register module '{module_id}': {e}"
                logger.error(msg)
                raise RegistryServiceError(msg) from e

            if response.result.WhichOneof("outcome") == "error":
                logger.warning(
                    "Registry refused module registration: module_id=%s %s %s",
                    module_id,
                    response.result.error.code,
                    response.result.error.message,
                )
                return None

            descriptor = response.result.module_descriptor
            logger.info(
                "Module registered successfully: module_id=%s at %s:%d",
                descriptor.id,
                descriptor.address,
                descriptor.port,
            )
            return self._proto_to_module_info(descriptor)

    async def heartbeat(self, module_id: str) -> RegistryModuleStatus:
        """Send heartbeat to keep module active.

        Args:
            module_id: The module identifier.

        Returns:
            Current module status after heartbeat.

        Raises:
            RegistryModuleNotFoundError: If the registry answers the ``NOT_FOUND`` status.
            PermissionDeniedError: If the caller is not permitted.
            RegistryServiceError: If gRPC call fails.
        """
        logger.debug("Sending heartbeat: %s", module_id)

        # The call runs before handle_grpc_errors, which re-raises every RegistryServiceError as the base class.
        try:
            response = await self.exec_grpc_query(
                "Heartbeat",
                registry_dto_pb2.HeartbeatRequest(module_id=module_id),
            )
        except PermissionDeniedError:
            raise
        except ServerError as e:
            # HeartbeatResponse has no outcome: the registry answers an unknown module with the NOT_FOUND status.
            if isinstance(e.__cause__, grpc.RpcError) and e.__cause__.code() == grpc.StatusCode.NOT_FOUND:
                # TODO(validate): REGISTRY-HEARTBEAT-NOT-FOUND an unknown module's heartbeat is module-not-found
                logger.warning(
                    "[VALIDATE REGISTRY-HEARTBEAT-NOT-FOUND] Heartbeat for a module not in registry: %s", module_id
                )
                raise RegistryModuleNotFoundError(module_id) from e
            msg = f"Failed to send heartbeat for '{module_id}': {e}"
            logger.error(msg)
            raise RegistryServiceError(msg) from e

        async with self.handle_grpc_errors("Heartbeat", RegistryServiceError):
            status_name = module_enums_pb2.ModuleStatus.Name(response.status).removeprefix("MODULE_STATUS_")
            logger.debug("Heartbeat response: module_id=%s status=%s", module_id, status_name)
            return RegistryModuleStatus[status_name]

    async def get_setup(self, setup_id: str) -> SetupInfo | None:
        """Get setup info.

        Args:
            setup_id: The setup identifier.

        Returns:
            SetupInfo if successful, None if the registry answers ``NOT_FOUND``, as a status or in-band.

        Raises:
            PermissionDeniedError: If the caller is not permitted.
            RegistryServiceError: If gRPC call fails or the registry answers another error.
        """
        logger.debug("Getting setup", extra={"setup_id": setup_id})
        async with self.handle_grpc_errors("GetSetup", RegistryServiceError):
            try:
                response = await self.exec_grpc_query(
                    "GetSetup",
                    registry_dto_pb2.GetSetupRequest(setup_id=setup_id),
                )
            except PermissionDeniedError:
                raise
            except ServerError as e:
                # Horizon answers an unknown or archived setup with the NOT_FOUND status, not the in-band result.
                if isinstance(e.__cause__, grpc.RpcError) and e.__cause__.code() == grpc.StatusCode.NOT_FOUND:
                    # TODO(validate): REGISTRY-NOT-FOUND-STATUS an unknown setup (NOT_FOUND status) reads as None
                    logger.info(
                        "[VALIDATE REGISTRY-NOT-FOUND-STATUS] Setup not found in registry (status): %s", setup_id
                    )
                    return None
                msg = f"Failed to get setup '{setup_id}': {e}"
                logger.error(msg)
                raise RegistryServiceError(msg) from e
            if response.result.WhichOneof("outcome") == "error" and response.result.error.code == "NOT_FOUND":
                return None
            self.raise_on_error(response.result, RegistryServiceError)
            return self._proto_to_setup_info(response.result.setup_descriptor)

    @staticmethod
    def _encode_enum(proto_enum: EnumTypeWrapper, member: Enum) -> str:
        """Encode a Python registry enum to its proto name, validated against the proto.

        Proto members carry no prefix except the zero value (``<ENUM>_UNSPECIFIED``), which
        the registry refuses on every field encoded here: ``UNSPECIFIED`` fails closed too.

        Args:
            proto_enum: The proto ``EnumTypeWrapper`` (e.g. ``setup_enums_pb2.SetupStatus``).
            member: The Python enum member to encode.

        Returns:
            The validated proto enum name.

        Raises:
            ValueError: If ``member`` has no matching proto member (Python/proto drift, or UNSPECIFIED).
        """
        try:
            proto_enum.Value(member.name)
        except ValueError:
            logger.error("no proto member %s — refused before reaching the registry", member.name)
            raise
        return member.name

    @staticmethod
    def _summary_to_setup_summary(summary: registry_messages_pb2.SetupSummary) -> SetupSummary:
        """Convert proto SetupSummary to the search-safe SetupSummary (never carries config).

        Args:
            summary: Proto SetupSummary message.

        Returns:
            SetupSummary with mapped fields.
        """
        visibility_name = common_enums_pb2.Visibility.Name(summary.visibility).removeprefix("VISIBILITY_")
        type_name = module_enums_pb2.ModuleType.Name(summary.module_type).removeprefix("MODULE_TYPE_")
        return SetupSummary(
            setup_id=summary.id,
            name=summary.name,
            documentation=summary.documentation or None,
            status=GrpcRegistry._setup_status(summary.status, summary.id),
            visibility=RegistryVisibility[visibility_name],
            organization_id=summary.organization_id or None,
            module_id=summary.module_id or None,
            module_name=summary.module_name or None,
            module_type=RegistryModuleType[type_name],
            setup_version_id=summary.setup_version_id or None,
            setup_version=summary.setup_version or None,
            structure={key: str(value) for key, value in summary.structure.items()},
            tags=list(summary.tags),
        )

    async def search_setups(  # Filter surface mirrors SearchSetupsRequest 1:1 # ruff: ignore[too-many-arguments]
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
            statuses: Filter by setup status. None = every status but ARCHIVED, which the registry
                leaves out; agent-facing callers should pass READY/CONFIGURATION_SUCCEEDED for invocable setups.
            visibilities: Filter by visibility.
            tags: Match setups carrying at least one of these tags (case-insensitive).
            sort_by: Sort key; UNSPECIFIED lets the registry choose.
            limit: Max results (1-100).
            offset: Pagination offset.
            descending: Sort direction.

        Returns:
            Matching setups as ``SetupSummary`` (no ``config`` field by construction).

        Raises:
            ValueError: If a type, status or visibility filter holds UNSPECIFIED, refused before any call.
            PermissionDeniedError: If the caller is not permitted.
            RegistryServiceError: If gRPC call fails, or the registry refuses the page (limit outside 1-100,
                negative offset); each attempt is bounded by ``DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S`` (10 s).
        """
        logger.debug("Searching setups: query=%s limit=%d offset=%d", query, limit, offset)

        # Encoded before the error-handler scope: an enum-drift ValueError must reach
        # the caller as-is (permanent condition), not wrapped as a retryable service error.
        encoded_types = [self._encode_enum(module_enums_pb2.ModuleType, t) for t in module_types or []]
        encoded_statuses = [self._encode_enum(setup_enums_pb2.SetupStatus, s) for s in statuses or []]
        encoded_visibilities = [self._encode_enum(common_enums_pb2.Visibility, v) for v in visibilities or []]

        async with self.handle_grpc_errors("SearchSetups", RegistryServiceError):
            try:
                response = await self.exec_grpc_query(
                    "SearchSetups",
                    registry_dto_pb2.SearchSetupsRequest(
                        query=query or "",
                        setup_ids=setup_ids or [],
                        module_ids=module_ids or [],
                        module_types=encoded_types,
                        statuses=encoded_statuses,
                        visibilities=encoded_visibilities,
                        tags=tags or [],
                        pagination=pagination_pb2.PaginationRequest(
                            order="" if sort_by is RegistrySortBy.UNSPECIFIED else sort_by.value,
                            descending=descending,
                            limit=limit,
                            offset=offset,
                        ),
                    ),
                    timeout=get_registry_settings().search_timeout_s,
                )
            except PermissionDeniedError:
                raise
            except ServerError as e:
                msg = f"Failed to search setups: {e}"
                logger.error("%s (deadline %.1fs)", msg, get_registry_settings().search_timeout_s)
                raise RegistryServiceError(msg) from e

            return [
                self._summary_to_setup_summary(result.setup_summary)
                for result in self.successful_results("SearchSetups", response.results)
            ]

    async def deregister(  # ruff: ignore[no-self-use]
        self, module_id: str
    ) -> bool:  # Protocol uses heartbeat expiration; self available for future override
        """Deregister a module from the registry.

        Note: The registry protocol uses heartbeat expiration for deregistration.
        When a module stops sending heartbeats, it becomes inactive. This method
        logs the deregistration intent for observability.

        Args:
            module_id: The module identifier to deregister.

        Returns:
            True always (heartbeat expiration handles actual deregistration).
        """
        logger.info(
            "Module deregistration initiated for module_id=%s (will become inactive via heartbeat expiration)",
            module_id,
        )
        return True
