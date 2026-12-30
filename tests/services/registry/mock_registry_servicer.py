"""In-memory double of the registry backend: RegistryService (not a test module).

Written from the protocol alone — the ``buf.validate`` rules of each request and response and the
``RegistryResult`` outcome (a descriptor, a summary or an ``OperationError``) — and importing
nothing from the SDK. A request the SDK builds wrongly is refused here the way the server-side
validation interceptor refuses it, with ``INVALID_ARGUMENT``, and every answer is checked against
the response rules a real registry obeys, so a test never feeds the client a descriptor no backend
could send.

The module catalog is provisioned out of band: ``seed_module`` stands for the row the platform
created before the module ever dials in. ``RegisterModule`` only updates such a row. As Horizon
(services-provider ``registry/index.ts``, ``module.repository.ts``, ``setup-provider.queries.ts``):
registration and heartbeat leave the status alone, the module catalog offers PUBLIC modules only,
a setup search without statuses leaves ARCHIVED out, and an archived setup reads as NOT_FOUND.
"""

from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING, Any

import grpc
import protovalidate
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.registry.v1 import registry_dto_pb2, registry_messages_pb2, registry_service_pb2_grpc
from agentic_mesh_protocol.setup.v1 import setup_enums_pb2

if TYPE_CHECKING:
    from collections.abc import Callable

    from google.protobuf.message import Message


class MockRegistryServicer(registry_service_pb2_grpc.RegistryServiceServicer):
    """The registry over one catalog of modules and setups, in insertion order."""

    def __init__(self) -> None:
        super().__init__()
        self.modules: dict[str, registry_messages_pb2.ModuleDescriptor] = {}
        self.setups: dict[str, registry_messages_pb2.SetupDescriptor] = {}
        # The authored {key path: description} map of each setup: served by search, never by GetSetup.
        self.structures: dict[str, dict[str, str]] = {}
        # (created, updated) of each setup: a SetupDescriptor carries no timestamp to order by.
        self.stamps: dict[str, tuple[dt.datetime, dt.datetime]] = {}
        self._clock = 0

    def _now(self) -> dt.datetime:
        self._clock += 1
        return dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(minutes=self._clock)

    def seed_module(self, module_id: str, **fields: Any) -> registry_messages_pb2.ModuleDescriptor:
        """Provision a catalog row; ``fields`` override the complete default descriptor."""
        now = self._now()
        described: dict[str, Any] = {
            "id": module_id,
            "name": module_id.removeprefix("modules:"),
            "type": "TOOL_MODULE",
            "version": "0.0.1",
            "address": "seeded.internal",
            "port": 50051,
            "status": "READY",
            "visibility": "PUBLIC",
            "organization_id": "organizations:ctx",
            "owner_id": "users:ctx",
            "input_schema": {},
            "output_schema": {},
            "setup_schema": {},
            "secret_schema": {},
            "cost_schema": {},
            "created_at": now,
            "updated_at": now,
        }
        self.modules[module_id] = registry_messages_pb2.ModuleDescriptor(**{**described, **fields})
        return self.modules[module_id]

    def seed_setup(
        self, setup_id: str, module_id: str, structure: dict[str, str] | None = None, **fields: Any
    ) -> registry_messages_pb2.SetupDescriptor:
        """Store a setup backed by the seeded module ``module_id`` (the protocol requires one)."""
        described: dict[str, Any] = {
            "id": setup_id,
            "name": setup_id.removeprefix("setups:"),
            "status": "READY",
            "visibility": "PRIVATE",
            "organization_id": "organizations:ctx",
            "owner_id": "users:ctx",
            "setup_version_id": f"setup_versions:of-{setup_id.removeprefix('setups:')}",
            "setup_version": "1.0.0",
            "config": {},
        }
        setup = registry_messages_pb2.SetupDescriptor(**{**described, **fields})
        setup.module.CopyFrom(self.modules[module_id])
        self.setups[setup_id] = setup
        self.structures[setup_id] = structure or {}
        self.stamps[setup_id] = (self._now(), self._now())
        return setup

    def touch_setup(self, setup_id: str) -> None:
        """Mark a setup as just updated, moving it last in ``updated_at`` order."""
        self.stamps[setup_id] = (self.stamps[setup_id][0], self._now())

    @staticmethod
    def _refused(request: Message, context: grpc.ServicerContext) -> bool:
        """Answer ``INVALID_ARGUMENT`` to a request breaking its ``buf.validate`` rules."""
        try:
            protovalidate.validate(request)
        except protovalidate.ValidationError as error:
            broken = "; ".join(
                ".".join(
                    element.field_name for element in (violation.proto.field.elements if violation.proto.field else ())
                )
                + f" [{violation.proto.rule_id}]"
                for violation in error.violations
            )
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details(f"invalid {request.DESCRIPTOR.name}: {broken}")
            return True
        return False

    @staticmethod
    def _conforming(response: Any) -> Any:
        """Check the double's own answer against the response rules a real registry obeys."""
        protovalidate.validate(response)
        return response

    @staticmethod
    def _not_found(identifier: str) -> registry_messages_pb2.RegistryResult:
        return registry_messages_pb2.RegistryResult(
            identifier=identifier,
            error=bulk_pb2.OperationError(code="NOT_FOUND", message=f"{identifier} does not exist"),
        )

    @staticmethod
    def _window(
        matching: list[Any], pagination: pagination_pb2.PaginationRequest, keys: dict[str, Callable[[Any], Any]]
    ) -> list[Any]:
        """Order then cut one page; an empty order keeps the catalog order."""
        if pagination.order:
            matching = sorted(matching, key=keys[pagination.order], reverse=pagination.descending)
        return matching[pagination.offset : pagination.offset + (pagination.limit or 20)]

    def RegisterModule(
        self, request: registry_dto_pb2.RegisterModuleRequest, context: grpc.ServicerContext
    ) -> registry_dto_pb2.RegisterModuleResponse:
        if self._refused(request, context):
            return registry_dto_pb2.RegisterModuleResponse()
        module = self.modules.get(request.module_id)
        if module is None:
            return self._conforming(registry_dto_pb2.RegisterModuleResponse(result=self._not_found(request.module_id)))
        # The registry's UPDATE moves the endpoint and the version; the row keeps its type.
        module.address, module.port, module.version = request.address, request.port, request.version
        if request.documentation:
            module.documentation = request.documentation
        module.input_schema.CopyFrom(request.input_schema)
        module.output_schema.CopyFrom(request.output_schema)
        module.setup_schema.CopyFrom(request.setup_schema)
        module.secret_schema.CopyFrom(request.secret_schema)
        module.cost_schema.CopyFrom(request.cost_schema)
        module.updated_at.FromDatetime(self._now())
        return self._conforming(
            registry_dto_pb2.RegisterModuleResponse(
                result=registry_messages_pb2.RegistryResult(identifier=module.id, module_descriptor=module)
            )
        )

    def Heartbeat(
        self, request: registry_dto_pb2.HeartbeatRequest, context: grpc.ServicerContext
    ) -> registry_dto_pb2.HeartbeatResponse:
        if self._refused(request, context):
            return registry_dto_pb2.HeartbeatResponse()
        module = self.modules.get(request.module_id)
        if module is None:
            # HeartbeatResponse holds a status and no outcome: only the gRPC status can say so.
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details(f"{request.module_id} does not exist")
            return registry_dto_pb2.HeartbeatResponse()
        # Horizon stamps lastHeartbeatAt and answers the stored status, whatever it is.
        module.updated_at.FromDatetime(self._now())
        return self._conforming(registry_dto_pb2.HeartbeatResponse(status=module.status))

    def GetModule(
        self, request: registry_dto_pb2.GetModuleRequest, context: grpc.ServicerContext
    ) -> registry_dto_pb2.GetModuleResponse:
        if self._refused(request, context):
            return registry_dto_pb2.GetModuleResponse()
        module = self.modules.get(request.module_id)
        if module is None:
            # As Horizon (services-provider registry/index.ts getModule): the NOT_FOUND status, not an in-band result.
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details("Module not found")
            return registry_dto_pb2.GetModuleResponse()
        return self._conforming(
            registry_dto_pb2.GetModuleResponse(
                result=registry_messages_pb2.RegistryResult(identifier=module.id, module_descriptor=module)
            )
        )

    def GetSetup(
        self, request: registry_dto_pb2.GetSetupRequest, context: grpc.ServicerContext
    ) -> registry_dto_pb2.GetSetupResponse:
        if self._refused(request, context):
            return registry_dto_pb2.GetSetupResponse()
        setup = self.setups.get(request.setup_id)
        if setup is None or setup.status == setup_enums_pb2.SetupStatus.ARCHIVED:
            # As Horizon (services-provider registry/index.ts getSetup): the NOT_FOUND status, not an in-band result,
            # for a missing setup and for an archived one.
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details("Setup not found")
            return registry_dto_pb2.GetSetupResponse()
        return self._conforming(
            registry_dto_pb2.GetSetupResponse(
                result=registry_messages_pb2.RegistryResult(identifier=setup.id, setup_descriptor=setup)
            )
        )

    def SearchModules(
        self, request: registry_dto_pb2.SearchModulesRequest, context: grpc.ServicerContext
    ) -> registry_dto_pb2.SearchModulesResponse:
        if self._refused(request, context):
            return registry_dto_pb2.SearchModulesResponse()
        needle = request.query.lower()
        wanted = {tag.lower() for tag in request.tags}
        matching = [
            module
            for module in self.modules.values()
            if (not needle or needle in module.name.lower() or needle in module.documentation.lower())
            and (not request.module_ids or module.id in request.module_ids)
            and (not request.module_types or module.type in request.module_types)
            and (not request.statuses or module.status in request.statuses)
            # The catalog only ever exposes PUBLIC modules; the visibilities filter can only narrow it.
            and module.visibility == common_enums_pb2.Visibility.PUBLIC
            and (not request.visibilities or module.visibility in request.visibilities)
            and (not wanted or wanted & {tag.lower() for tag in module.tags})
        ]
        window = self._window(
            matching,
            request.pagination,
            {
                "name": lambda module: module.name.lower(),
                "created_at": lambda module: module.created_at.ToNanoseconds(),
                "updated_at": lambda module: module.updated_at.ToNanoseconds(),
            },
        )
        return self._conforming(
            registry_dto_pb2.SearchModulesResponse(
                results=[
                    registry_messages_pb2.RegistryResult(
                        identifier=module.id,
                        # The trimmed catalog view: no address, no port, no schemas.
                        module_summary=registry_messages_pb2.ModuleSummary(
                            id=module.id,
                            name=module.name,
                            type=module.type,
                            version=module.version,
                            status=module.status,
                            visibility=module.visibility,
                            organization_id=module.organization_id,
                            documentation=module.documentation,
                            tags=module.tags,
                        ),
                    )
                    for module in window
                ],
                bulk=bulk_pb2.BulkResponse(
                    total_processed=len(window),
                    pagination=pagination_pb2.PaginationResponse(total_count=len(matching)),
                ),
            )
        )

    def SearchSetups(
        self, request: registry_dto_pb2.SearchSetupsRequest, context: grpc.ServicerContext
    ) -> registry_dto_pb2.SearchSetupsResponse:
        if self._refused(request, context):
            return registry_dto_pb2.SearchSetupsResponse()
        needle = request.query.lower()
        wanted = {tag.lower() for tag in request.tags}
        matching = [
            setup
            for setup in self.setups.values()
            if (not needle or needle in setup.name.lower() or needle in setup.documentation.lower())
            and (not request.setup_ids or setup.id in request.setup_ids)
            and (not request.module_ids or setup.module.id in request.module_ids)
            and (not request.module_types or setup.module.type in request.module_types)
            and (
                setup.status in request.statuses
                if request.statuses
                else setup.status != setup_enums_pb2.SetupStatus.ARCHIVED
            )
            and (not request.visibilities or setup.visibility in request.visibilities)
            and (not wanted or wanted & {tag.lower() for tag in setup.tags})
        ]
        window = self._window(
            matching,
            request.pagination,
            {
                "name": lambda setup: setup.name.lower(),
                "created_at": lambda setup: self.stamps[setup.id][0],
                "updated_at": lambda setup: self.stamps[setup.id][1],
            },
        )
        return self._conforming(
            registry_dto_pb2.SearchSetupsResponse(
                results=[
                    registry_messages_pb2.RegistryResult(
                        identifier=setup.id,
                        # The search-safe view: the authored map, never the config.
                        setup_summary=registry_messages_pb2.SetupSummary(
                            id=setup.id,
                            name=setup.name,
                            documentation=setup.documentation,
                            status=setup.status,
                            visibility=setup.visibility,
                            organization_id=setup.organization_id,
                            module_id=setup.module.id,
                            module_name=setup.module.name,
                            module_type=setup.module.type,
                            setup_version_id=setup.setup_version_id,
                            setup_version=setup.setup_version,
                            structure=self.structures[setup.id],
                            tags=setup.tags,
                        ),
                    )
                    for setup in window
                ],
                bulk=bulk_pb2.BulkResponse(
                    total_processed=len(window),
                    pagination=pagination_pb2.PaginationResponse(total_count=len(matching)),
                ),
            )
        )
