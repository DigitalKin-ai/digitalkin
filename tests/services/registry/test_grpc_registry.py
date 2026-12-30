"""GrpcRegistry against the RegistryService protocol, over a real channel.

The client is the production one (SDK channel, interceptors, retry loop); the registry is the
double of ``mock_registry_servicer``, which checks every request against its ``buf.validate`` rules
and every answer against the response rules. A test reads the request that crossed the wire and
the catalog row the call left behind, and scripts the peer for an answer the double never builds.
"""

from __future__ import annotations

import logging
import math
import time
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from agentic_mesh_protocol.module.v1 import module_enums_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.registry.v1 import registry_dto_pb2, registry_messages_pb2
from agentic_mesh_protocol.setup.v1 import setup_enums_pb2
from google.protobuf import json_format, struct_pb2
from grpc_health.v1 import health, health_pb2, health_pb2_grpc
from hypothesis import given, settings
from hypothesis import strategies as st
from tests.services.registry.backend_peer import BackendPeer
from tests.services.registry.registry_wire import RegistryWire

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.models.services.registry import (
    RegistryModuleStatus,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistrySortBy,
    RegistryVisibility,
    SetupSummary,
)
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError, RegistryServiceError
from digitalkin.services.registry.grpc_registry import GrpcRegistry

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(20)]


@pytest.fixture
def catalog(registry_wire: RegistryWire) -> RegistryWire:
    """Three modules of three types and two setups; no two rows share a type, status or visibility."""
    backend = registry_wire.backend
    backend.seed_module(
        "modules:search",
        name="Web Search",
        type="TOOL_MODULE",
        version="1.4.0",
        documentation="finds pages on the web",
        tags=["Search", "web"],
        address="10.0.0.5",
        port=50061,
        status="ACTIVE",
        visibility="PUBLIC",
    )
    backend.seed_module("modules:planner", name="planner", type="ARCHETYPE", version="2.0.0", tags=["chat"])
    backend.seed_module(
        "modules:voice", name="Brand Voice", type="SERVICE", version="0.3.0", status="ARCHIVED", visibility="INTERNAL"
    )
    backend.seed_setup(
        "setups:search-default",
        "modules:search",
        name="search default",
        status="NEEDS_CONFIGURATION",
        visibility="PUBLIC",
    )
    backend.seed_setup(
        "setups:voice-fr",
        "modules:voice",
        {"tone": "how the brand sounds", "limits.max": "hard cap, in tokens"},
        name="Voice FR",
        documentation="french brand voice",
        status="CONFIGURATION_SUCCEEDED",
        visibility="INTERNAL",
        card_id="cards:7",
        setup_version_id="setup_versions:voice-fr-3",
        setup_version="3.1.0",
        tags=["brand", "FR"],
        config={
            "api_key": "sk-live-secret",
            "tone": "warm",
            "limits": {"max": 8000, "ratio": 0.25},
            "tools": [{"name": "a", "on": True}, None, "bare", 3],
            "empty": {},
        },
    )
    return registry_wire


@pytest.mark.contract
class TestRequestsOnTheWire:
    """Each method sends one request, holding exactly its arguments."""

    @pytest.mark.parametrize(
        ("call", "rpc", "expected"),
        [
            pytest.param(
                lambda client: client.discover_by_id("modules:search"),
                "GetModule",
                registry_dto_pb2.GetModuleRequest(module_id="modules:search"),
                id="discover",
            ),
            pytest.param(
                lambda client: client.heartbeat("modules:search"),
                "Heartbeat",
                registry_dto_pb2.HeartbeatRequest(module_id="modules:search"),
                id="heartbeat",
            ),
            pytest.param(
                lambda client: client.get_setup("setups:voice-fr"),
                "GetSetup",
                registry_dto_pb2.GetSetupRequest(setup_id="setups:voice-fr"),
                id="get-setup",
            ),
            pytest.param(
                lambda client: client.get_service_setup("setups:voice-fr"),
                "GetSetup",
                registry_dto_pb2.GetSetupRequest(setup_id="setups:voice-fr"),
                id="get-service-setup",
            ),
            pytest.param(
                # No filter and no order: the registry picks its own default ordering.
                lambda client: client.search(),
                "SearchModules",
                registry_dto_pb2.SearchModulesRequest(pagination=pagination_pb2.PaginationRequest(limit=20, offset=0)),
                id="search-defaults",
            ),
            pytest.param(
                lambda client: client.search(name="", module_type="", tags=[]),
                "SearchModules",
                registry_dto_pb2.SearchModulesRequest(pagination=pagination_pb2.PaginationRequest(limit=20, offset=0)),
                id="search-empty-filters-stay-unset",
            ),
            pytest.param(
                lambda client: client.search(
                    name="web",
                    module_type="Tool_Module",
                    tags=["Search", "rag"],
                    sort_by=RegistrySortBy.UPDATED_AT,
                    limit=7,
                    offset=3,
                    descending=True,
                ),
                "SearchModules",
                registry_dto_pb2.SearchModulesRequest(
                    query="web",
                    module_types=["TOOL_MODULE"],
                    tags=["Search", "rag"],
                    pagination=pagination_pb2.PaginationRequest(order="updated_at", descending=True, limit=7, offset=3),
                ),
                id="search-every-argument",
            ),
            pytest.param(
                lambda client: client.search_tools(
                    name="web", tags=["rag"], sort_by=RegistrySortBy.NAME, limit=5, offset=2, descending=True
                ),
                "SearchModules",
                registry_dto_pb2.SearchModulesRequest(
                    query="web",
                    module_types=["TOOL_MODULE"],
                    tags=["rag"],
                    pagination=pagination_pb2.PaginationRequest(order="name", descending=True, limit=5, offset=2),
                ),
                id="tools-view",
            ),
            pytest.param(
                lambda client: client.search_kins(
                    name="plan", tags=["chat"], sort_by=RegistrySortBy.CREATED_AT, limit=4, offset=1
                ),
                "SearchModules",
                registry_dto_pb2.SearchModulesRequest(
                    query="plan",
                    module_types=["ARCHETYPE"],
                    tags=["chat"],
                    pagination=pagination_pb2.PaginationRequest(order="created_at", limit=4, offset=1),
                ),
                id="kins-view",
            ),
            pytest.param(
                lambda client: client.search_services(
                    name="voice", tags=["brand"], sort_by=RegistrySortBy.NAME, limit=3, offset=6, descending=True
                ),
                "SearchModules",
                registry_dto_pb2.SearchModulesRequest(
                    query="voice",
                    module_types=["SERVICE"],
                    tags=["brand"],
                    pagination=pagination_pb2.PaginationRequest(order="name", descending=True, limit=3, offset=6),
                ),
                id="services-view",
            ),
            pytest.param(
                lambda client: client.search_setups(),
                "SearchSetups",
                registry_dto_pb2.SearchSetupsRequest(pagination=pagination_pb2.PaginationRequest(limit=20, offset=0)),
                id="search-setups-defaults",
            ),
            pytest.param(
                # Every enum filter travels by proto name, in the order given.
                lambda client: client.search_setups(
                    query="voice",
                    setup_ids=["setups:voice-fr", "setups:search-default"],
                    module_ids=["modules:voice"],
                    module_types=[RegistryModuleType.SERVICE, RegistryModuleType.ARCHETYPE],
                    statuses=[RegistrySetupStatus.CONFIGURATION_SUCCEEDED, RegistrySetupStatus.READY],
                    visibilities=[RegistryVisibility.INTERNAL, RegistryVisibility.PUBLIC],
                    tags=["FR"],
                    sort_by=RegistrySortBy.CREATED_AT,
                    limit=9,
                    offset=4,
                    descending=True,
                ),
                "SearchSetups",
                registry_dto_pb2.SearchSetupsRequest(
                    query="voice",
                    setup_ids=["setups:voice-fr", "setups:search-default"],
                    module_ids=["modules:voice"],
                    module_types=["SERVICE", "ARCHETYPE"],
                    statuses=["CONFIGURATION_SUCCEEDED", "READY"],
                    visibilities=["INTERNAL", "PUBLIC"],
                    tags=["FR"],
                    pagination=pagination_pb2.PaginationRequest(order="created_at", descending=True, limit=9, offset=4),
                ),
                id="search-setups-every-argument",
            ),
            pytest.param(
                lambda client: client.register(
                    "modules:planner",
                    "10.1.2.3",
                    50999,
                    "2.1.0",
                    RegistryModuleType.ARCHETYPE,
                    "plans the work",
                    RegistryWire.SCHEMAS,
                ),
                "RegisterModule",
                registry_dto_pb2.RegisterModuleRequest(
                    module_id="modules:planner",
                    address="10.1.2.3",
                    port=50999,
                    version="2.1.0",
                    type="ARCHETYPE",
                    documentation="plans the work",
                    **RegistryWire.SCHEMAS,
                ),
                id="register",
            ),
        ],
    )
    async def test_one_request_holding_exactly_the_arguments(
        self, catalog: RegistryWire, call: Callable[..., Any], rpc: str, expected: Any
    ) -> None:
        """Message equality covers every field: a swapped schema or a dropped argument fails here.

        The double validates each request as the server interceptor does: a request breaking a
        ``buf.validate`` rule would come back ``INVALID_ARGUMENT`` and fail the call.
        """
        await call(catalog.client)

        assert catalog.peer.calls == [(rpc, expected)]

    async def test_deregister_sends_nothing_and_leaves_the_module_in_the_catalog(self, catalog: RegistryWire) -> None:
        """The protocol has no deregistration: a module goes inactive by no longer sending heartbeats."""
        assert await catalog.client.deregister("modules:search") is True
        assert await catalog.client.deregister("modules:never-existed") is True

        assert catalog.peer.calls == []
        assert (await catalog.client.discover_by_id("modules:search")).address == "10.0.0.5"


@pytest.mark.wire
class TestAnswersFromTheRegistry:
    """What the registry answers becomes SDK models."""

    async def test_a_discovered_module_carries_its_address_and_catalog_fields(self, catalog: RegistryWire) -> None:
        discovered = await catalog.client.discover_by_id("modules:search")

        assert discovered.model_dump(exclude={"status"}) == {
            "module_id": "modules:search",
            "module_type": RegistryModuleType.TOOL_MODULE,
            "address": "10.0.0.5",
            "port": 50061,
            "version": "1.4.0",
            "module_name": "Web Search",
            "documentation": "finds pages on the web",
            "tags": ["Search", "web"],
        }

    async def test_an_empty_module_documentation_is_none_on_every_read(self, catalog: RegistryWire) -> None:
        """Discovery and registration read "no documentation" as search does: ``None``, never ``""``.

        The decoy carries a documentation, so a reader that always answers ``None`` fails too.
        """
        discovered = await catalog.client.discover_by_id("modules:planner")
        registered = await catalog.client.register(
            "modules:planner", "10.1.2.3", 50999, "2.1.0", RegistryModuleType.ARCHETYPE, "", RegistryWire.SCHEMAS
        )
        found = {module.module_id: module.documentation for module in await catalog.client.search()}

        assert registered is not None
        assert (discovered.documentation, registered.documentation, found["modules:planner"]) == (None, None, None)
        decoy = await catalog.client.discover_by_id("modules:search")
        assert (decoy.documentation, found["modules:search"]) == ("finds pages on the web", "finds pages on the web")

    async def test_a_search_returns_trimmed_modules_in_registry_order(self, catalog: RegistryWire) -> None:
        """Address and port are never populated by search; an empty documentation reads as None.

        The INTERNAL ``modules:voice`` is not listed: Horizon's catalog only ever exposes PUBLIC modules.
        """
        found = await catalog.client.search(sort_by=RegistrySortBy.NAME, descending=True)

        assert [module.model_dump() for module in found] == [
            {
                "module_id": "modules:search",
                "module_type": RegistryModuleType.TOOL_MODULE,
                "address": "",
                "port": 0,
                "version": "1.4.0",
                "module_name": "Web Search",
                "documentation": "finds pages on the web",
                "status": RegistryModuleStatus.ACTIVE,
                "tags": ["Search", "web"],
            },
            {
                "module_id": "modules:planner",
                "module_type": RegistryModuleType.ARCHETYPE,
                "address": "",
                "port": 0,
                "version": "2.0.0",
                "module_name": "planner",
                "documentation": None,
                "status": RegistryModuleStatus.READY,
                "tags": ["chat"],
            },
        ]

    async def test_a_setup_is_read_whole_with_its_backing_module_and_plain_config(self, catalog: RegistryWire) -> None:
        """``config`` is plain at every depth (no Struct or ListValue left inside), numbers as floats."""
        setup = await catalog.client.get_setup("setups:voice-fr")

        assert setup is not None
        assert setup.model_dump() == {
            "setup_id": "setups:voice-fr",
            "name": "Voice FR",
            "documentation": "french brand voice",
            "status": RegistrySetupStatus.CONFIGURATION_SUCCEEDED,
            "visibility": RegistryVisibility.INTERNAL,
            "organization_id": "organizations:ctx",
            "owner_id": "users:ctx",
            "card_id": "cards:7",
            "module_id": "modules:voice",
            "module_name": "Brand Voice",
            "module_type": RegistryModuleType.SERVICE,
            "setup_version_id": "setup_versions:voice-fr-3",
            "setup_version": "3.1.0",
            "tags": ["brand", "FR"],
            "config": {
                "api_key": "sk-live-secret",
                "tone": "warm",
                "limits": {"max": 8000.0, "ratio": 0.25},
                "tools": [{"name": "a", "on": True}, None, "bare", 3.0],
                "empty": {},
            },
        }
        assert type(setup.config["limits"]) is dict
        assert type(setup.config["tools"]) is list
        assert type(setup.config["tools"][0]) is dict

    async def test_a_setup_with_unset_optionals_reads_them_as_none(self, catalog: RegistryWire) -> None:
        setup = await catalog.client.get_setup("setups:search-default")

        assert setup is not None
        assert (setup.documentation, setup.card_id, setup.config, setup.tags) == (None, None, None, [])
        assert (setup.status, setup.visibility, setup.module_type) == (
            RegistrySetupStatus.NEEDS_CONFIGURATION,
            RegistryVisibility.PUBLIC,
            RegistryModuleType.TOOL_MODULE,
        )

    async def test_a_setup_answered_without_a_module_has_no_module_fields(self, registry_wire: RegistryWire) -> None:
        """An older registry may omit the backing module: the read still succeeds."""
        registry_wire.peer.answer(
            "GetSetup",
            registry_dto_pb2.GetSetupResponse(
                result=registry_messages_pb2.RegistryResult(
                    identifier="setups:orphan",
                    setup_descriptor=registry_messages_pb2.SetupDescriptor(
                        id="setups:orphan", name="orphan", status="READY", config={"k": "v"}
                    ),
                )
            ),
        )

        setup = await registry_wire.client.get_setup("setups:orphan")

        assert setup is not None
        assert (setup.module_id, setup.module_name, setup.module_type) == (None, None, None)
        assert (setup.config, setup.status) == ({"k": "v"}, RegistrySetupStatus.READY)

    @pytest.mark.parametrize(
        "status",
        [value.name for value in setup_enums_pb2.SetupStatus.DESCRIPTOR.values[1:] if value.name != "ARCHIVED"],
    )
    async def test_every_setup_status_is_read_by_name(self, catalog: RegistryWire, status: str) -> None:
        """SetupStatus was renumbered once already: the member must come from the name, on both reads."""
        catalog.backend.setups["setups:voice-fr"].status = setup_enums_pb2.SetupStatus.Value(status)

        read = await catalog.client.get_setup("setups:voice-fr")
        (found,) = await catalog.client.search_setups(setup_ids=["setups:voice-fr"])

        assert read is not None
        assert (read.status, found.status) == (RegistrySetupStatus[status], RegistrySetupStatus[status])
        assert read.status.value == status.lower()

    async def test_an_archived_setup_is_gone_unless_its_status_is_asked(self, catalog: RegistryWire) -> None:
        """As Horizon: GetSetup answers NOT_FOUND for an archived setup, a search lists it only when asked."""
        catalog.backend.setups["setups:voice-fr"].status = setup_enums_pb2.SetupStatus.ARCHIVED

        assert await catalog.client.get_setup("setups:voice-fr") is None
        assert await catalog.client.search_setups(setup_ids=["setups:voice-fr"]) == []
        (found,) = await catalog.client.search_setups(
            setup_ids=["setups:voice-fr"], statuses=[RegistrySetupStatus.ARCHIVED]
        )
        assert found.status is RegistrySetupStatus.ARCHIVED

    async def test_a_setup_status_a_newer_registry_defines_reads_as_unspecified(
        self, registry_wire: RegistryWire
    ) -> None:
        """``RegistrySetupStatus``: "reading a setup must never crash — an unrecognised value falls back to UNSPECIFIED".

        SetupStatus already gained members (VALIDATING) and was renumbered once: a registry on a newer
        protocol sends a number this pin has no name for.
        """
        registry_wire.peer.answer(
            "GetSetup",
            registry_dto_pb2.GetSetupResponse(
                result=registry_messages_pb2.RegistryResult(
                    identifier="setups:new",
                    setup_descriptor=registry_messages_pb2.SetupDescriptor(
                        id="setups:new", name="new", status=42, visibility="PRIVATE", config={"tone": "warm"}
                    ),
                )
            ),
        )

        setup = await registry_wire.client.get_setup("setups:new")

        assert setup is not None
        assert (setup.setup_id, setup.status, setup.visibility, setup.config) == (
            "setups:new",
            RegistrySetupStatus.UNSPECIFIED,
            RegistryVisibility.PRIVATE,
            {"tone": "warm"},
        )

    async def test_a_setup_status_a_newer_registry_defines_does_not_fail_the_search(
        self, registry_wire: RegistryWire
    ) -> None:
        """The unknown status sits between two readable setups; all three come back, in order."""
        registry_wire.peer.answer(
            "SearchSetups",
            registry_dto_pb2.SearchSetupsResponse(
                results=[
                    registry_messages_pb2.RegistryResult(
                        identifier=setup_id,
                        setup_summary=registry_messages_pb2.SetupSummary(id=setup_id, name=setup_id, status=status),
                    )
                    for setup_id, status in (("setups:b", "READY"), ("setups:new", 42), ("setups:a", "PAUSED"))
                ],
                bulk=bulk_pb2.BulkResponse(pagination=pagination_pb2.PaginationResponse(total_count=3)),
            ),
        )

        found = await registry_wire.client.search_setups()

        assert [(summary.setup_id, summary.status) for summary in found] == [
            ("setups:b", RegistrySetupStatus.READY),
            ("setups:new", RegistrySetupStatus.UNSPECIFIED),
            ("setups:a", RegistrySetupStatus.PAUSED),
        ]

    async def test_a_setup_search_returns_the_authored_map_and_never_the_config(self, catalog: RegistryWire) -> None:
        """The summary is search-safe by construction: no field of it can carry a config value."""
        found = await catalog.client.search_setups(sort_by=RegistrySortBy.NAME, descending=True)

        assert [summary.model_dump() for summary in found] == [
            {
                "setup_id": "setups:voice-fr",
                "name": "Voice FR",
                "documentation": "french brand voice",
                "status": RegistrySetupStatus.CONFIGURATION_SUCCEEDED,
                "visibility": RegistryVisibility.INTERNAL,
                "organization_id": "organizations:ctx",
                "module_id": "modules:voice",
                "module_name": "Brand Voice",
                "module_type": RegistryModuleType.SERVICE,
                "setup_version_id": "setup_versions:voice-fr-3",
                "setup_version": "3.1.0",
                "structure": {"tone": "how the brand sounds", "limits.max": "hard cap, in tokens"},
                "tags": ["brand", "FR"],
            },
            {
                "setup_id": "setups:search-default",
                "name": "search default",
                "documentation": None,
                "status": RegistrySetupStatus.NEEDS_CONFIGURATION,
                "visibility": RegistryVisibility.PUBLIC,
                "organization_id": "organizations:ctx",
                "module_id": "modules:search",
                "module_name": "Web Search",
                "module_type": RegistryModuleType.TOOL_MODULE,
                "setup_version_id": "setup_versions:of-search-default",
                "setup_version": "1.0.0",
                "structure": {},
                "tags": [],
            },
        ]
        assert "config" not in SetupSummary.model_fields
        assert "sk-live-secret" not in repr(found)

    async def test_a_structure_value_that_is_not_text_still_yields_a_text_map(
        self, registry_wire: RegistryWire
    ) -> None:
        """The map is ``{path: description}``; a registry sending another kind must not fail the search."""
        registry_wire.peer.answer(
            "SearchSetups",
            registry_dto_pb2.SearchSetupsResponse(
                results=[
                    registry_messages_pb2.RegistryResult(
                        identifier="setups:odd",
                        setup_summary=registry_messages_pb2.SetupSummary(
                            id="setups:odd",
                            name="odd",
                            structure={"text": "a description", "accent": "économe", "count": 5, "flag": True},
                        ),
                    )
                ],
                bulk=bulk_pb2.BulkResponse(pagination=pagination_pb2.PaginationResponse(total_count=1)),
            ),
        )

        (found,) = await registry_wire.client.search_setups()

        assert (found.structure["text"], found.structure["accent"]) == ("a description", "économe")
        assert sorted(found.structure) == ["accent", "count", "flag", "text"]
        assert all(type(description) is str for description in found.structure.values())

    @pytest.mark.parametrize(
        ("method", "rpc", "response", "readable", "logged"),
        [
            (
                "search",
                "SearchModules",
                registry_dto_pb2.SearchModulesResponse(
                    results=[
                        RegistryWire.refusal("modules:broken", "INTERNAL", "index unavailable"),
                        registry_messages_pb2.RegistryResult(
                            identifier="modules:b",
                            module_summary=registry_messages_pb2.ModuleSummary(
                                id="modules:b", name="b", type="SERVICE"
                            ),
                        ),
                        RegistryWire.refusal("modules:hidden", "PERMISSION_DENIED", "not yours"),
                        registry_messages_pb2.RegistryResult(
                            identifier="modules:a",
                            module_summary=registry_messages_pb2.ModuleSummary(
                                id="modules:a", name="a", type="SERVICE"
                            ),
                        ),
                    ],
                    bulk=bulk_pb2.BulkResponse(
                        total_processed=4, total_failed=2, pagination=pagination_pb2.PaginationResponse(total_count=40)
                    ),
                ),
                ["modules:b", "modules:a"],
                [
                    "SearchModules dropped result modules:broken: INTERNAL index unavailable",
                    "SearchModules dropped result modules:hidden: PERMISSION_DENIED not yours",
                ],
            ),
            (
                "search_setups",
                "SearchSetups",
                registry_dto_pb2.SearchSetupsResponse(
                    results=[
                        registry_messages_pb2.RegistryResult(
                            identifier="setups:b",
                            setup_summary=registry_messages_pb2.SetupSummary(id="setups:b", name="b"),
                        ),
                        RegistryWire.refusal("setups:broken", "INTERNAL", "row unreadable"),
                        registry_messages_pb2.RegistryResult(
                            identifier="setups:a",
                            setup_summary=registry_messages_pb2.SetupSummary(id="setups:a", name="a"),
                        ),
                    ],
                    bulk=bulk_pb2.BulkResponse(
                        total_processed=3, total_failed=1, pagination=pagination_pb2.PaginationResponse(total_count=30)
                    ),
                ),
                ["setups:b", "setups:a"],
                ["SearchSetups dropped result setups:broken: INTERNAL row unreadable"],
            ),
        ],
    )
    async def test_a_refused_item_of_a_page_is_dropped_and_logged_with_its_reason(
        self,
        registry_wire: RegistryWire,
        caplog: pytest.LogCaptureFixture,
        method: str,
        rpc: str,
        response: Any,
        readable: list[str],
        logged: list[str],
    ) -> None:
        """The refused items sit first and between the readable ones, which keep their order."""
        registry_wire.peer.answer(rpc, response)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            found = await (
                registry_wire.client.search() if method == "search" else registry_wire.client.search_setups()
            )

        assert [item.model_dump()["module_id" if method == "search" else "setup_id"] for item in found] == readable
        assert [r.getMessage() for r in caplog.records if "dropped result" in r.getMessage()] == logged


@pytest.mark.lifecycle
class TestRegistrationAndHeartbeat:
    """A module announces itself on a catalog row that already exists, then keeps it alive."""

    async def test_registering_updates_the_row_and_keeps_what_the_catalog_owns(self, catalog: RegistryWire) -> None:
        """Address, port, version and documentation change; name, tags and type are the catalog's."""
        registered = await catalog.client.register(
            "modules:search",
            "10.9.9.9",
            50123,
            "1.5.0",
            RegistryModuleType.SERVICE,
            "now a service",
            RegistryWire.SCHEMAS,
        )

        assert registered is not None
        assert registered.model_dump(exclude={"status"}) == {
            "module_id": "modules:search",
            "module_type": RegistryModuleType.TOOL_MODULE,
            "address": "10.9.9.9",
            "port": 50123,
            "version": "1.5.0",
            "module_name": "Web Search",
            "documentation": "now a service",
            "tags": ["Search", "web"],
        }
        row = catalog.backend.modules["modules:search"]
        assert (row.address, row.port, row.version, row.type) == (
            "10.9.9.9",
            50123,
            "1.5.0",
            module_enums_pb2.TOOL_MODULE,
        )
        assert json_format.MessageToDict(row.setup_schema) == {
            "title": "Setup",
            "properties": {"depth": {"type": "integer", "default": 3.0}},
        }
        assert json_format.MessageToDict(row.cost_schema) == RegistryWire.SCHEMAS["cost_schema"]
        # The other rows did not move.
        assert catalog.backend.modules["modules:planner"].address == "seeded.internal"
        assert await catalog.client.discover_by_id("modules:search") == registered

    async def test_a_module_the_catalog_does_not_hold_is_refused_and_not_created(self, catalog: RegistryWire) -> None:
        """The module "must already exist in the registry database": None, and no row appears."""
        registered = await catalog.client.register(
            "modules:never-provisioned",
            "10.9.9.9",
            50123,
            "1.0.0",
            RegistryModuleType.SERVICE,
            "",
            RegistryWire.SCHEMAS,
        )

        assert registered is None
        assert sorted(catalog.backend.modules) == ["modules:planner", "modules:search", "modules:voice"]

    @pytest.mark.parametrize(
        ("arguments", "broken"),
        [
            pytest.param(
                {"schemas": None},
                "input_schema [required]; select_input_schema [required]; output_schema [required]",
                id="no-schemas",
            ),
            pytest.param(
                {"schemas": {key: value for key, value in RegistryWire.SCHEMAS.items() if key != "cost_schema"}},
                "invalid RegisterModuleRequest: cost_schema [required]",
                id="one-schema-missing",
            ),
            pytest.param({"port": 0}, "port [int32.gte_lte]", id="port-zero"),
            pytest.param({"port": 65536}, "port [int32.gte_lte]", id="port-too-high"),
            pytest.param({"module_id": "search"}, "module_id [string.", id="id-without-prefix"),
            pytest.param({"version": ""}, "version [", id="no-version"),
        ],
    )
    async def test_a_registration_the_registry_rules_refuse_is_an_error_and_changes_nothing(
        self, catalog: RegistryWire, arguments: dict[str, Any], broken: str
    ) -> None:
        held = catalog.backend.modules["modules:search"].SerializeToString()
        call: dict[str, Any] = {
            "module_id": "modules:search",
            "address": "10.9.9.9",
            "port": 50123,
            "version": "1.5.0",
            "module_type": RegistryModuleType.TOOL_MODULE,
            "schemas": RegistryWire.SCHEMAS,
            **arguments,
        }

        with pytest.raises(RegistryServiceError) as refused:
            await catalog.client.register(**call)

        assert "[INVALID_ARGUMENT]" in str(refused.value)
        assert broken in str(refused.value)
        assert catalog.backend.modules["modules:search"].SerializeToString() == held

    async def test_a_heartbeat_answers_the_status_the_catalog_holds(self, catalog: RegistryWire) -> None:
        """As Horizon (registry/index.ts heartbeat): the stored status is answered, the heartbeat changes none."""
        assert catalog.backend.modules["modules:planner"].status == module_enums_pb2.ModuleStatus.READY

        status = await catalog.client.heartbeat("modules:planner")

        assert status is RegistryModuleStatus.READY
        assert catalog.backend.modules["modules:planner"].status == module_enums_pb2.ModuleStatus.READY

    @pytest.mark.parametrize("status", ["READY", "ACTIVE", "ARCHIVED"])
    async def test_the_heartbeat_status_is_the_one_the_registry_answers(
        self, registry_wire: RegistryWire, status: str
    ) -> None:
        """Read from the answer by name, not assumed ACTIVE: an archived module learns it is archived."""
        registry_wire.peer.answer("Heartbeat", registry_dto_pb2.HeartbeatResponse(status=status))

        assert await registry_wire.client.heartbeat("modules:any") is RegistryModuleStatus[status]

    async def test_a_heartbeat_for_an_unknown_module_is_module_not_found(self, catalog: RegistryWire) -> None:
        """``RegistryStrategy.heartbeat``: "Raises: RegistryModuleNotFoundError: If module not found"."""
        with pytest.raises(RegistryModuleNotFoundError):
            await catalog.client.heartbeat("modules:never-provisioned")


@pytest.mark.regression
class TestNotFound:
    """A missing module or setup is told apart from every other failure."""

    async def test_a_module_the_registry_does_not_hold_is_module_not_found(self, catalog: RegistryWire) -> None:
        """Callers catch the class (module_context, the agno registry toolkit), not the message."""
        with pytest.raises(RegistryModuleNotFoundError) as missing:
            await catalog.client.discover_by_id("modules:never-provisioned")

        assert type(missing.value) is RegistryModuleNotFoundError
        assert str(missing.value) == "Module 'modules:never-provisioned' not found in registry"

    @staticmethod
    def not_found_in(error: BaseException) -> list[str]:
        """The module ids of every ``RegistryModuleNotFoundError`` in ``error`` and its cause chain."""
        missing = []
        while error is not None:
            if isinstance(error, RegistryModuleNotFoundError):
                missing.append(error.module_id)
            error = error.__cause__
        return missing

    async def test_the_not_found_answer_is_decided_as_missing_whatever_class_surfaces(
        self, catalog: RegistryWire
    ) -> None:
        """The NOT_FOUND result is turned into a not-found error naming the module.

        Holds before and after the re-wrap fix above: the error is the not-found one itself, or
        (while the bug lasts) a service error caused by it. A client that stopped telling NOT_FOUND
        apart from any other refusal fails here even though the bug masks it in the test above.
        """
        with pytest.raises(RegistryServiceError) as refused:
            await catalog.client.discover_by_id("modules:never-provisioned")

        assert self.not_found_in(refused.value) == ["modules:never-provisioned"]

    @pytest.mark.parametrize(
        ("code", "detail"),
        [("PERMISSION_DENIED", "not yours"), ("INTERNAL", "index unavailable"), ("FAILED_PRECONDITION", "archived")],
    )
    async def test_another_refusal_of_a_module_is_not_reported_as_missing(
        self, registry_wire: RegistryWire, code: str, detail: str
    ) -> None:
        registry_wire.peer.answer(
            "GetModule", registry_dto_pb2.GetModuleResponse(result=RegistryWire.refusal("modules:m1", code, detail))
        )

        with pytest.raises(RegistryServiceError) as refused:
            await registry_wire.client.discover_by_id("modules:m1")

        assert type(refused.value) is RegistryServiceError
        assert f"modules:m1: {code} {detail}" in str(refused.value)
        assert self.not_found_in(refused.value) == []

    async def test_a_setup_the_registry_does_not_hold_is_none(self, catalog: RegistryWire) -> None:
        assert await catalog.client.get_setup("setups:never-created") is None
        assert await catalog.client.get_service_setup("setups:never-created") is None

    @pytest.mark.parametrize("method", ["get_setup", "get_service_setup"])
    @pytest.mark.parametrize(
        ("code", "detail"),
        [("PERMISSION_DENIED", "not yours"), ("INTERNAL", "index unavailable"), ("NOT_FOUND_IN_ORG", "elsewhere")],
    )
    async def test_another_refusal_of_a_setup_raises_instead_of_reading_as_missing(
        self, registry_wire: RegistryWire, method: str, code: str, detail: str
    ) -> None:
        """Only the exact ``NOT_FOUND`` code is "missing": a denied setup must not look absent."""
        registry_wire.peer.answer(
            "GetSetup", registry_dto_pb2.GetSetupResponse(result=RegistryWire.refusal("setups:s1", code, detail))
        )

        with pytest.raises(RegistryServiceError) as refused:
            await (
                registry_wire.client.get_setup("setups:s1")
                if method == "get_setup"
                else registry_wire.client.get_service_setup("setups:s1")
            )

        assert type(refused.value) is RegistryServiceError
        assert f"setups:s1: {code} {detail}" in str(refused.value)

    async def test_a_service_setup_is_its_config_and_an_empty_one_is_none(self, catalog: RegistryWire) -> None:
        config = await catalog.client.get_service_setup("setups:voice-fr")

        assert config is not None
        assert (config["tone"], config["limits"]) == ("warm", {"max": 8000.0, "ratio": 0.25})
        assert await catalog.client.get_service_setup("setups:search-default") is None
        # Nothing is cached: the registry is asked on every call.
        assert [rpc for rpc, _ in catalog.peer.calls] == ["GetSetup", "GetSetup"]


@pytest.mark.security
class TestPermissionDenied:
    """A ``PERMISSION_DENIED`` status is never masked as an empty result, None or a service error."""

    @pytest.mark.parametrize(
        ("call", "rpc"),
        [
            pytest.param(lambda client: client.discover_by_id("modules:m1"), "GetModule", id="discover"),
            pytest.param(lambda client: client.search(name="x"), "SearchModules", id="search"),
            pytest.param(lambda client: client.search_tools(), "SearchModules", id="tools-view"),
            pytest.param(
                lambda client: client.register(
                    "modules:m1", "h", 1, "1", RegistryModuleType.SERVICE, schemas=RegistryWire.SCHEMAS
                ),
                "RegisterModule",
                id="register",
            ),
            pytest.param(lambda client: client.heartbeat("modules:m1"), "Heartbeat", id="heartbeat"),
            pytest.param(lambda client: client.get_setup("setups:s1"), "GetSetup", id="get-setup"),
            pytest.param(lambda client: client.get_service_setup("setups:s1"), "GetSetup", id="get-service-setup"),
            pytest.param(lambda client: client.search_setups(query="x"), "SearchSetups", id="search-setups"),
        ],
    )
    async def test_a_denied_call_raises_permission_denied(
        self, registry_wire: RegistryWire, call: Callable[..., Any], rpc: str
    ) -> None:
        registry_wire.peer.answer(rpc, (grpc.StatusCode.PERMISSION_DENIED, "caller cannot read the catalog"))

        with pytest.raises(PermissionDeniedError) as denied:
            await call(registry_wire.client)

        assert type(denied.value) is PermissionDeniedError
        assert f"/{rpc}] caller cannot read the catalog" in str(denied.value)


@pytest.mark.edge_case
class TestStatusFromTheRegistry:
    """A gRPC status surfaces as ``RegistryServiceError`` naming the call, the code and the details."""

    @pytest.mark.parametrize(
        ("call", "rpc", "prefix"),
        [
            pytest.param(
                lambda client: client.discover_by_id("modules:m1"),
                "GetModule",
                "Failed to discover module 'modules:m1'",
                id="discover",
            ),
            pytest.param(lambda client: client.search(), "SearchModules", "Failed to search modules", id="search"),
            pytest.param(
                lambda client: client.register(
                    "modules:m1", "h", 1, "1", RegistryModuleType.SERVICE, schemas=RegistryWire.SCHEMAS
                ),
                "RegisterModule",
                "Failed to register module 'modules:m1'",
                id="register",
            ),
            pytest.param(
                lambda client: client.heartbeat("modules:m1"),
                "Heartbeat",
                "Failed to send heartbeat for 'modules:m1'",
                id="heartbeat",
            ),
            pytest.param(
                lambda client: client.get_setup("setups:s1"),
                "GetSetup",
                "Failed to get setup 'setups:s1'",
                id="get-setup",
            ),
            pytest.param(
                lambda client: client.search_setups(), "SearchSetups", "Failed to search setups", id="search-setups"
            ),
        ],
    )
    @pytest.mark.parametrize(
        "code",
        [
            grpc.StatusCode.NOT_FOUND,
            grpc.StatusCode.INTERNAL,
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.UNAUTHENTICATED,
        ],
    )
    async def test_a_status_is_a_registry_service_error_unless_it_is_not_found(
        self, registry_wire: RegistryWire, call: Callable[..., Any], rpc: str, prefix: str, code: grpc.StatusCode
    ) -> None:
        registry_wire.peer.answer(rpc, (code, "the registry said why"))

        if (rpc, code) == ("GetSetup", grpc.StatusCode.NOT_FOUND):
            # Horizon's getSetup answers an unknown or archived setup with this status (registry/index.ts:380).
            assert await call(registry_wire.client) is None
            return
        with pytest.raises(RegistryServiceError) as failed:
            await call(registry_wire.client)

        if (rpc, code) in {("Heartbeat", grpc.StatusCode.NOT_FOUND), ("GetModule", grpc.StatusCode.NOT_FOUND)}:
            # Horizon's heartbeat and getModule answer an unknown module with this status (registry/index.ts:184, 289).
            # RegistryStrategy.heartbeat: "Raises: RegistryModuleNotFoundError: If module not found"; the status is its cause.
            assert type(failed.value) is RegistryModuleNotFoundError
            assert f"[gRPC-client:RegistryService.{rpc}] [NOT_FOUND] the registry said why" in str(
                failed.value.__cause__
            )
        else:
            assert type(failed.value) is RegistryServiceError
            assert f"{prefix}: [gRPC-client:RegistryService.{rpc}] [{code.name}] the registry said why" in str(
                failed.value
            )

    @pytest.mark.parametrize(
        ("call", "broken"),
        [
            pytest.param(lambda client: client.search(limit=101), "pagination.limit [int32.gte_lte]", id="limit-101"),
            pytest.param(lambda client: client.search(limit=0), "pagination.limit [int32.gte_lte]", id="limit-0"),
            pytest.param(lambda client: client.search(offset=-1), "pagination.offset [int32.gte]", id="offset-neg"),
            pytest.param(
                lambda client: client.search_setups(limit=500), "pagination.limit [int32.gte_lte]", id="setups-limit"
            ),
            pytest.param(lambda client: client.discover_by_id("search"), "module_id [string.", id="module-id"),
            pytest.param(lambda client: client.get_setup("voice-fr"), "setup_id [string.", id="setup-id"),
        ],
    )
    async def test_a_request_outside_the_proto_bounds_is_refused_by_the_registry(
        self, catalog: RegistryWire, call: Callable[..., Any], broken: str
    ) -> None:
        """The limit is "Max results (1-100)": the client forwards the page and the registry rules decide."""
        with pytest.raises(RegistryServiceError) as failed:
            await call(catalog.client)

        assert "[INVALID_ARGUMENT]" in str(failed.value)
        assert broken in str(failed.value)


@pytest.mark.validation
class TestRefusedBeforeTheWire:
    """A filter the registry would misread is a ``ValueError`` (or the parse error) and nothing is sent."""

    @pytest.mark.parametrize(
        ("call", "error", "message"),
        [
            pytest.param(
                lambda client: client.register("modules:search", "h", 1, "1", schemas=RegistryWire.SCHEMAS),
                ValueError,
                "UNSPECIFIED",
                id="register-undeclared-type",
            ),
            pytest.param(
                lambda client: client.register(
                    "modules:search",
                    "h",
                    1,
                    "1",
                    RegistryModuleType.SERVICE,
                    schemas={**RegistryWire.SCHEMAS, "user_info_schema": {}},
                ),
                json_format.ParseError,
                "user_info_schema",
                id="register-unknown-schema-field",
            ),
            pytest.param(lambda client: client.search(module_type="unspecified"), ValueError, "UNSPECIFIED", id="type"),
            pytest.param(
                lambda client: client.search_setups(
                    statuses=[RegistrySetupStatus.READY, RegistrySetupStatus.UNSPECIFIED]
                ),
                ValueError,
                "UNSPECIFIED",
                id="setup-status",
            ),
            pytest.param(
                lambda client: client.search_setups(visibilities=[RegistryVisibility.UNSPECIFIED]),
                ValueError,
                "UNSPECIFIED",
                id="visibility",
            ),
            pytest.param(
                lambda client: client.search_setups(module_types=[RegistryModuleType.UNSPECIFIED]),
                ValueError,
                "UNSPECIFIED",
                id="setup-module-type",
            ),
        ],
    )
    async def test_an_unspecified_or_unknown_value_fails_closed(
        self, catalog: RegistryWire, call: Callable[..., Any], error: type[Exception], message: str
    ) -> None:
        """A dropped filter value would widen the search to setups the caller asked to exclude."""
        with pytest.raises(error, match=message) as refused:
            await call(catalog.client)

        assert not isinstance(refused.value, RegistryServiceError)
        assert catalog.peer.calls == []


@pytest.mark.smoke
class TestReadiness:
    """``wait_for_ready`` is the standard health check of the registry channel."""

    @pytest.mark.parametrize(
        ("serving", "ready"),
        [
            (health_pb2.HealthCheckResponse.SERVING, True),
            (health_pb2.HealthCheckResponse.NOT_SERVING, False),
            (health_pb2.HealthCheckResponse.UNKNOWN, False),
        ],
    )
    async def test_ready_only_when_the_registry_reports_serving(
        self, monkeypatch: pytest.MonkeyPatch, serving: int, ready: bool
    ) -> None:
        monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
        wire = RegistryWire()
        reporter = health.aio.HealthServicer()
        await reporter.set("", serving)
        health_pb2_grpc.add_HealthServicer_to_server(reporter, wire.peer.server)

        async with wire:
            assert await wire.client.wait_for_ready(deadline=2.0) is ready

    @staticmethod
    async def serving_wire() -> RegistryWire:
        """A registry wire whose health service reports SERVING (started by the caller)."""
        wire = RegistryWire()
        reporter = health.aio.HealthServicer()
        await reporter.set("", health_pb2.HealthCheckResponse.SERVING)
        health_pb2_grpc.add_HealthServicer_to_server(reporter, wire.peer.server)
        return wire

    @pytest.mark.edge_case
    async def test_a_registry_slower_than_the_timeout_is_not_ready_and_the_probe_returns_on_time(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``timeout`` is "max seconds for the round-trip": a registry that would answer SERVING too late is not ready."""
        monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
        wire = await self.serving_wire()
        wire.peer.answer("Check", 3.0)

        async with wire:
            started = time.monotonic()
            ready = await wire.client.wait_for_ready(deadline=0.3)
            elapsed = time.monotonic() - started

        assert ready is False
        assert elapsed < 2.0
        assert [rpc for rpc, _ in wire.peer.calls] == ["Check"]

    @pytest.mark.lifecycle
    async def test_a_closed_client_is_not_ready_even_when_the_registry_serves(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
        wire = await self.serving_wire()

        async with wire:
            assert await wire.client.wait_for_ready(deadline=2.0) is True
            await wire.client.close()

            assert await wire.client.wait_for_ready(deadline=2.0) is False

    async def test_not_ready_without_a_health_service_or_without_a_server(self, registry_wire: RegistryWire) -> None:
        assert await registry_wire.client.wait_for_ready(deadline=2.0) is False

        await registry_wire.peer.server.stop(None)

        assert await registry_wire.client.wait_for_ready(deadline=0.5) is False


@pytest.mark.unit
class TestPlainConfig:
    """``SetupDescriptor.config`` becomes plain Python at every depth."""

    @pytest.fixture(autouse=True)
    def _fresh_log_memory(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(GrpcRegistry, "_nested_config_logged", set())

    @staticmethod
    def descriptor(setup_id: str, config: dict[str, Any]) -> registry_messages_pb2.SetupDescriptor:
        """A descriptor as it arrives: serialized, then parsed."""
        return registry_messages_pb2.SetupDescriptor.FromString(
            registry_messages_pb2.SetupDescriptor(id=setup_id, name="n", config=config).SerializeToString()
        )

    async def test_a_non_finite_number_is_kept_and_logged_with_its_path(
        self, registry_wire: RegistryWire, caplog: pytest.LogCaptureFixture
    ) -> None:
        """JSON has no NaN: the value is kept as it arrived and each one is logged where it sits."""
        registry_wire.backend.seed_module("modules:m")
        registry_wire.backend.seed_setup(
            "setups:ratios",
            "modules:m",
            config={"fine": 1.5, "limits": {"ratio": float("nan")}, "steps": [1, {"cap": float("inf")}, float("-inf")]},
        )

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            setup = await registry_wire.client.get_setup("setups:ratios")

        assert setup is not None
        assert setup.config is not None
        assert math.isnan(setup.config["limits"]["ratio"])
        assert (setup.config["fine"], setup.config["steps"]) == (1.5, [1.0, {"cap": math.inf}, -math.inf])
        assert sorted(r.getMessage() for r in caplog.records if "non-finite" in r.getMessage()) == [
            "Setup setups:ratios config holds a non-finite number at limits.ratio: nan",
            "Setup setups:ratios config holds a non-finite number at steps[1].cap: inf",
            "Setup setups:ratios config holds a non-finite number at steps[2]: -inf",
        ]

    def test_finite_numbers_log_nothing(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            GrpcRegistry._proto_to_setup_info(self.descriptor("setups:fine", {"a": 1e308, "b": [-0.0, 5e-324]}))

        assert [r.getMessage() for r in caplog.records if "non-finite" in r.getMessage()] == []

    def test_the_nested_config_line_is_logged_once_per_setup_and_only_for_nested_values(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """``get_setup`` runs on every tool resolve: the validation line must not repeat per call."""
        nested = self.descriptor("setups:nested", {"a": {"b": 1}})
        other = self.descriptor("setups:other", {"items": [1]})
        flat = self.descriptor("setups:flat", {"a": 1, "b": "text", "c": None})

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            for descriptor in (flat, nested, nested, other, flat, nested, other):
                GrpcRegistry._proto_to_setup_info(descriptor)

        assert [r.getMessage() for r in caplog.records if "REGISTRY-PLAIN-CONFIG" in r.getMessage()] == [
            "[VALIDATE REGISTRY-PLAIN-CONFIG] setup setups:nested config converted with nested values",
            "[VALIDATE REGISTRY-PLAIN-CONFIG] setup setups:other config converted with nested values",
        ]

    @pytest.mark.property
    @settings(max_examples=75, deadline=None)
    @given(
        config=st.dictionaries(
            st.text(max_size=8),
            st.recursive(
                st.none()
                | st.booleans()
                | st.text(max_size=8)
                | st.floats(allow_nan=False, allow_infinity=False)
                | st.integers(min_value=-(2**53), max_value=2**53),
                lambda children: (
                    st.lists(children, max_size=4) | st.dictionaries(st.text(max_size=8), children, max_size=4)
                ),
                max_leaves=12,
            ),
            max_size=5,
        )
    )
    def test_any_config_reads_as_message_to_dict_reads_it(self, config: dict[str, Any]) -> None:
        """Same values and same types as protobuf's own JSON conversion, at every depth; empty is None."""
        descriptor = self.descriptor("setups:any", config)
        reference = json_format.MessageToDict(descriptor.config)

        read = GrpcRegistry._proto_to_setup_info(descriptor).config

        assert BackendPeer.typed(read or {}) == BackendPeer.typed(reference)
        assert (read is None) == (not config)
        assert not isinstance(read, struct_pb2.Struct)
