"""Registry hardening: the SDK enums against the protocol's, and the search deadline on the wire."""

from __future__ import annotations

from enum import Enum
from typing import TYPE_CHECKING, Any

import protovalidate
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.module.v1 import module_enums_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from agentic_mesh_protocol.registry.v1 import registry_dto_pb2
from agentic_mesh_protocol.setup.v1 import setup_enums_pb2

from digitalkin.models.services.registry import (
    RegistryModuleStatus,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistrySortBy,
    RegistryVisibility,
)
from digitalkin.models.settings.registry import get_registry_settings
from digitalkin.services.registry.exceptions import RegistryServiceError
from digitalkin.services.registry.grpc_registry import GrpcRegistry

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.services.registry.registry_wire import RegistryWire

pytestmark = [pytest.mark.comp_services]


@pytest.mark.contract
class TestEnumsMirrorTheProtocol:
    """The SDK looks a wire enum up by name, both ways: a name on one side only is a silent failure."""

    @pytest.mark.parametrize(
        ("proto_enum", "prefix", "sdk_enum"),
        [
            (module_enums_pb2.ModuleType, "MODULE_TYPE_", RegistryModuleType),
            (module_enums_pb2.ModuleStatus, "MODULE_STATUS_", RegistryModuleStatus),
            (setup_enums_pb2.SetupStatus, "SETUP_STATUS_", RegistrySetupStatus),
            (common_enums_pb2.Visibility, "VISIBILITY_", RegistryVisibility),
        ],
    )
    def test_the_sdk_members_are_exactly_the_proto_members(
        self, proto_enum: Any, prefix: str, sdk_enum: type[Enum]
    ) -> None:
        """Same names in the same order, the zero value being the only prefixed one.

        A proto member the SDK lacks fails every read that carries it (``KeyError`` on decode); an
        SDK member the proto lacks is refused on encode. The value is the lower-case name: search
        and the setup listing turn a caller's string into a member through it.
        """
        proto_names = [value.name for value in proto_enum.DESCRIPTOR.values]

        assert proto_names[0] == f"{prefix}UNSPECIFIED"
        assert [member.name for member in sdk_enum] == ["UNSPECIFIED", *proto_names[1:]]
        assert [member.value for member in sdk_enum] == [member.name.lower() for member in sdk_enum]
        for member in list(sdk_enum)[1:]:
            assert GrpcRegistry._encode_enum(proto_enum, member) == member.name
            assert proto_enum.Name(proto_enum.Value(member.name)) == member.name

    @pytest.mark.parametrize(
        "sort_by", [member for member in RegistrySortBy if member is not RegistrySortBy.UNSPECIFIED]
    )
    def test_every_sort_key_is_an_order_the_registry_rule_accepts(self, sort_by: RegistrySortBy) -> None:
        """Checked against the request's own rule, which refuses any other order."""
        for request in (registry_dto_pb2.SearchModulesRequest, registry_dto_pb2.SearchSetupsRequest):
            protovalidate.validate(request(pagination=pagination_pb2.PaginationRequest(order=sort_by.value, limit=20)))
            with pytest.raises(protovalidate.ValidationError):
                protovalidate.validate(
                    request(pagination=pagination_pb2.PaginationRequest(order=sort_by.value.upper(), limit=20))
                )

    def test_the_sort_keys_are_the_three_orders_and_unspecified(self) -> None:
        assert {member.name: member.value for member in RegistrySortBy} == {
            "UNSPECIFIED": "unspecified",
            "NAME": "name",
            "CREATED_AT": "created_at",
            "UPDATED_AT": "updated_at",
        }


@pytest.mark.validation
class TestEncodingFailsClosed:
    """A value with no proto counterpart raises: sending nothing in its place would widen a filter."""

    @pytest.mark.parametrize(
        ("proto_enum", "member"),
        [
            (module_enums_pb2.ModuleType, RegistryModuleType.UNSPECIFIED),
            (module_enums_pb2.ModuleStatus, RegistryModuleStatus.UNSPECIFIED),
            (setup_enums_pb2.SetupStatus, RegistrySetupStatus.UNSPECIFIED),
            (common_enums_pb2.Visibility, RegistryVisibility.UNSPECIFIED),
            # A member of another enum: READY is a module status too, VALIDATING is not.
            (module_enums_pb2.ModuleStatus, RegistrySetupStatus.VALIDATING),
            (common_enums_pb2.Visibility, RegistryModuleType.SERVICE),
        ],
    )
    def test_a_member_the_proto_enum_lacks_is_refused(self, proto_enum: Any, member: Enum) -> None:
        with pytest.raises(ValueError, match=member.name):
            GrpcRegistry._encode_enum(proto_enum, member)

    def test_a_drifted_sdk_member_is_refused(self) -> None:
        class Drifted(Enum):
            READY = "ready"
            NONEXISTENT = "nonexistent"

        assert GrpcRegistry._encode_enum(setup_enums_pb2.SetupStatus, Drifted.READY) == "READY"
        with pytest.raises(ValueError, match="NONEXISTENT"):
            GrpcRegistry._encode_enum(setup_enums_pb2.SetupStatus, Drifted.NONEXISTENT)


@pytest.mark.regression
@pytest.mark.grpc
@pytest.mark.timeout(20)
class TestSearchDeadline:
    """Agent-facing searches run under their own deadline, read here as it arrived at the registry."""

    @pytest.mark.parametrize(
        "search",
        [
            pytest.param(lambda client: client.search(name="x"), id="search"),
            pytest.param(lambda client: client.search_tools(), id="tools-view"),
            pytest.param(lambda client: client.search_setups(query="x"), id="search-setups"),
        ],
    )
    @pytest.mark.parametrize(("configured", "deadline"), [(None, 10.0), ("3.5", 3.5), ("45", 45.0)])
    async def test_a_search_carries_the_registry_deadline(
        self,
        registry_wire: RegistryWire,
        monkeypatch: pytest.MonkeyPatch,
        search: Callable[..., Any],
        configured: str | None,
        deadline: float,
    ) -> None:
        """10 s by default, below the 30 s of every other call; tunable either way by the environment."""
        if configured is not None:
            monkeypatch.setenv("DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S", configured)
        get_registry_settings.cache_clear()

        await search(registry_wire.client)

        (remaining,) = registry_wire.peer.deadlines
        assert remaining is not None
        assert remaining == pytest.approx(deadline, abs=0.5)

    async def test_the_other_calls_keep_the_client_deadline(
        self, registry_wire: RegistryWire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The search setting does not leak into a lookup: a tight search deadline leaves it at 30 s."""
        monkeypatch.setenv("DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S", "3.5")
        get_registry_settings.cache_clear()
        registry_wire.backend.seed_module("modules:m")
        registry_wire.backend.seed_setup("setups:s", "modules:m")

        await registry_wire.client.discover_by_id("modules:m")
        await registry_wire.client.heartbeat("modules:m")
        await registry_wire.client.get_setup("setups:s")

        assert [rpc for rpc, _ in registry_wire.peer.calls] == ["GetModule", "Heartbeat", "GetSetup"]
        assert [round(remaining or 0.0) for remaining in registry_wire.peer.deadlines] == [30, 30, 30]

    async def test_a_search_slower_than_its_deadline_is_a_service_error(
        self, registry_wire: RegistryWire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_REGISTRY_SEARCH_TIMEOUT_S", "0.2")
        get_registry_settings.cache_clear()
        registry_wire.peer.answer("SearchSetups", 1.5)

        with pytest.raises(RegistryServiceError, match=r"Failed to search setups: .*\[DEADLINE_EXCEEDED\]"):
            await registry_wire.client.search_setups(query="slow")
