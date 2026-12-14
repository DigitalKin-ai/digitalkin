"""DefaultRegistry answers as Horizon's registry on the four points a local run used to differ.

Each test runs the same calls on ``DefaultRegistry`` and on ``GrpcRegistry`` dialled to the registry
double, which follows Horizon (services-provider ``registry/index.ts``, ``module.repository.ts``,
``setup-provider.queries.ts``): an archived setup reads as missing, a setup search without statuses
leaves ARCHIVED out, the module catalog offers PUBLIC modules only, and registration and heartbeat
leave the status alone.
"""

from __future__ import annotations

import logging

import pytest
from tests.services.registry.registry_wire import RegistryWire

from digitalkin.models.services.registry import (
    ModuleInfo,
    RegistryModuleStatus,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistryVisibility,
    SetupInfo,
)
from digitalkin.services.registry import DefaultRegistry

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(20)]


class Both:
    """The local store and the wire double holding the same rows."""

    @staticmethod
    def module(module_id: str) -> ModuleInfo:
        return ModuleInfo(
            module_id=module_id,
            module_name=module_id,
            module_type=RegistryModuleType.SERVICE,
            version="1.0.0",
            status=RegistryModuleStatus.READY,
        )

    @staticmethod
    def seeded(wire: RegistryWire) -> DefaultRegistry:
        local = DefaultRegistry("missions:caller", "setups:caller", "setup_versions:caller")
        wire.backend.seed_module("modules:public", name="modules:public", type="SERVICE", version="1.0.0")
        local.add_module(Both.module("modules:public"))
        for setup_id, status in (("setups:live", "READY"), ("setups:gone", "ARCHIVED")):
            wire.backend.seed_setup(setup_id, "modules:public", name=setup_id, status=status)
            local.add_setup(
                SetupInfo(
                    setup_id=setup_id,
                    name=setup_id,
                    status=RegistrySetupStatus[status],
                    visibility=RegistryVisibility.PRIVATE,
                    module_id="modules:public",
                )
            )
        return local


@pytest.mark.contract
class TestAsHorizon:
    async def test_an_archived_setup_reads_as_missing(self, registry_wire: RegistryWire) -> None:
        local = Both.seeded(registry_wire)

        assert await registry_wire.client.get_setup("setups:gone") is None
        assert await local.get_setup("setups:gone") is None

    async def test_a_setup_search_leaves_archived_out_unless_asked(self, registry_wire: RegistryWire) -> None:
        local = Both.seeded(registry_wire)

        for registry in (registry_wire.client, local):
            assert [found.setup_id for found in await registry.search_setups()] == ["setups:live"]
            archived = await registry.search_setups(statuses=[RegistrySetupStatus.ARCHIVED])
            assert [found.setup_id for found in archived] == ["setups:gone"]

    async def test_the_module_catalog_offers_public_modules_only(self, registry_wire: RegistryWire) -> None:
        local = Both.seeded(registry_wire)
        registry_wire.backend.seed_module("modules:internal", type="SERVICE", visibility="INTERNAL")
        local.add_module(Both.module("modules:internal"), RegistryVisibility.INTERNAL)

        for registry in (registry_wire.client, local):
            assert [module.module_id for module in await registry.search()] == ["modules:public"]
        # The row is held, it is only not offered.
        assert (await local.discover_by_id("modules:internal")).module_id == "modules:internal"

    async def test_registration_and_heartbeat_leave_the_status_alone(self, registry_wire: RegistryWire) -> None:
        local = Both.seeded(registry_wire)

        for registry in (registry_wire.client, local):
            await registry.register(
                "modules:public", "10.0.0.1", 50051, "1.1.0", RegistryModuleType.SERVICE, "", RegistryWire.SCHEMAS
            )
            assert await registry.heartbeat("modules:public") is RegistryModuleStatus.READY
        assert local._modules["modules:public"].status is RegistryModuleStatus.READY


@pytest.mark.regression
class TestWithheldModuleLog:
    """A search logs the non-PUBLIC modules it withheld from its own answer, each once, and no other."""

    async def test_only_the_modules_the_search_matched_are_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        local = DefaultRegistry("missions:caller", "setups:caller", "setup_versions:caller")
        local.add_module(Both.module("modules:alpha-public"))
        local.add_module(Both.module("modules:alpha-internal"), RegistryVisibility.INTERNAL)
        local.add_module(Both.module("modules:beta-internal"), RegistryVisibility.INTERNAL)

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            found = await local.search(name="alpha")

        assert [module.module_id for module in found] == ["modules:alpha-public"]
        assert [r.getMessage() for r in caplog.records if "REGISTRY-LOCAL-PUBLIC-ONLY" in r.getMessage()] == [
            "[VALIDATE REGISTRY-LOCAL-PUBLIC-ONLY] search withholds the non-PUBLIC module modules:alpha-internal"
        ]

    async def test_a_deregistered_module_leaves_the_withheld_set(self) -> None:
        local = DefaultRegistry("missions:caller", "setups:caller", "setup_versions:caller")
        local.add_module(Both.module("modules:internal"), RegistryVisibility.INTERNAL)

        assert await local.deregister("modules:internal") is True

        assert local._unlisted == set()
