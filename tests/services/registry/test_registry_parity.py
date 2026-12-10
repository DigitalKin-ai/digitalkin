"""DefaultRegistry held to the registry double through the real client.

Both sides are given the same catalog, then asked the same thing. The reference is the production
``GrpcRegistry`` on a real channel to a double written from the protocol alone, so the comparison
is not the SDK against itself.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from tests.services.registry.registry_wire import RegistryWire

from digitalkin.models.services.registry import (
    ModuleInfo,
    RegistryModuleStatus,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistrySortBy,
    RegistryVisibility,
    SetupInfo,
)
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.registry.exceptions import RegistryServiceError

if TYPE_CHECKING:
    from collections.abc import Callable

    from digitalkin.services.registry.registry_strategy import RegistryStrategy

pytestmark = [pytest.mark.comp_services, pytest.mark.parity, pytest.mark.grpc, pytest.mark.timeout(20)]


class Catalogs:
    """One catalog, placed in the registry double and in a ``DefaultRegistry``."""

    @staticmethod
    def seeded(wire: RegistryWire) -> tuple[RegistryStrategy, DefaultRegistry]:
        """Four modules and four setups on both sides, row for row, in the same order."""
        local = DefaultRegistry("missions:caller", "setups:caller", "setup_versions:caller")
        for module_id, name, kind, documentation, tags in (
            (
                "modules:zeta",
                "zeta crawler",
                RegistryModuleType.TOOL_MODULE,
                "Fetches PAGES from the web",
                ["Web", "crawl"],
            ),
            ("modules:planner", "Planner", RegistryModuleType.ARCHETYPE, "", ["chat"]),
            (
                "modules:alpha",
                "alpha search",
                RegistryModuleType.TOOL_MODULE,
                "semantic search over documents",
                ["RAG", "web"],
            ),
            ("modules:voice", "Brand voice", RegistryModuleType.SERVICE, "tone of the planner's answers", []),
        ):
            wire.backend.seed_module(
                module_id, name=name, type=kind.name, version="1.0.0", documentation=documentation, tags=tags
            )
            local.add_module(
                ModuleInfo(
                    module_id=module_id,
                    module_name=name,
                    module_type=kind,
                    version="1.0.0",
                    documentation=documentation or None,
                    status=RegistryModuleStatus.READY,
                    tags=tags,
                )
            )
        for setup_id, name, module_id, status, visibility, documentation, tags, config in (
            ("setups:zeta", "zeta default", "modules:zeta", "READY", "PUBLIC", "crawls the public web", ["Web"], {}),
            ("setups:draft", "Planner draft", "modules:planner", "DRAFT", "PRIVATE", "", [], {}),
            (
                "setups:voice-fr",
                "Voice FR",
                "modules:voice",
                "CONFIGURATION_SUCCEEDED",
                "INTERNAL",
                "french brand voice for the Planner",
                ["brand", "FR"],
                {"tone": "warm", "limits": {"max": 8000.5}},
            ),
            ("setups:alpha", "alpha tuned", "modules:zeta", "READY", "PRIVATE", "", ["rag", "web"], {"k": "v"}),
        ):
            module = wire.backend.modules[module_id]
            wire.backend.seed_setup(
                setup_id,
                module_id,
                name=name,
                status=status,
                visibility=visibility,
                documentation=documentation,
                tags=tags,
                config=config,
            )
            local.add_setup(
                SetupInfo(
                    setup_id=setup_id,
                    name=name,
                    documentation=documentation or None,
                    status=RegistrySetupStatus[status],
                    visibility=RegistryVisibility[visibility],
                    organization_id="organizations:ctx",
                    owner_id="users:ctx",
                    module_id=module_id,
                    module_name=module.name,
                    module_type=local._modules[module_id].module_type,
                    setup_version_id=f"setup_versions:of-{setup_id.removeprefix('setups:')}",
                    setup_version="1.0.0",
                    tags=tags,
                    config=config or None,
                )
            )
        return wire.client, local

    @staticmethod
    async def outcome(call: Callable[[Any], Any], registry: RegistryStrategy) -> Any:
        """The answer of one call, or the class of the error that refused it."""
        try:
            return await call(registry)
        except (ValueError, KeyError, RegistryServiceError) as refused:
            return type(refused)


@pytest.mark.contract
class TestTheSameCatalogAnswersTheSame:
    """Search semantics the strategy documents, read the same from both sides."""

    @pytest.mark.parametrize(
        "arguments",
        [
            pytest.param({}, id="everything"),
            pytest.param({"name": "SEARCH"}, id="name-any-case"),
            pytest.param({"name": "pages"}, id="documentation"),
            pytest.param({"name": "planner"}, id="name-and-documentation"),
            pytest.param({"module_type": "tool_module"}, id="type"),
            pytest.param({"module_type": "service", "name": "tone"}, id="type-and-text"),
            pytest.param({"tags": ["WEB"]}, id="tag-any-case"),
            pytest.param({"tags": ["rag", "chat"]}, id="any-of-the-tags"),
            pytest.param({"tags": ["absent"]}, id="no-match"),
            pytest.param({"sort_by": RegistrySortBy.NAME}, id="by-name"),
            pytest.param({"sort_by": RegistrySortBy.NAME, "descending": True}, id="by-name-descending"),
            pytest.param({"sort_by": RegistrySortBy.NAME, "limit": 2, "offset": 1}, id="window-after-sort"),
            pytest.param({"module_type": "tool_module", "limit": 1, "offset": 1}, id="window-after-filter"),
            pytest.param({"offset": 4}, id="offset-past-the-end"),
            pytest.param({"module_type": "TOOL_MODULE"}, id="type-upper-case"),
        ],
    )
    async def test_a_module_search_finds_the_same_modules(
        self, registry_wire: RegistryWire, arguments: dict[str, Any]
    ) -> None:
        remote, local = Catalogs.seeded(registry_wire)

        on_the_wire = await remote.search(**arguments)
        in_memory = await local.search(**arguments)

        assert [m.model_dump(exclude={"status"}) for m in in_memory] == [
            m.model_dump(exclude={"status"}) for m in on_the_wire
        ]

    async def test_a_search_never_carries_the_endpoint_a_registration_gave(self, registry_wire: RegistryWire) -> None:
        """``RegistryStrategy.search``: "address/port are never populated by search — resolve via discover_by_id".

        The seeded local rows hold no endpoint, so the table above cannot see this: the module is
        registered on both sides first, and only ``discover_by_id`` may then hand its endpoint out.
        """
        remote, local = Catalogs.seeded(registry_wire)
        for registry in (remote, local):
            await registry.register(
                "modules:alpha", "10.9.9.9", 50123, "2.0.0", RegistryModuleType.TOOL_MODULE, "", RegistryWire.SCHEMAS
            )

        on_the_wire = [(m.module_id, m.address, m.port) for m in await remote.search(name="alpha")]
        in_memory = [(m.module_id, m.address, m.port) for m in await local.search(name="alpha")]

        assert on_the_wire == [("modules:alpha", "", 0)]
        for registry in (remote, local):
            discovered = await registry.discover_by_id("modules:alpha")
            assert (discovered.address, discovered.port) == ("10.9.9.9", 50123)
        assert in_memory == on_the_wire

    @pytest.mark.parametrize("view", ["search_tools", "search_kins", "search_services"])
    async def test_a_typed_view_lists_the_same_modules(self, registry_wire: RegistryWire, view: str) -> None:
        remote, local = Catalogs.seeded(registry_wire)
        views = {
            "search_tools": (remote.search_tools, local.search_tools),
            "search_kins": (remote.search_kins, local.search_kins),
            "search_services": (remote.search_services, local.search_services),
        }

        on_the_wire = await views[view][0](sort_by=RegistrySortBy.NAME, descending=True)
        in_memory = await views[view][1](sort_by=RegistrySortBy.NAME, descending=True)

        assert [m.module_id for m in in_memory] == [m.module_id for m in on_the_wire]
        assert on_the_wire != []

    @pytest.mark.parametrize(
        "arguments",
        [
            pytest.param({}, id="everything"),
            pytest.param({"query": "PLANNER"}, id="name-and-documentation"),
            pytest.param({"setup_ids": ["setups:alpha", "setups:never", "setups:zeta"]}, id="ids"),
            pytest.param({"module_ids": ["modules:zeta"]}, id="module"),
            pytest.param({"module_types": [RegistryModuleType.SERVICE, RegistryModuleType.ARCHETYPE]}, id="types"),
            pytest.param({"statuses": [RegistrySetupStatus.READY]}, id="status"),
            pytest.param({"visibilities": [RegistryVisibility.PRIVATE, RegistryVisibility.INTERNAL]}, id="visibility"),
            pytest.param({"tags": ["fr", "RAG"]}, id="any-of-the-tags"),
            pytest.param(
                {"statuses": [RegistrySetupStatus.READY], "visibilities": [RegistryVisibility.PRIVATE]},
                id="combined",
            ),
            pytest.param({"sort_by": RegistrySortBy.NAME, "descending": True, "limit": 2, "offset": 1}, id="window"),
        ],
    )
    async def test_a_setup_search_finds_the_same_setups(
        self, registry_wire: RegistryWire, arguments: dict[str, Any]
    ) -> None:
        """Field for field, the authored map aside: the local store holds none, by design."""
        remote, local = Catalogs.seeded(registry_wire)

        on_the_wire = await remote.search_setups(**arguments)
        in_memory = await local.search_setups(**arguments)

        assert [s.model_dump(exclude={"structure"}) for s in in_memory] == [
            s.model_dump(exclude={"structure"}) for s in on_the_wire
        ]

    @pytest.mark.parametrize("setup_id", ["setups:voice-fr", "setups:zeta", "setups:never"])
    async def test_a_setup_reads_the_same_and_so_does_its_service_content(
        self, registry_wire: RegistryWire, setup_id: str
    ) -> None:
        remote, local = Catalogs.seeded(registry_wire)

        on_the_wire = await remote.get_setup(setup_id)
        in_memory = await local.get_setup(setup_id)

        assert (in_memory and in_memory.model_dump()) == (on_the_wire and on_the_wire.model_dump())
        assert await local.get_service_setup(setup_id) == await remote.get_service_setup(setup_id)


@pytest.mark.validation
class TestWhatTheRegistryRefuses:
    """A call the registry refuses must not be served by the fake."""

    @pytest.mark.parametrize(
        "call",
        [
            pytest.param(lambda registry: registry.search(limit=101), id="search-limit-over-100"),
            pytest.param(lambda registry: registry.search(limit=0), id="search-limit-zero"),
            pytest.param(lambda registry: registry.search(offset=-1), id="search-negative-offset"),
            pytest.param(lambda registry: registry.search_setups(limit=500), id="setups-limit-over-100"),
            pytest.param(lambda registry: registry.search(module_type="unspecified"), id="search-unspecified-type"),
            pytest.param(
                lambda registry: registry.search_setups(statuses=[RegistrySetupStatus.UNSPECIFIED]),
                id="setups-unspecified-status",
            ),
        ],
    )
    async def test_a_search_refused_on_the_wire_is_refused_in_memory(
        self, registry_wire: RegistryWire, call: Callable[[Any], Any]
    ) -> None:
        remote, local = Catalogs.seeded(registry_wire)

        on_the_wire = await Catalogs.outcome(call, remote)
        in_memory = await Catalogs.outcome(call, local)

        if not isinstance(on_the_wire, type):
            pytest.fail("the wire served this search: the case is not a refusal")
        assert isinstance(in_memory, type), f"the fake served what the wire refused with {on_the_wire.__name__}"

    @pytest.mark.parametrize(
        "arguments",
        [
            pytest.param({"module_id": "modules:never-provisioned"}, id="module-not-in-the-catalog"),
            pytest.param({"module_type": RegistryModuleType.UNSPECIFIED}, id="undeclared-type"),
            pytest.param({"schemas": None}, id="no-schemas"),
            pytest.param(
                {"schemas": {key: value for key, value in RegistryWire.SCHEMAS.items() if key != "cost_schema"}},
                id="one-schema-missing",
            ),
            pytest.param({"port": 0}, id="port-zero"),
            pytest.param({"address": ""}, id="no-address"),
            pytest.param({"version": ""}, id="no-version"),
        ],
    )
    async def test_a_registration_refused_on_the_wire_is_refused_in_memory(
        self, registry_wire: RegistryWire, arguments: dict[str, Any]
    ) -> None:
        """Refused means ``None`` or an error, and a catalog that did not change."""
        remote, local = Catalogs.seeded(registry_wire)
        call: dict[str, Any] = {
            "module_id": "modules:alpha",
            "address": "10.9.9.9",
            "port": 50123,
            "version": "2.0.0",
            "module_type": RegistryModuleType.TOOL_MODULE,
            "schemas": RegistryWire.SCHEMAS,
            **arguments,
        }

        on_the_wire = await Catalogs.outcome(lambda registry: registry.register(**call), remote)
        in_memory = await Catalogs.outcome(lambda registry: registry.register(**call), local)

        if on_the_wire is not None and not isinstance(on_the_wire, type):
            pytest.fail("the wire accepted this registration: the case is not a refusal")
        assert in_memory is None or isinstance(in_memory, type), "the fake registered what the wire refused"
        assert sorted(local._modules) == sorted(registry_wire.backend.modules)
        assert local._modules["modules:alpha"].version == "1.0.0"

    async def test_an_accepted_registration_reads_the_same(self, registry_wire: RegistryWire) -> None:
        """The control of the table above: a complete registration of a known module, on both sides.

        The planner is an archetype declared as a service: both rows keep the catalog's type.
        """
        remote, local = Catalogs.seeded(registry_wire)

        on_the_wire = await remote.register(
            "modules:planner", "10.9.9.9", 50123, "2.0.0", RegistryModuleType.SERVICE, "replans", RegistryWire.SCHEMAS
        )
        in_memory = await local.register(
            "modules:planner", "10.9.9.9", 50123, "2.0.0", RegistryModuleType.SERVICE, "replans", RegistryWire.SCHEMAS
        )

        assert on_the_wire is not None
        assert in_memory is not None
        # status: GrpcRegistry reads none from a ModuleDescriptor; only the local store reports it.
        assert in_memory.model_dump(exclude={"status"}) == on_the_wire.model_dump(exclude={"status"})
        assert in_memory.module_type is RegistryModuleType.ARCHETYPE
        # As Horizon: neither the registration nor the heartbeat changes the catalog's status.
        assert (await local.heartbeat("modules:planner")) is (await remote.heartbeat("modules:planner"))
        assert in_memory.status is RegistryModuleStatus.READY
