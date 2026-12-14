"""DefaultRegistry: the in-memory registry a module runs against when no backend is wired.

Every catalog here holds rows that must NOT match next to the one that must, and the matching row
is never the first: a filter that returns everything, or only looks at the first row, fails.
Rows are provisioned with ``add_module``, as the registry's are before any module registers.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest
from pydantic import ValidationError
from tests.services.registry.registry_wire import RegistryWire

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
from digitalkin.modules import ArchetypeModule, ToolModule
from digitalkin.modules._base_module import BaseModule
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError, RegistryServiceError

pytestmark = [pytest.mark.comp_services]


@pytest.fixture
def registry() -> DefaultRegistry:
    return DefaultRegistry("missions:m", "setups:s", "setup_versions:v")


@pytest.fixture
def catalog(registry: DefaultRegistry) -> DefaultRegistry:
    """Five modules; names, documentation, types and tags are spread so every filter splits them."""
    for module in (
        ModuleInfo(
            module_id="m:zeta",
            module_name="zeta crawler",
            module_type=RegistryModuleType.TOOL_MODULE,
            documentation="Fetches PAGES from the web",
            tags=["Web", "crawl"],
        ),
        ModuleInfo(
            module_id="m:planner", module_name="Planner", module_type=RegistryModuleType.ARCHETYPE, tags=["chat"]
        ),
        ModuleInfo(
            module_id="m:alpha",
            module_name="alpha search",
            module_type=RegistryModuleType.TOOL_MODULE,
            documentation="semantic search over documents",
            tags=["RAG", "web"],
        ),
        ModuleInfo(
            module_id="m:voice",
            module_name="Brand voice",
            module_type=RegistryModuleType.SERVICE,
            documentation="tone of the planner's answers",
        ),
        ModuleInfo(module_id="m:untyped", module_name="mystery", documentation="pages of nothing"),
    ):
        registry.add_module(module)
    return registry


@pytest.fixture
def setups(registry: DefaultRegistry) -> DefaultRegistry:
    """Five setups over three modules; the secret-bearing one is in the middle."""
    for setup in (
        SetupInfo(
            setup_id="setups:zeta",
            name="zeta default",
            documentation="crawls the public web",
            status=RegistrySetupStatus.READY,
            visibility=RegistryVisibility.PUBLIC,
            module_id="m:zeta",
            module_name="zeta crawler",
            module_type=RegistryModuleType.TOOL_MODULE,
            tags=["Web"],
        ),
        SetupInfo(
            setup_id="setups:planner-draft",
            name="Planner draft",
            status=RegistrySetupStatus.DRAFT,
            visibility=RegistryVisibility.PRIVATE,
            module_id="m:planner",
            module_type=RegistryModuleType.ARCHETYPE,
        ),
        SetupInfo(
            setup_id="setups:voice-fr",
            name="Voice FR",
            documentation="french brand voice for the Planner",
            status=RegistrySetupStatus.CONFIGURATION_SUCCEEDED,
            visibility=RegistryVisibility.INTERNAL,
            organization_id="organizations:acme",
            module_id="m:voice",
            module_name="Brand voice",
            module_type=RegistryModuleType.SERVICE,
            setup_version_id="setup_versions:voice-fr-3",
            setup_version="3.1.0",
            tags=["brand", "FR"],
            config={"api_key": "sk-live-secret", "tone": "warm"},
        ),
        SetupInfo(
            setup_id="setups:alpha",
            name="alpha tuned",
            status=RegistrySetupStatus.READY,
            visibility=RegistryVisibility.PRIVATE,
            module_id="m:zeta",
            module_type=RegistryModuleType.TOOL_MODULE,
            tags=["rag", "web"],
        ),
        SetupInfo(setup_id="setups:bare", name="bare"),
    ):
        registry.add_setup(setup)
    return registry


@pytest.mark.lifecycle
class TestRegistration:
    """Register, re-register, heartbeat and deregister on the local store."""

    async def test_a_registration_updates_the_provisioned_row_and_returns_it(self, registry: DefaultRegistry) -> None:
        """Endpoint, version and documentation change; name, tags and type are the catalog's."""
        registry.add_module(
            ModuleInfo(module_id="m:other", module_name="other", module_type=RegistryModuleType.SERVICE)
        )
        registry.add_module(
            ModuleInfo(module_id="m:tool", module_name="Tool", module_type=RegistryModuleType.TOOL_MODULE, tags=["t"])
        )

        returned = await registry.register(
            "m:tool", "10.0.0.2", 50051, "1.2.0", RegistryModuleType.TOOL_MODULE, "does things", RegistryWire.SCHEMAS
        )

        discovered = await registry.discover_by_id("m:tool")
        assert discovered.model_dump() == {
            "module_id": "m:tool",
            "module_type": RegistryModuleType.TOOL_MODULE,
            "address": "10.0.0.2",
            "port": 50051,
            "version": "1.2.0",
            "module_name": "Tool",
            "documentation": "does things",
            # As Horizon (module.repository.ts register): the status is the platform's, a registration keeps it.
            "status": None,
            "tags": ["t"],
        }
        assert returned == discovered
        assert (await registry.discover_by_id("m:other")).model_dump() == ModuleInfo(
            module_id="m:other", module_name="other", module_type=RegistryModuleType.SERVICE
        ).model_dump()

    async def test_a_module_the_catalog_does_not_hold_is_refused_and_not_created(
        self, catalog: DefaultRegistry, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The module "must already exist in the registry database": None, as ``GrpcRegistry`` answers."""
        before = [module.model_dump() for module in await catalog.search()]

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            registered = await catalog.register(
                "m:never", "10.0.0.2", 50051, "1.2.0", RegistryModuleType.TOOL_MODULE, "", RegistryWire.SCHEMAS
            )

        assert registered is None
        assert "m:never" not in catalog._modules
        assert [module.model_dump() for module in await catalog.search()] == before
        assert "[VALIDATE REGISTRY-LOCAL-STRICT] registration of m:never refused: not in the catalog" in caplog.text

    @pytest.mark.parametrize(
        ("arguments", "logged"),
        [
            pytest.param(
                {"module_type": RegistryModuleType.UNSPECIFIED},
                "module_type UNSPECIFIED, missing schemas []",
                id="undeclared-type",
            ),
            pytest.param(
                {"schemas": None},
                "module_type TOOL_MODULE, missing schemas ['config_setup_schema', 'cost_schema', 'input_schema', 'output_schema', "
                "'secret_schema', 'select_input_schema', 'setup_schema']",
                id="no-schemas",
            ),
            pytest.param(
                {"schemas": {key: value for key, value in RegistryWire.SCHEMAS.items() if key != "cost_schema"}},
                "module_type TOOL_MODULE, missing schemas ['cost_schema']",
                id="one-schema-missing",
            ),
        ],
    )
    async def test_a_registration_the_registry_rules_refuse_is_an_error_and_changes_nothing(
        self, catalog: DefaultRegistry, caplog: pytest.LogCaptureFixture, arguments: dict[str, Any], logged: str
    ) -> None:
        """The registry requires a declared type and the seven schemas, even for a module it holds."""
        held = (await catalog.discover_by_id("m:alpha")).model_dump()
        call: dict[str, Any] = {
            "module_id": "m:alpha",
            "address": "10.0.0.3",
            "port": 50052,
            "version": "1.3.0",
            "module_type": RegistryModuleType.TOOL_MODULE,
            "schemas": RegistryWire.SCHEMAS,
            **arguments,
        }

        with caplog.at_level(logging.WARNING, logger="digitalkin"), pytest.raises(RegistryServiceError) as refused:
            await catalog.register(**call)

        assert "Registration of 'm:alpha' refused" in str(refused.value)
        assert f"[VALIDATE REGISTRY-LOCAL-STRICT] registration of m:alpha refused: {logged}" in caplog.text
        assert (await catalog.discover_by_id("m:alpha")).model_dump() == held

    @pytest.mark.parametrize(
        ("declared", "documentation", "expected_documentation"),
        [
            # An empty documentation keeps what the row already holds; a declared type never moves it.
            (RegistryModuleType.TOOL_MODULE, "", "first text"),
            (RegistryModuleType.SERVICE, "", "first text"),
            (RegistryModuleType.TOOL_MODULE, "second text", "second text"),
            (RegistryModuleType.ARCHETYPE, "second text", "second text"),
        ],
    )
    async def test_a_re_registration_moves_the_endpoint_and_keeps_the_type_of_the_row(
        self,
        registry: DefaultRegistry,
        declared: RegistryModuleType,
        documentation: str,
        expected_documentation: str,
    ) -> None:
        registry.add_module(
            ModuleInfo(module_id="m:tool", module_name="tool", module_type=RegistryModuleType.TOOL_MODULE)
        )
        registry.add_module(
            ModuleInfo(module_id="m:bystander", module_name="bystander", module_type=RegistryModuleType.SERVICE)
        )
        await registry.register(
            "m:tool", "10.0.0.2", 50051, "1.2.0", RegistryModuleType.TOOL_MODULE, "first text", RegistryWire.SCHEMAS
        )
        await registry.register(
            "m:bystander", "10.0.0.9", 9, "9.9.9", RegistryModuleType.SERVICE, "bystander text", RegistryWire.SCHEMAS
        )

        await registry.register("m:tool", "10.0.0.3", 50052, "1.3.0", declared, documentation, RegistryWire.SCHEMAS)

        moved = await registry.discover_by_id("m:tool")
        assert (moved.address, moved.port, moved.version) == ("10.0.0.3", 50052, "1.3.0")
        assert (moved.module_type, moved.documentation) == (RegistryModuleType.TOOL_MODULE, expected_documentation)
        bystander = await registry.discover_by_id("m:bystander")
        assert (bystander.address, bystander.port, bystander.version, bystander.documentation) == (
            "10.0.0.9",
            9,
            "9.9.9",
            "bystander text",
        )

    async def test_a_re_registration_keeps_the_tags_of_the_row(self, catalog: DefaultRegistry) -> None:
        """Registration "updates its address/port/version and declares its type": nothing else."""
        await catalog.register(
            "m:alpha", "10.0.0.3", 50052, "1.3.0", RegistryModuleType.TOOL_MODULE, "", RegistryWire.SCHEMAS
        )

        assert (await catalog.discover_by_id("m:alpha")).tags == ["RAG", "web"]
        assert [m.module_id for m in await catalog.search(tags=["rag"])] == ["m:alpha"]

    async def test_a_heartbeat_answers_the_stored_status_and_changes_nothing(self, catalog: DefaultRegistry) -> None:
        """As Horizon (registry/index.ts heartbeat): the stored status is answered, never set."""
        before = (await catalog.discover_by_id("m:alpha")).model_dump()
        assert before["status"] is None

        assert await catalog.heartbeat("m:alpha") is RegistryModuleStatus.UNSPECIFIED
        assert (await catalog.discover_by_id("m:alpha")).model_dump() == before

        catalog._modules["m:zeta"].status = RegistryModuleStatus.READY
        assert await catalog.heartbeat("m:zeta") is RegistryModuleStatus.READY
        assert (await catalog.discover_by_id("m:zeta")).status is RegistryModuleStatus.READY

    @pytest.mark.parametrize("call", ["discover_by_id", "heartbeat"])
    async def test_an_unknown_module_is_module_not_found(self, catalog: DefaultRegistry, call: str) -> None:
        with pytest.raises(RegistryModuleNotFoundError) as missing:
            await (catalog.discover_by_id("m:never") if call == "discover_by_id" else catalog.heartbeat("m:never"))

        assert str(missing.value) == "Module 'm:never' not found in registry"
        assert isinstance(missing.value, RegistryServiceError)
        assert "m:never" not in catalog._modules

    async def test_deregistering_removes_that_row_only(self, catalog: DefaultRegistry) -> None:
        assert await catalog.deregister("m:alpha") is True
        assert await catalog.deregister("m:alpha") is False
        assert await catalog.deregister("m:never") is False

        with pytest.raises(RegistryModuleNotFoundError):
            await catalog.discover_by_id("m:alpha")
        assert [m.module_id for m in await catalog.search()] == ["m:zeta", "m:planner", "m:voice", "m:untyped"]


@pytest.mark.edge_case
class TestModuleSearch:
    """Filters, ordering and paging of the module catalog."""

    @pytest.mark.parametrize(
        ("arguments", "found"),
        [
            ({}, ["m:zeta", "m:planner", "m:alpha", "m:voice", "m:untyped"]),
            # Free text reads the name AND the documentation, whatever the case.
            ({"name": "SEARCH"}, ["m:alpha"]),
            ({"name": "pages"}, ["m:zeta", "m:untyped"]),
            ({"name": "planner"}, ["m:planner", "m:voice"]),
            ({"name": "nothing matches this"}, []),
            ({"module_type": "tool_module"}, ["m:zeta", "m:alpha"]),
            ({"module_type": "service"}, ["m:voice"]),
            ({"module_type": "archetype", "name": "planner"}, ["m:planner"]),
            # Any one of the tags is enough, whatever the case; an untagged module never matches.
            ({"tags": ["WEB"]}, ["m:zeta", "m:alpha"]),
            ({"tags": ["rag", "chat"]}, ["m:planner", "m:alpha"]),
            ({"tags": ["absent"]}, []),
            ({"tags": ["web"], "name": "semantic"}, ["m:alpha"]),
            ({"tags": []}, ["m:zeta", "m:planner", "m:alpha", "m:voice", "m:untyped"]),
        ],
    )
    async def test_a_filter_keeps_exactly_the_matching_modules_in_catalog_order(
        self, catalog: DefaultRegistry, arguments: dict[str, Any], found: list[str]
    ) -> None:
        assert [module.module_id for module in await catalog.search(**arguments)] == found

    @pytest.mark.parametrize(
        ("arguments", "found"),
        [
            # Case-insensitive: "Brand voice" and "Planner" sort among the lower-case names.
            ({"sort_by": RegistrySortBy.NAME}, ["m:alpha", "m:voice", "m:untyped", "m:planner", "m:zeta"]),
            (
                {"sort_by": RegistrySortBy.NAME, "descending": True},
                ["m:zeta", "m:planner", "m:untyped", "m:voice", "m:alpha"],
            ),
            # No timestamps are kept: the other keys fall back to catalog order, whatever the direction.
            (
                {"sort_by": RegistrySortBy.CREATED_AT, "descending": True},
                ["m:zeta", "m:planner", "m:alpha", "m:voice", "m:untyped"],
            ),
            (
                {"sort_by": RegistrySortBy.UNSPECIFIED, "descending": True},
                ["m:zeta", "m:planner", "m:alpha", "m:voice", "m:untyped"],
            ),
            # The window is cut after the filter and the sort.
            ({"sort_by": RegistrySortBy.NAME, "limit": 2, "offset": 1}, ["m:voice", "m:untyped"]),
            ({"sort_by": RegistrySortBy.NAME, "descending": True, "limit": 2, "offset": 3}, ["m:voice", "m:alpha"]),
            ({"module_type": "tool_module", "sort_by": RegistrySortBy.NAME, "limit": 1, "offset": 1}, ["m:zeta"]),
            ({"limit": 2}, ["m:zeta", "m:planner"]),
            ({"offset": 4, "limit": 5}, ["m:untyped"]),
            ({"offset": 5}, []),
        ],
    )
    async def test_a_page_is_ordered_then_cut(
        self, catalog: DefaultRegistry, arguments: dict[str, Any], found: list[str]
    ) -> None:
        assert [module.module_id for module in await catalog.search(**arguments)] == found

    @pytest.mark.parametrize(
        ("view", "module_class", "found"),
        [
            ("search_tools", ToolModule, ["m:zeta", "m:alpha", "m:new"]),
            ("search_kins", ArchetypeModule, ["m:planner", "m:new"]),
        ],
    )
    async def test_a_module_class_lands_in_the_view_of_its_registry_type(
        self, catalog: DefaultRegistry, view: str, module_class: type[BaseModule], found: list[str]
    ) -> None:
        """A module provisioned with its class's ``registry_type`` registers into the view of that type."""
        catalog.add_module(ModuleInfo(module_id="m:new", module_name="new", module_type=module_class.registry_type))
        await catalog.register(
            "m:new", "10.0.0.7", 50070, "1.0.0", module_class.registry_type, "", RegistryWire.SCHEMAS
        )

        views = {
            "search_tools": await catalog.search_tools(),
            "search_kins": await catalog.search_kins(),
            "search_services": await catalog.search_services(),
        }

        assert [module.module_id for module in views.pop(view)] == found
        assert all("m:new" not in [module.module_id for module in other] for other in views.values())

    async def test_a_module_of_undeclared_type_is_in_no_typed_view_and_cannot_register(
        self, catalog: DefaultRegistry
    ) -> None:
        """A row without a type is listed by a plain search only; ``BaseModule`` declares none, so it cannot register."""
        typed = [*await catalog.search_tools(), *await catalog.search_kins(), *await catalog.search_services()]

        assert BaseModule.registry_type is RegistryModuleType.UNSPECIFIED
        assert sorted(module.module_id for module in typed) == ["m:alpha", "m:planner", "m:voice", "m:zeta"]
        assert "m:untyped" in [module.module_id for module in await catalog.search()]
        with pytest.raises(RegistryServiceError):
            await catalog.register(
                "m:untyped", "10.0.0.7", 50070, "1.0.0", BaseModule.registry_type, "", RegistryWire.SCHEMAS
            )

    async def test_a_typed_view_forwards_every_other_argument(self, catalog: DefaultRegistry) -> None:
        """The type narrows what the name, the tags, the order and the window then work on."""
        assert [m.module_id for m in await catalog.search_tools(name="semantic")] == ["m:alpha"]
        # "planner" names an archetype and a service's documentation: neither is a tool.
        assert await catalog.search_tools(name="planner") == []
        assert [m.module_id for m in await catalog.search_tools(tags=["CRAWL"])] == ["m:zeta"]
        assert [m.module_id for m in await catalog.search_tools(sort_by=RegistrySortBy.NAME, limit=1, offset=1)] == [
            "m:zeta"
        ]
        assert [
            m.module_id
            for m in await catalog.search_tools(sort_by=RegistrySortBy.NAME, limit=1, offset=1, descending=True)
        ] == ["m:alpha"]
        assert [m.module_id for m in await catalog.search_kins(name="PLAN", tags=["chat"])] == ["m:planner"]
        assert [m.module_id for m in await catalog.search_services(name="tone")] == ["m:voice"]


@pytest.mark.contract
class TestSetups:
    """The setup store: full reads by id, search-safe summaries by filter."""

    async def test_a_setup_is_read_whole_by_id_and_a_missing_one_is_none(self, setups: DefaultRegistry) -> None:
        setup = await setups.get_setup("setups:voice-fr")

        assert setup is not None
        assert (setup.name, setup.config, setup.setup_version) == (
            "Voice FR",
            {"api_key": "sk-live-secret", "tone": "warm"},
            "3.1.0",
        )
        assert await setups.get_setup("setups:never") is None

    async def test_adding_a_setup_again_replaces_it(self, setups: DefaultRegistry) -> None:
        setups.add_setup(SetupInfo(setup_id="setups:voice-fr", name="Voice FR v2", config={"tone": "dry"}))

        replaced = await setups.get_setup("setups:voice-fr")
        assert replaced is not None
        assert (replaced.name, replaced.config, replaced.tags) == ("Voice FR v2", {"tone": "dry"}, [])
        assert len(await setups.search_setups()) == 5

    @pytest.mark.parametrize(
        ("setup_id", "content"),
        [
            ("setups:voice-fr", {"api_key": "sk-live-secret", "tone": "warm"}),
            ("setups:zeta", None),
            ("setups:never", None),
        ],
    )
    async def test_a_service_setup_is_its_config_or_none(
        self, setups: DefaultRegistry, setup_id: str, content: dict[str, Any] | None
    ) -> None:
        assert await setups.get_service_setup(setup_id) == content

    @pytest.mark.parametrize(
        ("arguments", "found"),
        [
            ({}, ["setups:zeta", "setups:planner-draft", "setups:voice-fr", "setups:alpha", "setups:bare"]),
            ({"query": "PLANNER"}, ["setups:planner-draft", "setups:voice-fr"]),
            ({"query": "public web"}, ["setups:zeta"]),
            ({"setup_ids": ["setups:alpha", "setups:never", "setups:zeta"]}, ["setups:zeta", "setups:alpha"]),
            ({"module_ids": ["m:zeta"]}, ["setups:zeta", "setups:alpha"]),
            ({"module_ids": ["m:voice", "m:planner"]}, ["setups:planner-draft", "setups:voice-fr"]),
            ({"module_types": [RegistryModuleType.TOOL_MODULE]}, ["setups:zeta", "setups:alpha"]),
            (
                {"module_types": [RegistryModuleType.SERVICE, RegistryModuleType.ARCHETYPE]},
                ["setups:planner-draft", "setups:voice-fr"],
            ),
            ({"statuses": [RegistrySetupStatus.READY]}, ["setups:zeta", "setups:alpha"]),
            (
                {"statuses": [RegistrySetupStatus.CONFIGURATION_SUCCEEDED, RegistrySetupStatus.DRAFT]},
                ["setups:planner-draft", "setups:voice-fr"],
            ),
            ({"visibilities": [RegistryVisibility.PRIVATE]}, ["setups:planner-draft", "setups:alpha"]),
            ({"tags": ["WEB"]}, ["setups:zeta", "setups:alpha"]),
            ({"tags": ["fr", "rag"]}, ["setups:voice-fr", "setups:alpha"]),
            # Filters combine: each one narrows what the others left.
            (
                {"statuses": [RegistrySetupStatus.READY], "visibilities": [RegistryVisibility.PRIVATE]},
                ["setups:alpha"],
            ),
            ({"module_ids": ["m:zeta"], "tags": ["rag"], "query": "tuned"}, ["setups:alpha"]),
            ({"module_ids": ["m:zeta"], "statuses": [RegistrySetupStatus.DRAFT]}, []),
            # An empty list is no filter.
            (
                {"setup_ids": [], "statuses": [], "tags": []},
                ["setups:zeta", "setups:planner-draft", "setups:voice-fr", "setups:alpha", "setups:bare"],
            ),
            (
                {"sort_by": RegistrySortBy.NAME},
                ["setups:alpha", "setups:bare", "setups:planner-draft", "setups:voice-fr", "setups:zeta"],
            ),
            (
                {"sort_by": RegistrySortBy.NAME, "descending": True, "limit": 2, "offset": 1},
                ["setups:voice-fr", "setups:planner-draft"],
            ),
            ({"tags": ["web"], "sort_by": RegistrySortBy.NAME, "limit": 1}, ["setups:alpha"]),
            ({"limit": 2, "offset": 2}, ["setups:voice-fr", "setups:alpha"]),
            ({"offset": 5}, []),
        ],
    )
    async def test_a_search_keeps_exactly_the_matching_setups(
        self, setups: DefaultRegistry, arguments: dict[str, Any], found: list[str]
    ) -> None:
        assert [summary.setup_id for summary in await setups.search_setups(**arguments)] == found


@pytest.mark.security
class TestSearchNeverCarriesConfig:
    """A search result cannot leak a configuration value, by type and by content."""

    async def test_a_summary_holds_the_catalog_fields_and_nothing_of_the_config(self, setups: DefaultRegistry) -> None:
        (summary,) = await setups.search_setups(setup_ids=["setups:voice-fr"])

        assert type(summary) is SetupSummary
        assert summary.model_dump() == {
            "setup_id": "setups:voice-fr",
            "name": "Voice FR",
            "documentation": "french brand voice for the Planner",
            "status": RegistrySetupStatus.CONFIGURATION_SUCCEEDED,
            "visibility": RegistryVisibility.INTERNAL,
            "organization_id": "organizations:acme",
            "module_id": "m:voice",
            "module_name": "Brand voice",
            "module_type": RegistryModuleType.SERVICE,
            "setup_version_id": "setup_versions:voice-fr-3",
            "setup_version": "3.1.0",
            # No map is derived from the config: its keys and values stay out of a search result.
            "structure": {},
            "tags": ["brand", "FR"],
        }
        every = await setups.search_setups()
        assert "sk-live-secret" not in repr(every)
        assert "api_key" not in repr(every)


@pytest.mark.regression
class TestLegacyModuleTypeVocabulary:
    """Setup contents written by older releases carry ``tool`` / ``kin``; they still validate."""

    @pytest.mark.parametrize(
        ("stored", "expected", "warned"),
        [
            ("tool", RegistryModuleType.TOOL_MODULE, ["legacy module_type 'tool' normalized to 'tool_module'"]),
            ("kin", RegistryModuleType.ARCHETYPE, ["legacy module_type 'kin' normalized to 'archetype'"]),
            ("tool_module", RegistryModuleType.TOOL_MODULE, []),
            ("archetype", RegistryModuleType.ARCHETYPE, []),
            ("service", RegistryModuleType.SERVICE, []),
            (RegistryModuleType.SERVICE, RegistryModuleType.SERVICE, []),
        ],
    )
    def test_a_persisted_entry_validates_to_the_current_member(
        self,
        caplog: pytest.LogCaptureFixture,
        stored: object,
        expected: RegistryModuleType,
        warned: list[str],
    ) -> None:
        """Read the way a persisted ``resolved_tools`` entry is: a dict through ``model_validate``."""
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            entry = ModuleInfo.model_validate({"module_id": "m:old", "address": "h", "port": 1, "module_type": stored})

        assert entry.module_type is expected
        assert entry.model_dump(mode="json")["module_type"] == expected.value
        assert [r.getMessage() for r in caplog.records if "legacy module_type" in r.getMessage()] == warned

    @pytest.mark.parametrize("stored", ["Tool", "KIN", "tools", "module", "", 2])
    def test_only_the_two_exact_legacy_words_are_tolerated(self, stored: object) -> None:
        with pytest.raises(ValidationError, match="module_type"):
            ModuleInfo.model_validate({"module_id": "m:old", "module_type": stored})
