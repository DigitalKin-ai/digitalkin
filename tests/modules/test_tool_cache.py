"""ToolCache layers, ToolModuleInfo extraction from a peer's schema, and the lifetime of ``resolved_tools``.

Schemas are the ones a module publishes (utility protocols and nested models included) read back through a
protobuf Struct as ``GrpcCommunication`` hands them over, plus shapes only another peer would send. The cache,
the setup and the ``ModuleContext`` are the real objects; the registry and the remote module are the fakes.
"""

import json
import re
from typing import Any, ClassVar

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from tests.modules.tool_slice_support import (
    Contexts,
    InMemoryRegistry,
    LogTap,
    SchemaCommunication,
    Schemas,
    SearchEditInput,
    ThreeTriggerInput,
)

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.module.tool_cache import ToolCache, ToolDefinition, ToolModuleInfo
from digitalkin.models.module.tool_reference import ToolReference, ToolSelection
from digitalkin.models.services.registry import ModuleInfo, RegistryModuleType, SetupInfo

pytestmark = [pytest.mark.comp_modules]

DOCS, FILES, GHOST, ORPHAN = "setups:docs", "setups:files", "setups:ghost", "setups:orphan"


class Tools:
    @staticmethod
    def info(setup_id: str, name: str = "Tool", *functions: str) -> ToolModuleInfo:
        return ToolModuleInfo(
            module_id=f"modules:{name.lower()}",
            setup_id=setup_id,
            tool_name=name,
            tools=[ToolDefinition(name=function, description=function) for function in functions],
        )

    @staticmethod
    def by_name(tools: list[ToolDefinition]) -> dict[str, ToolDefinition]:
        return {tool.name: tool for tool in tools}


@pytest.fixture
def registry() -> InMemoryRegistry:
    reg = InMemoryRegistry()
    reg.add_tool(DOCS, "modules:rag", "Doc Search", port=50051, version="1.2.0", tags=["rag", "search"])
    reg.add_tool(FILES, "modules:files", "File Manager", port=50052, version="2.0.0")
    reg.setups[ORPHAN] = SetupInfo(setup_id=ORPHAN, name="Orphan", module_id="modules:gone")
    return reg


@pytest.fixture
def communication() -> SchemaCommunication:
    return SchemaCommunication(
        {
            "modules:rag": Schemas.through_struct(Schemas.published(SearchEditInput)),
            "modules:files": Schemas.through_struct(Schemas.published(ThreeTriggerInput)),
        },
        cost={"search": {"rate": 0.25, "unit": "call"}},
    )


@pytest.mark.unit
class TestToolCacheLayers:
    """``declared`` and ``dynamic`` are two mappings keyed by setup_id; reads merge them, ``dynamic`` winning."""

    @staticmethod
    def filled() -> tuple[ToolCache, dict[str, ToolModuleInfo]]:
        made = {
            "declared-a": Tools.info("setups:a", "Declared A"),
            "declared-shared": Tools.info("setups:shared", "Declared Shared"),
            "dynamic-shared": Tools.info("setups:shared", "Loaded Shared"),
            "dynamic-z": Tools.info("setups:z", "Loaded Z"),
        }
        cache = ToolCache()
        cache.add(made["declared-a"])
        cache.add(made["declared-shared"])
        cache.add_dynamic(made["dynamic-z"])
        cache.add_dynamic(made["dynamic-shared"])
        return cache, made

    def test_each_writer_fills_its_own_layer_under_the_setup_id(self) -> None:
        cache, made = self.filled()

        assert cache.declared == {"setups:a": made["declared-a"], "setups:shared": made["declared-shared"]}
        assert cache.dynamic == {"setups:z": made["dynamic-z"], "setups:shared": made["dynamic-shared"]}

    def test_reads_prefer_the_mission_layer_and_fall_back_to_the_declared_one(self) -> None:
        cache, made = self.filled()

        assert cache.get("setups:shared") is made["dynamic-shared"]
        assert cache.get("setups:a") is made["declared-a"]
        assert cache.get("setups:z") is made["dynamic-z"]
        assert cache.get("setups:missing") is None
        assert cache.get("Declared A") is None  # the key is the setup_id, never the tool name
        assert {sid: info.tool_name for sid, info in cache.entries.items()} == {
            "setups:a": "Declared A",
            "setups:shared": "Loaded Shared",
            "setups:z": "Loaded Z",
        }
        assert cache.list_tools() == ["setups:a", "setups:shared", "setups:z"]

    def test_entries_is_a_fresh_view_that_cannot_write_to_either_layer(self) -> None:
        cache, _ = self.filled()

        view = cache.entries
        view["setups:injected"] = Tools.info("setups:injected")
        del view["setups:a"]

        assert sorted(cache.declared) == ["setups:a", "setups:shared"]
        assert sorted(cache.dynamic) == ["setups:shared", "setups:z"]
        assert sorted(cache.entries) == ["setups:a", "setups:shared", "setups:z"]

    @pytest.mark.parametrize("filled_layer", ["declared", "dynamic"])
    def test_entries_of_a_cache_with_a_single_layer_is_still_a_copy(self, filled_layer: str) -> None:
        """The servicer's shared cache holds declared tools only: handing out its mapping would let a mission write it."""
        cache = ToolCache()
        for info in (Tools.info("setups:a"), Tools.info("setups:b")):
            cache.add(info) if filled_layer == "declared" else cache.add_dynamic(info)

        view = cache.entries
        view["setups:injected"] = Tools.info("setups:injected")
        del view["setups:a"]

        assert view is not cache.declared
        assert view is not cache.dynamic
        assert (sorted(cache.declared), sorted(cache.dynamic)) == (
            (["setups:a", "setups:b"], []) if filled_layer == "declared" else ([], ["setups:a", "setups:b"])
        )
        assert cache.list_tools() == ["setups:a", "setups:b"]

    def test_two_setups_of_one_tool_coexist_and_a_setup_added_again_is_replaced(self) -> None:
        cache = ToolCache()
        first, twin, newer = (
            Tools.info("setups:1", "Same"),
            Tools.info("setups:2", "Same"),
            Tools.info("setups:1", "Same", "f"),
        )
        cache.add(first)
        cache.add(twin)
        cache.add(newer)

        assert cache.declared == {"setups:1": newer, "setups:2": twin}
        assert cache.get("setups:1") is newer

    def test_clear_empties_both_layers(self) -> None:
        cache, _ = self.filled()

        cache.clear()

        assert (cache.declared, cache.dynamic, cache.entries, cache.list_tools()) == ({}, {}, {}, [])


@pytest.mark.security
class TestMissionView:
    """A mission's loads are private: nothing written through a view reaches the shared cache or another mission."""

    def test_a_view_reuses_the_declared_tools_but_not_the_mapping(self) -> None:
        shared = ToolCache()
        declared = [Tools.info("setups:a"), Tools.info("setups:b")]
        for info in declared:
            shared.add(info)

        view = shared.mission_view()

        assert [view.declared["setups:a"], view.declared["setups:b"]] == declared
        assert view.declared["setups:b"] is declared[1]
        assert view.declared is not shared.declared
        assert view.dynamic == {}

    def test_nothing_a_mission_does_to_its_view_reaches_the_shared_cache_or_its_sibling(self) -> None:
        shared = ToolCache()
        shared.add(Tools.info("setups:a"))
        shared.add(Tools.info("setups:b"))
        mission_a, mission_b = shared.mission_view(), shared.mission_view()

        mission_a.add_dynamic(Tools.info("setups:loaded-by-a"))
        mission_a.add(Tools.info("setups:declared-by-a"))
        mission_b.add_dynamic(Tools.info("setups:a", "Override By B"))
        mission_b.clear()

        assert sorted(mission_a.entries) == ["setups:a", "setups:b", "setups:declared-by-a", "setups:loaded-by-a"]
        assert mission_a.get("setups:a").tool_name == "Tool"
        assert mission_b.entries == {}
        assert sorted(shared.declared) == ["setups:a", "setups:b"]
        assert shared.dynamic == {}

    def test_a_view_never_inherits_the_runtime_loads_of_the_cache_it_is_built_from(self) -> None:
        """A view of a mission's own cache (or of a shared cache something wrote to) starts with no load."""
        source = ToolCache()
        source.add(Tools.info("setups:a", "Declared"))
        source.add_dynamic(Tools.info("setups:loaded-elsewhere", "Loaded Elsewhere"))
        source.add_dynamic(Tools.info("setups:a", "Override Elsewhere"))

        unseeded, seeded = source.mission_view(), source.mission_view({"setups:x": Tools.info("setups:x", "Seed")})

        assert unseeded.dynamic == {}
        assert {sid: info.tool_name for sid, info in unseeded.entries.items()} == {"setups:a": "Declared"}
        assert unseeded.get("setups:loaded-elsewhere") is None
        assert {sid: info.tool_name for sid, info in seeded.entries.items()} == {
            "setups:a": "Declared",
            "setups:x": "Seed",
        }
        assert sorted(source.dynamic) == ["setups:a", "setups:loaded-elsewhere"]

    def test_a_view_is_seeded_with_the_tools_already_resolved_for_its_mission(self) -> None:
        shared = ToolCache()
        shared.add(Tools.info("setups:a", "Declared"))
        seed = {"setups:a": Tools.info("setups:a", "Loaded"), "setups:x": Tools.info("setups:x", "Loaded X")}

        view = shared.mission_view(dict(seed))

        assert view.dynamic == seed
        assert view.get("setups:a").tool_name == "Loaded"
        assert shared.dynamic == {}

    def test_an_empty_seed_gives_each_mission_its_own_layer(self) -> None:
        shared = ToolCache()
        empty: dict[str, ToolModuleInfo] = {}

        mission_a, mission_b = shared.mission_view(empty), shared.mission_view(empty)
        mission_a.add_dynamic(Tools.info("setups:loaded-by-a"))

        assert mission_b.dynamic == {}
        assert empty == {}

    def test_two_missions_seeded_from_the_same_tools_do_not_share_later_loads(self) -> None:
        shared = ToolCache()
        seed = {"setups:x": Tools.info("setups:x")}

        mission_a, mission_b = shared.mission_view(seed), shared.mission_view(seed)
        mission_a.add_dynamic(Tools.info("setups:loaded-by-a"))

        assert sorted(mission_b.dynamic) == ["setups:x"]
        assert sorted(seed) == ["setups:x"]


@pytest.mark.unit
class TestSlug:
    """``slug``: the tool name as a lowercase identifier."""

    @pytest.mark.parametrize(
        ("tool_name", "slug"),
        [
            ("Google Search", "google_search"),
            ("my_tool", "my_tool"),
            ("Tool (v2.0)", "tool_v2_0"),
            ("  My   Tool -- Name!  ", "my_tool_name"),
            ("DuckDuckGo", "duckduckgo"),
            ("RAG/Search+Rerank", "rag_search_rerank"),
            ("3D Printer #2", "3d_printer_2"),
            ("Café Müller", "caf_m_ller"),
        ],
    )
    def test_slug_of(self, tool_name: str, slug: str) -> None:
        info = ToolModuleInfo(module_id="modules:m", setup_id="setups:never-in-the-slug", tool_name=tool_name)

        assert info.slug == slug

    @pytest.mark.parametrize("tool_name", ["検索", "Ω", "___"])
    def test_a_name_without_an_ascii_letter_or_digit_still_slugs_to_an_identifier(self, tool_name: str) -> None:
        assert ToolModuleInfo(tool_name=tool_name).slug.isidentifier()


@pytest.mark.property
class TestSlugInvariants:
    @given(tool_name=st.text(max_size=60))
    @settings(max_examples=300, deadline=None)
    def test_a_slug_is_a_stable_lowercase_identifier(self, tool_name: str) -> None:
        slug = ToolModuleInfo(tool_name=tool_name).slug

        assert re.fullmatch(r"(?:[a-z0-9]+(?:_[a-z0-9]+)*)?", slug)
        assert ToolModuleInfo(tool_name=slug).slug == slug

    @given(
        words=st.lists(st.from_regex(r"[A-Za-z0-9]{1,8}", fullmatch=True), min_size=1, max_size=5),
        sep=st.sampled_from([" ", "-", " / ", "__", ". "]),
    )
    @settings(max_examples=200, deadline=None)
    def test_every_alphanumeric_word_survives_in_order(self, words: list[str], sep: str) -> None:
        assert ToolModuleInfo(tool_name=sep.join(words)).slug == "_".join(word.lower() for word in words)


@pytest.mark.wire
class TestExtractToolsFromPeerSchema:
    """Tool definitions read from the input schema a remote module answers."""

    SEARCH_PARAMETERS: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {
            "q": {"type": "string", "title": "Q", "description": "Query text"},
            "filters": {
                "anyOf": [
                    {
                        "type": "object",
                        "title": "SearchFilters",
                        "description": "Narrow a search.",
                        "properties": {
                            "lang": {"type": "string", "title": "Lang", "default": "en"},
                            "limit": {"type": "integer", "title": "Limit", "default": 5, "minimum": 1},
                        },
                    },
                    {"type": "null"},
                ],
                "default": None,
            },
        },
        "required": ["q"],
    }
    EDIT_PARAMETERS: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {
            "payload": {"type": "string", "title": "Payload"},
            "dry_run": {"type": "boolean", "title": "Dry Run", "default": False},
        },
        "required": ["payload"],
    }

    @pytest.mark.parametrize("over_the_wire", [True, False], ids=["through-a-protobuf-struct", "in-process"])
    def test_a_published_module_schema_yields_its_triggers_only(self, over_the_wire: bool) -> None:
        payload = Schemas.published(ThreeTriggerInput)
        if over_the_wire:
            payload = Schemas.through_struct(payload)
        # The published schema also carries the SDK's healthcheck inputs, the nested filter model and cost limits.
        assert {"HealthcheckPingInput", "SearchFilters", "SearchTrigger"} <= set(payload["json_schema"]["$defs"])

        tools = Tools.by_name(ToolModuleInfo.extract_tools_from_schema(payload["json_schema"]))

        assert sorted(tools) == ["edit", "list_files", "search"]
        assert tools["search"].model_dump() == {
            "name": "search",
            "description": "Search the documents.",
            "display_name": "Search documents",
            "parameters_schema": self.SEARCH_PARAMETERS,
        }
        assert tools["edit"].model_dump() == {
            "name": "edit",
            "description": "",
            "display_name": None,
            "parameters_schema": self.EDIT_PARAMETERS,
        }
        assert tools["list_files"].model_dump() == {
            "name": "list_files",
            "description": "List the files.",
            "display_name": None,
            "parameters_schema": {"type": "object", "properties": {}, "required": []},
        }
        assert "$ref" not in json.dumps([tool.parameters_schema for tool in tools.values()])
        assert (tools["search"].parameter_names, tools["search"].parameter_count) == ({"q", "filters"}, 2)
        assert (tools["list_files"].parameter_names, tools["list_files"].parameter_count) == (set(), 0)

    def test_tools_follow_the_order_of_the_peer_definitions(self) -> None:
        schema = Schemas.handwritten("zulu", "alpha", "mike")["json_schema"]

        assert [tool.name for tool in ToolModuleInfo.extract_tools_from_schema(schema)] == ["zulu", "alpha", "mike"]

    def test_definitions_that_are_not_triggers_are_skipped_wherever_they_sit(self) -> None:
        schema = {
            "$defs": {
                "NestedModel": {"properties": {"x": {"type": "integer"}}, "required": ["x"]},
                "EnumOnly": {"enum": ["a", "b"], "type": "string"},
                "OpenProtocol": {"properties": {"protocol": {"type": "string"}, "y": {"type": "string"}}},
                "HealthcheckStatusInput": {"properties": {"protocol": {"const": "healthcheck_status"}}},
                "RunInput": {
                    "properties": {
                        "created_at": {"type": "string"},
                        "target": {"$ref": "#/$defs/NestedModel"},
                        "protocol": {"const": "run"},
                        "mode": {"type": "string"},
                    },
                    "required": ["protocol", "created_at", "mode", "target"],
                },
            }
        }

        (tool,) = ToolModuleInfo.extract_tools_from_schema(schema)

        assert (tool.name, tool.description, tool.display_name) == ("run", "", None)
        # protocol and created_at are the SDK's own fields: never a parameter, never required.
        assert {**tool.parameters_schema, "required": sorted(tool.parameters_schema["required"])} == {
            "type": "object",
            "properties": {
                "target": {"properties": {"x": {"type": "integer"}}, "required": ["x"]},
                "mode": {"type": "string"},
            },
            "required": ["mode", "target"],
        }
        assert list(tool.parameters_schema["properties"]) == ["target", "mode"]

    @pytest.mark.parametrize(
        "schema",
        [{}, {"$defs": {}}, {"properties": {"root": {"type": "object"}}}, {"$defs": {"A": {"type": "object"}}}],
        ids=["empty", "no-definition", "no-defs-key", "definition-without-properties"],
    )
    def test_a_schema_without_trigger_definitions_yields_no_tool(self, schema: dict[str, Any]) -> None:
        assert ToolModuleInfo.extract_tools_from_schema(schema) == []

    def test_a_trigger_without_required_or_description_gets_empty_ones(self) -> None:
        schema = {"$defs": {"Ping": {"properties": {"protocol": {"const": "ping"}, "n": {"type": "integer"}}}}}

        (tool,) = ToolModuleInfo.extract_tools_from_schema(schema)

        assert (tool.description, tool.display_name) == ("", None)
        assert tool.parameters_schema == {"type": "object", "properties": {"n": {"type": "integer"}}, "required": []}

    def test_a_utility_protocol_published_under_another_definition_name_is_not_a_tool(self) -> None:
        schema = Schemas.handwritten("search")["json_schema"]
        schema["$defs"]["tool__HealthcheckPingInput"] = {"properties": {"protocol": {"const": "healthcheck_ping"}}}

        assert [tool.name for tool in ToolModuleInfo.extract_tools_from_schema(schema)] == ["search"]


@pytest.mark.unit
class TestFromModuleInfo:
    """``from_module_info``: the registry's module record plus the schemas the module answers."""

    async def test_the_tool_carries_its_module_record_its_setup_and_the_module_cost(
        self, registry: InMemoryRegistry, communication: SchemaCommunication
    ) -> None:
        module = registry.modules["modules:rag"]

        info = await ToolModuleInfo.from_module_info(module, DOCS, "Doc Search", communication)

        assert info.model_dump(exclude={"tools"}) == {
            **module.model_dump(),
            "setup_id": DOCS,
            "tool_name": "Doc Search",
            "cost_config": {"search": {"rate": 0.25, "unit": "call"}},
        }
        assert sorted(tool.name for tool in info.tools) == ["edit", "search"]
        assert communication.calls == [("rag.internal", 50051, "modules:rag", True)]

    async def test_the_tool_keeps_the_tags_of_its_module(
        self, registry: InMemoryRegistry, communication: SchemaCommunication
    ) -> None:
        info = await ToolModuleInfo.from_module_info(registry.modules["modules:rag"], DOCS, "Doc Search", communication)

        assert info.tags == ["rag", "search"]

    @pytest.mark.parametrize(
        ("llm_format", "answer", "expected"),
        [
            pytest.param(True, Schemas.handwritten("a", "b"), ["a", "b"], id="llm-form-is-unwrapped"),
            pytest.param(
                True,
                Schemas.handwritten("a", "b")["json_schema"],
                ["a", "b"],
                id="llm-form-from-a-peer-that-does-not-wrap",
            ),
            pytest.param(False, Schemas.handwritten("a", "b")["json_schema"], ["a", "b"], id="raw-form"),
            pytest.param(False, Schemas.handwritten("a", "b"), [], id="raw-form-is-never-unwrapped"),
            pytest.param(True, {}, [], id="empty-answer"),
        ],
    )
    async def test_the_input_schema_is_read_in_the_form_that_was_asked(
        self, registry: InMemoryRegistry, llm_format: bool, answer: dict[str, Any], expected: list[str]
    ) -> None:
        communication = SchemaCommunication({"modules:files": answer})

        info = await ToolModuleInfo.from_module_info(
            registry.modules["modules:files"], FILES, "File Manager", communication, llm_format=llm_format
        )

        assert [tool.name for tool in info.tools] == expected
        assert communication.calls == [("files.internal", 50052, "modules:files", llm_format)]
        assert info.cost_config == {}

    async def test_a_module_answering_neither_input_nor_cost_yields_an_empty_tool(
        self, registry: InMemoryRegistry
    ) -> None:
        class Silent(SchemaCommunication):
            async def get_module_schemas(self, *args: Any, **kwargs: Any) -> dict[str, dict]:
                return {}

        info = await ToolModuleInfo.from_module_info(
            registry.modules["modules:files"], FILES, "File Manager", Silent({})
        )

        assert (info.tools, info.cost_config, info.module_id) == ([], {}, "modules:files")


class AgentSetup(SetupModel):
    primary: ToolReference
    secondary: ToolReference = ToolReference()


@pytest.mark.regression
class TestResolvedToolsLifetime:
    """``resolved_tools`` is runtime state: never stored, and never trusted across builds when a registry is there."""

    @staticmethod
    def setup() -> AgentSetup:
        return AgentSetup(
            primary=ToolReference(
                selected_tools=[
                    ToolSelection(setup_id=DOCS, triggers={"search": True}),
                    ToolSelection(setup_id=GHOST, triggers={"search": True}),
                ]
            ),
            secondary=ToolReference(selected_tools=[ToolSelection(setup_id=FILES, triggers={"edit": True})]),
        )

    @pytest.mark.parametrize(
        ("legacy", "expected"),
        [("tool", RegistryModuleType.TOOL_MODULE), ("kin", RegistryModuleType.ARCHETYPE)],
    )
    def test_content_stored_by_an_older_sdk_still_loads(self, legacy: str, expected: RegistryModuleType) -> None:
        setup = SetupModel(
            resolved_tools={
                "setups:current": {"module_type": "tool_module", "setup_id": "setups:current"},
                "setups:legacy": {"module_type": legacy, "setup_id": "setups:legacy", "tool_name": "Legacy"},
            }
        )

        assert setup.resolved_tools["setups:legacy"].module_type is expected
        assert setup.resolved_tools["setups:current"].module_type is RegistryModuleType.TOOL_MODULE

    def test_resolved_tools_never_reach_stored_content(self) -> None:
        setup = self.setup()
        setup.resolved_tools[DOCS] = Tools.info(DOCS, "Doc Search", "search")

        for content in (setup.model_dump(), setup.model_dump(mode="json"), json.loads(setup.model_dump_json())):
            assert sorted(content) == ["primary", "secondary"]
        assert AgentSetup.model_validate_json(setup.model_dump_json()).resolved_tools == {}

    async def test_a_build_with_a_registry_discards_every_stale_entry(
        self, registry: InMemoryRegistry, communication: SchemaCommunication
    ) -> None:
        setup = self.setup()
        setup.resolved_tools.update({
            DOCS: Tools.info(DOCS, "Stale empty"),
            GHOST: Tools.info(GHOST, "Deleted since", "search"),
            "setups:unselected": Tools.info("setups:unselected", "No longer selected", "x"),
        })

        cache = await setup.build_tool_cache(registry, communication)

        assert {sid: (info.tool_name, sorted(t.name for t in info.tools)) for sid, info in cache.declared.items()} == {
            DOCS: ("Doc Search", ["edit", "search"]),
            FILES: ("File Manager", ["edit", "list_files", "search"]),
        }
        assert sorted(setup.resolved_tools) == [DOCS, FILES]
        assert cache.dynamic == {}

    async def test_every_build_with_a_registry_resolves_again(
        self, registry: InMemoryRegistry, communication: SchemaCommunication
    ) -> None:
        setup = self.setup()

        first = await setup.build_tool_cache(registry, communication)
        registry.setups[DOCS] = registry.setups[DOCS].model_copy(update={"name": "Doc Search v2"})
        communication.inputs["modules:rag"] = Schemas.handwritten("search_documents", "search")
        second = await setup.build_tool_cache(registry, communication)

        assert sorted(registry.called("get_setup")) == sorted([DOCS, GHOST, FILES] * 2)
        assert (first.entries[DOCS].tool_name, second.entries[DOCS].tool_name) == ("Doc Search", "Doc Search v2")
        assert [t.name for t in second.entries[DOCS].tools] == ["search_documents", "search"]
        assert first is not second

    async def test_a_reloaded_setup_resolves_from_the_registry(
        self, registry: InMemoryRegistry, communication: SchemaCommunication
    ) -> None:
        stored = self.setup()
        stored.resolved_tools[DOCS] = Tools.info(DOCS, "Stale", "gone")

        reloaded = AgentSetup.model_validate_json(stored.model_dump_json())
        cache = await reloaded.build_tool_cache(registry, communication)

        assert sorted(t.name for t in cache.entries[DOCS].tools) == ["edit", "search"]
        assert sorted(registry.called("get_setup")) == sorted([DOCS, GHOST, FILES])


@pytest.mark.edge_case
class TestBuildToolCacheWithoutRegistry:
    """Embedded path: without both services nothing is resolved and the entries already there are served."""

    @pytest.mark.parametrize("services", ["neither", "registry-only", "communication-only"])
    async def test_only_the_selected_entries_already_resolved_are_served(
        self, registry: InMemoryRegistry, communication: SchemaCommunication, services: str
    ) -> None:
        setup = TestResolvedToolsLifetime.setup()
        docs, unselected = Tools.info(DOCS, "Embedded docs", "search"), Tools.info("setups:unselected", "Other", "x")
        setup.resolved_tools.update({"setups:unselected": unselected, DOCS: docs})

        with LogTap.capture() as logs:
            cache = await setup.build_tool_cache(
                registry if services == "registry-only" else None,
                communication if services == "communication-only" else None,
            )

        assert cache.declared == {DOCS: docs}
        assert cache.declared[DOCS] is docs
        assert cache.dynamic == {}
        assert setup.resolved_tools == {"setups:unselected": unselected, DOCS: docs}
        assert (registry.calls, communication.calls) == ([], [])
        assert sorted(logs.problems("unresolved setup_id(s)")) == [
            (
                f"ToolReference 'primary' has 1 unresolved setup_id(s): ['{GHOST}'] "
                "(each has an upstream 'Tool resolve failed' log with the reason)"
            ),
            (
                f"ToolReference 'secondary' has 1 unresolved setup_id(s): ['{FILES}'] "
                "(each has an upstream 'Tool resolve failed' log with the reason)"
            ),
        ]


@pytest.mark.security
class TestModuleContextResolveTool:
    """``resolve_tool``: the registry's ``get_setup`` is the permission gate and runs on every call, cached or not."""

    async def test_a_load_lands_in_this_mission_only(
        self, registry: InMemoryRegistry, communication: SchemaCommunication
    ) -> None:
        shared = ToolCache()
        declared = Tools.info("setups:declared", "Declared", "f")
        shared.add(declared)
        mission_a = Contexts.build(registry, communication, None, tool_cache=shared.mission_view())
        mission_b = Contexts.build(registry, communication, None, tool_cache=shared.mission_view())

        files = await mission_a.resolve_tool(FILES)
        docs = await mission_a.resolve_tool(DOCS)

        assert (docs.setup_id, docs.module_id, docs.tool_name, sorted(t.name for t in docs.tools)) == (
            DOCS,
            "modules:rag",
            "Doc Search",
            ["edit", "search"],
        )
        assert (files.module_id, sorted(t.name for t in files.tools)) == (
            "modules:files",
            ["edit", "list_files", "search"],
        )
        assert mission_a.tool_cache.dynamic == {FILES: files, DOCS: docs}
        assert mission_a.tool_cache.dynamic[DOCS] is docs
        assert mission_a.tool_cache.declared == {"setups:declared": declared}
        assert mission_b.tool_cache.entries == {"setups:declared": declared}
        assert (shared.declared, shared.dynamic) == ({"setups:declared": declared}, {})

    @pytest.mark.parametrize("layer", ["declared", "dynamic"])
    async def test_a_cache_hit_skips_discovery_but_never_the_permission_gate(
        self, registry: InMemoryRegistry, communication: SchemaCommunication, layer: str
    ) -> None:
        cached = Tools.info(DOCS, "Cached", "search")
        cache = ToolCache()
        cache.add(cached) if layer == "declared" else cache.add_dynamic(cached)
        context = Contexts.build(registry, communication, None, tool_cache=cache)

        assert await context.resolve_tool(DOCS) is cached
        assert await context.resolve_tool(DOCS) is cached

        assert registry.calls == [("get_setup", DOCS), ("get_setup", DOCS)]
        assert communication.calls == []

    @pytest.mark.parametrize("layer", ["declared", "dynamic"])
    async def test_access_revoked_after_caching_is_refused(
        self, registry: InMemoryRegistry, communication: SchemaCommunication, layer: str
    ) -> None:
        cache = ToolCache()
        cached = Tools.info(DOCS, "Cached", "search")
        cache.add(cached) if layer == "declared" else cache.add_dynamic(cached)
        cache.add_dynamic(Tools.info(FILES, "Cached files", "edit"))
        context = Contexts.build(registry, communication, None, tool_cache=cache)
        registry.denied.add(DOCS)

        with pytest.raises(PermissionDeniedError):
            await context.resolve_tool(DOCS)
        assert (await context.resolve_tool(FILES)).tool_name == "Cached files"

    async def test_a_denied_setup_is_neither_discovered_nor_cached(
        self, registry: InMemoryRegistry, communication: SchemaCommunication
    ) -> None:
        registry.denied.add(DOCS)
        context = Contexts.build(registry, communication, None)

        with pytest.raises(PermissionDeniedError):
            await context.resolve_tool(DOCS)

        assert registry.calls == [("get_setup", DOCS)]
        assert communication.calls == []
        assert context.tool_cache.entries == {}

    @pytest.mark.parametrize(
        ("setup_id", "answers_none", "expected_calls"),
        [
            pytest.param(GHOST, False, [("get_setup", GHOST)], id="unknown-setup"),
            pytest.param("setups:draft", False, [("get_setup", "setups:draft")], id="setup-without-module"),
            pytest.param(
                ORPHAN,
                False,
                [("get_setup", ORPHAN), ("discover_by_id", "modules:gone")],
                id="module-gone-registry-raises-not-found",
            ),
            pytest.param(
                ORPHAN,
                True,
                [("get_setup", ORPHAN), ("discover_by_id", "modules:gone")],
                id="module-gone-registry-answers-none",
            ),
        ],
    )
    async def test_a_setup_that_cannot_be_loaded_answers_none_and_caches_nothing(
        self,
        registry: InMemoryRegistry,
        communication: SchemaCommunication,
        setup_id: str,
        answers_none: bool,
        expected_calls: list[tuple[str, str]],
    ) -> None:
        registry.setups["setups:draft"] = SetupInfo(setup_id="setups:draft", name="Draft", module_id=None)
        registry.missing_module_answers_none = answers_none
        context = Contexts.build(registry, communication, None)

        assert await context.resolve_tool(setup_id) is None

        assert registry.calls == expected_calls
        assert communication.calls == []
        assert context.tool_cache.entries == {}
        # The same context still loads a tool that exists.
        assert (await context.resolve_tool(FILES)).setup_id == FILES
        assert list(context.tool_cache.dynamic) == [FILES]

    async def test_the_module_record_of_the_registry_is_what_gets_dialed(
        self, registry: InMemoryRegistry, communication: SchemaCommunication
    ) -> None:
        registry.modules["modules:files"] = ModuleInfo(
            module_id="modules:files", module_type=RegistryModuleType.TOOL_MODULE, address="moved.internal", port=6000
        )
        context = Contexts.build(registry, communication, None)

        info = await context.resolve_tool(FILES)

        assert communication.calls == [("moved.internal", 6000, "modules:files", True)]
        assert (info.address, info.port) == ("moved.internal", 6000)
