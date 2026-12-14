"""ToolSelection, ToolReference and ``tool_reference_input``: what a kin's tool selection turns on.

The registry and the remote module are the only fakes (``tool_slice_support``); selection filtering, the
rename rule (DEV-975), trimming, failure reasons and the setup walk run on the real classes. Modules expose
several triggers and several tools are resolved at once, with the decisive one never first.
"""

import asyncio
import json
import logging
from typing import Any, ClassVar

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import BaseModel, Field, TypeAdapter, ValidationError
from tests.modules.tool_slice_support import (
    InMemoryRegistry,
    LogTap,
    SchemaCommunication,
    Schemas,
    SearchEditInput,
    ThreeTriggerInput,
)

from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.module.tool_reference import ToolReference, ToolSelection, tool_reference_input
from digitalkin.models.module.utility import UtilityProtocol
from digitalkin.models.services.registry import RegistryModuleStatus, RegistryModuleType, SetupInfo
from digitalkin.services.registry.exceptions import RegistryServiceError

pytestmark = [pytest.mark.comp_modules]

DOCS, FILES, LEGACY, EMPTY, ORPHAN, GHOST = (
    "setups:docs",
    "setups:files",
    "setups:legacy",
    "setups:empty",
    "setups:orphan",
    "setups:ghost",
)
LEGACY_TRIGGERS = ["alpha", "beta", "gamma"]


class World:
    """A registry with five tools behind four reachable modules, and the modules' answers."""

    def __init__(self) -> None:
        self.registry = InMemoryRegistry()
        self.registry.add_tool(DOCS, "modules:rag", "Doc Search", port=50051, version="1.2.0", tags=["rag"])
        self.registry.add_tool(FILES, "modules:files", "File Manager (v2)", port=50052, version="2.0.0")
        self.registry.add_tool(LEGACY, "modules:legacy", "Legacy Tool", port=50053, version="0.9.0")
        self.registry.add_tool(EMPTY, "modules:empty", "Empty Tool", port=50054)
        # A setup whose module left the registry.
        self.registry.setups[ORPHAN] = SetupInfo(setup_id=ORPHAN, name="Orphan", module_id="modules:gone")
        self.communication = SchemaCommunication({
            "modules:rag": Schemas.through_struct(Schemas.published(SearchEditInput)),
            "modules:files": Schemas.through_struct(Schemas.published(ThreeTriggerInput)),
            "modules:legacy": Schemas.handwritten(*LEGACY_TRIGGERS),
            "modules:empty": {"json_schema": {"$defs": {}}},
        })

    @staticmethod
    def ref(*selections: tuple[str, dict[str, bool]]) -> ToolReference:
        return ToolReference(selected_tools=[ToolSelection(setup_id=sid, triggers=trig) for sid, trig in selections])

    @staticmethod
    def names(infos: list[Any]) -> list[list[str]]:
        return [[tool.name for tool in info.tools] for info in infos]


@pytest.fixture
def world() -> World:
    return World()


@pytest.mark.unit
class TestToolSelectionEnabled:
    """``enabled``/``predates`` against a module exposing ``search``, ``edit`` and ``list_files``."""

    AVAILABLE = ("search", "edit", "list_files")

    @pytest.mark.parametrize(
        ("triggers", "expected_on", "expected_predates"),
        [
            pytest.param({"search": True}, {"search"}, False, id="limited-on-purpose-keeps-its-scope"),
            pytest.param({"search": True, "edit": False}, {"search"}, False, id="false-stays-off"),
            pytest.param(
                {"list_files": False, "edit": True, "search": True},
                {"search", "edit"},
                False,
                id="current-names-only-absent-stays-off",
            ),
            pytest.param(
                {"search": True, "summary": True},
                {"search", "edit", "list_files"},
                True,
                id="stale-next-to-current-turns-absent-on",
            ),
            pytest.param(
                {"search": False, "summary": True},
                {"edit", "list_files"},
                True,
                id="predating-selection-keeps-its-false-off",
            ),
            pytest.param(
                {"search": True, "edit": False, "summary": False},
                {"search", "list_files"},
                True,
                id="a-disabled-stale-name-still-dates-the-selection",
            ),
            pytest.param({"summary": True, "digest": True}, set(), False, id="no-shared-name-stays-closed"),
            pytest.param({"search": False, "edit": False}, set(), False, id="all-false-is-closed"),
            pytest.param(
                {"search": True, "healthcheck_ping": True, "healthcheck_status": False},
                {"search"},
                False,
                id="utility-protocols-are-not-stale-names",
            ),
            pytest.param(
                {"summary": True, "healthcheck_ping": True, "stream.end": True},
                set(),
                False,
                id="utility-protocols-are-not-current-names",
            ),
        ],
    )
    def test_the_selection_turns_on_exactly(
        self, triggers: dict[str, bool], expected_on: set[str], expected_predates: bool
    ) -> None:
        selection = ToolSelection(setup_id=DOCS, triggers=triggers)

        assert selection.predates(self.AVAILABLE) is expected_predates
        assert selection.enabled(self.AVAILABLE) == expected_on
        # Any Collection is accepted and the answer does not depend on its type or order.
        assert selection.enabled(set(self.AVAILABLE)) == expected_on
        assert selection.enabled(dict.fromkeys(reversed(self.AVAILABLE)).keys()) == expected_on

    def test_a_module_exposing_nothing_turns_nothing_on(self) -> None:
        selection = ToolSelection(setup_id=DOCS, triggers={"search": True, "summary": True})

        assert selection.predates([]) is False
        assert selection.enabled([]) == set()


@pytest.mark.property
class TestToolSelectionInvariants:
    """Invariants of the rename rule over arbitrary selections and module surfaces."""

    NAMES = st.sampled_from(["a", "b", "c", "d", "e", "f"])
    UTILITY = st.sampled_from(sorted(UtilityProtocol.protocols()))
    TRIGGERS = st.dictionaries(st.one_of(NAMES, UTILITY), st.booleans(), min_size=1, max_size=8)
    AVAILABLE = st.sets(NAMES, max_size=6)

    @given(triggers=TRIGGERS, available=AVAILABLE)
    @settings(max_examples=300, deadline=None)
    def test_enabled_never_leaves_the_module_surface_nor_revives_a_false_trigger(
        self, triggers: dict[str, bool], available: set[str]
    ) -> None:
        on = ToolSelection(setup_id=DOCS, triggers=triggers).enabled(available)

        assert on <= available
        assert not {name for name, state in triggers.items() if not state} & on
        assert {name for name, state in triggers.items() if state and name in available} <= on

    @given(triggers=TRIGGERS, available=AVAILABLE)
    @settings(max_examples=300, deadline=None)
    def test_absent_triggers_come_on_only_for_a_selection_that_predates_the_module(
        self, triggers: dict[str, bool], available: set[str]
    ) -> None:
        selection = ToolSelection(setup_id=DOCS, triggers=triggers)
        absent = available - set(triggers)

        if selection.predates(available):
            assert absent <= selection.enabled(available)
        else:
            assert not absent & selection.enabled(available)

    @given(triggers=TRIGGERS, available=AVAILABLE, utility=st.sets(UTILITY, min_size=1))
    @settings(max_examples=200, deadline=None)
    def test_enabling_sdk_utility_protocols_changes_nothing(
        self, triggers: dict[str, bool], available: set[str], utility: set[str]
    ) -> None:
        plain = {name: state for name, state in triggers.items() if name not in UtilityProtocol.protocols()}
        if not plain:
            return
        without = ToolSelection(setup_id=DOCS, triggers=plain)
        with_utility = ToolSelection(setup_id=DOCS, triggers={**plain, **dict.fromkeys(utility, True)})

        assert with_utility.predates(available) is without.predates(available)
        assert with_utility.enabled(available) == without.enabled(available)


@pytest.mark.validation
class TestToolReferenceInputBoundary:
    """What the frontend's selection list becomes, row by row."""

    ADAPTER = TypeAdapter(tool_reference_input())

    def test_rows_are_read_in_order_under_either_key_and_trimmed(self) -> None:
        ref = self.ADAPTER.validate_python([
            {"setupId": "  setups:b  ", "triggers": {"x": True, "y": False}},
            {"setup_id": "setups:a", "triggers": {"z": False}},
            ToolSelection(setup_id="setups:c", triggers={"w": True}),
        ])

        assert [(t.setup_id, t.triggers) for t in ref.selected_tools] == [
            ("setups:b", {"x": True, "y": False}),
            ("setups:a", {"z": False}),
            ("setups:c", {"w": True}),
        ]

    def test_the_object_form_reads_the_same_selection(self) -> None:
        rows = [("setups:b", {"x": True}), ("setups:a", {"z": False})]
        ref = self.ADAPTER.validate_python({
            "selected_tools": [{"setup_id": sid, "triggers": trig} for sid, trig in rows]
        })

        assert [(t.setup_id, t.triggers) for t in ref.selected_tools] == rows

    def test_every_blank_row_is_dropped_and_logged_with_its_content(self) -> None:
        blank_rows: list[Any] = [
            {"triggers": {"a": True}},
            {"setupId": "", "triggers": {"b": True}},
            {"setupId": "   ", "triggers": {"c": True}},
            {"setupId": None, "setup_id": None, "triggers": {"d": True}},
            ToolSelection(setup_id=" ", triggers={"e": True}),
        ]
        rows = [blank_rows[0], {"setupId": "setups:kept-1", "triggers": {"k": True}}, *blank_rows[1:]]
        rows.append({"setupId": "setups:kept-2", "triggers": {"k": False}})

        with LogTap.capture() as logs:
            ref = self.ADAPTER.validate_python(rows)

        assert [t.setup_id for t in ref.selected_tools] == ["setups:kept-1", "setups:kept-2"]
        assert logs.at(logging.INFO, "dropped incomplete tool selection") == [
            f"tool_reference_input: dropped incomplete tool selection (empty setup_id): {row!r}" for row in blank_rows
        ]

    @pytest.mark.parametrize(
        ("triggers", "error_type"),
        [
            pytest.param({f"t{i}": i % 2 == 0 for i in range(101)}, "too_long", id="101-triggers"),
            pytest.param({"a": "maybe"}, "bool_parsing", id="state-is-not-a-boolean"),
        ],
    )
    def test_a_row_outside_the_published_trigger_bounds_is_refused(
        self, triggers: dict[str, Any], error_type: str
    ) -> None:
        with pytest.raises(ValidationError) as caught:
            self.ADAPTER.validate_python([
                {"setupId": "setups:ok", "triggers": {"a": True}},
                {"setupId": "setups:bad", "triggers": triggers},
            ])

        assert [(e["type"], e["loc"][:3]) for e in caught.value.errors()] == [
            (error_type, ("selected_tools", 1, "triggers"))
        ]

    def test_a_row_without_triggers_is_refused_not_defaulted(self) -> None:
        """The front always writes ``triggers``; ``{}`` means the whole tool, so a missing key is not defaulted to it."""
        with pytest.raises(ValidationError) as caught:
            self.ADAPTER.validate_python([{"setupId": "setups:x"}])

        assert [e["type"] for e in caught.value.errors()] == ["dict_type"]

    def test_the_bounds_are_inclusive(self) -> None:
        ref = self.ADAPTER.validate_python([
            {"setupId": "setups:one", "triggers": {"only": False}},
            {"setupId": "setups:hundred", "triggers": {f"t{i}": True for i in range(100)}},
        ])

        assert [len(t.triggers) for t in ref.selected_tools] == [1, 100]

    @pytest.mark.parametrize("row", [7, ["setups:x"]], ids=["number", "list"])
    def test_a_row_that_is_not_a_selection_is_refused(self, row: Any) -> None:
        """A bare string is the legacy setup id, read as the whole tool (``test_tool_reference_front_shape``)."""
        with pytest.raises(ValidationError) as caught:
            self.ADAPTER.validate_python([{"setupId": "setups:ok", "triggers": {"a": True}}, row])

        assert [e["loc"] for e in caught.value.errors()] == [("selected_tools", 1)]

    @pytest.mark.parametrize("setup_id", [123, ["setups:x"], {"id": "setups:x"}], ids=["number", "list", "object"])
    def test_a_setup_id_of_the_wrong_type_is_a_validation_error(self, setup_id: Any) -> None:
        with pytest.raises(ValidationError) as caught:
            self.ADAPTER.validate_python([
                {"setupId": "setups:ok", "triggers": {"a": True}},
                {"setupId": setup_id, "triggers": {"a": True}},
            ])

        assert [e["loc"] for e in caught.value.errors()] == [("selected_tools", 1, "setup_id")]


@pytest.mark.edge_case
class TestToolReferenceInputCount:
    """``min_tools``/``max_tools`` at their boundaries, counted after blank rows are dropped."""

    @staticmethod
    def rows(count: int, blanks: int = 0) -> list[dict[str, Any]]:
        """``count`` selections carrying one to three triggers each: a bound counting triggers is told apart."""
        blank = [{"setupId": " ", "triggers": {"a": True}}] * blanks
        return [
            *blank,
            *(
                {"setupId": f"setups:{i}", "triggers": {f"t{j}": j % 2 == 0 for j in range(1 + i % 3)}}
                for i in range(count)
            ),
        ]

    @pytest.mark.parametrize(
        ("min_tools", "max_tools", "count", "message"),
        [
            (2, 3, 1, "At least 2 tools required, got 1"),
            (2, 3, 2, None),
            (2, 3, 3, None),
            (2, 3, 4, "At most 3 tools allowed, got 4"),
            (0, 1, 0, None),
            (0, 1, 2, "At most 1 tools allowed, got 2"),
            (1, 0, 0, "At least 1 tools required, got 0"),
            (1, 0, 7, None),
            (0, 0, 0, None),
        ],
    )
    def test_count_against_bounds(self, min_tools: int, max_tools: int, count: int, message: str | None) -> None:
        adapter = TypeAdapter(tool_reference_input(min_tools=min_tools, max_tools=max_tools))

        if message is None:
            assert len(adapter.validate_python(self.rows(count)).selected_tools) == count
            return
        with pytest.raises(ValidationError) as caught:
            adapter.validate_python(self.rows(count))
        assert [e["msg"] for e in caught.value.errors()] == [f"Value error, {message}"]

    def test_every_selection_counts_even_two_of_one_setup(self) -> None:
        """The bounds are the published ``minItems``/``maxItems``: they count the array's items, one per selection."""
        adapter = TypeAdapter(tool_reference_input(min_tools=2, max_tools=2))
        same = [
            {"setupId": "setups:same", "triggers": {"search": True}},
            {"setupId": "setups:same", "triggers": {"edit": True}},
        ]

        schema = adapter.json_schema()
        assert (schema["minItems"], schema["maxItems"]) == (2, 2)
        assert [t.triggers for t in adapter.validate_python(same).selected_tools] == [{"search": True}, {"edit": True}]
        with pytest.raises(ValidationError, match="At most 2 tools allowed, got 3"):
            adapter.validate_python([*same, {"setupId": "setups:other", "triggers": {"a": True}}])

    def test_blank_rows_do_not_count_towards_either_bound(self) -> None:
        adapter = TypeAdapter(tool_reference_input(min_tools=2, max_tools=2))

        assert len(adapter.validate_python(self.rows(2, blanks=3)).selected_tools) == 2
        with pytest.raises(ValidationError, match="At least 2 tools required, got 1"):
            adapter.validate_python(self.rows(1, blanks=1))

    def test_a_minimum_makes_the_setup_field_required_and_no_minimum_defaults_to_a_private_empty_reference(
        self,
    ) -> None:
        class AgentSetup(SetupModel):
            required_tools: tool_reference_input(min_tools=1)  # type: ignore[valid-type]
            optional_tools: tool_reference_input(max_tools=2)  # type: ignore[valid-type]

        with pytest.raises(ValidationError) as caught:
            AgentSetup()
        assert [(e["type"], e["loc"]) for e in caught.value.errors()] == [("missing", ("required_tools",))]

        first = AgentSetup(required_tools=self.rows(1))
        second = AgentSetup(required_tools=self.rows(1))
        assert first.optional_tools == ToolReference(selected_tools=[])
        first.optional_tools.selected_tools.append(ToolSelection(setup_id="setups:leak", triggers={"a": True}))
        assert second.optional_tools.selected_tools == []
        assert AgentSetup.model_json_schema()["required"] == ["required_tools"]


@pytest.mark.contract
class TestToolReferenceInputPublishedShape:
    """The JSON schema the form is built from and the list a setup is stored as."""

    ITEMS: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {
            "setupId": {"type": "string"},
            "triggers": {
                "type": "object",
                "additionalProperties": {"type": "boolean"},
                "maxProperties": 100,
            },
        },
        "required": ["setupId", "triggers"],
    }

    def test_schema_without_options(self) -> None:
        assert TypeAdapter(tool_reference_input()).json_schema() == {
            "type": "array",
            "items": self.ITEMS,
            "ui:widget": "toolSelect",
            "ui:options": {"setupIds": [], "tagIds": [], "categories": [], "moduleIds": [], "showModules": False},
        }

    def test_schema_with_every_option(self) -> None:
        schema = TypeAdapter(
            tool_reference_input(
                setup_ids=["setups:1", "setups:2"],
                module_ids=["modules:1"],
                tag_ids=["tags:a", "tags:b"],
                categories=["rag"],
                max_tools=5,
                min_tools=2,
            )
        ).json_schema()

        assert schema == {
            "type": "array",
            "items": self.ITEMS,
            "minItems": 2,
            "maxItems": 5,
            "ui:widget": "toolSelect",
            "ui:options": {
                "setupIds": ["setups:1", "setups:2"],
                "tagIds": ["tags:a", "tags:b"],
                "categories": ["rag"],
                "moduleIds": ["modules:1"],
                "showModules": True,
            },
        }

    def test_an_empty_module_list_still_shows_modules_while_none_hides_them(self) -> None:
        shown = TypeAdapter(tool_reference_input(module_ids=[])).json_schema()["ui:options"]
        hidden = TypeAdapter(tool_reference_input(module_ids=None)).json_schema()["ui:options"]

        assert (shown["moduleIds"], shown["showModules"]) == ([], True)
        assert (hidden["moduleIds"], hidden["showModules"]) == ([], False)

    def test_the_published_trigger_bounds_are_the_enforced_ones(self) -> None:
        bounds = ToolSelection.model_json_schema()["properties"]["triggers"]

        # No lower bound: the front saves ``{}`` for a tool offering no trigger choice.
        assert ("minProperties" in bounds, bounds["maxProperties"]) == (
            "minProperties" in self.ITEMS["properties"]["triggers"],
            self.ITEMS["properties"]["triggers"]["maxProperties"],
        )

    def test_a_setup_is_stored_as_the_frontend_list_and_reads_back_identical(self) -> None:
        class AgentSetup(SetupModel):
            name: str = "agent"
            tools: tool_reference_input(max_tools=3)  # type: ignore[valid-type]

        rows = [
            {"setupId": "setups:b", "triggers": {"search": True, "edit": False}},
            {"setupId": "setups:a", "triggers": {"list_files": True}},
        ]
        setup = AgentSetup(tools=rows)

        assert setup.model_dump() == {"name": "agent", "tools": rows}
        stored = json.loads(setup.model_dump_json())
        assert stored == {"name": "agent", "tools": rows}
        assert AgentSetup.model_validate(stored).tools == setup.tools
        assert AgentSetup().model_dump() == {"name": "agent", "tools": []}


@pytest.mark.unit
class TestResolve:
    """``ToolReference.resolve``: one ``ToolModuleInfo`` per selection, from that selection's own setup and module."""

    async def test_each_selection_is_resolved_against_its_own_setup_and_module(self, world: World) -> None:
        ref = world.ref((FILES, {"edit": True}), (LEGACY, {"beta": True}), (DOCS, {"search": True}))

        result = await ref.resolve(world.registry, world.communication, trim=False)

        assert [
            (i.setup_id, i.module_id, i.tool_name, i.slug, i.address, i.port, i.version, i.module_name) for i in result
        ] == [
            (
                FILES,
                "modules:files",
                "File Manager (v2)",
                "file_manager_v2",
                "files.internal",
                50052,
                "2.0.0",
                "File Manager (v2) module",
            ),
            (
                LEGACY,
                "modules:legacy",
                "Legacy Tool",
                "legacy_tool",
                "legacy.internal",
                50053,
                "0.9.0",
                "Legacy Tool module",
            ),
            (DOCS, "modules:rag", "Doc Search", "doc_search", "rag.internal", 50051, "1.2.0", "Doc Search module"),
        ]
        assert [(i.module_type, i.status, i.documentation) for i in result] == [
            (RegistryModuleType.TOOL_MODULE, RegistryModuleStatus.ACTIVE, "File Manager (v2) documentation"),
            (RegistryModuleType.TOOL_MODULE, RegistryModuleStatus.ACTIVE, "Legacy Tool documentation"),
            (RegistryModuleType.TOOL_MODULE, RegistryModuleStatus.ACTIVE, "Doc Search documentation"),
        ]
        assert [sorted(names) for names in world.names(result)] == [
            ["edit", "list_files", "search"],
            LEGACY_TRIGGERS,
            ["edit", "search"],
        ]
        # The remote module validates module_id and the LLM form is the one asked for.
        assert sorted(world.communication.calls) == [
            ("files.internal", 50052, "modules:files", True),
            ("legacy.internal", 50053, "modules:legacy", True),
            ("rag.internal", 50051, "modules:rag", True),
        ]

    @pytest.mark.parametrize(
        ("triggers", "trimmed"),
        [
            pytest.param({"gamma": True, "alpha": True}, ["alpha", "gamma"], id="kept-in-the-module-order"),
            pytest.param({"beta": True, "alpha": False, "gamma": False}, ["beta"], id="false-is-trimmed"),
            pytest.param({"beta": True}, ["beta"], id="absent-is-trimmed-for-a-current-selection"),
            pytest.param({"gamma": True, "old": True}, LEGACY_TRIGGERS, id="renamed-trigger-turns-absent-on"),
            pytest.param({"alpha": False, "old": True}, ["beta", "gamma"], id="renamed-trigger-keeps-false-off"),
            pytest.param(
                {"alpha": False, "old": False},
                ["beta", "gamma"],
                id="renamed-selection-with-nothing-true-keeps-false-off",
            ),
            pytest.param({"alpha": True, "healthcheck_ping": True}, ["alpha"], id="utility-is-not-a-rename"),
        ],
    )
    async def test_trim_keeps_exactly_the_enabled_triggers_and_no_trim_keeps_the_catalog(
        self, world: World, triggers: dict[str, bool], trimmed: list[str]
    ) -> None:
        ref = world.ref((DOCS, {"search": True}), (LEGACY, triggers))

        assert world.names(await ref.resolve(world.registry, world.communication))[1] == trimmed
        assert world.names(await ref.resolve(world.registry, world.communication, trim=False))[1] == LEGACY_TRIGGERS

    async def test_two_selections_of_one_setup_are_trimmed_independently(self, world: World) -> None:
        ref = world.ref((LEGACY, {"alpha": True, "gamma": False}), (LEGACY, {"gamma": True, "alpha": False}))

        result = await ref.resolve(world.registry, world.communication)

        assert world.names(result) == [["alpha"], ["gamma"]]
        assert result[0] is not result[1]

    async def test_a_selection_with_every_trigger_false_exposes_no_function(self, world: World) -> None:
        ref = world.ref((DOCS, {"search": True}), (LEGACY, dict.fromkeys(LEGACY_TRIGGERS, False)))

        result = await ref.resolve(world.registry, world.communication)

        assert [name for info in result if info.setup_id == LEGACY for name in world.names([info])[0]] == []

    async def test_a_selection_with_every_trigger_false_is_dropped_as_post_filter_empty(self, world: World) -> None:
        """``_resolve_single``: a post-filter result of zero functions is dropped with its structural cause."""
        ref = world.ref((DOCS, {"search": True}), (LEGACY, {"alpha": False, "beta": False}), (FILES, {"edit": True}))

        with LogTap.capture() as logs:
            result = await ref.resolve(world.registry, world.communication)

        assert [info.setup_id for info in result] == [DOCS, FILES]
        assert logs.problems(LEGACY) == [
            (
                "Tool resolved with 0 functions, dropped: "
                f"setup_id={LEGACY} slug=legacy_tool reason=post_filter_empty user_enabled=0 module_available=3"
            )
        ]

    async def test_a_selection_left_with_zero_functions_is_dropped(self, world: World) -> None:
        ref = world.ref((DOCS, {"search": True}), (LEGACY, {"alpha": False, "healthcheck_ping": True}))

        result = await ref.resolve(world.registry, world.communication)

        assert [info.setup_id for info in result] == [DOCS]

    async def test_blank_setup_ids_never_reach_the_registry(self, world: World) -> None:
        ref = ToolReference.model_validate({
            "selected_tools": [
                {"setup_id": "", "triggers": {"search": True}},
                {"setup_id": DOCS, "triggers": {"search": True}},
                {"setup_id": "   ", "triggers": {"search": True}},
            ]
        })

        result = await ref.resolve(world.registry, world.communication)

        assert [info.setup_id for info in result] == [DOCS]
        assert world.registry.called("get_setup") == [DOCS]

    async def test_no_selection_touches_nothing(self, world: World) -> None:
        assert await ToolReference().resolve(world.registry, world.communication) == []
        assert world.registry.calls == []
        assert world.communication.calls == []


@pytest.mark.edge_case
class TestResolveFailureReasons:
    """A selection that cannot resolve is logged with its reason and omitted; its neighbours still resolve."""

    @staticmethod
    async def resolve_between_neighbours(world: World, setup_id: str, triggers: dict[str, bool]) -> list[str]:
        ref = world.ref((DOCS, {"search": True}), (setup_id, triggers), (FILES, {"edit": True}))
        with LogTap.capture() as logs:
            result = await ref.resolve(world.registry, world.communication)
        assert [(info.setup_id, [t.name for t in info.tools]) for info in result] == [
            (DOCS, ["search"]),
            (FILES, ["edit"]),
        ]
        return logs.problems()

    async def test_unknown_setup(self, world: World) -> None:
        assert await self.resolve_between_neighbours(world, GHOST, {"search": True}) == [
            f"Tool resolve failed: setup_id={GHOST} reason=setup_not_found"
        ]
        assert sorted(world.registry.called("discover_by_id")) == ["modules:files", "modules:rag"]

    @pytest.mark.parametrize("module_id", [None, ""], ids=["no-module", "empty-module"])
    async def test_setup_without_a_module(self, world: World, module_id: str | None) -> None:
        world.registry.setups[GHOST] = SetupInfo(setup_id=GHOST, name="Draft", module_id=module_id)

        assert await self.resolve_between_neighbours(world, GHOST, {"search": True}) == [
            f"Tool resolve failed: setup_id={GHOST} reason=setup_not_found"
        ]

    @pytest.mark.parametrize(
        "answers_none",
        [
            pytest.param(False, id="registry-raises-not-found"),
            pytest.param(True, id="registry-answers-none"),
        ],
    )
    async def test_module_gone_from_the_registry(self, world: World, answers_none: bool) -> None:
        world.registry.missing_module_answers_none = answers_none

        assert await self.resolve_between_neighbours(world, ORPHAN, {"search": True}) == [
            f"Tool resolve failed: setup_id={ORPHAN} tool_name=Orphan module_id=modules:gone reason=module_not_discovered"
        ]
        assert "modules:gone" not in [call[2] for call in world.communication.calls]

    @pytest.mark.parametrize("answers_none", [False, True], ids=["registry-raises-not-found", "registry-answers-none"])
    async def test_module_gone_is_omitted_and_reported_once_however_the_registry_says_it(
        self, world: World, answers_none: bool
    ) -> None:
        world.registry.missing_module_answers_none = answers_none

        problems = await self.resolve_between_neighbours(world, ORPHAN, {"search": True})

        assert len(problems) == 1
        assert problems[0].startswith(f"Tool resolve failed: setup_id={ORPHAN} ")
        assert world.registry.called("discover_by_id").count("modules:gone") == 1
        assert "modules:gone" not in [call[2] for call in world.communication.calls]

    async def test_registry_outage_while_discovering_the_module(self, world: World) -> None:
        world.registry.failing_modules["modules:legacy"] = RegistryServiceError("registry unavailable")

        assert await self.resolve_between_neighbours(world, LEGACY, {"alpha": True}) == [
            f"Tool resolve failed: setup_id={LEGACY} reason=resolve_exception"
        ]
        assert "modules:legacy" not in [call[2] for call in world.communication.calls]

    async def test_access_to_the_setup_denied(self, world: World) -> None:
        world.registry.denied.add(LEGACY)

        assert await self.resolve_between_neighbours(world, LEGACY, {"alpha": True}) == [
            f"Tool resolve failed: setup_id={LEGACY} reason=resolve_exception"
        ]

    async def test_module_not_answering_its_schema(self, world: World) -> None:
        world.communication.failing["modules:legacy"] = ConnectionError("unreachable")

        assert await self.resolve_between_neighbours(world, LEGACY, {"alpha": True}) == [
            f"Tool resolve failed: setup_id={LEGACY} tool_name=Legacy Tool reason=schema_fetch_failed"
        ]

    async def test_module_exposing_no_trigger(self, world: World) -> None:
        assert await self.resolve_between_neighbours(world, EMPTY, {"search": True}) == [
            f"Tool '{EMPTY}' enables triggers the module does not expose: ['search'] (available: [])",
            (
                "Tool resolved with 0 functions, dropped: "
                f"setup_id={EMPTY} slug=empty_tool reason=module_exposes_no_triggers user_enabled=1 module_available=0"
            ),
        ]

    async def test_no_enabled_trigger_known_to_the_module(self, world: World) -> None:
        triggers = {"zeta": True, "eta": True, "healthcheck_ping": True, "alpha_old": False}

        assert await self.resolve_between_neighbours(world, LEGACY, triggers) == [
            (
                f"Tool '{LEGACY}' enables triggers the module does not expose: ['eta', 'zeta'] "
                "(available: ['alpha', 'beta', 'gamma'])"
            ),
            (
                "Tool resolved with 0 functions, dropped: "
                f"setup_id={LEGACY} slug=legacy_tool reason=all_user_triggers_unknown user_enabled=2 module_available=3"
            ),
        ]


@pytest.mark.concurrency
class TestResolveDeadline:
    """Each tool is bounded on its own by ``DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT`` and resolved concurrently."""

    async def test_a_hanging_module_times_out_alone(self, world: World, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT", "0.2")
        world.communication.hanging.add("modules:files")
        ref = world.ref((DOCS, {"search": True}), (FILES, {"edit": True}), (LEGACY, {"beta": True}))

        with LogTap.capture() as logs:
            result = await asyncio.wait_for(ref.resolve(world.registry, world.communication), timeout=3)

        assert [(info.setup_id, [t.name for t in info.tools]) for info in result] == [
            (DOCS, ["search"]),
            (LEGACY, ["beta"]),
        ]
        assert logs.problems() == [f"Tool resolve failed: setup_id={FILES} reason=resolve_timeout timeout_s=0.2"]

    async def test_selections_are_resolved_concurrently(self, world: World, monkeypatch: pytest.MonkeyPatch) -> None:
        """Every schema fetch waits for the two others to be in flight: a sequential resolver times all three out."""
        monkeypatch.setenv("DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT", "1")
        in_flight: set[str] = set()
        all_in_flight = asyncio.Event()

        class Rendezvous(SchemaCommunication):
            async def get_module_schemas(
                self, module_address: str, module_port: int, *, module_id: str, llm_format: bool = False
            ) -> dict[str, dict]:
                in_flight.add(module_id)
                if len(in_flight) == 3:
                    all_in_flight.set()
                await all_in_flight.wait()
                return await super().get_module_schemas(
                    module_address, module_port, module_id=module_id, llm_format=llm_format
                )

        ref = world.ref((DOCS, {"search": True}), (FILES, {"edit": True}), (LEGACY, {"beta": True}))

        result = await ref.resolve(world.registry, Rendezvous(world.communication.inputs))

        assert [info.setup_id for info in result] == [DOCS, FILES, LEGACY]


@pytest.mark.regression
class TestResolveAudit:
    """DEV-975: what is reported about a selection, and what is not."""

    async def test_a_current_selection_resolves_silently_even_with_utility_protocols_enabled(
        self, world: World
    ) -> None:
        ref = world.ref((
            LEGACY,
            {
                "beta": True,
                "alpha": False,
                "healthcheck_ping": True,
                "healthcheck_services": True,
                "healthcheck_status": True,
            },
        ))

        with LogTap.capture() as logs:
            result = await ref.resolve(world.registry, world.communication)

        assert world.names(result) == [["beta"]]
        assert logs.problems() == []
        assert logs.at(logging.DEBUG, "[perf] tool_resolve") == [
            (
                f"[perf] tool_resolve: setup_id={LEGACY} slug=legacy_tool user_triggers_enabled=1 user_triggers_total=5 "
                "module_available=3 post_filter=1"
            )
        ]
        assert logs.at(logging.DEBUG, "tool_resolve detail") == [
            (
                f"tool_resolve detail: setup_id={LEGACY} user_triggers="
                "{'beta': True, 'alpha': False, 'healthcheck_ping': True, 'healthcheck_services': True, 'healthcheck_status': True}"
                " available=['alpha', 'beta', 'gamma']"
            )
        ]

    async def test_a_renamed_trigger_is_reported_with_the_triggers_it_turns_on(self, world: World) -> None:
        ref = world.ref((LEGACY, {"gamma": True, "summary": True, "digest": False, "healthcheck_ping": True}))

        with LogTap.capture() as logs:
            result = await ref.resolve(world.registry, world.communication)

        assert world.names(result) == [LEGACY_TRIGGERS]
        assert logs.problems() == [
            (
                f"Tool '{LEGACY}' enables triggers the module does not expose: ['summary'] "
                "(available: ['alpha', 'beta', 'gamma'])"
            ),
            (
                f"[VALIDATE TRIGGER-DEFAULT-ON] Tool '{LEGACY}' selection predates the module's triggers: "
                "['alpha', 'beta'] turned on (not in the kin's selection, on by default); "
                "update the kin's selection to choose otherwise"
            ),
        ]
        assert logs.at(logging.DEBUG, "[perf] tool_resolve") == [
            (
                f"[perf] tool_resolve: setup_id={LEGACY} slug=legacy_tool user_triggers_enabled=2 user_triggers_total=4 "
                "module_available=3 post_filter=3"
            )
        ]

    async def test_a_stale_name_with_nothing_left_to_turn_on_is_not_reported_as_a_default(self, world: World) -> None:
        ref = world.ref((LEGACY, {"alpha": True, "beta": False, "gamma": True, "summary": False}))

        with LogTap.capture() as logs:
            result = await ref.resolve(world.registry, world.communication)

        assert world.names(result) == [["alpha", "gamma"]]
        assert logs.problems() == []


class ToolWrapper(BaseModel):
    label: str = "w"
    tool: ToolReference = Field(default_factory=ToolReference)
    children: list["ToolWrapper"] = Field(default_factory=list)


class WalkSetup(SetupModel):
    """Every place the setup walk has to look for a ToolReference."""

    name: str = "agent"
    direct: ToolReference = Field(default_factory=ToolReference)
    optional: ToolReference | None = None
    nested: ToolWrapper | None = None
    listed: list[ToolReference] = Field(default_factory=list)
    mapped: dict[str, ToolReference] = Field(default_factory=dict)
    wrapped_list: list[ToolWrapper] = Field(default_factory=list)
    wrapped_map: dict[str, ToolWrapper] = Field(default_factory=dict)
    fixed: tuple[ToolReference, ...] = ()
    grouped: dict[str, list[ToolReference]] = Field(default_factory=dict)
    matrix: list[list[ToolReference]] = Field(default_factory=list)


@pytest.mark.unit
class TestBuildToolCacheWalk:
    """``SetupModel.build_tool_cache`` finds every ToolReference of the setup, wherever it sits."""

    @staticmethod
    def one(setup_id: str) -> ToolReference:
        return World.ref((setup_id, {"edit": True}))

    @pytest.mark.parametrize(
        "placement",
        [
            pytest.param(lambda one: {"direct": one(DOCS), "optional": one(FILES)}, id="fields"),
            pytest.param(
                lambda one: {
                    "nested": ToolWrapper(children=[ToolWrapper(tool=one(DOCS)), ToolWrapper(tool=one(FILES))])
                },
                id="models-nested-two-levels",
            ),
            pytest.param(lambda one: {"listed": [ToolReference(), one(DOCS), one(FILES)]}, id="list"),
            pytest.param(lambda one: {"mapped": {"none": ToolReference(), "a": one(DOCS), "b": one(FILES)}}, id="dict"),
            pytest.param(
                lambda one: {
                    "wrapped_list": [ToolWrapper(), ToolWrapper(tool=one(DOCS)), ToolWrapper(tool=one(FILES))]
                },
                id="list-of-models",
            ),
            pytest.param(
                lambda one: {"wrapped_map": {"x": ToolWrapper(tool=one(DOCS)), "y": ToolWrapper(tool=one(FILES))}},
                id="dict-of-models",
            ),
            pytest.param(lambda one: {"fixed": (one(DOCS), one(FILES))}, id="tuple"),
            pytest.param(lambda one: {"grouped": {"team": [one(DOCS), one(FILES)]}}, id="dict-of-lists"),
            pytest.param(lambda one: {"matrix": [[one(DOCS)], [one(FILES)]]}, id="list-of-lists"),
        ],
    )
    async def test_references_are_found_in(self, world: World, placement: Any) -> None:
        setup = WalkSetup(**placement(self.one))

        cache = await setup.build_tool_cache(world.registry, world.communication)

        assert {sid: sorted(t.name for t in info.tools) for sid, info in cache.declared.items()} == {
            DOCS: ["edit", "search"],
            FILES: ["edit", "list_files", "search"],
        }
        assert cache.dynamic == {}
        assert {sid: info is cache.declared[sid] for sid, info in setup.resolved_tools.items()} == {
            DOCS: True,
            FILES: True,
        }

    async def test_a_reference_below_one_already_resolved_still_caches_the_ids_it_adds(self, world: World) -> None:
        """The nested walk runs after the top level: DOCS is resolved by then, LEGACY and FILES are not.

        How often DOCS is asked again is ``TestSharedSetupIdAcrossAgents``' concern.
        """
        setup = WalkSetup(
            direct=self.one(DOCS),
            nested=ToolWrapper(
                tool=World.ref((DOCS, {"search": True}), (LEGACY, {"beta": True})),
                children=[ToolWrapper(tool=World.ref((FILES, {"edit": True}), (DOCS, {"edit": True})))],
            ),
        )

        cache = await setup.build_tool_cache(world.registry, world.communication)

        assert {sid: sorted(t.name for t in info.tools) for sid, info in cache.declared.items()} == {
            DOCS: ["edit", "search"],
            LEGACY: LEGACY_TRIGGERS,
            FILES: ["edit", "list_files", "search"],
        }
        assert sorted(setup.resolved_tools) == sorted([DOCS, LEGACY, FILES])

    async def test_a_reference_holding_only_ids_resolved_higher_up_asks_the_registry_nothing_more(
        self, world: World
    ) -> None:
        """``resolved_tools`` dedups within one build: each id below was resolved once, by the top level."""
        setup = WalkSetup(
            direct=World.ref((DOCS, {"search": True}), (FILES, {"edit": True})),
            nested=ToolWrapper(
                tool=World.ref((FILES, {"list_files": True})),
                children=[ToolWrapper(tool=World.ref((DOCS, {"edit": True}), (FILES, {"search": True})))],
            ),
            wrapped_list=[ToolWrapper(tool=self.one(DOCS))],
        )

        cache = await setup.build_tool_cache(world.registry, world.communication)

        assert sorted(cache.declared) == sorted([DOCS, FILES])
        assert sorted(world.registry.called("get_setup")) == sorted([DOCS, FILES])
        assert sorted(call[2] for call in world.communication.calls) == ["modules:files", "modules:rag"]

    async def test_a_blank_selection_next_to_ids_resolved_higher_up_is_not_an_id_left_to_resolve(
        self, world: World
    ) -> None:
        """A blank setup_id (object form) never counts as uncached: the reference holding it asks nothing more."""
        setup = WalkSetup(
            direct=World.ref((DOCS, {"search": True}), (FILES, {"edit": True})),
            nested=ToolWrapper(
                tool=ToolReference.model_validate({
                    "selected_tools": [
                        {"setup_id": "", "triggers": {"search": True}},
                        {"setup_id": DOCS, "triggers": {"edit": True}},
                    ]
                })
            ),
        )

        with LogTap.capture() as logs:
            cache = await setup.build_tool_cache(world.registry, world.communication)

        assert sorted(cache.declared) == sorted([DOCS, FILES])
        assert sorted(world.registry.called("get_setup")) == sorted([DOCS, FILES])
        assert sorted(call[2] for call in world.communication.calls) == ["modules:files", "modules:rag"]
        assert logs.problems() == []

    async def test_a_blank_selection_is_neither_resolved_nor_reported_as_unresolved(self, world: World) -> None:
        """The object form keeps a blank setup_id (only list input drops it): it must reach nothing."""
        setup = WalkSetup(
            direct=ToolReference.model_validate({
                "selected_tools": [
                    {"setup_id": "", "triggers": {"search": True}},
                    {"setup_id": DOCS, "triggers": {"search": True}},
                ]
            }),
            optional=ToolReference.model_validate({"selected_tools": [{"setup_id": "", "triggers": {"x": True}}]}),
        )

        with LogTap.capture() as logs:
            cache = await setup.build_tool_cache(world.registry, world.communication)

        assert list(cache.declared) == [DOCS]
        assert world.registry.called("get_setup") == [DOCS]
        assert logs.problems() == []

    async def test_a_setup_without_any_selection_asks_nothing(self, world: World) -> None:
        setup = WalkSetup(nested=ToolWrapper(), listed=[ToolReference()], mapped={"k": ToolReference()})

        cache = await setup.build_tool_cache(world.registry, world.communication)

        assert (cache.declared, cache.dynamic, setup.resolved_tools) == ({}, {}, {})
        assert world.registry.calls == []

    async def test_unresolved_ids_are_named_per_field_and_the_rest_is_cached(self, world: World) -> None:
        setup = WalkSetup(
            direct=World.ref((DOCS, {"search": True}), (GHOST, {"search": True}), (ORPHAN, {"x": True})),
            listed=[World.ref((GHOST, {"search": True})), World.ref((FILES, {"edit": True}))],
        )

        with LogTap.capture() as logs:
            cache = await setup.build_tool_cache(world.registry, world.communication)

        assert sorted(cache.entries) == [DOCS, FILES]
        assert sorted(setup.resolved_tools) == [DOCS, FILES]
        assert sorted(logs.at(logging.WARNING, "unresolved setup_id(s)")) == [
            (
                f"ToolReference 'direct' has 2 unresolved setup_id(s): ['{GHOST}', '{ORPHAN}'] "
                "(each has an upstream 'Tool resolve failed' log with the reason)"
            ),
            (
                f"ToolReference 'listed' has 1 unresolved setup_id(s): ['{GHOST}'] "
                "(each has an upstream 'Tool resolve failed' log with the reason)"
            ),
        ]
        built = logs.at(logging.INFO, "Tool cache built")
        assert len(built) == 1
        assert built[0].startswith("Tool cache built: 2 entries [")
        assert sorted(built[0].removeprefix("Tool cache built: 2 entries [").removesuffix("]").split()) == [
            f"{DOCS}=2",
            f"{FILES}=3",
        ]

    async def test_a_resolver_that_cannot_even_start_leaves_an_empty_cache_instead_of_raising(
        self, world: World, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT", "not-a-number")
        setup = WalkSetup(direct=self.one(DOCS))

        with LogTap.capture() as logs:
            cache = await setup.build_tool_cache(world.registry, world.communication)

        assert cache.entries == {}
        assert logs.at(logging.ERROR) == ["Failed to resolve ToolReference 'direct'"]
        assert logs.at(logging.WARNING, "unresolved") == [
            (
                f"ToolReference 'direct' has 1 unresolved setup_id(s): ['{DOCS}'] "
                "(each has an upstream 'Tool resolve failed' log with the reason)"
            )
        ]


@pytest.mark.regression
class TestSharedSetupIdAcrossAgents:
    """DEV-631: agents sharing a setup_id with disjoint triggers all see the full catalog in the cache."""

    async def test_the_cache_entry_is_never_trimmed_by_any_agent_selection(self, world: World) -> None:
        setup = WalkSetup(
            direct=World.ref((LEGACY, {"alpha": True, "beta": False, "gamma": False})),
            listed=[
                World.ref((LEGACY, {"alpha": False, "beta": False, "gamma": True})),
                World.ref((DOCS, {"search": True, "edit": False})),
            ],
        )

        first = await setup.build_tool_cache(world.registry, world.communication)
        second = await setup.build_tool_cache(world.registry, world.communication)

        for cache in (first, second):
            assert [t.name for t in cache.entries[LEGACY].tools] == LEGACY_TRIGGERS
            assert sorted(t.name for t in cache.entries[DOCS].tools) == ["edit", "search"]
        assert [t.name for t in setup.resolved_tools[LEGACY].tools] == LEGACY_TRIGGERS

    async def test_a_setup_id_shared_by_agents_is_resolved_once_per_build(self, world: World) -> None:
        setup = WalkSetup(
            direct=World.ref((LEGACY, {"alpha": True})),
            listed=[World.ref((LEGACY, {"alpha": True})), World.ref((DOCS, {"search": True}))],
            nested=ToolWrapper(tool=World.ref((LEGACY, {"alpha": True}), (FILES, {"edit": True}))),
        )

        cache = await setup.build_tool_cache(world.registry, world.communication)

        assert sorted(cache.declared) == sorted([DOCS, FILES, LEGACY])
        assert sorted(world.registry.called("get_setup")) == sorted([DOCS, FILES, LEGACY])
        assert sorted(call[2] for call in world.communication.calls) == [
            "modules:files",
            "modules:legacy",
            "modules:rag",
        ]

    async def test_a_failing_setup_id_is_resolved_once_and_the_failure_is_shared(self, world: World) -> None:
        world.registry.failing_modules["modules:legacy"] = RegistryServiceError("registry unavailable")
        setup = WalkSetup(
            direct=World.ref((LEGACY, {"alpha": True})),
            listed=[World.ref((LEGACY, {"alpha": True})), World.ref((DOCS, {"search": True}))],
        )

        with LogTap.capture() as logs:
            cache = await setup.build_tool_cache(world.registry, world.communication)

        assert list(cache.entries) == [DOCS]
        assert world.registry.called("get_setup").count(LEGACY) == 1
        assert len(logs.problems(LEGACY)) == 3  # one failure, one "unresolved" warning per reference sharing it

    @pytest.mark.parametrize("off_first", [True, False], ids=["off-first", "on-first"])
    async def test_a_selection_turning_everything_off_does_not_take_the_setup_from_another_agent(
        self, world: World, off_first: bool
    ) -> None:
        off, on = World.ref((LEGACY, {"alpha": False})), World.ref((LEGACY, {"alpha": True}))
        setup = WalkSetup(direct=off, listed=[on]) if off_first else WalkSetup(direct=on, listed=[off])

        cache = await setup.build_tool_cache(world.registry, world.communication)

        assert list(cache.entries) == [LEGACY]
        assert LEGACY in setup.resolved_tools
        assert world.registry.called("get_setup").count(LEGACY) <= 2


@pytest.mark.security
class TestWrongSurfaceNeverCached:
    """Staging incident: a misregistered address answering with another module's surface must stay out of the cache."""

    async def test_a_module_answering_with_a_foreign_surface_is_dropped_next_to_a_healthy_tool(
        self, world: World
    ) -> None:
        # The RAG tool's address now answers as the archetype itself.
        world.communication.inputs["modules:rag"] = Schemas.handwritten("agui_stream")
        setup = WalkSetup(
            direct=World.ref((DOCS, {"text_search": True, "search": True, "edit": False})),
            optional=World.ref((FILES, {"list_files": True})),
        )

        with LogTap.capture() as logs:
            cache = await setup.build_tool_cache(world.registry, world.communication)

        assert list(cache.entries) == [FILES]
        assert list(setup.resolved_tools) == [FILES]
        assert logs.problems(DOCS) == [
            (
                f"Tool '{DOCS}' enables triggers the module does not expose: ['search', 'text_search'] "
                "(available: ['agui_stream'])"
            ),
            (
                "Tool resolved with 0 functions, dropped: "
                f"setup_id={DOCS} slug=doc_search reason=all_user_triggers_unknown user_enabled=2 module_available=1"
            ),
            (
                f"ToolReference 'direct' has 1 unresolved setup_id(s): ['{DOCS}'] "
                "(each has an upstream 'Tool resolve failed' log with the reason)"
            ),
        ]

    async def test_a_denied_setup_is_left_out_while_the_permitted_one_is_cached(self, world: World) -> None:
        world.registry.denied.add(DOCS)
        setup = WalkSetup(direct=World.ref((DOCS, {"search": True}), (FILES, {"edit": True})))

        cache = await setup.build_tool_cache(world.registry, world.communication)

        assert list(cache.entries) == [FILES]
        assert list(setup.resolved_tools) == [FILES]
        assert "modules:rag" not in world.registry.called("discover_by_id")
        assert [call[2] for call in world.communication.calls] == ["modules:files"]
