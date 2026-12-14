"""ModuleToolkits: per-agent trigger filtering and runtime-loaded tool rehydration.

``tool_cache.entries`` holds a single ``ToolModuleInfo`` per setup, shared across every agent that
references it. Each toolkit must filter that shared catalog to its own triggers without mutating
the cache, so a head agent, its team members and workflow steps all see exactly their own triggers.

The context is a real ``ModuleContext`` (:class:`World`): the toolkits are built by the real
``ModuleToolkit`` on the tool functions the context creates from its own two-layer cache.
"""

from typing import Any, ClassVar

import pytest
from agno.tools import Toolkit
from hypothesis import given
from hypothesis import strategies as st

from digitalkin.community.agno.toolkits import ModuleToolkits
from digitalkin.models.module.tool_cache import ToolDefinition, ToolModuleInfo
from digitalkin.models.module.tool_reference import ToolSelection
from digitalkin.models.module.utility import UtilityProtocol
from tests.community.agno.toolkits.toolkit_world import LoadRig, ScriptedCommunication, World

pytestmark = [pytest.mark.comp_community]

KG = "setups:kg"
TOOL_NAMES = ("search", "edit", "schema", "import", "export")


@pytest.fixture(autouse=True)
def _scratch_cwd(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` writes beside the working directory: keep it out of the repo."""
    monkeypatch.chdir(tmp_path)


class Catalog:
    """A mission's tool cache: setup-declared entries and runtime-loaded ones."""

    @staticmethod
    def info(
        setup_id: str = KG, tool_names: tuple[str, ...] = TOOL_NAMES, *, name: str | None = None
    ) -> ToolModuleInfo:
        """One resolved tool module exposing the given triggers.

        Returns:
            The cache entry.
        """
        suffix = setup_id.rsplit(":", maxsplit=1)[-1]
        return World.info(
            setup_id=setup_id,
            module_id=f"modules:{suffix}",
            tool_name=name or f"Tool {suffix}",
            tools=tuple(ToolDefinition(name=tool, description=f"{tool} tool") for tool in tool_names),
        )

    @staticmethod
    def world(*declared: ToolModuleInfo, dynamic: tuple[ToolModuleInfo, ...] = ()) -> World:
        """A mission whose tool cache holds the given entries.

        Returns:
            The world.
        """
        world = World(ScriptedCommunication([{"root": {"protocol": "search", "hits": []}}]))
        for info in declared:
            world.context.tool_cache.add(info)
        for info in dynamic:
            world.context.tool_cache.add_dynamic(info)
        return world

    @staticmethod
    def names(toolkit: Toolkit) -> set[str]:
        """SDK tool names of a toolkit (function names are ``{slug}__{tool}``).

        Returns:
            The tool names.
        """
        return {name.split("__", 1)[1] for name in {**toolkit.functions, **toolkit.async_functions}}

    @staticmethod
    def surface(toolkits: list[Any]) -> list[tuple[str, set[str]]]:
        """Setup id and tool names of each toolkit, in order.

        Returns:
            One pair per toolkit.
        """
        return [(toolkit.tool_module_info.setup_id, Catalog.names(toolkit)) for toolkit in toolkits]

    @staticmethod
    def select(setup_id: str = KG, **triggers: bool) -> ToolSelection:
        """A selection of one setup with the given trigger flags.

        Returns:
            The selection.
        """
        return ToolSelection(setup_id=setup_id, triggers=triggers)


@pytest.mark.contract
class TestForSelections:
    """One toolkit per selection, holding the triggers that selection turns on."""

    @pytest.mark.parametrize(
        ("triggers", "expected"),
        [
            ({"search": True, "edit": False}, {"search"}),
            ({"export": True, "search": False, "edit": True}, {"export", "edit"}),
            (dict.fromkeys(TOOL_NAMES, True), set(TOOL_NAMES)),
            ({"search": True}, {"search"}),
            ({"search": True, "healthcheck_ping": True}, {"search"}),
            ({"search": True, "ghost_tool": True}, set(TOOL_NAMES)),
            ({"search": True, "edit": False, "ghost_tool": False}, {"search", "schema", "import", "export"}),
        ],
        ids=[
            "enabled-only",
            "enabled-not-first",
            "full-catalog",
            "partial-selection-keeps-its-scope",
            "sdk-utility-protocol-is-not-a-stale-name",
            "stale-name-turns-the-unseen-triggers-on",
            "stale-selection-keeps-an-explicit-false-off",
        ],
    )
    def test_the_toolkit_holds_the_triggers_the_selection_turns_on(
        self, triggers: dict[str, bool], expected: set[str]
    ) -> None:
        world = Catalog.world(Catalog.info("setups:other", ("search", "noise")), Catalog.info())

        toolkits = ModuleToolkits.for_selections(world.context, [Catalog.select(**triggers)])

        assert Catalog.surface(toolkits) == [(KG, expected)]

    @pytest.mark.parametrize(
        "triggers",
        [dict.fromkeys(TOOL_NAMES, False), {"ghost": True, "other": True}, {"healthcheck_ping": True}],
        ids=["all-disabled", "no-name-in-common-with-the-module", "utility-protocol-only"],
    )
    def test_a_selection_that_turns_nothing_on_attaches_nothing(self, triggers: dict[str, bool]) -> None:
        """A module answering with the wrong surface must not hand its tools to the kin."""
        world = Catalog.world(Catalog.info())

        assert ModuleToolkits.for_selections(world.context, [Catalog.select(**triggers)]) == []

    def test_selections_resolve_independently_and_keep_their_order(self) -> None:
        world = Catalog.world(
            Catalog.info("setups:a", ("search", "edit")),
            Catalog.info("setups:b", ("search", "edit")),
            Catalog.info("setups:c", ("search", "edit")),
        )
        selections = [
            Catalog.select("setups:c", edit=True),
            Catalog.select("setups:ghost", search=True),
            Catalog.select("setups:b", search=False, edit=False),
            Catalog.select("setups:a", search=True),
        ]

        toolkits = ModuleToolkits.for_selections(world.context, selections)

        assert Catalog.surface(toolkits) == [("setups:c", {"edit"}), ("setups:a", {"search"})]

    def test_a_toolkit_that_fails_to_build_is_skipped_and_the_others_still_attach(self) -> None:
        world = Catalog.world(Catalog.info("setups:broken", ("search",)), Catalog.info())
        create = world.context.create_tool_functions

        def flaky(setup_id: str) -> Any:
            if setup_id == "setups:broken":
                msg = "schema could not be wrapped"
                raise RuntimeError(msg)
            return create(setup_id)

        world.context.create_tool_functions = flaky  # type: ignore[method-assign]

        toolkits = ModuleToolkits.for_selections(
            world.context, [Catalog.select("setups:broken", search=True), Catalog.select(search=True)]
        )

        assert Catalog.surface(toolkits) == [(KG, {"search"})]

    async def test_a_filtered_function_still_calls_its_own_trigger_on_its_own_setup(self) -> None:
        world = Catalog.world(Catalog.info("setups:other", ("edit",)), Catalog.info())

        (toolkit,) = ModuleToolkits.for_selections(world.context, [Catalog.select(search=False, edit=True)])
        await toolkit.async_functions["tool_kg__edit"].entrypoint(node="n1")

        assert [(call["setup_id"], call["input"]) for call in world.communication.calls] == [
            (KG, {"root": {"node": "n1", "protocol": "edit"}})
        ]


@pytest.mark.unit
class TestSharedSetupAcrossAgents:
    """Agents sharing one setup each get their own triggers; the shared cache entry is never narrowed."""

    def test_each_agent_keeps_its_own_triggers_and_the_cache_is_untouched(self) -> None:
        info = Catalog.info()
        world = Catalog.world(info)

        searcher = ModuleToolkits.for_selections(world.context, [Catalog.select(search=True)])
        head = ModuleToolkits.for_selections(world.context, [Catalog.select(**dict.fromkeys(TOOL_NAMES, True))])
        editor = ModuleToolkits.for_selections(world.context, [Catalog.select(edit=True, export=True)])

        assert Catalog.names(searcher[0]) == {"search"}
        assert Catalog.names(head[0]) == set(TOOL_NAMES), "built after a narrower agent, still the full catalog"
        assert Catalog.names(editor[0]) == {"edit", "export"}
        assert len({id(toolkit) for toolkit in (searcher[0], head[0], editor[0])}) == 3
        assert world.context.tool_cache.declared[KG] is info
        assert [tool.name for tool in info.tools] == list(TOOL_NAMES)


@pytest.mark.contract
class TestForLoaded:
    """Runtime-loaded tools are re-attached whole on every turn."""

    def test_only_the_mission_layer_is_loaded_and_each_tool_is_whole(self) -> None:
        world = Catalog.world(
            Catalog.info(),
            dynamic=(Catalog.info("setups:loaded", ("a", "b")), Catalog.info("setups:later", ("c",))),
        )

        toolkits = ModuleToolkits.for_loaded(world.context)

        assert Catalog.surface(toolkits) == [("setups:loaded", {"a", "b"}), ("setups:later", {"c"})]

    def test_excluded_setups_are_skipped_among_others(self) -> None:
        world = Catalog.world(
            dynamic=(
                Catalog.info("setups:one", ("a",)),
                Catalog.info("setups:two", ("b",)),
                Catalog.info("setups:three", ("c",)),
            )
        )

        toolkits = ModuleToolkits.for_loaded(world.context, exclude={"setups:two", "setups:unknown"})

        assert Catalog.surface(toolkits) == [("setups:one", {"a"}), ("setups:three", {"c"})]

    def test_a_loaded_module_that_exposes_nothing_any_more_is_not_attached(self) -> None:
        world = Catalog.world(dynamic=(Catalog.info("setups:emptied", ()), Catalog.info("setups:loaded", ("a",))))

        assert Catalog.surface(ModuleToolkits.for_loaded(world.context)) == [("setups:loaded", {"a"})]


@pytest.mark.contract
class TestBuild:
    """``build`` is the selected toolkits followed by the mission's loaded ones, never the same setup twice."""

    def test_selected_then_loaded_without_duplicating_a_selected_setup(self) -> None:
        """``setups:kg`` is selected but only loaded at runtime: its setup-time resolution had failed."""
        world = Catalog.world(
            Catalog.info("setups:a", ("search", "edit")),
            Catalog.info("setups:declared-unselected", ("x",)),
            dynamic=(Catalog.info("setups:loaded", ("a",)), Catalog.info(KG), Catalog.info("setups:later", ("b",))),
        )

        toolkits = ModuleToolkits.build(
            world.context, [Catalog.select("setups:a", search=True), Catalog.select(search=True)]
        )

        assert Catalog.surface(toolkits) == [
            ("setups:a", {"search"}),
            (KG, {"search"}),
            ("setups:loaded", {"a"}),
            ("setups:later", {"b"}),
        ]
        names = [name for toolkit in toolkits for name in toolkit.async_functions]
        assert len(names) == len(set(names)), "a function name handed twice to the model is an API error"

    def test_no_selection_attaches_the_loaded_tools_alone(self) -> None:
        world = Catalog.world(Catalog.info(), dynamic=(Catalog.info("setups:loaded", ("a",)),))

        assert Catalog.surface(ModuleToolkits.build(world.context, [])) == [("setups:loaded", {"a"})]


@pytest.mark.lifecycle
class TestLoadOutlivesTheTurn:
    """A tool loaded through ``load_manager`` on one turn is attached again on the next, from storage.

    Turn one is a real load (registry, schema fetch, persisted id); the next turn is a fresh
    context of the same mission that rehydrates its loaded tools before ``build`` runs.
    """

    RAG_TOOLS: ClassVar[set[str]] = {"search_documents", "read_document"}

    @staticmethod
    async def _next_turn(rig: LoadRig) -> World:
        turn = World(rig.remote, registry=rig.world.registry)
        assert await turn.context.rehydrate_loaded_tools() == 1
        return turn

    @pytest.mark.parametrize(
        "selections",
        [[], [ToolSelection(setup_id="setups:crm", triggers={"search_documents": True})]],
        ids=["no-selection", "another-setup-selected"],
    )
    async def test_the_loaded_tool_is_attached_whole_on_the_next_turn(self, selections: list[ToolSelection]) -> None:
        rig = await LoadRig().populate()
        assert (await rig.load("setups:rag"))["output"]["status"] == "loaded"
        turn = await self._next_turn(rig)

        toolkits = ModuleToolkits.build(turn.context, selections)

        assert Catalog.surface(toolkits) == [("setups:rag", self.RAG_TOOLS)]
        assert toolkits[0] is not rig.base_tools[0], "rebuilt on the new turn's context, not carried over"

    async def test_a_tool_loaded_twice_and_another_once_are_each_attached_once(self) -> None:
        rig = await LoadRig().populate()
        for setup_id in ("setups:rag", "setups:crm", "setups:rag"):
            await rig.load(setup_id)
        turn = World(rig.remote, registry=rig.world.registry)
        assert await turn.context.rehydrate_loaded_tools() == 2

        toolkits = ModuleToolkits.build(turn.context, [])

        assert sorted(Catalog.surface(toolkits)) == [("setups:crm", self.RAG_TOOLS), ("setups:rag", self.RAG_TOOLS)]

    async def test_a_loaded_tool_its_agent_also_selects_is_attached_once(self) -> None:
        rig = await LoadRig().populate()
        await rig.load("setups:rag")
        turn = await self._next_turn(rig)

        toolkits = ModuleToolkits.build(
            turn.context, [ToolSelection(setup_id="setups:rag", triggers={"read_document": True})]
        )

        assert [toolkit.tool_module_info.setup_id for toolkit in toolkits] == ["setups:rag"]
        assert "read_document" in Catalog.names(toolkits[0])

    async def test_a_loaded_tool_survives_a_selection_of_its_setup_that_attaches_nothing(self) -> None:
        """``for_loaded``: ``exclude`` is the setups "already attached through a selection".

        The kin still selects the triggers its tool had before a rename (the setup-time resolution
        drops such a selection, ``all_user_triggers_unknown``); the model then loads that tool
        itself. The load must outlive the turn, and a loaded tool is loaded whole.
        """
        rig = await LoadRig().populate()
        await rig.load("setups:rag")
        turn = await self._next_turn(rig)
        predating = ToolSelection(setup_id="setups:rag", triggers={"search": True, "summary": True})

        toolkits = ModuleToolkits.build(turn.context, [predating])

        assert Catalog.surface(toolkits) == [("setups:rag", self.RAG_TOOLS)]

    async def test_a_loaded_tool_the_setup_declares_for_another_agent_outlives_the_turn(self) -> None:
        """``LoadToolAction`` persists the id "so the load outlives this turn".

        ``rehydrate_loaded_tools`` re-resolves it "into the dynamic layer", which ``for_loaded`` attaches.
        The tool is in the setup's shared ``declared`` layer (a team member selects it) but this agent
        does not select it, so only the load attaches it.
        """
        rig = await LoadRig().populate()
        member_tool = World.info()
        rig.world.context.tool_cache.add(member_tool)
        assert (await rig.load("setups:rag"))["output"]["status"] == "loaded"
        assert await rig.persisted() == ["setups:rag"]
        turn = World(rig.remote, registry=rig.world.registry)
        turn.context.tool_cache.add(member_tool)
        restored = await turn.context.rehydrate_loaded_tools()

        toolkits = ModuleToolkits.build(turn.context, [])

        assert restored == len(turn.context.tool_cache.dynamic) == 1
        assert Catalog.surface(toolkits) == [("setups:rag", self.RAG_TOOLS)]


@pytest.mark.regression
class TestStaleSelections:
    """A kin saved before its tool renamed triggers gets the new ones on; a partial selection keeps its scope (DEV-975)."""

    def test_a_selection_naming_a_removed_trigger_turns_the_absent_ones_on(self) -> None:
        """The staging RAG kin: search and summary are gone, search_documents and read_document were never saved."""
        info = Catalog.info(tool_names=("search_documents", "read_document", "add_documents", "fs_delete"))
        selection = Catalog.select(
            search=True, summary=True, add_documents=True, fs_delete=False, healthcheck_ping=True
        )

        (toolkit,) = ModuleToolkits.for_selections(Catalog.world(info).context, [selection])

        assert Catalog.names(toolkit) == {"search_documents", "read_document", "add_documents"}, "fs_delete stays off"

    def test_a_removed_trigger_set_to_false_marks_the_selection_stale_too(self) -> None:
        info = Catalog.info(tool_names=("search_documents", "add_documents"))
        selection = Catalog.select(summary=False, add_documents=True)

        (toolkit,) = ModuleToolkits.for_selections(Catalog.world(info).context, [selection])

        assert Catalog.names(toolkit) == {"search_documents", "add_documents"}


@pytest.mark.property
class TestToolSelectionEnabled:
    """``ToolSelection.enabled`` over arbitrary selections and module surfaces."""

    _NAMES = st.sampled_from(["search", "edit", "schema", "import", "export", "ghost", "summary", "healthcheck_ping"])

    @given(
        triggers=st.dictionaries(_NAMES, st.booleans(), min_size=1),
        available=st.sets(st.sampled_from(["search", "edit", "schema", "import", "export"])),
    )
    def test_enabled_is_the_true_triggers_plus_the_unseen_ones_of_a_stale_selection(
        self, triggers: dict[str, bool], available: set[str]
    ) -> None:
        selection = ToolSelection(setup_id=KG, triggers=triggers)

        on = selection.enabled(available)

        named = set(triggers) - UtilityProtocol.protocols()
        stale = bool(named - available) and bool(named & available)
        assert on <= available
        assert {name for name, flag in triggers.items() if flag and name in available} <= on
        assert not {name for name, flag in triggers.items() if not flag} & on, "an explicit false is never on"
        assert (available - set(triggers) <= on) is (stale or not available - set(triggers))
        assert selection.predates(available) is stale

    @pytest.mark.parametrize(
        ("triggers", "expected"),
        [
            ({"search": True, "edit": False}, {"search"}),
            ({"search": True, "edit": False, "ghost": True}, {"search", "schema", "import", "export"}),
            ({"ghost": True}, set()),
            ({"stream.end": True, "search": True}, {"search"}),
        ],
    )
    def test_documented_cases(self, triggers: dict[str, bool], expected: set[str]) -> None:
        assert ToolSelection(setup_id=KG, triggers=triggers).enabled(TOOL_NAMES) == expected
