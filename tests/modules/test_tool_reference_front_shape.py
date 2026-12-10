"""A tool selection as Horizon's front saves it.

The front's tool select widget writes ``[{setupId, triggers: {}}]`` for a tool that offers no trigger choice
(no ``moduleSelectInput``), and its ``tool-with-config`` rewrites a value stored as bare setup ids into the
same ``triggers: {}`` on the next save, reading such a bare id as the whole tool (``tool-with-config.ts:33-36``,
with a TODO saying the backend may still return that format). ``{}`` and a bare id record no trigger: the whole
tool is on. A selection that sets
every trigger false is a choice and stays dropped (TRIGGER-FALSE-OFF).
"""

import logging

import pytest
from tests.modules.tool_slice_support import InMemoryRegistry, LogTap, SchemaCommunication, Schemas

from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.module.tool_reference import tool_reference_input

pytestmark = [pytest.mark.comp_modules]


class AgentSetup(SetupModel):
    """A kin setup holding a tool list, as archetype-isaac and archetype-ada declare one."""

    tools: tool_reference_input(min_tools=1)  # type: ignore[valid-type]


@pytest.mark.contract
class TestFrontShape:
    @staticmethod
    def world() -> tuple[InMemoryRegistry, SchemaCommunication]:
        registry = InMemoryRegistry()
        registry.add_tool("setups:files", "modules:files", "File Manager")
        return registry, SchemaCommunication({"modules:files": Schemas.handwritten("list_files", "read_file")})

    async def test_a_selection_recording_no_trigger_turns_the_whole_tool_on(self) -> None:
        setup = AgentSetup.model_validate({"tools": [{"setupId": "setups:files", "triggers": {}}]})
        registry, communication = self.world()

        with LogTap.capture() as logs:
            (resolved,) = await setup.tools.resolve(registry, communication)

        assert [tool.name for tool in resolved.tools] == ["list_files", "read_file"]
        assert setup.model_dump() == {"tools": [{"setupId": "setups:files", "triggers": {}}]}
        assert logs.at(logging.INFO, "TRIGGER-EMPTY-WHOLE-TOOL") == [
            "[VALIDATE TRIGGER-EMPTY-WHOLE-TOOL] Tool 'setups:files' selection records no trigger: all 2 turned on"
        ]

    async def test_a_selection_with_every_trigger_false_stays_dropped(self) -> None:
        setup = AgentSetup.model_validate({
            "tools": [{"setupId": "setups:files", "triggers": {"list_files": False, "read_file": False}}]
        })
        registry, communication = self.world()

        assert await setup.tools.resolve(registry, communication) == []

    @pytest.mark.parametrize(
        "stored",
        [
            pytest.param(["setups:files", "setups:docs"], id="legacy-ids"),
            pytest.param(["setups:files", {"setupId": "setups:docs", "triggers": {"search": True}}, "  "], id="mixed"),
        ],
    )
    async def test_a_tool_list_stored_as_bare_setup_ids_turns_each_whole_tool_on(self, stored: list[object]) -> None:
        registry, communication = self.world()
        registry.add_tool("setups:docs", "modules:docs", "Doc Search")
        communication.inputs["modules:docs"] = Schemas.handwritten("search", "edit")

        with LogTap.capture() as logs:
            setup = AgentSetup.model_validate({"tools": stored})
            resolved = await setup.tools.resolve(registry, communication)

        assert [(info.setup_id, [tool.name for tool in info.tools]) for info in resolved] == [
            ("setups:files", ["list_files", "read_file"]),
            ("setups:docs", ["search", "edit"] if stored[1] == "setups:docs" else ["search"]),
        ]
        # Read back as the shape the front writes now.
        assert setup.model_dump()["tools"][0] == {"setupId": "setups:files", "triggers": {}}
        assert logs.at(logging.INFO, "TOOL-SELECTION-BARE-ID") == [
            f"[VALIDATE TOOL-SELECTION-BARE-ID] tool {sid} stored as a bare setup id: whole tool"
            for sid in stored
            if isinstance(sid, str) and sid.strip()
        ]
