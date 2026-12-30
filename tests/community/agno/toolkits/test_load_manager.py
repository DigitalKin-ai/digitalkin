"""``load_manager``: loading a discovered tool setup into the running agent.

Everything the SDK decides is real here: ``LoadManager``, ``LoadToolAction``, the ``ModuleContext``
(``resolve_tool``, ``persist_loaded_tool``, the two-layer tool cache), ``DefaultRegistry``,
``DefaultStorage`` and the ``ModuleToolkit`` a load appends. The remote tool module is scripted
(:class:`ScriptedCommunication`), and a registry refusal is raised the way ``GrpcRegistry``
documents it (:class:`RefusingRegistry`).

The runner side (pause, auto-continue) is covered in ``tests/community/agno/test_dynamic_tool_loading.py``.
"""

import json
from typing import Any, Literal

import pytest
from agno.agent import Agent
from agno.models.response import ToolExecution
from agno.run.requirement import RunRequirement
from pydantic import BaseModel

from digitalkin.community.agno import AguiTools
from digitalkin.community.agno.module_toolkit import ModuleToolkit
from digitalkin.community.agno.toolkits import LoadManager
from digitalkin.community.agno.toolkits.registry.loader.action import LoadToolAction
from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.module.loaded_tools import LoadedToolStore
from digitalkin.models.module.tool_cache import ToolModuleInfo
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.registry import get_registry_settings
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError, RegistryServiceError
from tests.community.agno.toolkits.toolkit_world import LoadRig, RefusingRegistry, Wire, World
from tests.services.registry.registry_wire import RegistryWire

pytestmark = [pytest.mark.comp_community]

RAG_FUNCTIONS = ["document_search__read_document", "document_search__search_documents"]


class AlphaTrigger(BaseModel):
    """Write a note: first in the schema, last in alphabetical order."""

    protocol: Literal["write_note"] = "write_note"


class BetaTrigger(BaseModel):
    """Archive a note."""

    protocol: Literal["archive_note"] = "archive_note"


@pytest.fixture(autouse=True)
def _scratch_cwd(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` writes beside the working directory: keep it out of the repo."""
    monkeypatch.chdir(tmp_path)


@pytest.mark.contract
class TestLoad:
    """A load makes the tool callable now, durable for the mission, and announced to the front."""

    async def test_a_fresh_load_appends_persists_announces_and_names_the_functions(self) -> None:
        rig = await LoadRig().populate()

        envelope = await rig.load("setups:rag")

        assert envelope == {
            "output": {
                "status": "loaded",
                "tool_name": "Document search",
                "loaded_functions": RAG_FUNCTIONS,
                "message": (
                    "loaded 'Document search' — call it directly to use it. You can now call: "
                    "document_search__read_document, document_search__search_documents."
                ),
            },
            "metadata": {"success": True, "tool": "tool"},
        }
        assert rig.loaded_setups() == ["setups:rag"]
        assert sorted(rig.base_tools[0].async_functions) == RAG_FUNCTIONS
        assert await rig.persisted() == ["setups:rag"]
        assert rig.world.sent_events() == [
            {
                "type": "CUSTOM",
                "name": "tool_loaded",
                "value": {"setup_id": "setups:rag", "tool_name": "Document search"},
            }
        ]
        assert rig.remote.schema_calls == [
            {"address": "rag.internal", "port": 50061, "module_id": "modules:rag", "llm_format": True}
        ]

    async def test_a_load_lands_in_the_mission_layer_of_the_tool_cache_only(self) -> None:
        """``declared`` is shared with every other mission of the setup: a runtime load must not leak there."""
        rig = await LoadRig().populate()

        await rig.load("setups:rag")

        cache = rig.world.context.tool_cache
        assert (list(cache.dynamic), list(cache.declared)) == (["setups:rag"], [])

    async def test_the_loaded_function_calls_its_own_setup_right_away(self) -> None:
        rig = await LoadRig().populate()
        await rig.load("setups:crm")
        await rig.load("setups:rag")

        result = await rig.base_tools[1].async_functions["document_search__read_document"].entrypoint(document_id="d7")

        assert json.loads(result)["output"] == {"root": {"protocol": "search_documents", "hits": ["doc-7"]}}
        assert rig.remote.calls == [
            {
                "address": "rag.internal",
                "port": 50061,
                "input": {"root": {"document_id": "d7", "protocol": "read_document"}},
                "setup_id": "setups:rag",
                "mission_id": "missions:m1",
                "metadata": None,
            }
        ]

    async def test_a_load_survives_a_module_that_never_registered_the_collection(self) -> None:
        """Persistence is fail-soft: the tool is loaded for this turn even if it cannot outlive it."""
        rig = await LoadRig(persistent=False).populate()

        envelope = await rig.load("setups:rag")

        assert envelope["output"]["status"] == "loaded"
        assert rig.loaded_setups() == ["setups:rag"]
        assert await rig.persisted() == []

    async def test_an_unnamed_setup_is_named_after_its_module(self) -> None:
        rig = await LoadRig().populate()
        await rig.world.add_tool_setup("setups:anon", "modules:anon", "", port=50099)

        envelope = await rig.load("setups:anon")

        assert envelope["output"]["tool_name"] == "modules:anon"
        assert rig.world.sent_events()[-1]["value"] == {"setup_id": "setups:anon", "tool_name": "modules:anon"}


@pytest.mark.idempotency
class TestReload:
    """A second load of a setup, or of another setup of its module, never duplicates function names."""

    async def test_a_second_load_reports_already_loaded_without_fetching_or_announcing_again(self) -> None:
        rig = await LoadRig().populate()
        await rig.load("setups:crm")
        await rig.load("setups:rag")

        again = await rig.load("setups:rag")

        assert again == {
            "output": {
                "status": "already_loaded",
                "tool_name": "Document search",
                "loaded_functions": RAG_FUNCTIONS,
                "message": (
                    "'Document search' is already loaded; call it directly. You can now call: "
                    "document_search__read_document, document_search__search_documents."
                ),
            },
            "metadata": {"success": True, "tool": "tool"},
        }
        assert rig.loaded_setups() == ["setups:crm", "setups:rag"]
        assert [call["module_id"] for call in rig.remote.schema_calls] == ["modules:crm", "modules:rag"]
        assert [event["value"]["setup_id"] for event in rig.world.sent_events()] == ["setups:crm", "setups:rag"]

    async def test_a_fresh_load_and_a_reload_name_the_same_functions_in_the_same_order(self) -> None:
        """The module lists ``write_note`` before ``archive_note``: both answers still agree, sorted."""
        schema = Wire.input_schema(AlphaTrigger, BetaTrigger)
        rig = await LoadRig(input_schema=schema).populate()
        triggers = [tool.name for tool in ToolModuleInfo.extract_tools_from_schema(schema["json_schema"])]
        assert triggers == ["write_note", "archive_note"], "the module's own order is not alphabetical"

        first, again = await rig.load("setups:rag"), await rig.load("setups:rag")

        names = ["document_search__archive_note", "document_search__write_note"]
        assert (first["output"]["status"], again["output"]["status"]) == ("loaded", "already_loaded")
        assert first["output"]["loaded_functions"] == again["output"]["loaded_functions"] == names
        assert first["output"]["message"].endswith(f"You can now call: {', '.join(names)}.")

    async def test_a_reload_writes_the_record_an_earlier_turn_failed_to_persist(self) -> None:
        rig = await LoadRig().populate()
        await rig.load("setups:rag")
        await LoadedToolStore(rig.world.storage).forget("setups:rag")
        assert await rig.persisted() == []

        again = await rig.load("setups:rag")

        assert again["output"]["status"] == "already_loaded"
        assert await rig.persisted() == ["setups:rag"]

    async def test_a_tool_the_setup_declares_is_already_loaded_and_needs_no_mission_record(self) -> None:
        rig = await LoadRig().populate()
        declared = World.info(setup_id="setups:rag", module_id="modules:rag")
        rig.world.context.tool_cache.add(declared)
        rig.base_tools.extend([object(), ModuleToolkit(rig.world.context, declared)])

        envelope = await rig.load("setups:rag")

        assert envelope["output"]["status"] == "already_loaded"
        assert envelope["output"]["loaded_functions"] == RAG_FUNCTIONS
        assert rig.loaded_setups() == ["setups:rag"]
        assert await rig.persisted() == []
        assert rig.remote.schema_calls == []

    async def test_another_setup_of_a_loaded_module_is_refused_and_leaves_nothing_behind(self) -> None:
        rig = await LoadRig().populate()
        await rig.load("setups:crm")
        await rig.load("setups:rag")

        envelope = await rig.load("setups:rag-eu")

        assert envelope == {
            "error": (
                "could not load setup setups:rag-eu: its tool module is already loaded via setup setups:rag, "
                "whose configuration stays in effect"
            ),
            "metadata": {"success": False, "tool": "tool"},
        }
        assert rig.loaded_setups() == ["setups:crm", "setups:rag"]
        assert await rig.persisted() == ["setups:crm", "setups:rag"]
        assert "setups:rag-eu" not in rig.world.context.tool_cache.dynamic
        assert len(rig.world.sent) == 2


@pytest.mark.edge_case
class TestRefusals:
    """Every refusal carries its own message and leaves the tool list, the storage and the stream untouched."""

    @pytest.mark.parametrize(
        ("setup_id", "error"),
        [
            ("", "could not load a tool: no setup id was provided"),
            ("setups:ghost", "could not load setup setups:ghost: no setup with that id exists"),
            ("setups:no-module", "could not load setup setups:no-module: no setup with that id exists"),
            ("setups:orphan", "could not load setup setups:orphan: no setup with that id exists"),
            (
                "setups:notes",
                (
                    "could not load setup setups:notes: it is a 'service' setup, not a tool; only tool setups "
                    "(found via a tools_manager search) can be loaded"
                ),
            ),
            (
                "setups:kin",
                (
                    "could not load setup setups:kin: it is a 'archetype' setup, not a tool; only tool setups "
                    "(found via a tools_manager search) can be loaded"
                ),
            ),
            (
                "setups:untyped",
                (
                    "could not load setup setups:untyped: it is a 'unspecified' setup, not a tool; only tool setups "
                    "(found via a tools_manager search) can be loaded"
                ),
            ),
        ],
        ids=["empty-id", "unknown-id", "setup-without-module", "module-gone", "service", "kin", "untyped-module"],
    )
    async def test_a_setup_that_is_not_a_loadable_tool(self, setup_id: str, error: str) -> None:
        rig = await LoadRig().populate()

        envelope = await rig.load(setup_id)

        assert envelope == {"error": error, "metadata": {"success": False, "tool": "tool"}}
        assert rig.base_tools == []
        assert await rig.persisted() == []
        assert rig.world.sent == []
        assert rig.remote.schema_calls == [], "the family gate refuses before the schema fetch"

    @pytest.mark.security
    @pytest.mark.parametrize(
        "rig_kwargs",
        [
            {"registry": RefusingRegistry(setup_error=PermissionDeniedError("setup not shared with this user"))},
            {"registry": RefusingRegistry(module_error=PermissionDeniedError("module not visible"))},
            {"schema_error": PermissionDeniedError("schema fetch refused")},
        ],
        ids=["get_setup", "discover_by_id", "schema-fetch"],
    )
    async def test_a_permission_denial_is_told_apart_from_a_missing_setup(self, rig_kwargs: dict[str, Any]) -> None:
        rig = await LoadRig(**rig_kwargs).populate()

        envelope = await rig.load("setups:rag")

        assert envelope == {
            "error": "permission denied: cannot load setup setups:rag",
            "metadata": {"success": False, "tool": "tool"},
        }
        assert rig.base_tools == []
        assert await rig.persisted() == []
        assert rig.world.sent == []

    async def test_a_module_the_registry_no_longer_knows_reads_as_a_missing_setup(self) -> None:
        registry = RefusingRegistry(module_error=RegistryModuleNotFoundError("modules:rag"))
        rig = await LoadRig(registry=registry).populate()

        envelope = await rig.load("setups:rag")

        assert envelope["error"] == "could not load setup setups:rag: no setup with that id exists"
        assert rig.base_tools == []

    @pytest.mark.parametrize(
        "registry_kwargs",
        [
            {"setup_error": RegistryServiceError("Failed to get setup 'setups:rag': [UNAVAILABLE] connection refused")},
            {"module_error": RegistryServiceError("Failed to discover module 'modules:rag': [INTERNAL] db down")},
        ],
        ids=["get_setup", "discover_by_id"],
    )
    async def test_a_registry_outage_is_not_reported_as_a_missing_setup(self, registry_kwargs: dict[str, Any]) -> None:
        """``GrpcRegistry.get_setup`` answers ``None`` for NOT_FOUND and raises for every other error."""
        rig = await LoadRig(registry=RefusingRegistry(**registry_kwargs)).populate()

        envelope = await rig.load("setups:rag")

        assert envelope["metadata"] == {"success": False, "tool": "tool"}
        assert "no setup with that id exists" not in envelope["error"]

    @pytest.mark.wire
    @pytest.mark.parametrize("setup_id", ["setups:ghost", "setups:orphan"], ids=["unknown-setup", "module-gone"])
    async def test_horizons_not_found_status_reads_as_a_missing_setup(
        self, monkeypatch: pytest.MonkeyPatch, setup_id: str
    ) -> None:
        """Horizon answers an unknown setup or module with the NOT_FOUND *status* (registry/index.ts:289, 380).

        The real ``GrpcRegistry`` on a real channel, the registry double answering as Horizon does: the model must
        read "no setup with that id exists", never "retry the load".
        """
        monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
        get_client_settings.cache_clear()
        get_registry_settings.cache_clear()
        CircuitBreaker.clear_all()
        async with RegistryWire() as wire:
            wire.backend.seed_module("modules:gone")
            wire.backend.seed_setup("setups:orphan", "modules:gone")
            del wire.backend.modules["modules:gone"]
            rig = LoadRig(registry=wire.client)  # type: ignore[arg-type]

            envelope = await rig.load(setup_id)

        get_registry_settings.cache_clear()
        assert envelope == {
            "error": f"could not load setup {setup_id}: no setup with that id exists",
            "metadata": {"success": False, "tool": "tool"},
        }
        assert rig.base_tools == []

    async def test_a_schema_fetch_failure_is_a_resolution_failure(self) -> None:
        rig = await LoadRig(schema_error=TimeoutError("module did not answer")).populate()

        envelope = await rig.load("setups:rag")

        assert envelope == {
            "error": "could not load setup setups:rag: resolution failed",
            "metadata": {"success": False, "tool": "tool"},
        }
        assert rig.base_tools == []
        assert await rig.persisted() == []

    async def test_a_module_exposing_no_trigger_is_not_a_phantom_load(self) -> None:
        rig = await LoadRig(input_schema={"json_schema": {"$defs": {}}}).populate()

        envelope = await rig.load("setups:rag")

        assert envelope == {
            "error": "could not load setup setups:rag: this tool module exposes no callable tools",
            "metadata": {"success": False, "tool": "tool"},
        }
        assert rig.base_tools == []
        assert await rig.persisted() == []
        assert rig.world.sent == []

    async def test_a_refused_load_does_not_block_a_later_valid_one(self) -> None:
        rig = await LoadRig().populate()
        await rig.load("setups:notes")
        await rig.load("setups:ghost")

        envelope = await rig.load("setups:rag")

        assert envelope["output"]["status"] == "loaded"
        assert rig.loaded_setups() == ["setups:rag"]


@pytest.mark.validation
class TestRunPaused:
    """``run_paused`` is the runner's entry point: it validates the paused arguments and never raises."""

    @pytest.mark.parametrize(
        "tool_args",
        [
            {"action": {"action": "tool", "setup_id": "setups:rag"}},
            {"action": "tool", "setup_id": "setups:rag"},
            {"action": {"action": "tool"}, "setup_id": "setups:rag"},
            {"action": '{"action": "tool", "setup_id": "setups:rag"}'},
        ],
        ids=["nested-object", "flattened", "fields-beside-the-object", "json-string"],
    )
    async def test_the_shapes_a_model_sends_a_nested_action_in_are_accepted(self, tool_args: dict[str, Any]) -> None:
        """``DkToolkit._nest_action``: flattened and JSON-string actions are accepted rather than refused."""
        rig = await LoadRig().populate()

        envelope = json.loads(await rig.loader.run_paused(tool_args))

        assert envelope["metadata"] == {"success": True, "tool": "tool"}
        assert rig.loaded_setups() == ["setups:rag"]

    @pytest.mark.parametrize(
        "tool_args",
        [
            {},
            {"action": None},
            {"action": {"action": "service", "setup_id": "setups:rag"}},
            {"action": "service", "setup_id": "setups:rag"},
            {"action": {"action": "tool"}},
            {"action": {"action": "tool", "setup_id": 7}},
            {"setup_id": "setups:rag"},
            {"action": {"action": "connection", "connection_id": ""}},
            {"action": {"action": "unload_connection", "connection_id": "c" * 257}},
            {"action": ["tool", "setups:rag"]},
            {"action": "{not json"},
        ],
        ids=[
            "no-arguments",
            "null-action",
            "out-of-union-action",
            "flattened-out-of-union",
            "missing-setup-id",
            "setup-id-not-a-string",
            "no-discriminator",
            "empty-connection-id",
            "connection-id-too-long",
            "list",
            "broken-json",
        ],
    )
    async def test_an_invalid_payload_names_the_accepted_actions_and_loads_nothing(
        self, tool_args: dict[str, Any]
    ) -> None:
        rig = await LoadRig().populate()

        envelope = json.loads(await rig.loader.run_paused(tool_args))

        assert envelope == {
            "error": "invalid load action; accepted actions: connection, tool, unload_connection",
            "metadata": {"success": False, "tool": "load"},
        }
        assert rig.base_tools == []

    @pytest.mark.parametrize("bound", ["no-context", "no-tool-list"])
    async def test_an_unbound_loader_reports_loading_unavailable(self, bound: str) -> None:
        if bound == "no-context":
            loader = LoadManager()
            loader.bind_tools([])
        else:
            loader = LoadManager(context=World().context)

        envelope = json.loads(await loader.run_paused({"action": {"action": "tool", "setup_id": "setups:rag"}}))

        assert envelope == {
            "error": "tool loading is unavailable in this context",
            "metadata": {"success": False, "tool": "load"},
        }

    async def test_a_backend_surprise_becomes_a_fail_envelope_never_a_raise(self) -> None:
        """An exception out of ``execute`` would cross the HITL runner into the module's run lifecycle."""
        rig = await LoadRig(registry=RefusingRegistry(setup_error=RuntimeError("backend exploded"))).populate()

        envelope = await rig.load("setups:rag")

        assert envelope == {
            "error": "could not load: RuntimeError: backend exploded",
            "metadata": {"success": False, "tool": "load"},
        }
        assert rig.base_tools == []


@pytest.mark.unit
class TestLoaderWiring:
    """How the runner finds the loader, pauses on it and hands it the live tool list."""

    def test_the_tool_is_an_external_execution_function_with_the_action_schema(self) -> None:
        loader = LoadManager()
        function = loader.async_functions["load_manager"]
        function.process_entrypoint()

        assert (loader.tool_name, list(loader.async_functions), loader.functions) == (
            "load_manager",
            ["load_manager"],
            {},
        )
        assert function.external_execution is True
        assert "setup_id" in json.dumps(function.parameters)
        assert function.parameters["required"] == ["action"]
        # Kimi leaves out what the schema calls optional, and a load without its discriminator is refused.
        members = function.parameters["properties"]["action"]["anyOf"]
        assert [member["required"] for member in members] == [
            ["action", "setup_id"],
            ["action", "connection_id"],
            ["action", "connection_id"],
        ]

    async def test_the_registered_entrypoint_is_a_stub_that_loads_nothing(self) -> None:
        rig = await LoadRig().populate()

        result = await rig.loader.load_manager(LoadToolAction(setup_id="setups:rag"))

        assert json.loads(result) == {
            "output": {"status": "pending"},
            "metadata": {"success": True, "tool": "load_manager"},
        }
        assert rig.base_tools == []

    def test_find_returns_the_first_loader_of_a_list_or_a_factory(self) -> None:
        first, second = LoadManager(), LoadManager()
        tools = [object(), "not-a-toolkit", first, second]

        assert LoadManager.find(tools) is first
        assert LoadManager.find(AguiTools.make_tools_factory(tools)) is first
        assert LoadManager.find([object()]) is None
        assert LoadManager.find(None) is None
        assert LoadManager.find((first,)) is None, "only a list or a factory is a tools value"

    def test_bind_to_follows_an_agents_copied_list_and_keeps_a_factory_binding(self) -> None:
        loader = LoadManager()
        own: list[Any] = [loader]
        loader.bind_tools(own)

        copied = Agent(tools=own)
        loader.bind_to(copied)
        assert copied.tools is not own
        assert loader._base_tools is copied.tools

        loader.bind_tools(own)
        loader.bind_to(Agent(tools=AguiTools.make_tools_factory(own), cache_callables=False))
        assert loader._base_tools is own

    @pytest.mark.parametrize(
        ("tool_args", "labels"),
        [
            ({"action": {"action": "tool", "setup_id": "s1"}}, ("Load Manager", "Load tool")),
            ({"action": '{"action": "tool"}'}, ("Load Manager", "Load tool")),
            ({"action": "tool", "setup_id": "s1"}, ("Load Manager", "Load tool")),
            ({"action": {"action": "connection", "connection_id": "c1"}}, ("Load Manager", "Load connection")),
            ({"action": "service"}, ("Load Manager", "Service")),
            ({"action": {"action": "drop table;"}}, ("Load Manager", None)),
            ({}, ("Load Manager", None)),
            (None, ("Load Manager", None)),
        ],
    )
    def test_display_labels_name_the_selected_load_action(self, tool_args: Any, labels: tuple[str, str | None]) -> None:
        assert LoadManager().display_labels("load_manager", tool_args) == labels


@pytest.mark.contract
class TestResolveRequirement:
    """A sub-agent's paused ``load_manager`` call, lifted onto the parent run as a requirement."""

    @staticmethod
    def _requirement(name: str, args: dict[str, Any] | None, *, external: bool = True) -> RunRequirement:
        return RunRequirement(
            tool_execution=ToolExecution(
                tool_call_id="tc1", tool_name=name, tool_args=args, external_execution_required=external
            )
        )

    async def test_a_pending_load_call_is_run_and_recorded_on_the_requirement(self) -> None:
        rig = await LoadRig().populate()
        requirement = self._requirement("load_manager", {"action": {"action": "tool", "setup_id": "setups:rag"}})

        assert await rig.loader.resolve_requirement(requirement) is True

        assert requirement.is_resolved() is True
        assert json.loads(requirement.external_execution_result or "")["output"]["status"] == "loaded"
        assert rig.loaded_setups() == ["setups:rag"]

    async def test_a_resolved_requirement_is_not_run_twice(self) -> None:
        rig = await LoadRig().populate()
        requirement = self._requirement("load_manager", {"action": {"action": "tool", "setup_id": "setups:rag"}})
        await rig.loader.resolve_requirement(requirement)
        first = requirement.external_execution_result

        assert await rig.loader.resolve_requirement(requirement) is False
        assert requirement.external_execution_result == first
        assert len(rig.remote.schema_calls) == 1

    @pytest.mark.parametrize(
        ("name", "external"),
        [("frontend_tool", True), ("tools_manager", True), ("load_manager", False)],
        ids=["frontend-tool", "another-manager", "not-waiting-on-external-execution"],
    )
    async def test_any_other_requirement_is_left_for_its_owner(self, name: str, external: bool) -> None:
        rig = await LoadRig().populate()
        requirement = self._requirement(
            name, {"action": {"action": "tool", "setup_id": "setups:rag"}}, external=external
        )

        assert await rig.loader.resolve_requirement(requirement) is False

        assert requirement.external_execution_result is None
        assert rig.base_tools == []

    async def test_a_requirement_without_a_tool_or_arguments(self) -> None:
        rig = await LoadRig().populate()
        bare = self._requirement("load_manager", None)

        assert await rig.loader.resolve_requirement(RunRequirement(tool_execution=None)) is False
        assert await rig.loader.resolve_requirement(bare) is True

        assert json.loads(bare.external_execution_result or "") == {
            "error": "invalid load action; accepted actions: connection, tool, unload_connection",
            "metadata": {"success": False, "tool": "load"},
        }
