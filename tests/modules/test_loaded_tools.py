"""Mission-scoped lifetime of runtime-loaded tools.

A tool the agent loads mid-conversation must survive every later turn of *that* mission and appear in no other
mission of the same setup. The store runs against the real ``DefaultStorage`` (reloaded from disk between
turns, held to the backend's 100-record page), and rehydration against a real ``ModuleContext``; only the
registry, the remote module and storage outages are faked.
"""

import logging
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel
from tests.community.agno.agno_llm_storage_backend import StorageBackend
from tests.modules.tool_slice_support import (
    CappedStorage,
    Contexts,
    InMemoryRegistry,
    LogTap,
    SchemaCommunication,
    Schemas,
)

from digitalkin.models.module.loaded_tools import (
    LOADED_TOOLS_STORAGE_CONFIG,
    LoadedToolRecord,
    LoadedToolStore,
)
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.tool_cache import SelectedTool, ToolCache, ToolDefinition, ToolModuleInfo
from digitalkin.models.services.registry import SetupInfo
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.storage_strategy import StorageRecord

pytestmark = [pytest.mark.comp_modules]

MISSION, OTHER_MISSION = "missions:m1", "missions:m2"
DOCS, FILES, REVOKED, DELETED, FLAPPING, ORPHAN, UNREACHABLE = (
    "setups:docs",
    "setups:files",
    "setups:revoked",
    "setups:deleted",
    "setups:flapping",
    "setups:orphan",
    "setups:unreachable",
)


class OtherRecord(BaseModel):
    """Another writer's payload sitting in the same collection."""

    note: str


@pytest.fixture(autouse=True)
def storage_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """``DefaultStorage`` writes ``<mission_id>_local_storage.json`` in the working directory."""
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.fixture(autouse=True)
async def release_storage_clients() -> AsyncIterator[None]:
    """Release the ``GrpcStorage`` clients a test built, so the circuit breaker does not outlive it."""
    yield
    await StorageBackend.close_all()


class Stage:
    """Registry and modules of the rehydration tests, and one context per turn."""

    def __init__(self) -> None:
        self.registry = InMemoryRegistry()
        self.registry.add_tool(DOCS, "modules:rag", "Doc Search")
        self.registry.add_tool(FILES, "modules:files", "File Manager")
        self.registry.add_tool(REVOKED, "modules:rag", "Revoked Search")
        self.registry.add_tool(FLAPPING, "modules:files", "Flapping")
        self.registry.add_tool(UNREACHABLE, "modules:down", "Unreachable")
        self.registry.setups[ORPHAN] = SetupInfo(setup_id=ORPHAN, name="Orphan", module_id="modules:gone")
        self.registry.denied.add(REVOKED)
        self.registry.failing[FLAPPING] = ConnectionError("registry flapping")
        self.communication = SchemaCommunication({
            "modules:rag": Schemas.handwritten("search", "edit"),
            "modules:files": Schemas.handwritten("list_files"),
        })
        self.communication.failing["modules:down"] = ConnectionError("module unreachable")
        self.shared = ToolCache()
        self.shared.add(ToolModuleInfo(module_id="modules:declared", setup_id="setups:declared", tool_name="Declared"))

    def turn(self, storage: CappedStorage, mission_id: str = MISSION) -> ModuleContext:
        """A fresh context, as every user message builds one, over the setup's shared declared layer."""
        return Contexts.build(
            self.registry, self.communication, storage, tool_cache=self.shared.mission_view(), mission_id=mission_id
        )


@pytest.fixture
def stage() -> Stage:
    return Stage()


@pytest.mark.idempotency
class TestLoadedToolStorePersistence:
    """Loaded ids are written once per id under the mission and read back whole on a later turn."""

    async def test_saving_an_id_again_keeps_one_record_keyed_by_the_setup_id_under_the_mission(self) -> None:
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)

        with LogTap.capture() as logs:
            assert [await store.save(sid) for sid in (FILES, DOCS, FILES, FILES)] == [True, True, True, True]
            assert await store.list_setup_ids() == [FILES, DOCS]

        assert logs.problems() == []
        assert logs.at(logging.INFO, "LoadedToolStore:") == [
            *(f"LoadedToolStore: persisted '{sid}'" for sid in (FILES, DOCS, FILES, FILES)),
            f"LoadedToolStore: 2 loaded tool(s) to rehydrate: ['{FILES}', '{DOCS}']",
        ]
        assert [(r.context, r.collection, r.record_id, r.data) for r in storage.storage.values()] == [
            (MISSION, "loaded_tools", FILES, LoadedToolRecord(setup_id=FILES)),
            (MISSION, "loaded_tools", DOCS, LoadedToolRecord(setup_id=DOCS)),
        ]
        assert LoadedToolStore.COLLECTION == "loaded_tools"
        assert {"loaded_tools": LoadedToolRecord} == LOADED_TOOLS_STORAGE_CONFIG

    async def test_ids_come_back_on_the_next_turn_of_the_same_mission_only(self) -> None:
        first_turn = LoadedToolStore(CappedStorage(MISSION))
        await first_turn.save(DOCS)
        await LoadedToolStore(CappedStorage(OTHER_MISSION)).save(FILES)

        assert await LoadedToolStore(CappedStorage(MISSION)).list_setup_ids() == [DOCS]
        assert await LoadedToolStore(CappedStorage(OTHER_MISSION)).list_setup_ids() == [FILES]

    async def test_more_loads_than_the_storage_default_page_are_all_listed(self) -> None:
        """The storage service answers 20 records unless asked for more."""
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        ids = [f"setups:tool-{index:02d}" for index in range(37)]
        for setup_id in ids:
            await store.save(setup_id)

        assert await store.list_setup_ids() == ids

    async def test_forget_removes_that_id_alone_and_tolerates_an_unknown_one(self) -> None:
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        for setup_id in (DOCS, FILES, DELETED):
            await store.save(setup_id)

        await store.forget(FILES)
        await store.forget(FILES)
        await store.forget("setups:never-loaded")

        assert await store.list_setup_ids() == [DOCS, DELETED]
        assert await LoadedToolStore(CappedStorage(MISSION)).list_setup_ids() == [DOCS, DELETED]


@pytest.mark.edge_case
class TestLoadedToolStoreFailSoft:
    """Every method returns instead of raising, and an unregistered collection costs no storage round-trip."""

    async def test_an_unregistered_collection_degrades_without_a_storage_call(self) -> None:
        storage = CappedStorage(MISSION, registered=False)
        store = LoadedToolStore(storage)

        with LogTap.capture() as logs:
            saved = await store.save(DOCS)
            listed = await store.list_setup_ids()
            await store.forget(DOCS)

        assert (saved, listed) == (False, [])
        assert storage.backend_calls == []
        assert storage.storage == {}
        assert logs.problems() == [
            (
                "LoadedToolStore: collection 'loaded_tools' is not registered on this module "
                "(add LOADED_TOOLS_STORAGE_CONFIG to services_config_params); "
                f"'{DOCS}' will not survive the current turn"
            )
        ]

    @pytest.mark.parametrize("failing_call", ["update", "store"])
    async def test_a_failed_write_reports_the_id_as_not_persisted(self, failing_call: str) -> None:
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        await store.save(FILES)
        storage.down.add(failing_call)

        with LogTap.capture() as logs:
            saved = await store.save(DOCS)

        assert saved is False
        assert logs.problems() == [f"LoadedToolStore: could not persist '{DOCS}'; it will not survive this turn"]
        assert logs.at(logging.INFO, "persisted") == []
        storage.down.clear()
        assert await store.list_setup_ids() == [FILES]

    async def test_a_failed_listing_runs_the_turn_without_the_tools_and_loses_none(self) -> None:
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        await store.save(DOCS)
        await store.save(FILES)
        storage.down.add("list")

        assert await store.list_setup_ids() == []

        storage.down.clear()
        assert await store.list_setup_ids() == [DOCS, FILES]

    async def test_a_failed_forget_is_swallowed_and_the_id_stays(self) -> None:
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        await store.save(DOCS)
        storage.down.add("remove")

        await store.forget(DOCS)

        assert await store.list_setup_ids() == [DOCS]


@pytest.mark.parity
class TestLoadedToolStoreAgainstBackendRules:
    """What only the production storage service does: other writers' records, and pages capped at 100."""

    async def test_records_that_are_not_loaded_tools_are_skipped_wherever_they_sit(self) -> None:
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        await store.save(DOCS)
        await store.save(FILES)

        def foreign(record_id: str, data: BaseModel) -> StorageRecord:
            return StorageRecord(context=MISSION, collection="loaded_tools", record_id=record_id, data=data)

        storage.foreign = [
            foreign("someone-else", OtherRecord(note="not a tool")),
            foreign("blank", LoadedToolRecord(setup_id="")),
            foreign("lookalike", ToolDefinition(name="setup_id", description="has no setup_id field")),
            # Another model that does carry a setup_id: its id is someone else's, never guessed to be a load.
            foreign("twin-field", SelectedTool(setup_id="setups:someone-elses-selection", name="Selected")),
        ]

        with LogTap.capture() as logs:
            assert await store.list_setup_ids() == [DOCS, FILES]

        assert logs.at(logging.INFO, "to rehydrate") == [
            f"LoadedToolStore: 2 loaded tool(s) to rehydrate: ['{DOCS}', '{FILES}']"
        ]

    async def test_a_mission_filling_exactly_one_backend_page_lists_it_whole(self) -> None:
        """100 records is the most the storage service answers in one call: the store must ask for all of them."""
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        ids = [f"setups:tool-{index:03d}" for index in range(100)]
        for setup_id in ids:
            await store.save(setup_id)

        assert await store.list_setup_ids() == ids
        assert await LoadedToolStore(CappedStorage(MISSION)).list_setup_ids() == ids

    async def test_a_mission_with_more_loads_than_one_backend_page_lists_them_all(self) -> None:
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        ids = [f"setups:tool-{index:03d}" for index in range(103)]
        for setup_id in ids:
            await store.save(setup_id)

        assert await store.list_setup_ids() == ids

    async def test_a_page_of_records_this_client_cannot_read_does_not_hide_the_loads_after_it(self) -> None:
        """Over gRPC a record the client cannot read is left out of its page: a page of 100 comes back empty."""
        backend = StorageBackend()
        for index in range(103):
            backend.seed(LoadedToolStore.COLLECTION, f"r{index:03d}", {"setup_id": f"setups:tool-{index:03d}"})
        backend.unreadable.update(f"r{index:03d}" for index in range(100))

        assert await LoadedToolStore(backend.client(dict(LOADED_TOOLS_STORAGE_CONFIG))).list_setup_ids() == [
            f"setups:tool-{index:03d}" for index in range(100, 103)
        ]
        assert [name for name, _ in backend.calls if name == "ListRecords"] == ["ListRecords"] * 2


@pytest.mark.lifecycle
class TestRehydrateLoadedTools:
    """What ``prepare()`` runs on every turn to make a load outlive its turn."""

    async def test_a_load_survives_into_the_next_turn_of_its_mission_and_no_other(self, stage: Stage) -> None:
        first = stage.turn(CappedStorage(MISSION))
        loaded = await first.resolve_tool(DOCS)
        assert await first.persist_loaded_tool(DOCS) is True
        assert await first.resolve_tool(FILES) is not None  # loaded but never persisted: lasts this turn only

        # The module changed its triggers between the two messages.
        stage.communication.inputs["modules:rag"] = Schemas.handwritten("search", "edit", "summarize")
        second = stage.turn(CappedStorage(MISSION))
        elsewhere = stage.turn(CappedStorage(OTHER_MISSION), OTHER_MISSION)

        assert await second.rehydrate_loaded_tools() == 1
        assert await elsewhere.rehydrate_loaded_tools() == 0

        assert list(second.tool_cache.dynamic) == [DOCS]
        restored = second.tool_cache.dynamic[DOCS]
        assert restored is not loaded
        assert (restored.module_id, [t.name for t in restored.tools]) == (
            "modules:rag",
            ["search", "edit", "summarize"],
        )
        assert elsewhere.tool_cache.dynamic == {}
        assert list(second.tool_cache.declared) == list(stage.shared.declared) == ["setups:declared"]
        assert stage.shared.dynamic == {}

    async def test_one_pass_restores_what_resolves_forgets_what_is_gone_and_keeps_what_merely_failed(
        self, stage: Stage
    ) -> None:
        storage = CappedStorage(MISSION)
        store = LoadedToolStore(storage)
        for setup_id in (REVOKED, DOCS, DELETED, FLAPPING, ORPHAN, UNREACHABLE, FILES):
            await store.save(setup_id)
        context = stage.turn(storage)

        with LogTap.capture() as logs:
            restored = await context.rehydrate_loaded_tools()

        assert restored == 2
        assert sorted(context.tool_cache.dynamic) == [DOCS, FILES]
        # Revoked, deleted and module-less ids are dropped for good; a registry or module hiccup is retried next turn.
        assert await store.list_setup_ids() == [DOCS, FLAPPING, UNREACHABLE, FILES]
        assert logs.at(logging.WARNING, "rehydrate_loaded_tools") == [
            f"rehydrate_loaded_tools: access to '{REVOKED}' was revoked; dropping it from the mission",
            f"rehydrate_loaded_tools: '{DELETED}' no longer exists; dropping it from the mission",
            f"rehydrate_loaded_tools: could not restore '{FLAPPING}': registry flapping",
            f"rehydrate_loaded_tools: '{ORPHAN}' no longer exists; dropping it from the mission",
            f"rehydrate_loaded_tools: could not restore '{UNREACHABLE}': module unreachable",
        ]
        assert logs.at(logging.INFO, "rehydrate_loaded_tools") == [
            "rehydrate_loaded_tools: restored 2/7 loaded tool(s)"
        ]

    async def test_a_kept_id_is_restored_once_the_registry_answers_again(self, stage: Stage) -> None:
        storage = CappedStorage(MISSION)
        await LoadedToolStore(storage).save(FLAPPING)
        assert await stage.turn(storage).rehydrate_loaded_tools() == 0

        del stage.registry.failing[FLAPPING]
        later = stage.turn(CappedStorage(MISSION))

        assert await later.rehydrate_loaded_tools() == 1
        assert [t.name for t in later.tool_cache.dynamic[FLAPPING].tools] == ["list_files"]

    @pytest.mark.security
    async def test_every_turn_checks_access_again(self, stage: Stage) -> None:
        storage = CappedStorage(MISSION)
        await LoadedToolStore(storage).save(DOCS)
        await LoadedToolStore(storage).save(FILES)
        assert await stage.turn(storage).rehydrate_loaded_tools() == 2

        stage.registry.denied.add(DOCS)
        next_turn = stage.turn(CappedStorage(MISSION))

        assert await next_turn.rehydrate_loaded_tools() == 1
        assert list(next_turn.tool_cache.dynamic) == [FILES]
        assert await LoadedToolStore(CappedStorage(MISSION)).list_setup_ids() == [FILES]
        assert sorted(stage.registry.called("get_setup")) == [DOCS, DOCS, FILES, FILES]

    @pytest.mark.security
    async def test_a_revoked_load_is_dropped_even_when_the_setup_also_declares_the_tool(self, stage: Stage) -> None:
        """The shared declared layer is no shortcut around the permission gate: a stored id is checked every turn."""
        storage = CappedStorage(MISSION)
        await LoadedToolStore(storage).save(DOCS)
        await LoadedToolStore(storage).save(FILES)
        stage.shared.add(ToolModuleInfo(module_id="modules:rag", setup_id=DOCS, tool_name="Declared Docs"))
        stage.registry.denied.add(DOCS)
        context = stage.turn(storage)

        with LogTap.capture() as logs:
            restored = await context.rehydrate_loaded_tools()

        assert restored == 1
        assert list(context.tool_cache.dynamic) == [FILES]
        assert sorted(stage.registry.called("get_setup")) == [DOCS, FILES]
        assert await LoadedToolStore(CappedStorage(MISSION)).list_setup_ids() == [FILES]
        assert logs.at(logging.WARNING, "rehydrate_loaded_tools") == [
            f"rehydrate_loaded_tools: access to '{DOCS}' was revoked; dropping it from the mission"
        ]

    async def test_a_tool_already_in_the_mission_layer_is_not_resolved_again(self, stage: Stage) -> None:
        storage = CappedStorage(MISSION)
        await LoadedToolStore(storage).save(DOCS)
        await LoadedToolStore(storage).save(FILES)
        context = stage.turn(storage)
        already = await context.resolve_tool(DOCS)
        stage.registry.calls.clear()

        assert await context.rehydrate_loaded_tools() == 1

        assert stage.registry.called("get_setup") == [FILES]
        assert context.tool_cache.dynamic[DOCS] is already
        assert sorted(context.tool_cache.dynamic) == [DOCS, FILES]

    @pytest.mark.parametrize("registered", [True, False], ids=["nothing-loaded", "collection-not-registered"])
    async def test_a_mission_without_loads_resolves_nothing(self, stage: Stage, registered: bool) -> None:
        storage = CappedStorage(MISSION, registered=registered)
        context = stage.turn(storage)

        assert await context.rehydrate_loaded_tools() == 0

        assert stage.registry.calls == []
        assert context.tool_cache.dynamic == {}
        assert storage.backend_calls == (["list"] if registered else [])
        assert await context.persist_loaded_tool(DOCS) is registered

    @pytest.mark.parametrize("outage", ["list", "remove"])
    async def test_a_storage_outage_never_fails_the_turn(self, stage: Stage, outage: str) -> None:
        storage = CappedStorage(MISSION)
        await LoadedToolStore(storage).save(REVOKED)
        await LoadedToolStore(storage).save(FILES)
        storage.down.add(outage)
        context = stage.turn(storage)

        restored = await context.rehydrate_loaded_tools()

        assert restored == (0 if outage == "list" else 1)
        assert list(context.tool_cache.dynamic) == ([] if outage == "list" else [FILES])
        storage.down.clear()
        assert await LoadedToolStore(storage).list_setup_ids() == [REVOKED, FILES]


@pytest.mark.lifecycle
class TestLoadedConnections:
    """A loaded connection shares the ``loaded_tools`` collection, so modules register nothing new."""

    async def test_a_connection_round_trips_apart_from_the_tools(self, stage: Stage) -> None:
        """Each list reads only its own ids, whatever else the collection holds."""
        storage = CappedStorage(MISSION)
        await LoadedToolStore(storage).save(DOCS)
        context = stage.turn(storage)

        assert await context.persist_loaded_connection("conn_1") is True
        assert await context.loaded_connection_ids() == ["conn_1"]
        assert await LoadedToolStore(storage).list_setup_ids() == [DOCS]
        assert [(r.record_id, r.data) for r in storage.storage.values()] == [
            (DOCS, LoadedToolRecord(setup_id=DOCS)),
            ("conn_1", LoadedToolRecord(connection_id="conn_1")),
        ]

    async def test_a_forgotten_connection_leaves_the_mission(self, stage: Stage) -> None:
        storage = CappedStorage(MISSION)
        context = stage.turn(storage)
        await context.persist_loaded_connection("conn_1")

        await context.forget_loaded_connection("conn_1")

        assert await stage.turn(CappedStorage(MISSION)).loaded_connection_ids() == []

    async def test_forgetting_a_connection_never_drops_a_tool(self, stage: Stage) -> None:
        """Tools share the collection: a model that unloads a connection with a tool's setup id must not lose it."""
        storage = CappedStorage(MISSION)
        context = stage.turn(storage)
        await context.persist_loaded_tool(DOCS)

        await context.forget_loaded_connection(DOCS)

        assert await LoadedToolStore(storage).list_setup_ids() == [DOCS]

    @pytest.mark.parametrize("failing", ["read", "list_page"])
    async def test_a_connection_is_forgotten_when_its_record_cannot_be_read(
        self, stage: Stage, monkeypatch: pytest.MonkeyPatch, failing: str
    ) -> None:
        """The model was told it is unloaded: a failed read must not bring it back at the next turn."""
        storage = CappedStorage(MISSION)
        context = stage.turn(storage)
        await context.persist_loaded_connection("conn_1")

        with monkeypatch.context() as outage:
            outage.setattr(storage, failing, AsyncMock(side_effect=StorageServiceError("storage down")))
            await context.forget_loaded_connection("conn_1")

        assert await context.loaded_connection_ids() == []

    async def test_without_the_collection_a_connection_lasts_the_turn(self, stage: Stage) -> None:
        """A module that never registered the collection keeps the old behaviour, at no storage call."""
        storage = CappedStorage(MISSION, registered=False)
        context = stage.turn(storage)

        assert await context.persist_loaded_connection("conn_1") is False
        assert await context.loaded_connection_ids() == []
        assert storage.backend_calls == []

    async def test_rehydrating_tools_never_drops_a_connection(self, stage: Stage) -> None:
        """A connection record is not a setup: the tool rehydration neither resolves nor forgets it."""
        storage = CappedStorage(MISSION)
        await LoadedToolStore(storage).save_connection("conn_1")

        assert await stage.turn(storage).rehydrate_loaded_tools() == 0

        assert stage.registry.calls == []
        assert await LoadedToolStore(storage).list_connection_ids() == ["conn_1"]

    async def test_a_turn_reads_the_collection_once(self, stage: Stage) -> None:
        """The tool rehydration already read the connections; a load or an unload makes the next read a fresh one."""
        storage = CappedStorage(MISSION)
        await LoadedToolStore(storage).save_connection("conn_1")
        context = stage.turn(storage)
        await context.rehydrate_loaded_tools()
        read = len(storage.backend_calls)

        assert await context.loaded_connection_ids() == ["conn_1"]
        assert len(storage.backend_calls) == read

        await context.persist_loaded_connection("conn_2")
        assert await context.loaded_connection_ids() == ["conn_1", "conn_2"]
        await context.forget_loaded_connection("conn_1")
        assert await context.loaded_connection_ids() == ["conn_2"]
