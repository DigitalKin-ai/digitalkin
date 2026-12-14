"""Rehydration of loaded tools against Horizon's registry answers.

The registry is the production ``GrpcRegistry`` dialled to the registry double, which answers as Horizon
(services-provider ``registry/index.ts`` getSetup): a deleted setup is archived and both a missing and an
archived setup are the ``NOT_FOUND`` status. Such a tool no longer exists: the mission forgets it instead of
retrying it on every later turn.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from tests.modules.tool_slice_support import CappedStorage, Contexts, SchemaCommunication, Schemas
from tests.services.registry.registry_wire import RegistryWire

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.module.loaded_tools import LoadedToolStore
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.registry import get_registry_settings

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

pytestmark = [pytest.mark.comp_modules, pytest.mark.grpc, pytest.mark.timeout(20)]


@pytest.fixture
async def wire(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RegistryWire]:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
    get_client_settings.cache_clear()
    get_registry_settings.cache_clear()
    CircuitBreaker.clear_all()
    async with RegistryWire() as dialled:
        yield dialled
    get_registry_settings.cache_clear()


@pytest.mark.regression
class TestDeletedToolIsForgotten:
    async def test_a_tool_the_registry_answers_not_found_is_dropped_from_the_mission(self, wire: RegistryWire) -> None:
        wire.backend.seed_module("modules:rag", name="Doc Search")
        wire.backend.seed_setup("setups:docs", "modules:rag")
        wire.backend.seed_setup("setups:archived", "modules:rag", status="ARCHIVED")
        storage = CappedStorage("missions:m1")
        store = LoadedToolStore(storage)
        for setup_id in ("setups:docs", "setups:deleted", "setups:archived"):
            await store.save(setup_id)
        context = Contexts.build(
            wire.client, SchemaCommunication({"modules:rag": Schemas.handwritten("search")}), storage
        )

        assert await context.rehydrate_loaded_tools() == 1

        assert list(context.tool_cache.dynamic) == ["setups:docs"]
        assert await store.list_setup_ids() == ["setups:docs"]
