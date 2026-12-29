"""``services_manager`` against Horizon's setup service: a load by a key of the structure map, a refusal.

The setup client is the production ``GrpcSetup`` on a real channel; the backend double resolves
``structure_key`` as Horizon's ``structure-key.ts`` does (an exact top-level key, else ``[n]`` read as
``.n.`` and the path split on ``.``) and answers a missing key with the ``NOT_FOUND`` status
(services-provider ``setup/index.ts:131-138``). The keys are the ones the SDK advertises: the map a
create stored, written in the SDK grammar (``["notes.md"]`` for a key holding a dot, read whole here).
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import grpc
import pytest

from digitalkin.community.agno.toolkits import ServicesManager
from digitalkin.community.agno.toolkits.registry.action import ChangeVisibilityAction
from digitalkin.community.agno.toolkits.registry.services.action import (
    CreateServiceAction,
    LoadServiceAction,
    StructureServiceAction,
)
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.services.registry import ModuleInfo, RegistryModuleType
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.registry import DefaultRegistry
from tests.services.setup.setup_wire import SetupWire

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_community, pytest.mark.grpc, pytest.mark.timeout(20)]

CONTENT: dict[str, Any] = {
    "notes.md": "the notes file",
    "limits": {"max.tokens": 8000},
    "items": [{"title": "t0"}, {"title": "t1"}],
}
STRUCTURE = {
    '["notes.md"]': "the notes the service keeps",
    'limits["max.tokens"]': "the token cap",
    "items[1].title": "the second item's title",
}


class Stage:
    """A services manager over ``GrpcSetup`` dialled to the Horizon-shaped double, and the registry of kinds."""

    def __init__(self, wire: SetupWire) -> None:
        self.wire = wire
        self.registry = DefaultRegistry("", "", "")
        self.registry.add_module(ModuleInfo(module_id="modules:ctx", module_type=RegistryModuleType.SERVICE))
        self.registry.add_module(ModuleInfo(module_id="modules:tool", module_type=RegistryModuleType.TOOL_MODULE))
        self.manager = ServicesManager(wire.client, self.registry)

    async def call(self, action: Any) -> dict[str, Any]:
        return json.loads(await self.manager.services_manager(action))

    async def service(self) -> str:
        created = await self.call(CreateServiceAction(name="files", content=CONTENT, structure=STRUCTURE))
        return created["output"]["setup_id"]


@pytest.fixture
async def stage(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Stage]:
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
    get_client_settings.cache_clear()
    CircuitBreaker.clear_all()
    async with SetupWire() as wire:
        yield Stage(wire)


@pytest.mark.contract
class TestLoadByAMapKey:
    async def test_every_key_the_map_advertises_loads(self, stage: Stage) -> None:
        setup_id = await stage.service()
        advertised = (await stage.call(StructureServiceAction(setup_id=setup_id)))["output"]

        loaded = {
            key: (await stage.call(LoadServiceAction(setup_id=setup_id, key=key)))["output"] for key in advertised
        }

        assert loaded == {
            '["notes.md"]': {'["notes.md"]': "the notes file"},
            'limits["max.tokens"]': {'limits["max.tokens"]': 8000},
            "items[1].title": {"items[1].title": "t1"},
        }
        # A key holding a dot is read whole, at the top as below it: sent bare, Horizon would walk it to
        # notes -> md where no "notes.md" key exists. The structure read sends no key either.
        assert sorted(request.structure_key for request in stage.wire.peer.sent("GetSetup")) == [
            "",
            "",
            "",
            "items[1].title",
        ]

    @pytest.mark.parametrize(
        ("key", "refusal"),
        [
            # Never Horizon's raw gRPC refusal (DEV-1154): the model reads the same "no path" either way.
            ('["readme"]', 'setup_id = {}: no path ["readme"] in the configuration'),
            ('["readme.md"]', 'setup_id = {}: no path ["readme.md"] in the configuration'),
        ],
        ids=["sent-and-refused-by-horizon", "read-whole-and-refused-here"],
    )
    async def test_a_key_the_service_lacks_answers_not_found(self, stage: Stage, key: str, refusal: str) -> None:
        setup_id = await stage.service()

        refused = await stage.call(LoadServiceAction(setup_id=setup_id, key=key))

        assert refused["error"] == refusal.format(setup_id)

    @pytest.mark.regression
    async def test_a_dotted_list_index_loads(self, stage: Stage) -> None:
        setup_id = await stage.service()

        loaded = await stage.call(LoadServiceAction(setup_id=setup_id, key="items.1.title"))

        assert list(loaded["output"].values()) == ["t1"]

    async def test_a_keyed_load_of_a_tool_answers_the_kind_refusal_whatever_its_keys(self, stage: Stage) -> None:
        stage.wire.backend.module_id = "modules:tool"
        tool = await stage.wire.client.create_setup({"name": "a tool", "content": {"token": "TOOL-SECRET"}})

        missing = await stage.call(LoadServiceAction(setup_id=tool.id, key="nope"))
        present = await stage.call(LoadServiceAction(setup_id=tool.id, key="token"))

        refusal = f"{tool.id} is not a service setup (kind mismatch); refused"
        assert (missing["error"], present["error"]) == (refusal, refusal)


@pytest.mark.contract
class TestRefusalReason:
    async def test_a_refused_visibility_change_tells_the_model_horizons_reason(self, stage: Stage) -> None:
        """Horizon (setup/index.ts:328-330) answers a non super-admin making a setup PUBLIC with a fixed reason."""
        setup_id = await stage.service()
        stage.wire.peer.answer(
            "ChangeVisibility",
            (grpc.StatusCode.PERMISSION_DENIED, "Only a super-admin can make a kin or a tool PUBLIC"),
        )

        refused = await stage.call(ChangeVisibilityAction(setup_id=setup_id, visibility="public"))

        assert refused == {
            "error": "permission denied: change_visibility: Only a super-admin can make a kin or a tool PUBLIC",
            "metadata": {"success": False, "tool": "change_visibility"},
        }

    async def test_a_credential_in_the_refusal_never_reaches_the_model(self, stage: Stage) -> None:
        """The reason is the server's free text: a credential echoed in it is masked before the model reads it."""
        setup_id = await stage.service()
        stage.wire.peer.answer(
            "ChangeVisibility",
            (grpc.StatusCode.PERMISSION_DENIED, "denied for token=sk-live-123 via https://u:pw@idp.example/x?k=v"),
        )

        refused = await stage.call(ChangeVisibilityAction(setup_id=setup_id, visibility="public"))

        assert refused["error"].startswith("permission denied: change_visibility: denied for token=")
        assert all(secret not in refused["error"] for secret in ("sk-live-123", "u:pw", "k=v"))
