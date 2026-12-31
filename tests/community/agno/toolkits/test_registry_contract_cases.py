"""Registry managers held to their contract on inputs that tell a right implementation from a wrong one.

The managers run here over ``WireSetup``: every answer of the setup backend crosses the real ``setup.v1``
messages, so numbers come back the way a protobuf ``Struct`` carries them and no stored object is shared
with the code under test. The deployment holds two setups of each object type, each with its own module
and a two-version history, so the decisive element is never the only one.
"""

import asyncio
import datetime as dt
import json
import time
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any, ClassVar, get_args
from unittest.mock import AsyncMock, Mock

import pytest
from agno.models.message import Message
from agno.models.response import ModelResponse

from digitalkin.community.agno.toolkits import KinsManager, ServicesManager, ToolsManager
from digitalkin.community.agno.toolkits.registry.base import RegistryActionCtx, RegistryObjectToolKit
from digitalkin.community.agno.toolkits.registry.kins.action import KinActions
from digitalkin.community.agno.toolkits.registry.services.action import ServiceActions
from digitalkin.community.agno.toolkits.registry.tools.action import ToolActions
from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.models.services.registry import (
    ModuleInfo,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistryVisibility,
    SetupSummary,
)
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError, RegistryServiceError
from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.setup.exceptions import SetupServiceError
from digitalkin.services.setup.setup_strategy import SetupWrite
from tests.community.agno.toolkits.registry_wire_setup import RegistryWorld, WireSetup

pytestmark = [pytest.mark.comp_community]

_MANAGERS: dict[str, tuple[type[RegistryObjectToolKit], str]] = {
    "tool": (ToolsManager, "tools_manager"),
    "service": (ServicesManager, "services_manager"),
    "kin": (KinsManager, "kins_manager"),
}


async def _call(world: RegistryWorld, kind: str, context: Any = None, **action: Any) -> tuple[dict[str, Any], str]:
    """Send one raw action, as agno passes the model's arguments, to the manager of ``kind``.

    Returns:
        The parsed envelope and its raw text.
    """
    manager_class, entrypoint = _MANAGERS[kind]
    manager = manager_class(world.setup, world.registry, context)  # type: ignore[call-arg]
    raw = await vars(manager_class)[entrypoint](manager, action)
    return json.loads(raw), raw


async def _service(world: RegistryWorld, content: dict[str, Any], structure: dict[str, str] | None = None) -> str:
    """Create a service through the manager and return its setup id.

    Returns:
        The created service's setup id.
    """
    env, _ = await _call(world, "service", action="create", name="Made", content=content, structure=structure or {})
    assert env["metadata"]["success"] is True, env
    return env["output"]["setup_id"]


class _SearchRegistry(DefaultRegistry):
    """A registry answering a fixed list of hits and recording what the manager asked for."""

    def __init__(self, hits: list[SetupSummary]) -> None:
        super().__init__("", "", "")
        self.hits = hits
        self.asked: list[dict[str, Any]] = []

    async def search_setups(self, **kwargs: Any) -> list[SetupSummary]:  # type: ignore[override]
        self.asked.append(kwargs)
        return self.hits[: kwargs["limit"]]


@pytest.mark.edge_case
class TestSearchPageSignal:
    """``truncated`` says a further usable row exists; a versionless hit is neither shown nor counted."""

    @staticmethod
    def _hit(name: str, *, version: str | None = "1.0.0") -> SetupSummary:
        return SetupSummary(
            setup_id=f"setups:{name}", name=name, module_type=RegistryModuleType.TOOL_MODULE, setup_version=version
        )

    @pytest.mark.parametrize(
        ("limit", "hits", "asked", "shown", "truncated"),
        [
            (2, ["a", "b", "c"], 3, ["a", "b"], True),
            (2, ["a", "b"], 3, ["a", "b"], False),
            (2, ["a", "b", "-c"], 3, ["a", "b"], False),
            (2, ["-a", "b", "c"], 3, ["b", "c"], False),
            (2, ["a", "-b", "c"], 3, ["a", "c"], False),
            (3, ["-a", "-b", "-c", "-d"], 4, [], False),
            (1, ["a", "b", "c"], 2, ["a"], True),
            (100, [f"s{index:03d}" for index in range(120)], 100, [f"s{index:03d}" for index in range(100)], False),
            (99, [f"s{index:03d}" for index in range(120)], 100, [f"s{index:03d}" for index in range(99)], True),
        ],
        ids=[
            "one more usable row",
            "exactly a page",
            "probe row has no version",
            "first row has no version",
            "middle row has no version",
            "no usable row at all",
            "limit one",
            "ceiling leaves no room for the probe",
            "one under the ceiling probes",
        ],
    )
    async def test_the_page_and_its_signal(
        self, limit: int, hits: list[str], asked: int, shown: list[str], truncated: bool
    ) -> None:
        registry = _SearchRegistry([
            self._hit(name.removeprefix("-"), version=None if name.startswith("-") else "1.0.0") for name in hits
        ])

        raw = await ToolsManager(DefaultSetup(), registry).tools_manager({"action": "search", "limit": limit})

        output = json.loads(raw)["output"]
        assert registry.asked[0]["limit"] == asked
        assert [row["setup_id"] for row in output["setups"]] == [f"setups:{name}" for name in shown]
        assert (output["total_returned"], output["truncated"], output["offset"]) == (len(shown), truncated, 0)

    async def test_a_tool_row_is_exactly_the_fields_a_caller_can_act_on(self) -> None:
        registry = _SearchRegistry([
            SetupSummary(
                setup_id="setups:full",
                name="Full",
                documentation="what it does",
                status=RegistrySetupStatus.CONFIGURATION_SUCCEEDED,
                visibility=RegistryVisibility.INTERNAL,
                organization_id="org-must-not-show",
                module_id="modules:must-not-show",
                module_name="full-module",
                module_type=RegistryModuleType.TOOL_MODULE,
                setup_version_id="setup_versions:must-not-show",
                setup_version="2.3.4",
                structure={"a": "a tool row never shows a map"},
                tags=["Web", "builder"],
            ),
            SetupSummary(setup_id="setups:bare", name="Bare", setup_version="0.0.1", documentation=""),
        ])

        raw = await ToolsManager(DefaultSetup(), registry).tools_manager({"action": "search", "offset": 7})

        assert json.loads(raw)["output"] == {
            "total_returned": 2,
            "truncated": False,
            "offset": 7,
            "setups": [
                {
                    "setup_id": "setups:full",
                    "name": "Full",
                    "module_name": "full-module",
                    "version": "2.3.4",
                    "tags": ["Web", "builder"],
                    "visibility": "internal",
                    "status": "configuration_succeeded",
                    "documentation": "what it does",
                },
                {
                    "setup_id": "setups:bare",
                    "name": "Bare",
                    "module_name": None,
                    "version": "0.0.1",
                    "tags": [],
                    "visibility": None,
                    "status": None,
                    "documentation": None,
                },
            ],
        }
        assert "must-not-show" not in raw

    @pytest.mark.parametrize("kind", ["tool", "service", "kin"])
    async def test_a_search_returns_both_setups_of_its_type_and_none_of_the_others(self, kind: str) -> None:
        world = RegistryWorld()

        env, raw = await _call(world, kind, action="search", query="")

        assert [row["setup_id"] for row in env["output"]["setups"]] == [f"setups:{kind}-a", f"setups:{kind}-b"]
        assert "CONTENT-OF" not in raw, "a search row never carries configuration values"


def _foreign_cases() -> list[Any]:
    """Every id-targeting action of every manager, aimed at an existing setup of each other type."""
    shared = [
        {"action": "get"},
        {"action": "update", "name": "hijacked", "content": {"hijacked": True}},
        {"action": "delete"},
        {"action": "change_visibility", "visibility": "public"},
        {"action": "list_versions"},
        {"action": "set_version", "setup_version_id": "<target>:v1"},
    ]
    services_only = [
        {"action": "update", "name": "hijacked", "content": {"hijacked": True}, "structure": {}},
        {"action": "load"},
        {"action": "load", "key": "marker"},
        {"action": "structure"},
        {"action": "search_structure", "query": "marker"},
        {"action": "patch", "path": "marker", "value": "hijacked", "structure": {}},
        {"action": "append", "path": "added", "value": "hijacked", "structure": {}},
        {"action": "append", "path": "items", "items": ["hijacked"], "structure": {}},
        {"action": "remove", "path": "marker"},
        {"action": "update_structure", "entries": {"marker": "hijacked"}},
        {
            "action": "generate",
            "brief": "b",
            "sections": [{"path": "marker", "instructions": "write it", "summary": "s"}],
        },
    ]
    cases = []
    for manager in ("tool", "service", "kin"):
        actions = [*shared[:1], *services_only, *shared[2:]] if manager == "service" else shared
        for target in ("tool", "service", "kin"):
            if target == manager:
                continue
            cases.extend(
                pytest.param(manager, target, action, id=f"{manager}s_manager {action['action']} on a {target}")
                for action in actions
            )
    return cases


@pytest.mark.security
class TestTypeBoundaryMatrix:
    """No manager reads or writes a setup of another type, whatever the action, and a refusal changes nothing."""

    @pytest.mark.parametrize(("manager", "target", "action"), _foreign_cases())
    async def test_a_foreign_setup_is_refused_untouched(
        self, manager: str, target: str, action: dict[str, Any]
    ) -> None:
        world = RegistryWorld()
        target_id = f"setups:{target}-b"
        before = world.snapshot()
        fields = {
            name: value.replace("<target>", target_id) if isinstance(value, str) else value
            for name, value in action.items()
        }
        invalidate = Mock()
        context = SimpleNamespace(
            callbacks=SimpleNamespace(invalidate_setup=invalidate), get_module_config_schema=AsyncMock(return_value={})
        )

        env, raw = await _call(world, manager, context, setup_id=target_id, **fields)

        kind_name = {"tool": "tool_module", "service": "service", "kin": "archetype"}[manager]
        assert env == {
            "error": f"{target_id} is not a {kind_name} setup (kind mismatch); refused",
            "metadata": {"success": False, "tool": action["action"]},
        }
        assert "CONTENT-OF" not in raw
        assert "MAP-OF" not in raw
        assert world.snapshot() == before
        invalidate.assert_not_called()

    @pytest.mark.parametrize("key", ["api_key", "items[0].secret"])
    @pytest.mark.parametrize("target", ["tool", "kin"])
    async def test_a_keyed_load_of_a_foreign_setup_answers_the_same_refusal_whatever_it_holds(
        self, target: str, key: str
    ) -> None:
        """The refusal is the same for a key the foreign configuration has and for one it lacks: no key oracle."""
        world = RegistryWorld()
        target_id = f"setups:{target}-b"

        held, _ = await _call(world, "service", action="load", setup_id=target_id, key="items[0].title")
        lacked, raw = await _call(world, "service", action="load", setup_id=target_id, key=key)

        refusal = {
            "error": f"{target_id} is not a service setup (kind mismatch); refused",
            "metadata": {"success": False, "tool": "load"},
        }
        assert held == refusal
        assert lacked == refusal, raw

    @pytest.mark.parametrize("manager", ["tool", "service", "kin"])
    async def test_the_same_actions_reach_a_setup_of_the_managers_own_type(self, manager: str) -> None:
        """The matrix above would pass on a manager that refuses everything: its own type goes through."""
        world = RegistryWorld()
        own = f"setups:{manager}-b"

        got, _ = await _call(world, manager, action="get", setup_id=own)
        activated, _ = await _call(world, manager, action="set_version", setup_id=own, setup_version_id=f"{own}:v1")
        deleted, _ = await _call(world, manager, action="delete", setup_id=own)

        assert got["output"]["id"] == own
        assert activated["metadata"]["success"] is True
        assert world.setup.setups[own].status is RegistrySetupStatus.ARCHIVED
        assert deleted["output"] is True
        assert world.setup.setups[f"setups:{manager}-a"].status is not RegistrySetupStatus.ARCHIVED, (
            "only the targeted setup is deleted"
        )

    async def test_a_type_learnt_by_one_manager_never_opens_the_setup_to_another(self) -> None:
        """The module-type cache is shared by the three managers of a process: it caches the type, not a pass."""
        world = RegistryWorld()
        world.registry.discover_by_id = AsyncMock(wraps=world.registry.discover_by_id)  # type: ignore[method-assign]

        allowed, _ = await _call(world, "tool", action="get", setup_id="setups:tool-b")
        refused, raw = await _call(world, "kin", action="get", setup_id="setups:tool-b")
        deleted, _ = await _call(world, "service", action="delete", setup_id="setups:tool-b")

        assert allowed["metadata"]["success"] is True
        assert refused["error"] == "setups:tool-b is not a archetype setup (kind mismatch); refused"
        assert deleted["error"] == "setups:tool-b is not a service setup (kind mismatch); refused"
        assert "CONTENT-OF" not in raw
        assert "setups:tool-b" in world.setup.setups
        assert world.registry.discover_by_id.await_count == 1

    async def test_set_version_refuses_a_version_of_another_setup_of_the_same_type(self) -> None:
        """A version id that exists, on a setup this manager may touch, is still not a version of this setup."""
        world = RegistryWorld()
        before = world.snapshot()

        env, _ = await _call(
            world, "kin", action="set_version", setup_id="setups:kin-a", setup_version_id="setups:kin-b:v1"
        )

        assert env["metadata"] == {"success": False, "tool": "set_version"}
        assert "setups:kin-b:v1" in env["error"]
        assert world.snapshot() == before

    @pytest.mark.parametrize("action", ["patch", "remove", "append", "update_structure"])
    async def test_an_edit_refuses_a_base_version_of_another_service(self, action: str) -> None:
        world = RegistryWorld()
        before = world.snapshot()
        fields: dict[str, Any] = {
            "patch": {"path": "marker", "value": "x", "structure": {}},
            "remove": {"path": "marker"},
            "append": {"path": "added", "value": "x", "structure": {}},
            "update_structure": {"entries": {"marker": "x"}},
        }[action]

        env, raw = await _call(
            world,
            "service",
            action=action,
            setup_id="setups:service-a",
            setup_version_id="setups:service-b:v1",
            **fields,
        )

        assert env == {
            "error": "setups:service-b:v1 is not a version of setups:service-a; refused",
            "metadata": {"success": False, "tool": action},
        }
        assert "CONTENT-OF-service-b" not in raw
        assert world.snapshot() == before


@pytest.mark.edge_case
class TestModuleTypeCache:
    """A module's type is asked once and trusted for ten minutes; an unresolvable module is never trusted."""

    @staticmethod
    def _clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
        now = [1000.0]
        monkeypatch.setattr(time, "monotonic", lambda: now[0])
        return now

    @pytest.mark.parametrize(("elapsed", "lookups"), [(0.0, 0), (599.0, 0), (601.0, 1), (86400.0, 1)])
    async def test_the_registry_is_asked_again_only_after_ten_minutes(
        self, monkeypatch: pytest.MonkeyPatch, elapsed: float, lookups: int
    ) -> None:
        world, now = RegistryWorld(), self._clock(monkeypatch)
        await _call(world, "kin", action="get", setup_id="setups:kin-b")
        world.registry.discover_by_id = AsyncMock(wraps=world.registry.discover_by_id)  # type: ignore[method-assign]
        now[0] += elapsed

        env, _ = await _call(world, "kin", action="get", setup_id="setups:kin-b")

        assert env["output"]["id"] == "setups:kin-b"
        assert world.registry.discover_by_id.await_count == lookups

    async def test_a_removed_module_stops_being_served_once_its_entry_aged_out(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        world, now = RegistryWorld(), self._clock(monkeypatch)
        await _call(world, "kin", action="get", setup_id="setups:kin-b")
        del world.registry._modules["modules:kin-b"]

        now[0] += 599
        still, _ = await _call(world, "kin", action="get", setup_id="setups:kin-b")
        now[0] += 2
        gone, raw = await _call(world, "kin", action="get", setup_id="setups:kin-b")

        assert still["metadata"]["success"] is True
        assert gone["metadata"] == {"success": False, "tool": "get"}
        assert "CONTENT-OF" not in raw

    async def test_a_module_is_cached_under_its_own_id_not_under_the_setup(self) -> None:
        """Two setups on one module cost one lookup; a setup on another module costs its own."""
        world = RegistryWorld()
        twin = world.setup.setups["setups:kin-a"].model_copy(deep=True, update={"id": "setups:kin-twin"})
        world.setup.setups["setups:kin-twin"] = twin
        world.registry.discover_by_id = AsyncMock(wraps=world.registry.discover_by_id)  # type: ignore[method-assign]

        for setup_id in ("setups:kin-a", "setups:kin-twin", "setups:kin-b", "setups:kin-a"):
            env, _ = await _call(world, "kin", action="get", setup_id=setup_id)
            assert env["output"]["id"] == setup_id

        assert [call.args[0] for call in world.registry.discover_by_id.await_args_list] == [
            "modules:kin-a",
            "modules:kin-b",
        ]

    @pytest.mark.security
    async def test_a_refused_lookup_caches_the_modules_type_not_the_refusing_managers(self) -> None:
        """The cache answers what the module is: a refusal never turns into a pass on the next read."""
        world = RegistryWorld()
        world.registry.discover_by_id = AsyncMock(wraps=world.registry.discover_by_id)  # type: ignore[method-assign]

        first, _ = await _call(world, "kin", action="get", setup_id="setups:tool-b")
        again, raw = await _call(world, "kin", action="get", setup_id="setups:tool-b")
        history, _ = await _call(world, "kin", action="list_versions", setup_id="setups:tool-b")
        owner, _ = await _call(world, "tool", action="get", setup_id="setups:tool-b")

        refusal = "setups:tool-b is not a archetype setup (kind mismatch); refused"
        assert (first["error"], again["error"], history["error"]) == (refusal, refusal, refusal)
        assert "CONTENT-OF" not in raw
        assert owner["output"]["current_setup_version"]["content"]["marker"] == "CONTENT-OF-tool-b-v0"
        assert RegistryActionCtx.kinds["modules:tool-b"][0] == RegistryModuleType.TOOL_MODULE
        assert world.registry.discover_by_id.await_count == 1

    async def test_the_cache_never_holds_more_than_512_modules(self) -> None:
        world = RegistryWorld()
        template = world.setup.setups["setups:kin-a"]
        for index in range(513):
            module_id = f"modules:bulk-{index:03d}"
            world.registry._modules[module_id] = ModuleInfo(
                module_id=module_id, module_type=RegistryModuleType.ARCHETYPE, module_name="bulk"
            )
            world.setup.setups[f"setups:bulk-{index:03d}"] = template.model_copy(
                deep=True, update={"id": f"setups:bulk-{index:03d}", "module_id": module_id}
            )
            env, _ = await _call(world, "kin", action="get", setup_id=f"setups:bulk-{index:03d}")
            assert env["metadata"]["success"] is True

        assert len(RegistryActionCtx.kinds) == 512
        assert "modules:bulk-000" not in RegistryActionCtx.kinds, "the oldest entry made room"
        assert "modules:bulk-512" in RegistryActionCtx.kinds

    async def test_an_orphan_is_deleted_by_any_manager_but_read_by_none(self) -> None:
        world = RegistryWorld()
        del world.registry._modules["modules:tool-b"]

        reads = [
            (await _call(world, kind, action=action, setup_id="setups:tool-b"))[0]
            for kind in ("tool", "service", "kin")
            for action in ("get", "list_versions")
        ]
        updated, _ = await _call(
            world, "tool", action="update", setup_id="setups:tool-b", name="n", content={"hijacked": True}
        )
        deleted, _ = await _call(world, "kin", action="delete", setup_id="setups:tool-b")

        assert [env["metadata"]["success"] for env in reads] == [False] * 6
        assert updated["metadata"]["success"] is False
        assert deleted == {"output": True, "metadata": {"success": True, "tool": "delete"}}
        assert world.setup.setups["setups:tool-b"].status is RegistrySetupStatus.ARCHIVED
        assert "modules:tool-b" not in RegistryActionCtx.kinds, "an unresolvable module is never cached"

    @pytest.mark.parametrize("error", [RegistryServiceError("registry unreachable"), ServerError("UNAVAILABLE")])
    async def test_a_registry_outage_never_authorises_a_delete_of_another_type(self, error: Exception) -> None:
        """Only NOT_FOUND widens delete: an outage would otherwise let tools_manager delete a kin."""
        world = RegistryWorld()
        world.registry.discover_by_id = AsyncMock(side_effect=error)  # type: ignore[method-assign]
        before = world.snapshot()

        env, _ = await _call(world, "tool", action="delete", setup_id="setups:kin-b")

        assert env == {"error": str(error), "metadata": {"success": False, "tool": "delete"}}
        assert world.snapshot() == before

    async def test_the_orphan_signal_is_the_not_found_class_never_a_not_found_text(self) -> None:
        """Caught by class: a plain registry error whose text says "not found" still fails closed."""
        world = RegistryWorld()
        before = world.snapshot()
        world.registry.discover_by_id = AsyncMock(  # type: ignore[method-assign]
            side_effect=RegistryServiceError("Module 'modules:kin-b' not found in registry")
        )

        refused, _ = await _call(world, "tool", action="delete", setup_id="setups:kin-b")
        unchanged = world.snapshot()
        world.registry.discover_by_id = AsyncMock(  # type: ignore[method-assign]
            side_effect=RegistryModuleNotFoundError("modules:kin-b")
        )
        deleted, _ = await _call(world, "tool", action="delete", setup_id="setups:kin-b")

        assert refused == {
            "error": "Module 'modules:kin-b' not found in registry",
            "metadata": {"success": False, "tool": "delete"},
        }
        assert unchanged == before
        assert deleted == {"output": True, "metadata": {"success": True, "tool": "delete"}}
        assert world.setup.setups["setups:kin-b"].status is RegistrySetupStatus.ARCHIVED
        assert world.setup.setups["setups:kin-a"].status is not RegistrySetupStatus.ARCHIVED


@pytest.mark.contract
class TestBackendFailureEnvelope:
    """A backend failure is answered as a fail envelope naming the action; nothing raises into the agent loop."""

    @pytest.mark.parametrize(
        ("error", "message"),
        [
            # The interceptor writes "[<rpc>] <details>"; Horizon's details are fixed reasons the model can act on.
            (
                PermissionDeniedError("[/agentic_mesh_protocol.setup.v1.SetupService/DeleteSetup] Access denied"),
                "permission denied: delete: Access denied",
            ),
            (SetupServiceError("setup backend said no"), "setup backend said no"),
            (RegistryServiceError("registry said no"), "registry said no"),
            (ServerError("gRPC Setup Delete [UNAVAILABLE]: down"), "gRPC Setup Delete [UNAVAILABLE]: down"),
            (ValueError("setup_id is required"), "setup_id is required"),
            (KeyError("missing"), "delete failed: KeyError: 'missing'"),
            (TypeError("NoneType is not iterable"), "delete failed: TypeError: NoneType is not iterable"),
        ],
        ids=lambda value: type(value).__name__ if isinstance(value, Exception) else None,
    )
    async def test_each_failure_class_has_its_answer(self, error: Exception, message: str) -> None:
        world = RegistryWorld()
        world.setup.delete_setup = AsyncMock(side_effect=error)  # type: ignore[method-assign]
        invalidate = Mock()
        context = SimpleNamespace(
            callbacks=SimpleNamespace(invalidate_setup=invalidate), session=SimpleNamespace(current_ids=dict)
        )

        env, _ = await _call(world, "kin", context, action="delete", setup_id="setups:kin-b")

        assert env == {"error": message, "metadata": {"success": False, "tool": "delete"}}
        invalidate.assert_not_called()

    async def test_a_failure_of_the_type_check_is_answered_under_the_action_too(self) -> None:
        world = RegistryWorld()

        env, _ = await _call(world, "kin", action="update", setup_id="setups:nowhere", name="n", content={"a": 1})

        assert env == {
            "error": "setup_id = setups:nowhere: DOESN'T EXIST",
            "metadata": {"success": False, "tool": "update"},
        }

    async def test_a_cancellation_is_not_swallowed_into_an_envelope(self) -> None:
        world = RegistryWorld()
        world.setup.delete_setup = AsyncMock(side_effect=asyncio.CancelledError())  # type: ignore[method-assign]

        with pytest.raises(asyncio.CancelledError):
            await _call(world, "kin", action="delete", setup_id="setups:kin-b")


@pytest.mark.unit
class TestSetupCacheInvalidation:
    """The servicer's setup cache is dropped after a successful write, and only then."""

    @staticmethod
    def _context(invalidate: Any) -> SimpleNamespace:
        return SimpleNamespace(
            callbacks=SimpleNamespace(invalidate_setup=invalidate),
            get_module_config_schema=AsyncMock(return_value={}),
            session=SimpleNamespace(current_ids=dict),
        )

    @pytest.mark.parametrize(
        ("action", "calls"),
        [
            ({"action": "get", "setup_id": "setups:service-b"}, 0),
            ({"action": "search"}, 0),
            ({"action": "load", "setup_id": "setups:service-b"}, 0),
            ({"action": "structure", "setup_id": "setups:service-b"}, 0),
            ({"action": "search_structure", "setup_id": "setups:service-b", "query": "marker"}, 0),
            ({"action": "list_versions", "setup_id": "setups:service-b"}, 0),
            ({"action": "create", "name": "n", "content": {"a": 1}, "structure": {}}, 1),
            ({"action": "patch", "setup_id": "setups:service-b", "path": "marker", "value": 1, "structure": {}}, 1),
            ({"action": "append", "setup_id": "setups:service-b", "path": "new", "value": 1, "structure": {}}, 1),
            ({"action": "remove", "setup_id": "setups:service-b", "path": "marker"}, 1),
            ({"action": "update_structure", "setup_id": "setups:service-b", "entries": {"marker": "m"}}, 1),
            ({"action": "change_visibility", "setup_id": "setups:service-b", "visibility": "public"}, 1),
            ({"action": "set_version", "setup_id": "setups:service-b", "setup_version_id": "setups:service-b:v1"}, 1),
            ({"action": "delete", "setup_id": "setups:service-b"}, 1),
            ({"action": "patch", "setup_id": "setups:service-b", "path": "absent", "value": 1, "structure": {}}, 0),
            ({"action": "remove", "setup_id": "setups:service-b", "path": "absent"}, 0),
            ({"action": "set_version", "setup_id": "setups:service-b", "setup_version_id": "setups:service-a:v1"}, 0),
            ({"action": "delete", "setup_id": "setups:nowhere"}, 0),
        ],
        ids=lambda value: None if isinstance(value, int) else f"{value['action']} {value.get('path', '')}".strip(),
    )
    async def test_invalidation_follows_the_outcome(self, action: dict[str, Any], calls: int) -> None:
        world, invalidate = RegistryWorld(), Mock()

        env, _ = await _call(world, "service", self._context(invalidate), **action)

        assert invalidate.call_count == calls
        if not calls and action["action"] in {"patch", "remove", "set_version", "delete"}:
            assert env["metadata"]["success"] is False

    async def test_a_failing_invalidation_does_not_fail_the_write_it_follows(self) -> None:
        world = RegistryWorld()

        env, _ = await _call(
            world,
            "service",
            self._context(Mock(side_effect=RuntimeError("cache down"))),
            action="remove",
            setup_id="setups:service-b",
            path="marker",
        )

        assert env["metadata"] == {
            "success": True,
            "tool": "remove",
            "target": {"target": "published", "held_by_other_mission": False},
        }
        assert world.setup.setups["setups:service-b"].current_setup_version.content == {"items": [{"title": "t0"}]}

    async def test_a_context_without_the_callback_is_a_plain_write(self) -> None:
        world = RegistryWorld()

        env, _ = await _call(
            world,
            "service",
            SimpleNamespace(callbacks=SimpleNamespace()),
            action="remove",
            setup_id="setups:service-b",
            path="marker",
        )

        assert env["metadata"] == {
            "success": True,
            "tool": "remove",
            "target": {"target": "published", "held_by_other_mission": False},
        }


@pytest.mark.validation
class TestRawActionValidation:
    """What the model sends wrong comes back as one fail envelope it can correct from, under the manager's name."""

    @pytest.mark.parametrize(
        ("payload", "error"),
        [
            ({"action": "search", "limit": 101}, "invalid action: search.limit: "),
            ({"action": "search", "limit": 0}, "invalid action: search.limit: "),
            ({"action": "search", "offset": -1}, "invalid action: search.offset: "),
            ({"action": "list_versions", "setup_id": "s", "limit": 101}, "invalid action: list_versions.limit: "),
            ({"action": "get"}, "invalid action: get.setup_id: "),
            ({"action": "nope"}, "invalid action: "),
            ({}, "invalid action: "),
            ('{"action": "search", "limit": ', "invalid action: "),
            ({"action": "update", "setup_id": "s", "name": "ok", "content": {}}, "invalid action: update.content: "),
            (
                {"action": "update", "setup_id": "s", "name": "a\x00b", "content": {"a": 1}},
                "refused: name: ",
            ),
            (
                {"action": "update", "setup_id": "s", "name": "ok", "content": {"a\x00b": 1}},
                "refused: content: ",
            ),
            (
                {"action": "change_visibility", "setup_id": "s", "visibility": "unspecified"},
                "invalid action: change_visibility.visibility: ",
            ),
            ({"action": "search", "statuses": ["validating", "ready"]}, "refused: statuses: "),
        ],
        ids=[
            "limit over the page",
            "limit zero",
            "negative offset",
            "version limit over the page",
            "missing id",
            "unknown action",
            "no action",
            "cut JSON text",
            "empty content",
            "control character in the name",
            "control character in a content key",
            "visibility the backend refuses",
            "unfilterable status, not first",
        ],
    )
    async def test_a_wrong_call_is_named_and_nothing_is_asked_of_the_backends(self, payload: Any, error: str) -> None:
        world = RegistryWorld()
        before = world.snapshot()
        world.registry.search_setups = AsyncMock()  # type: ignore[method-assign]
        world.registry.discover_by_id = AsyncMock()  # type: ignore[method-assign]

        raw = await KinsManager(world.setup, world.registry).kins_manager(payload)

        env = json.loads(raw)
        assert env["metadata"] == {"success": False, "tool": "kins_manager"}
        assert env["error"].startswith(error), env["error"]
        assert "Value error" not in env["error"]
        world.registry.search_setups.assert_not_awaited()
        world.registry.discover_by_id.assert_not_awaited()
        assert world.snapshot() == before

    async def test_a_refusal_next_to_a_schema_error_reports_both_as_an_invalid_action(self) -> None:
        """``refused:`` drops the field path of a model-level refusal, so it is used only when every error is one."""
        raw = await KinsManager(*_world_stores()).kins_manager({
            "action": "update",
            "setup_id": "setups:kin-b",
            "name": "a\x00b",
        })

        error = json.loads(raw)["error"]
        assert error.startswith("invalid action: ")
        assert "update.name: " in error
        assert "update.content: " in error

    async def test_two_refusals_are_both_reported(self) -> None:
        raw = await KinsManager(*_world_stores()).kins_manager({
            "action": "update",
            "setup_id": "setups:kin-b",
            "name": "a\x00b",
            "content": {"k\x1b": 1},
        })

        error = json.loads(raw)["error"]
        assert error.startswith("refused: ")
        assert "name: " in error
        assert "; content: " in error

    @pytest.mark.parametrize(
        "call",
        [
            {"action": {"action": "get", "setup_id": "setups:kin-b"}},
            {"action": '{"action": "get", "setup_id": "setups:kin-b"}'},
            {"action": "get", "setup_id": "setups:kin-b"},
        ],
        ids=["nested", "nested as a JSON text", "flattened"],
    )
    async def test_the_three_framings_of_one_call_answer_the_same(self, call: dict[str, Any]) -> None:
        world = RegistryWorld()

        raw = await KinsManager(world.setup, world.registry).kins_manager(**call)

        output = json.loads(raw)["output"]
        assert (output["id"], output["current_setup_version"]["id"]) == ("setups:kin-b", "setups:kin-b:v0")
        assert output["current_setup_version"]["content"]["marker"] == "CONTENT-OF-kin-b-v0"


def _world_stores() -> tuple[DefaultSetup, DefaultRegistry]:
    world = RegistryWorld()
    return world.setup, world.registry


@pytest.mark.contract
class TestVersionHistoryAnswers:
    """``list_versions`` is the history most recent first with the served one flagged, wherever it sits."""

    @staticmethod
    async def _history(world: RegistryWorld) -> list[str]:
        """Cut three more versions of kin-b (five in all), then serve the second oldest.

        Returns:
            The version ids, most recent first.
        """
        for tone in ("c", "d", "e"):
            env, _ = await _call(
                world, "kin", action="update", setup_id="setups:kin-b", name="kin b", content={"tone": tone}
            )
            assert env["metadata"]["success"] is True
        await _call(world, "kin", action="set_version", setup_id="setups:kin-b", setup_version_id="setups:kin-b:v1")
        return [version.id for version in reversed(world.setup.versions["setups:kin-b"])]

    async def test_a_middle_page_names_its_versions_and_flags_none_when_the_served_one_is_elsewhere(self) -> None:
        world = RegistryWorld()
        ids = await self._history(world)

        env, raw = await _call(world, "kin", action="list_versions", setup_id="setups:kin-b", limit=2, offset=1)

        output = env["output"]
        assert [row["setup_version_id"] for row in output["versions"]] == ids[1:3]
        assert [row["is_current"] for row in output["versions"]] == [False, False]
        assert (output["total_count"], output["returned"], output["offset"]) == (5, 2, 1)
        assert output["current_setup_version_id"] == "setups:kin-b:v1"
        assert set(output["versions"][0]) == {"setup_version_id", "version", "created_at", "is_current"}
        assert "tone" not in raw
        assert "CONTENT-OF" not in raw

    async def test_the_served_version_is_flagged_where_it_sits_not_on_the_newest(self) -> None:
        world = RegistryWorld()
        ids = await self._history(world)

        env, _ = await _call(world, "kin", action="list_versions", setup_id="setups:kin-b")

        rows = env["output"]["versions"]
        assert [row["setup_version_id"] for row in rows] == ids
        assert [row["is_current"] for row in rows] == [False, False, False, True, False]
        assert rows[3]["version"] == "1.0.1"
        assert dt.datetime.fromisoformat(rows[3]["created_at"]) == dt.datetime(2026, 1, 1, 0, 1, tzinfo=dt.timezone.utc)

    async def test_a_page_past_the_end_is_empty_and_still_counts(self) -> None:
        world = RegistryWorld()

        env, _ = await _call(world, "kin", action="list_versions", setup_id="setups:kin-b", offset=2)

        assert env["output"] == {
            "total_count": 2,
            "returned": 0,
            "offset": 2,
            "current_setup_version_id": "setups:kin-b:v0",
            "versions": [],
        }

    async def test_a_staged_kin_update_keeps_serving_and_set_version_activates_it(self) -> None:
        world = RegistryWorld()

        staged, _ = await _call(
            world,
            "kin",
            action="update",
            setup_id="setups:kin-b",
            name="kin b renamed",
            content={"tone": "staged"},
            set_as_current=False,
        )
        newest = world.setup.versions["setups:kin-b"][-1].id
        activated, _ = await _call(world, "kin", action="set_version", setup_id="setups:kin-b", setup_version_id=newest)

        assert staged["output"]["current_setup_version"]["id"] == "setups:kin-b:v0"
        assert staged["output"]["current_setup_version"]["content"]["marker"] == "CONTENT-OF-kin-b-v0"
        assert staged["output"]["name"] == "kin b renamed"
        assert activated["output"]["current_setup_version"]["content"] == {"tone": "staged"}
        assert world.setup.setups["setups:kin-a"].current_setup_version.id == "setups:kin-a:v0"

    @pytest.mark.parametrize(
        ("sent", "stored"),
        [(None, "kin b documentation"), ("", ""), ("new text", "new text")],
        ids=["omitted keeps", "empty clears", "text replaces"],
    )
    async def test_an_update_carries_the_documentation_of_the_served_version(
        self, sent: str | None, stored: str
    ) -> None:
        world = RegistryWorld()
        fields = {} if sent is None else {"documentation": sent}

        env, _ = await _call(
            world, "kin", action="update", setup_id="setups:kin-b", name="kin b", content={"tone": "x"}, **fields
        )

        assert env["output"]["current_setup_version"]["documentation"] == stored
        assert world.setup.setups["setups:kin-a"].current_setup_version.documentation == "kin a documentation"


@pytest.mark.validation
class TestContentSchemaGate:
    """A tool or kin update is checked against its own module's schema before anything is written."""

    _SCHEMA: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"model": {"type": "string"}},
        "required": ["model"],
    }

    async def test_the_schema_asked_is_the_one_of_the_targeted_setups_module(self) -> None:
        world = RegistryWorld()
        context = SimpleNamespace(
            callbacks=SimpleNamespace(), get_module_config_schema=AsyncMock(return_value=self._SCHEMA)
        )

        env, _ = await _call(
            world, "kin", context, action="update", setup_id="setups:kin-b", name="kin b", content={"model": "opus"}
        )

        assert env["metadata"] == {"success": True, "tool": "update"}
        context.get_module_config_schema.assert_awaited_once_with("modules:kin-b")

    async def test_a_refused_content_writes_nothing_not_even_the_name(self) -> None:
        world = RegistryWorld()
        before = world.snapshot()
        context = SimpleNamespace(
            callbacks=SimpleNamespace(), get_module_config_schema=AsyncMock(return_value=self._SCHEMA)
        )

        env, _ = await _call(
            world, "kin", context, action="update", setup_id="setups:kin-b", name="renamed", content={"model": 42}
        )

        assert env["metadata"] == {"success": False, "tool": "update"}
        assert "model" in env["error"]
        assert world.snapshot() == before

    async def test_an_unreachable_module_does_not_block_the_write(self, caplog: pytest.LogCaptureFixture) -> None:
        """Best effort: the module's own config setup stays the backstop when its schema cannot be read."""
        world = RegistryWorld()
        context = SimpleNamespace(
            callbacks=SimpleNamespace(),
            get_module_config_schema=AsyncMock(side_effect=ConnectionError("no route")),
            session=SimpleNamespace(current_ids=dict),
        )

        with caplog.at_level("WARNING"):
            env, _ = await _call(
                world, "kin", context, action="update", setup_id="setups:kin-b", name="kin b", content={"model": 42}
            )

        assert env["output"]["current_setup_version"]["content"] == {"model": 42}
        assert "the schema of module modules:kin-b could not be read: ConnectionError" in caplog.text

    @pytest.mark.parametrize("action", ["update", "patch", "append"])
    async def test_a_service_write_never_asks_its_module_for_a_schema(self, action: str) -> None:
        """A service's module runs no server: asking it dials an address nothing listens on."""
        world = RegistryWorld()
        context = SimpleNamespace(
            callbacks=SimpleNamespace(), get_module_config_schema=AsyncMock(return_value=self._SCHEMA)
        )
        fields: dict[str, Any] = {
            "update": {"name": "service b", "content": {"free": 42}, "structure": {}},
            "patch": {"path": "marker", "value": 42, "structure": {}},
            "append": {"path": "free", "value": 42, "structure": {}},
        }[action]

        env, _ = await _call(world, "service", context, action=action, setup_id="setups:service-b", **fields)

        assert env["metadata"] == {
            "success": True,
            "tool": action,
            "target": {"target": "published", "held_by_other_mission": False},
        }
        context.get_module_config_schema.assert_not_awaited()


@pytest.mark.edge_case
class TestSizeBudgets:
    """A budget counts JSON characters, an accent for one, and is inclusive: at the budget whole, one over refused."""

    _MAP: ClassVar[dict[str, str]] = {
        "é": "clé à accents",
        "items": "liste des éléments",
        "marker": "repère",
    }

    @staticmethod
    def _chars(value: Any) -> int:
        return len(json.dumps(value, ensure_ascii=False))

    @pytest.mark.parametrize(("slack", "whole"), [(0, True), (-1, False)], ids=["at the budget", "one over"])
    async def test_structure_and_get_share_one_inclusive_budget(
        self, monkeypatch: pytest.MonkeyPatch, slack: int, whole: bool
    ) -> None:
        world = RegistryWorld()
        setup_id = await _service(world, {"é": 1, "items": [], "marker": 2}, self._MAP)
        assert self._chars(self._MAP) < len(json.dumps(self._MAP)), "the map must tell characters from escapes"
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", str(self._chars(self._MAP) + slack))

        shape, _ = await _call(world, "service", action="structure", setup_id=setup_id)
        got, _ = await _call(world, "service", action="get", setup_id=setup_id)
        counted, _ = await _call(world, "service", action="get", setup_id=setup_id, structure=False)

        assert shape["metadata"]["success"] is whole
        assert got["metadata"]["success"] is whole
        assert counted["output"]["current_setup_version"]["structure_entries"] == 3
        if whole:
            assert shape["output"] == self._MAP
            assert got["output"]["current_setup_version"]["structure"] == self._MAP
        else:
            size = f"3 entries, {self._chars(self._MAP)} characters"
            assert size in shape["error"]
            assert size in got["error"]
            assert f"(limit {self._chars(self._MAP) - 1})" in got["error"]
            assert "accents" not in json.dumps([shape, got], ensure_ascii=False)

    @pytest.mark.parametrize(("slack", "whole"), [(0, True), (-1, False)], ids=["at the budget", "one over"])
    async def test_a_search_row_shows_the_map_up_to_the_budget(
        self, monkeypatch: pytest.MonkeyPatch, slack: int, whole: bool
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", str(self._chars(self._MAP) + slack))
        registry = _SearchRegistry([
            SetupSummary(setup_id="setups:small", name="Small", setup_version="1.0.0", structure={"a": "b"}),
            SetupSummary(setup_id="setups:edge", name="Edge", setup_version="1.0.0", structure=self._MAP),
        ])

        raw = await ServicesManager(DefaultSetup(), registry).services_manager({"action": "search"})

        small, edge = json.loads(raw)["output"]["setups"]
        assert small["structure"] == {"a": "b"}
        assert edge["structure"] == (
            self._MAP
            if whole
            else f"Structure too large to show here (3 entries, {self._chars(self._MAP)} characters): "
            "read it with the structure action, paged."
        )

    @pytest.mark.parametrize("key", [None, "notes", "rows", "box"], ids=["whole", "text", "list", "object"])
    @pytest.mark.parametrize(("slack", "whole"), [(0, True), (-1, False)], ids=["at the budget", "one over"])
    async def test_load_returns_a_part_whole_up_to_one_page(
        self, monkeypatch: pytest.MonkeyPatch, key: str | None, slack: int, whole: bool
    ) -> None:
        content = {"notes": "é" * 40, "rows": ["à", "ç", "ù"] * 5, "box": {"clé": "valeur", "n": 3}}
        world = RegistryWorld()
        setup_id = await _service(world, content)
        answer = {key: content[key]} if key else content
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", str(self._chars(answer) + slack))
        fields = {"key": key} if key else {}

        env, raw = await _call(world, "service", action="load", setup_id=setup_id, **fields)

        if whole:
            assert env["output"] == answer
            return
        kind = {
            None: "The configuration is an object of 3 keys",
            "notes": "notes is a text of 40 characters",
            "rows": "rows is a list of 15 items",
            "box": "box is an object of 2 keys",
        }[key]
        assert env["error"].startswith(
            f"{kind} ({self._chars(answer)} characters as JSON), too large to return whole "
            f"(limit {self._chars(answer) - 1})"
        )
        assert "é" * 40 not in raw
        assert "valeur" not in raw

    async def test_a_paged_read_never_exceeds_the_budget_and_misses_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Items of uneven size: a page is cut by size before its count, and every item is read exactly once."""
        rows = ["é" * (2 + 13 * (index * index % 7)) for index in range(40)]
        world = RegistryWorld()
        setup_id = await _service(world, {"rows": rows, "other": "untouched"})
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "200")
        read: list[str] = []
        offset: int | None = 0
        sizes = []
        while offset is not None:
            env, _ = await _call(world, "service", action="load", setup_id=setup_id, key="rows", offset=offset, limit=6)
            output = env["output"]
            assert (output["offset"], output["total"]) == (offset, 40)
            assert 1 <= len(output["page"]) <= 6
            assert self._chars(output["page"]) <= 200
            sizes.append(len(output["page"]))
            read += output["page"]
            assert output["next_offset"] == (offset + len(output["page"]) if len(read) < 40 else None)
            offset = output["next_offset"]

        assert read == rows
        assert len(set(sizes)) > 1, "the budget, not the limit alone, cut some pages"

    async def test_an_object_is_paged_in_sorted_key_order_whatever_order_it_comes_back_in(self) -> None:
        """A Struct comes back in another key order from one read to the next."""
        world = RegistryWorld()
        setup_id = await _service(world, {"box": {"zeta": 1, "alpha": 2, "mid": 3, "Beta": 4}})

        first, _ = await _call(world, "service", action="load", setup_id=setup_id, key="box", offset=0, limit=2)
        stored = world.setup.setups[setup_id].current_setup_version
        stored.content = {"box": dict(reversed(list(stored.content["box"].items())))}
        second, _ = await _call(world, "service", action="load", setup_id=setup_id, key="box", offset=2, limit=2)

        assert first["output"] == {"page": {"Beta": 4, "alpha": 2}, "offset": 0, "total": 4, "next_offset": 2}
        assert second["output"] == {"page": {"mid": 3, "zeta": 1}, "offset": 2, "total": 4, "next_offset": None}


@pytest.mark.edge_case
class TestLimitAlonePages:
    """``limit`` without ``offset`` asks for the first page: the answer is a page, never the part whole."""

    async def test_structure_with_only_a_limit_answers_its_first_page_sorted(self) -> None:
        world = RegistryWorld()
        setup_id = await _service(world, {"c": 3, "a": 1, "b": 2}, {"c": "third", "a": "first", "b": "second"})

        env, _ = await _call(world, "service", action="structure", setup_id=setup_id, limit=2)

        assert env["output"] == {"entries": {"a": "first", "b": "second"}, "offset": 0, "total": 3, "next_offset": 2}

    @pytest.mark.parametrize(
        ("key", "page"),
        [("rows", ["r0", "r1"]), ("box", {"alpha": 2, "mid": 3}), (None, {"box": {"zeta": 1, "alpha": 2, "mid": 3}})],
        ids=["list", "object", "whole configuration"],
    )
    async def test_load_with_only_a_limit_answers_its_first_page(self, key: str | None, page: Any) -> None:
        content = {"rows": ["r0", "r1", "r2"], "box": {"zeta": 1, "alpha": 2, "mid": 3}}
        world = RegistryWorld()
        setup_id = await _service(world, content)
        fields = {"key": key} if key else {}

        env, _ = await _call(world, "service", action="load", setup_id=setup_id, limit=2 if key else 1, **fields)

        assert env["output"] == {"page": page, "offset": 0, "total": 3 if key else 2, "next_offset": 2 if key else 1}

    async def test_load_of_a_text_with_only_a_limit_answers_its_first_page(self) -> None:
        text = "One short sentence. Another short sentence. A third one to read later."
        world = RegistryWorld()
        setup_id = await _service(world, {"notes": text})

        env, _ = await _call(world, "service", action="load", setup_id=setup_id, key="notes", limit=25)

        output = env["output"]
        assert set(output) == {"page", "part", "offset", "total", "next_offset"}
        assert (output["offset"], output["total"]) == (0, len(text))
        assert text.startswith(output["page"])
        assert 0 < len(output["page"]) == output["next_offset"] < len(text)


@pytest.mark.regression
class TestDottedIndexOnReads:
    """``items.0.title``, as Gemini writes a list index, names ``items[0].title`` on reads as on writes."""

    _CONTENT: ClassVar[dict[str, Any]] = {
        "items": [{"title": "first"}, {"title": "second"}],
        "map": {"0": "an object key that is a digit", "1": {"title": "under a digit key"}},
    }
    _STRUCTURE: ClassVar[dict[str, str]] = {
        "items": "the list",
        "items[0].title": "title of the first",
        "items[1]": "the second item",
        "items[1].title": "title of the second",
        'map["0"]': "digit key",
    }

    @pytest.mark.parametrize(
        ("key", "value"),
        [("items.1.title", "second"), ("items.0", {"title": "first"})],
        ids=["leaf under an index", "the item itself"],
    )
    async def test_load_reads_a_dotted_list_index(self, key: str, value: Any) -> None:
        world = RegistryWorld()
        setup_id = await _service(world, self._CONTENT, self._STRUCTURE)

        env, _ = await _call(world, "service", action="load", setup_id=setup_id, key=key)

        assert env["metadata"] == {
            "success": True,
            "tool": "load",
            "target": {"target": "published", "held_by_other_mission": False},
        }
        assert list(env["output"].values()) == [value]

    async def test_a_dotted_prefix_keeps_the_branch_of_that_item(self) -> None:
        world = RegistryWorld()
        setup_id = await _service(world, self._CONTENT, self._STRUCTURE)

        env, _ = await _call(world, "service", action="structure", setup_id=setup_id, prefix="items.1")

        assert env["output"] == {"items[1]": "the second item", "items[1].title": "title of the second"}

    async def test_the_bracket_form_reads_the_same_item_today(self) -> None:
        """The reference the dotted form must match."""
        world = RegistryWorld()
        setup_id = await _service(world, self._CONTENT, self._STRUCTURE)

        loaded, _ = await _call(world, "service", action="load", setup_id=setup_id, key="items[1].title")
        branch, _ = await _call(world, "service", action="structure", setup_id=setup_id, prefix="items[1]")

        assert loaded["output"] == {"items[1].title": "second"}
        assert branch["output"] == {"items[1]": "the second item", "items[1].title": "title of the second"}

    async def test_a_digit_object_key_stays_a_key(self) -> None:
        """A digit becomes an index only where the configuration holds a list."""
        world = RegistryWorld()
        setup_id = await _service(world, self._CONTENT, self._STRUCTURE)

        loaded, _ = await _call(world, "service", action="load", setup_id=setup_id, key="map.1.title")
        patched, _ = await _call(
            world, "service", action="patch", setup_id=setup_id, path="map.0", value="changed", structure={}
        )

        assert loaded["output"] == {"map.1.title": "under a digit key"}
        assert patched["output"]["path"] == "map.0"
        assert world.setup.setups[setup_id].current_setup_version.content["map"]["0"] == "changed"

    @pytest.mark.parametrize(
        ("fields", "key"),
        [
            ({"path": "tags", "value": ["x", "y"], "structure": {"tags.1": "second tag"}}, "tags[1]"),
            (
                {"path": "rows", "items": [{"t": 1}, {"t": 2}], "structure": {"rows.1.t": "t of the second"}},
                "rows[1].t",
            ),
        ],
        ids=["value", "items"],
    )
    async def test_a_dotted_map_key_under_a_list_the_write_creates_is_stored_bracketed(
        self, fields: dict[str, Any], key: str
    ) -> None:
        """The configuration after the write holds a list there, so the digit is an index, as on create."""
        world = RegistryWorld()
        setup_id = await _service(world, self._CONTENT, self._STRUCTURE)

        env, _ = await _call(world, "service", action="append", setup_id=setup_id, **fields)

        assert env["metadata"] == {
            "success": True,
            "tool": "append",
            "target": {"target": "published", "held_by_other_mission": False},
        }, env
        assert key in (world.setup.setups[setup_id].current_setup_version.structure or {})

    async def test_create_brackets_a_dotted_map_key_against_the_content_it_writes(self) -> None:
        """The reference the append above must match: create reads where a list is from the content it carries."""
        world = RegistryWorld()

        setup_id = await _service(world, {"rows": [{"t": 1}, {"t": 2}]}, {"rows.1.t": "t of the second"})

        assert world.setup.setups[setup_id].current_setup_version.structure == {"rows[1].t": "t of the second"}

    @pytest.mark.parametrize(
        ("action", "fields", "path"),
        [
            ("patch", {"path": "items.1.title", "value": "S", "structure": {"items.1.title": "t"}}, "items[1].title"),
            ("remove", {"path": "items.0"}, "items[0]"),
            ("append", {"path": "items.1.tags", "items": ["x", "y"], "structure": {}}, "items[1].tags[1]"),
        ],
    )
    async def test_a_dotted_write_answers_and_stores_the_bracket_form(
        self, action: str, fields: dict[str, Any], path: str
    ) -> None:
        world = RegistryWorld()
        setup_id = await _service(world, self._CONTENT, self._STRUCTURE)

        env, _ = await _call(world, "service", action=action, setup_id=setup_id, **fields)

        assert env["output"]["path"] == path
        stored = world.setup.setups[setup_id].current_setup_version
        assert all(".0" not in key and ".1" not in key for key in stored.structure or {})
        assert stored.content["map"] == self._CONTENT["map"], "the digit-keyed object is left alone"


@pytest.mark.contract
class TestEditBaseVersion:
    """A partial write inherits what it does not change from the version it edits, not from the one served."""

    @pytest.mark.parametrize(
        ("action", "fields", "content", "structure"),
        [
            (
                "patch",
                {"path": "tone", "value": "warm", "structure": {"tone": "new tone"}},
                {"tone": "warm", "rows": [1, 2]},
                {"rows": "first rows", "tone": "new tone"},
            ),
            (
                "append",
                {"path": "rows", "value": 3, "structure": {}},
                {"tone": "first", "rows": [1, 2, 3]},
                {"rows": "first rows", "tone": "first tone"},
            ),
            ("remove", {"path": "tone"}, {"rows": [1, 2]}, {"rows": "first rows"}),
            (
                "update_structure",
                {"entries": {"rows[1]": "second row", "tone": ""}},
                {"tone": "first", "rows": [1, 2]},
                {"rows": "first rows", "rows[1]": "second row"},
            ),
        ],
    )
    async def test_an_edit_of_an_older_version_carries_that_versions_documentation_and_map(
        self, action: str, fields: dict[str, Any], content: dict[str, Any], structure: dict[str, str]
    ) -> None:
        world = RegistryWorld()
        created, _ = await _call(
            world,
            "service",
            action="create",
            name="First name",
            content={"tone": "first", "rows": [1, 2]},
            documentation="first documentation",
            structure={"rows": "first rows", "tone": "first tone"},
        )
        setup_id, first = created["output"]["setup_id"], created["output"]["setup_version_id"]
        await _call(
            world,
            "service",
            action="update",
            setup_id=setup_id,
            name="Second name",
            content={"other": True},
            documentation="second documentation",
            structure={"other": "second map"},
        )

        env, _ = await _call(world, "service", action=action, setup_id=setup_id, setup_version_id=first, **fields)

        assert env["metadata"] == {
            "success": True,
            "tool": action,
            "target": {"target": "published", "held_by_other_mission": False},
        }
        served = world.setup.setups[setup_id]
        assert served.current_setup_version.id == env["output"]["setup_version_id"]
        assert served.current_setup_version.content == content
        assert served.current_setup_version.structure == structure
        assert served.current_setup_version.documentation == "first documentation"
        assert served.name == "Second name", "a version carries no name: the service keeps its current one"
        assert [version.content for version in world.setup.versions[setup_id][:2]] == [
            {"tone": "first", "rows": [1, 2]},
            {"other": True},
        ], "the edited version and the one served before are left as they were"


class _Writer:
    """A writer model answering each section from a table keyed by the last line of its instructions."""

    def __init__(self, replies: dict[str, list[Any]]) -> None:
        self.replies = replies
        self.requests: list[str] = []

    async def ainvoke_stream(self, messages: list[Message], assistant_message: Message) -> AsyncIterator[ModelResponse]:
        key = str(messages[1].content).rsplit("\n", 1)[-1]
        self.requests.append(key)
        await asyncio.sleep(0)
        reply = self.replies[key].pop(0)
        if isinstance(reply, BaseException):
            raise reply
        yield ModelResponse(content=reply[: len(reply) // 2])
        yield ModelResponse(reasoning_content='{"reasoning": "never part of the section"}')
        yield ModelResponse(content=reply[len(reply) // 2 :])


class _HeldWriter(_Writer):
    """A writer that says when it started and answers only once the test releases it."""

    def __init__(self, replies: dict[str, list[Any]]) -> None:
        super().__init__(replies)
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def ainvoke_stream(self, messages: list[Message], assistant_message: Message) -> AsyncIterator[ModelResponse]:
        self.started.set()
        await self.release.wait()
        async for chunk in super().ainvoke_stream(messages, assistant_message):
            yield chunk


@pytest.mark.edge_case
class TestGenerateMerge:
    """``generate`` places each section where it belongs, whatever the order of the redone slices."""

    @staticmethod
    async def _generate(
        world: RegistryWorld, setup_id: str, writer: _Writer, sections: list[dict[str, Any]]
    ) -> dict[str, Any]:
        manager = ServicesManager(world.setup, world.registry)
        manager.bind_writer(writer)  # type: ignore[arg-type]
        raw = await manager.services_manager({
            "action": "generate",
            "setup_id": setup_id,
            "brief": "b",
            "sections": [{"summary": "s", **section} for section in sections],
        })
        return json.loads(raw)

    @staticmethod
    def _slice(start: int) -> str:
        return json.dumps([{"id": start}, {"id": start + 1}])

    @pytest.mark.parametrize("order", [("redo1", "redo3"), ("redo3", "redo1")], ids=["in order", "reversed"])
    async def test_two_separate_failed_slices_are_redone_in_place_in_either_order(self, order: tuple[str, str]) -> None:
        world = RegistryWorld()
        setup_id = await _service(world, {"products": []})
        writer = _Writer({
            "s0": [self._slice(0)],
            "s1": [TimeoutError("cut")],
            "s2": [self._slice(4)],
            "s3": ["not json", "still not json", self._slice(6)],
            "s4": [self._slice(8)],
            "redo1": [self._slice(2)],
            "redo3": [self._slice(6)],
        })

        first = await self._generate(
            world, setup_id, writer, [{"path": "products", "instructions": f"s{index}"} for index in range(5)]
        )
        failed = {item["instructions"]: item for item in first["output"]["failed"]}
        redo = {"redo1": failed["s1"]["at"], "redo3": failed["s3"]["at"]}
        second = await self._generate(
            world, setup_id, writer, [{"path": "products", "instructions": key, "at": redo[key]} for key in order]
        )

        assert [(item["section"], item["at"]) for item in first["output"]["failed"]] == [(1, 2), (3, 4)]
        assert "TimeoutError: cut" in failed["s1"]["reason"]
        assert "replied twice with no valid JSON" in failed["s3"]["reason"]
        assert writer.requests.count("s3") == 2, "a reply that is not JSON is retried once, never twice"
        assert second["output"]["failed"] == []
        assert second["output"]["hint"] is None
        products = world.setup.setups[setup_id].current_setup_version.content["products"]
        assert [item["id"] for item in products] == list(range(10))
        assert len(world.setup.versions[setup_id]) == 3, "one version per generate call, whatever the section count"

    async def test_a_replaced_section_drops_the_entries_under_it_and_a_filled_list_keeps_its_own(self) -> None:
        world = RegistryWorld()
        setup_id = await _service(
            world,
            {"llm": {"model": "small", "limits": {"tokens": 1}}, "products": [{"id": 0}], "title": "t"},
            {
                "llm": "old llm",
                "llm.model": "old model",
                "llm.limits.tokens": "old cap",
                "products": "the catalog",
                "products[0]": "first product",
                "title": "the name",
            },
        )
        writer = _Writer({"llm": ['{"model": "large"}'], "more": [self._slice(1)], "new": ['"é"']})

        env = await self._generate(
            world,
            setup_id,
            writer,
            [
                {"path": "llm", "instructions": "llm", "summary": "new llm"},
                {"path": "products", "instructions": "more", "summary": "only this slice"},
                {"path": "deep.new", "instructions": "new", "summary": "a created key"},
            ],
        )

        version = world.setup.setups[setup_id].current_setup_version
        assert version.content == {
            "llm": {"model": "large"},
            "products": [{"id": 0}, {"id": 1}, {"id": 2}],
            "title": "t",
            "deep": {"new": "é"},
        }
        assert version.structure == {
            "llm": "new llm",
            "products": "the catalog",
            "products[0]": "first product",
            "title": "the name",
            "deep.new": "a created key",
        }
        assert env["output"]["sections"] == [
            {"section": 0, "path": "llm", "chars": len('{"model": "large"}'), "items": None},
            {"section": 1, "path": "products", "chars": len(self._slice(1)), "items": 2},
            {"section": 2, "path": "deep.new", "chars": 3, "items": None},
        ]
        assert env["output"]["content_chars"] == len(json.dumps(version.content, ensure_ascii=False))
        assert "never part of the section" not in json.dumps(version.content)

    @pytest.mark.concurrency
    async def test_an_edit_landing_while_the_sections_are_written_is_kept(self) -> None:
        """The merge reads the version current at save time, not the one read before the writers ran."""
        world = RegistryWorld()
        setup_id = await _service(world, {"title": "old", "products": []}, {"title": "the name"})
        writer = _HeldWriter({"more": [self._slice(0)]})

        generating = asyncio.ensure_future(
            self._generate(world, setup_id, writer, [{"path": "products", "instructions": "more"}])
        )
        await asyncio.wait_for(writer.started.wait(), 1)
        patched, _ = await _call(
            world,
            "service",
            action="patch",
            setup_id=setup_id,
            path="title",
            value="new",
            structure={"title": "renamed"},
        )
        writer.release.set()
        env = await asyncio.wait_for(generating, 1)

        version = world.setup.setups[setup_id].current_setup_version
        assert patched["metadata"] == {
            "success": True,
            "tool": "patch",
            "target": {"target": "published", "held_by_other_mission": False},
        }
        assert version.content == {"title": "new", "products": [{"id": 0}, {"id": 1}]}
        assert version.structure == {"title": "renamed", "products": "s"}
        assert env["output"]["setup_version_id"] == version.id
        assert len(world.setup.versions[setup_id]) == 3, "create, the patch, then generate on top of the patch"

    @pytest.mark.validation
    async def test_a_section_with_a_key_persistence_would_mangle_fails_alone(self) -> None:
        """A writer's reply reaches storage like any write: an emoji or control key is refused, not stripped."""
        world = RegistryWorld()
        setup_id = await _service(world, {"products": [], "box": {"kept": 1}})
        writer = _Writer({
            "emoji": ['{"🔥 hot": 1}'],
            "control": ['{"tab\\u0007": 1}'],
            "good": [self._slice(0)],
        })

        env = await self._generate(
            world,
            setup_id,
            writer,
            [
                {"path": "box", "instructions": "emoji"},
                {"path": "deep.box", "instructions": "control"},
                {"path": "products", "instructions": "good"},
            ],
        )

        failed = env["output"]["failed"]
        assert [(item["section"], item["path"]) for item in failed] == [(0, "box"), (1, "deep.box")]
        assert all(
            item["reason"].startswith("ValueError: content key ") and "control or non-BMP" in item["reason"]
            for item in failed
        )
        assert world.setup.setups[setup_id].current_setup_version.content == {
            "products": [{"id": 0}, {"id": 1}],
            "box": {"kept": 1},
        }

    @pytest.mark.contract
    async def test_generate_keeps_the_name_and_the_documentation_of_the_served_version(self) -> None:
        world = RegistryWorld()
        writer = _Writer({"more": ['[{"title": "t1"}]']})

        env = await self._generate(world, "setups:service-b", writer, [{"path": "items", "instructions": "more"}])

        served = world.setup.setups["setups:service-b"]
        assert env["metadata"] == {
            "success": True,
            "tool": "generate",
            "target": {"target": "published", "held_by_other_mission": False},
        }
        assert (served.name, served.current_setup_version.documentation) == ("service b", "service b documentation")
        assert served.current_setup_version.content == {
            "marker": "CONTENT-OF-service-b-v0",
            "items": [{"title": "t0"}, {"title": "t1"}],
        }
        assert served.current_setup_version.structure == {"marker": "MAP-OF-service-b", "items": "s"}

    async def test_a_generate_without_a_writer_or_on_a_missing_service_calls_no_model(self) -> None:
        world = RegistryWorld()
        writer = _Writer({"x": ['"y"']})

        missing = await self._generate(world, "setups:nowhere", writer, [{"path": "a", "instructions": "x"}])
        raw = await ServicesManager(world.setup, world.registry).services_manager({
            "action": "generate",
            "setup_id": "setups:service-b",
            "brief": "b",
            "sections": [{"path": "a", "instructions": "x", "summary": "s"}],
        })

        assert missing["metadata"] == {"success": False, "tool": "generate"}
        assert json.loads(raw)["error"].startswith("generate needs a model to write the sections and none is bound")
        assert writer.requests == []


@pytest.mark.contract
class TestActionLabels:
    """Every action a manager dispatches carries a user-facing label, and no label leaks an identifier."""

    @pytest.mark.parametrize("union", [ToolActions, KinActions, ServiceActions], ids=["tools", "kins", "services"])
    def test_every_member_of_the_union_is_labelled(self, union: Any) -> None:
        members = get_args(get_args(union)[0])

        assert len(members) >= 7
        assert [member.__name__ for member in members if not member.display_name] == []
        assert [member.__name__ for member in members if "_" in (member.display_name or "")] == []

    def test_the_label_of_a_call_is_the_one_of_the_action_it_selects(self) -> None:
        manager = ServicesManager(WireSetup(), DefaultRegistry("", "", ""))
        members = get_args(get_args(ServiceActions)[0])

        labels = {
            member.model_fields["action"].default: manager.display_labels(
                "services_manager", {"action": member.model_fields["action"].default}
            )[1]
            for member in members
        }

        assert labels == {member.model_fields["action"].default: member.display_name for member in members}
        assert labels["search_structure"] == "Search structure"
        assert labels["update_structure"] == "Update structure"
        assert labels["set_version"] == "Set version"

    def test_writes_are_exactly_the_actions_that_change_a_setup(self) -> None:
        """``writes`` drives the cache invalidation: a write missing it leaves running jobs on the old version."""
        members = get_args(get_args(ServiceActions)[0])

        assert {member.model_fields["action"].default for member in members if member.writes} == {
            "create",
            "update",
            "patch",
            "append",
            "remove",
            "update_structure",
            "generate",
            "delete",
            "change_visibility",
            "set_version",
            "open_draft",
            "publish_draft",
            "discard_draft",
        }
        assert {
            member.model_fields["action"].default for member in get_args(get_args(KinActions)[0]) if member.writes
        } == {
            "update",
            "delete",
            "change_visibility",
            "set_version",
        }


@pytest.mark.concurrency
class TestWriteLockRegistry:
    """One lock per service, alive only while a write holds or awaits it."""

    async def test_the_lock_of_a_service_is_shared_while_held_and_forgotten_after(self) -> None:
        first = RegistryActionCtx.lock("setups:locked")
        async with first:
            assert RegistryActionCtx.lock("setups:locked") is first
            assert RegistryActionCtx.lock("setups:other") is not first
        del first

        assert "setups:locked" not in RegistryActionCtx.locks

    @pytest.mark.regression
    @pytest.mark.parametrize(("action", "fields"), [("delete", {}), ("change_visibility", {"visibility": "private"})])
    async def test_delete_and_change_visibility_wait_for_a_write_in_progress(
        self, action: str, fields: dict[str, Any]
    ) -> None:
        """Neither may land in the middle of a read-modify-write of the same service (DEV-1154)."""
        world = RegistryWorld()
        setup_id = await _service(world, {"n": 1})

        async with RegistryActionCtx.lock(setup_id):
            call = asyncio.create_task(_call(world, "service", action=action, setup_id=setup_id, **fields))
            await asyncio.sleep(0.05)
            assert not call.done()
        env, _ = await call

        assert env["metadata"]["success"] is True, env

    @pytest.mark.parametrize("action", ["patch", "update"])
    async def test_parallel_staged_writes_of_one_service_never_interleave(self, action: str) -> None:
        """Each write is saved before the next one starts, whatever the action."""
        world = RegistryWorld()
        setup_id = await _service(world, {"n": 1})
        steps: list[str] = []
        save = world.setup.write_revision

        async def slow_save(data: dict[str, Any]) -> SetupWrite:
            steps.append(f"save {data['content']['n']}")
            await asyncio.sleep(0.01)
            written = await save(data)
            steps.append(f"saved {data['content']['n']}")
            return written

        world.setup.write_revision = slow_save  # type: ignore[method-assign]

        writes: dict[int, dict[str, Any]] = {
            value: {"path": "n", "value": value, "structure": {}}
            if action == "patch"
            else {"name": "Made", "content": {"n": value}, "structure": {}}
            for value in (2, 3, 4)
        }

        receipts = await asyncio.gather(
            *(
                _call(world, "service", action=action, setup_id=setup_id, set_as_current=False, **fields)
                for fields in writes.values()
            )
        )

        assert steps == ["save 2", "saved 2", "save 3", "saved 3", "save 4", "saved 4"]
        staged = {version.id: version.content for version in world.setup.versions[setup_id]}
        assert [staged[env["output"]["setup_version_id"]] for env, _ in receipts] == [{"n": 2}, {"n": 3}, {"n": 4}]
        assert world.setup.setups[setup_id].current_setup_version.content == {"n": 1}
