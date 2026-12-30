"""Tests for the Registry Toolkit managers — Tools / Services / Kins via ``manage_*`` dispatch."""

import asyncio
import datetime as dt
import json
import time
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any, ClassVar
from unittest.mock import AsyncMock, Mock

import pytest
from agno.exceptions import RunCancelledException
from agno.models.message import Message
from agno.models.response import ModelResponse
from pydantic import ValidationError

from tests.community.agno.toolkits.registry_wire_setup import WireSetup
from tests.services.setup.in_process_setup import InProcessSetup

from digitalkin.community.agno.safe_litellm import SafeLiteLLM
from digitalkin.community.agno.toolkits import KinsManager, ServicesManager, ToolsManager
from digitalkin.community.agno.toolkits.registry.action import (
    ChangeVisibilityAction,
    DeleteAction,
    GetAction,
    ListVersionsAction,
    SearchAction,
    SetVersionAction,
    UpdateAction,
)
from digitalkin.community.agno.toolkits.registry.base import DraftTarget, RegistryActionCtx
from digitalkin.community.agno.toolkits.registry.services.action import (
    AppendServiceAction,
    CreateServiceAction,
    DiscardDraftServiceAction,
    GenerateServiceAction,
    GetServiceAction,
    LoadServiceAction,
    OpenDraftServiceAction,
    PatchServiceAction,
    PublishDraftServiceAction,
    RemoveServiceAction,
    SearchStructureServiceAction,
    SetServiceVersionAction,
    ServiceSection,
    StructureServiceAction,
    UpdateServiceAction,
    UpdateStructureServiceAction,
)
from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.models.services.registry import (
    ModuleInfo,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistrySortBy,
    RegistryVisibility,
    SetupInfo,
    SetupSummary,
)
from digitalkin.models.services.storage import Visibility
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.registry.exceptions import RegistryServiceError
from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.setup.exceptions import SetupServiceError
from digitalkin.services.setup.setup_strategy import SetupData, SetupVersionData, SetupWrite
from digitalkin.utils.json_structure import JsonStructure

pytestmark = [pytest.mark.comp_community]

# setup_id, module_id, module_name, module_type, status, version, content
_SEED = [
    ("setups:duda", "modules:duda", "tool-duda", RegistryModuleType.TOOL_MODULE, "1.0.0", {"secret": "MUST-NOT-LEAK"}),
    ("setups:nikita", "modules:nikita", "service-nikita", RegistryModuleType.SERVICE, "1.0.0", {"branding": True}),
    ("setups:isaac", "modules:isaac", "archetype-isaac", RegistryModuleType.ARCHETYPE, "2.0.0", {"agent": "x"}),
]
_NAMES = {"setups:duda": "Duda Builder", "setups:nikita": "Nikita", "setups:isaac": "Isaac"}
_TAGS = {"setups:duda": ["Web", "builder"], "setups:nikita": ["branding"], "setups:isaac": ["agent"]}
_DOCS = {
    # At the proto cap: SetupSummary.documentation is max_len 300.
    "setups:duda": "Builds websites. " + "x" * 283,
    "setups:nikita": "Branding service",
    "setups:isaac": "Multi-agent kin",
}


def _stores() -> tuple[DefaultSetup, DefaultRegistry]:
    """A setup + registry pair seeded with one resolvable setup of each object type.

    The two stores are kept consistent: every id readable via ``get_setup`` has its
    backing module registered, so a manager's type gate can resolve each id's kind.
    ``local`` (the id ``DefaultSetup`` mints on create) is registered as a SERVICE, since
    ``create`` only exists on ``services_manager``.
    """
    setup, registry = DefaultSetup(), DefaultRegistry("", "", "")
    now = dt.datetime.now(dt.UTC)
    registry._modules["local"] = ModuleInfo(
        module_id="local", module_type=RegistryModuleType.SERVICE, module_name="local"
    )
    for setup_id, module_id, module_name, module_type, version, content in _SEED:
        setup.setups[setup_id] = SetupData(
            id=setup_id,
            name=_NAMES[setup_id],
            organisation_id="org",
            owner_id="owner",
            module_id=module_id,
            status=RegistrySetupStatus.READY,
            visibility=Visibility.PRIVATE,
            current_setup_version=SetupVersionData(
                id=f"{setup_id}:v", setup_id=setup_id, version=version, content=content, creation_date=now
            ),
        )
        registry._modules[module_id] = ModuleInfo(module_id=module_id, module_type=module_type, module_name=module_name)
        registry.add_setup(
            SetupInfo(
                setup_id=setup_id,
                name=_NAMES[setup_id],
                documentation=_DOCS[setup_id],
                status=RegistrySetupStatus.READY
                if module_type is not RegistryModuleType.ARCHETYPE
                else RegistrySetupStatus.CONFIGURATION_SUCCEEDED,
                module_id=module_id,
                module_name=module_name,
                module_type=module_type,
                setup_version=version,
                visibility=RegistryVisibility.PRIVATE,
                tags=_TAGS[setup_id],
                config=content,
            )
        )
    return setup, registry


def _draft_stores() -> tuple[InProcessSetup, DefaultRegistry]:
    """``_stores()`` served by the real ``GrpcSetup`` over the backend double, which alone holds drafts."""
    local, registry = _stores()
    setup = InProcessSetup()
    for setup_id, stored in local.setups.items():
        version = stored.current_setup_version.model_copy(update={"id": f"setup_versions:{setup_id[7:]}"})
        setup.backend.setups[setup_id] = WireSetup.setup_message(
            stored.model_copy(
                update={
                    "organisation_id": "organizations:org",
                    "owner_id": "users:owner",
                    "current_setup_version": version,
                }
            )
        )
        setup.backend.versions[setup_id] = [WireSetup.version_message(version)]
    # ``create`` answers the double's own module.
    registry._modules[setup.backend.module_id] = ModuleInfo(
        module_id=setup.backend.module_id, module_type=RegistryModuleType.SERVICE, module_name="created"
    )
    return setup, registry


def _env(raw: str) -> dict[str, Any]:
    return json.loads(raw)


@pytest.mark.contract
class TestExposedSurface:
    def test_each_manager_exposes_exactly_one_tool(self) -> None:
        # Each manager registers exactly one agno Function (async entrypoint → async_functions).
        setup, reg = _stores()
        assert set(ToolsManager(setup, reg).async_functions) == {"tools_manager"}
        assert set(ServicesManager(setup, reg).async_functions) == {"services_manager"}
        assert set(KinsManager(setup, reg).async_functions) == {"kins_manager"}

    def test_services_schema_exposes_the_large_service_fields(self) -> None:
        """DEV-938: generate, append items, paged load; the model reads these from the schema."""
        schema = json.dumps(ServicesManager(*_stores()).async_functions["services_manager"].parameters)
        defs = json.loads(schema)["$defs"]

        assert "GenerateServiceAction" in defs
        assert defs["AppendServiceAction"]["properties"]["items"]["anyOf"][0]["type"] == "array"
        assert {"offset", "limit"} <= set(defs["LoadServiceAction"]["properties"])
        assert "generate" in ServicesManager(*_stores()).async_functions["services_manager"].description  # type: ignore[operator]

    def test_services_schema_exposes_the_size_aware_reads(self) -> None:
        """DEV-949: get's structure flag, structure paging and search_structure reach the model."""
        function = ServicesManager(*_stores()).async_functions["services_manager"]
        defs = json.loads(json.dumps(function.parameters))["$defs"]

        assert "SearchStructureServiceAction" in defs
        assert {"prefix", "offset", "limit"} <= set(defs["StructureServiceAction"]["properties"])
        assert "structure" in defs["GetServiceAction"]["properties"]
        assert "search_structure" in function.description

    def test_every_write_states_its_scope(self) -> None:
        """The model reads, for each write, which part of the service it changes and which it keeps."""
        defs = json.loads(json.dumps(ServicesManager(*_stores()).async_functions["services_manager"].parameters))["$defs"]
        writes = [
            "CreateServiceAction",
            "UpdateServiceAction",
            "PatchServiceAction",
            "AppendServiceAction",
            "RemoveServiceAction",
            "UpdateStructureServiceAction",
            "GenerateServiceAction",
            "DeleteAction",
            "ChangeVisibilityAction",
            "SetServiceVersionAction",
        ]

        assert [name for name in writes if "Scope:" not in defs[name]["description"]] == []
        assert "only the structure map" in defs["UpdateStructureServiceAction"]["description"]

    def test_tool_schema_exposes_the_action_union_without_validate_call(self) -> None:
        # The explicit schema keeps the discriminated union for the LLM; skip_entrypoint_processing
        # means Agno does NOT wrap validate_call — we validate in _run instead.
        fn = ServicesManager(*_stores()).async_functions["services_manager"]
        assert fn.skip_entrypoint_processing is True
        assert "action" in (fn.parameters or {}).get("properties", {})


@pytest.mark.security
class TestSearchFiltersByType:
    """A ``search`` row never carries a configuration value (the per-type split is in test_registry_contract_cases)."""

    async def test_search_never_leaks_config(self) -> None:
        raw = await ToolsManager(*_stores()).tools_manager(SearchAction(query="duda"))
        assert "config" not in raw
        assert "MUST-NOT-LEAK" not in raw

    async def test_search_passes_documentation_through_whole(self) -> None:
        """The proto caps setup documentation at 300 characters, so the row no longer trims it."""
        env = _env(await ToolsManager(*_stores()).tools_manager(SearchAction(query="duda")))
        assert env["output"]["setups"][0]["documentation"] == _DOCS["setups:duda"]


@pytest.mark.validation
class TestSearchStatusFilter:
    """``unspecified`` has no proto name and the registry refuses ``validating``: both fail before the call."""

    @pytest.mark.parametrize("status", ["unspecified", "validating", "archived"])
    async def test_unfilterable_status_is_a_fail_envelope(self, status: str) -> None:
        registry = DefaultRegistry("", "", "")
        registry.search_setups = AsyncMock()  # type: ignore[method-assign]

        env = _env(
            await ToolsManager(DefaultSetup(), registry).tools_manager({
                "action": "search",
                "statuses": ["ready", status],
            })
        )

        assert env["metadata"]["success"] is False
        assert "cannot be used as a search status filter" in env["error"]
        registry.search_setups.assert_not_awaited()

    async def test_filterable_statuses_reach_the_registry(self) -> None:
        registry = DefaultRegistry("", "", "")
        registry.search_setups = AsyncMock(return_value=[])  # type: ignore[method-assign]

        env = _env(
            await ToolsManager(DefaultSetup(), registry).tools_manager({
                "action": "search",
                "statuses": ["failed", "configuration_failed"],
            })
        )

        assert env["metadata"]["success"] is True
        assert registry.search_setups.await_args.kwargs["statuses"] == [
            RegistrySetupStatus.FAILED,
            RegistrySetupStatus.CONFIGURATION_FAILED,
        ]


@pytest.mark.smoke
class TestServiceCreateAndLoad:
    async def test_create_then_load_round_trips(self) -> None:
        svc = ServicesManager(*_stores())
        created = _env(
            await svc.services_manager(
                CreateServiceAction(
                    name="Nikita", content={"branding": True}, structure={"branding": "house branding toggle"}
                )
            )
        )
        env = _env(await svc.services_manager(LoadServiceAction(setup_id=created["output"]["setup_id"])))
        assert env["output"] == {"branding": True}


@pytest.mark.smoke
class TestCrudRoundTrip:
    """update / change_visibility / delete route through the setup service on the same type."""

    async def test_update_visibility_delete(self) -> None:
        svc = ServicesManager(*_stores())
        created = _env(
            await svc.services_manager(CreateServiceAction(name="X", content={"a": 1}, structure={"a": "the a knob"}))
        )
        setup_id = created["output"]["setup_id"]

        updated = _env(
            await svc.services_manager(
                UpdateServiceAction(setup_id=setup_id, name="renamed", content={"a": 2}, structure={})
            )
        )
        assert updated["metadata"] == {
            "success": True,
            "tool": "update",
            "target": {"target": "published", "held_by_other_mission": False},
        }
        assert updated["output"]["setup_version_id"] != created["output"]["setup_version_id"]
        got = _env(await svc.services_manager(GetServiceAction(setup_id=setup_id)))["output"]
        assert (got["name"], got["visibility"]) == ("renamed", "private"), "a service is created private"
        assert got["current_setup_version"]["id"] == updated["output"]["setup_version_id"]
        assert _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id)))["output"] == {"a": 2}

        shared = _env(await svc.services_manager(ChangeVisibilityAction(setup_id=setup_id, visibility="internal")))
        assert shared["output"]["visibility"] == "internal"
        assert shared["output"]["current_setup_version"]["id"] == updated["output"]["setup_version_id"], (
            "a visibility change cuts no version"
        )

        deleted = _env(await svc.services_manager(DeleteAction(setup_id=setup_id)))
        assert deleted == {"output": True, "metadata": {"success": True, "tool": "delete"}}
        for action in (
            GetServiceAction(setup_id=setup_id),
            LoadServiceAction(setup_id=setup_id),
            ListVersionsAction(setup_id=setup_id),
            DeleteAction(setup_id=setup_id),
        ):
            gone = _env(await svc.services_manager(action))
            assert gone["metadata"]["success"] is False, action.action
            assert "DOESN'T EXIST" in gone["error"]


@pytest.mark.validation
class TestContentValidation:
    """Update validates ``content`` against the module's config schema before writing (best-effort).

    With a context exposing the archetype's config schema, a missing/wrong field is refused with a
    correctable message; with no context wired, validation is skipped.
    """

    _SCHEMA: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"model": {"type": "string"}},
        "required": ["model"],
    }

    def _ctx(self) -> SimpleNamespace:
        return SimpleNamespace(
            get_module_config_schema=AsyncMock(return_value=self._SCHEMA), callbacks=SimpleNamespace()
        )

    async def test_update_missing_required_content_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx())  # type: ignore[arg-type]
        env = _env(await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"other": 1})))
        assert env["metadata"]["success"] is False
        assert "model" in env["error"]

    async def test_update_wrong_typed_content_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx())  # type: ignore[arg-type]
        env = _env(await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"model": 42})))
        assert env["metadata"]["success"] is False
        assert "model" in env["error"]

    async def test_update_valid_content_passes(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx())  # type: ignore[arg-type]
        env = _env(await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"model": "opus"})))
        assert env["metadata"]["success"] is True

    async def test_update_without_context_skips_validation(self) -> None:
        env = _env(
            await KinsManager(*_stores()).kins_manager(
                UpdateAction(setup_id="setups:isaac", name="x", content={"anything": 1})
            )
        )
        assert env["metadata"]["success"] is True

    # An object-typed root key must reject a non-object.
    _SCHEMA_OBJECT: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"knowledge": {"type": "object", "properties": {"docs": {"type": "string"}}}},
        "required": ["knowledge"],
    }
    _SCHEMA_REF: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"knowledge": {"$ref": "#/$defs/Knowledge"}},
        "required": ["knowledge"],
        "$defs": {"Knowledge": {"type": "object", "properties": {"docs": {"type": "string"}}}},
    }

    def _ctx_for(self, schema: dict[str, Any]) -> SimpleNamespace:
        return SimpleNamespace(get_module_config_schema=AsyncMock(return_value=schema), callbacks=SimpleNamespace())

    async def test_update_object_key_given_a_list_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_OBJECT))  # type: ignore[arg-type]
        env = _env(await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"knowledge": []})))
        assert env["metadata"]["success"] is False
        assert "knowledge" in env["error"]
        assert "dictionary" in env["error"]

    async def test_update_object_via_ref_given_a_list_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_REF))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(
                UpdateAction(setup_id="setups:isaac", name="x", content={"knowledge": ["not", "an", "object"]})
            )
        )
        assert env["metadata"]["success"] is False
        assert "knowledge" in env["error"]
        assert "dictionary" in env["error"]

    async def test_update_object_via_ref_given_an_object_passes(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_REF))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(
                UpdateAction(setup_id="setups:isaac", name="x", content={"knowledge": {"docs": "hello"}})
            )
        )
        assert env["metadata"]["success"] is True

    # An undeclared key must be refused, not persisted.
    async def test_update_undeclared_key_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx())  # type: ignore[arg-type]  # _SCHEMA: {model}
        env = _env(
            await mgr.kins_manager(
                UpdateAction(setup_id="setups:isaac", name="x", content={"model": "opus", "qa_test_injected": 1})
            )
        )
        assert env["metadata"]["success"] is False
        assert "qa_test_injected" in env["error"]

    # Array elements are typed, not just the container.
    _SCHEMA_ARRAY: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"rules": {"type": "array", "items": {"type": "string"}}},
        "required": ["rules"],
    }

    async def test_update_wrong_typed_array_element_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_ARRAY))  # type: ignore[arg-type]
        env = _env(await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"rules": [12345]})))
        assert env["metadata"]["success"] is False
        assert "rules.0" in env["error"]

    # A closed enum rejects an out-of-vocabulary value.
    _SCHEMA_ENUM: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"identity_type": {"enum": ["guided", "autonomous"]}},
        "required": ["identity_type"],
    }

    async def test_update_out_of_enum_value_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_ENUM))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(
                UpdateAction(setup_id="setups:isaac", name="x", content={"identity_type": "not_a_valid_enum_value"})
            )
        )
        assert env["metadata"]["success"] is False
        assert "identity_type" in env["error"]

    # Null is refused on a typed non-nullable field, but tolerated on a nullable one.
    _SCHEMA_NUMBER: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"price_multiplier": {"type": "number"}},
    }
    _SCHEMA_NULLABLE: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"note": {"anyOf": [{"type": "string"}, {"type": "null"}]}},
    }

    async def test_update_null_on_typed_field_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_NUMBER))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"price_multiplier": None}))
        )
        assert env["metadata"]["success"] is False
        assert "price_multiplier" in env["error"]

    async def test_update_null_on_declared_nullable_field_passes(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_NULLABLE))  # type: ignore[arg-type]
        env = _env(await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"note": None})))
        assert env["metadata"]["success"] is True

    # A number field rejects a coercible string/bool, keeps ints.
    async def test_update_string_coerced_to_number_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_NUMBER))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"price_multiplier": "2.5"}))
        )
        assert env["metadata"]["success"] is False
        assert "price_multiplier" in env["error"]

    async def test_update_bool_coerced_to_number_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_NUMBER))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"price_multiplier": True}))
        )
        assert env["metadata"]["success"] is False
        assert "price_multiplier" in env["error"]

    async def test_update_integer_for_number_field_passes(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_NUMBER))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"price_multiplier": 2}))
        )
        assert env["metadata"]["success"] is True

    # Control characters (NUL, ANSI escape) in a string field are refused.
    _SCHEMA_STRING: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"name": {"type": "string"}},
        "required": ["name"],
    }

    async def test_update_control_char_in_string_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_STRING))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"name": "Litmus\x00evil"}))
        )
        assert env["metadata"]["success"] is False
        assert "name" in env["error"]

    async def test_update_newline_in_string_passes(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_STRING))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"name": "line1\nline2"}))
        )
        assert env["metadata"]["success"] is True

    # A declared minItems refuses an empty structural array.
    _SCHEMA_MINITEMS: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"rules": {"type": "array", "items": {"type": "string"}, "minItems": 1}},
        "required": ["rules"],
    }

    async def test_update_empty_array_below_minitems_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_MINITEMS))  # type: ignore[arg-type]
        env = _env(await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content={"rules": []})))
        assert env["metadata"]["success"] is False
        assert "rules" in env["error"]

    # additionalProperties types a mapping's values (triggers).
    _SCHEMA_MAPPING: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {"triggers": {"type": "object", "additionalProperties": {"type": "boolean"}}},
        "required": ["triggers"],
    }

    async def test_update_wrong_typed_mapping_value_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_MAPPING))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(
                UpdateAction(setup_id="setups:isaac", name="x", content={"triggers": {"read_json": "yes_please"}})
            )
        )
        assert env["metadata"]["success"] is False
        assert "triggers.read_json" in env["error"]

    async def test_update_correctly_typed_mapping_value_passes(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx_for(self._SCHEMA_MAPPING))  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(
                UpdateAction(setup_id="setups:isaac", name="x", content={"triggers": {"read_json": True}})
            )
        )
        assert env["metadata"]["success"] is True


@pytest.mark.validation
class TestTaggedUnionContent:
    """A ``oneOf`` tagged by a ``discriminator`` is validated against the branch its tag names."""

    _SCHEMA: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {
            "workflow": {
                "oneOf": [{"$ref": "#/$defs/NoWorkflow"}, {"$ref": "#/$defs/WorkflowSetup"}],
                "discriminator": {
                    "propertyName": "workflow_type",
                    "mapping": {"disabled": "#/$defs/NoWorkflow", "enabled": "#/$defs/WorkflowSetup"},
                },
            }
        },
        "$defs": {
            "NoWorkflow": {"type": "object", "properties": {"workflow_type": {"const": "disabled", "type": "string"}}},
            "WorkflowSetup": {
                "type": "object",
                "properties": {
                    "workflow_type": {"const": "enabled", "type": "string"},
                    "steps": {
                        "type": "array",
                        "items": {"type": "object", "required": ["name"], "properties": {"name": {"type": "string"}}},
                    },
                },
            },
        },
    }

    async def test_update_enabling_a_workflow_writes_it_as_sent(self) -> None:
        setup, registry = _stores()
        content = {"workflow": {"workflow_type": "enabled", "steps": [{"name": "collect"}]}}
        mgr = KinsManager(setup, registry, context=self._ctx())  # type: ignore[arg-type]
        env = _env(await mgr.kins_manager(UpdateAction(setup_id="setups:isaac", name="x", content=content)))
        assert env["metadata"]["success"] is True
        assert (await setup.get_setup({"setup_id": "setups:isaac"})).current_setup_version.content == content

    async def test_update_with_a_key_of_the_other_branch_is_refused(self) -> None:
        mgr = KinsManager(*_stores(), context=self._ctx())  # type: ignore[arg-type]
        env = _env(
            await mgr.kins_manager(
                UpdateAction(
                    setup_id="setups:isaac", name="x", content={"workflow": {"workflow_type": "disabled", "steps": []}}
                )
            )
        )
        assert env["metadata"]["success"] is False
        assert "workflow.disabled.steps: Extra inputs are not permitted" in env["error"]

    def _ctx(self) -> SimpleNamespace:
        return SimpleNamespace(
            get_module_config_schema=AsyncMock(return_value=self._SCHEMA), callbacks=SimpleNamespace()
        )


@pytest.mark.validation
class TestHiddenFieldKept:
    """A field the schema hides but the stored version holds can be kept as is, not changed or added.

    ``get_clean_model`` leaves a ``ui:widget: hidden`` field out of the config schema, while the module's
    config setup writes it in the content (``processed_knowledge_files`` on rdf-kg and storage).
    """

    _SCHEMA: ClassVar[dict[str, Any]] = {"type": "object", "properties": {"site_quota": {"type": "integer"}}}
    _PROCESSED: ClassVar[dict[str, Any]] = {"file_ids": ["files:1"], "graph_id": "kg", "details": {}}

    async def _update(self, content: dict[str, Any]) -> dict[str, Any]:
        setup, registry = _stores()
        setup.setups["setups:duda"].current_setup_version.content = {
            "site_quota": 3,
            "processed_knowledge_files": self._PROCESSED,
        }
        ctx = SimpleNamespace(
            get_module_config_schema=AsyncMock(return_value=self._SCHEMA), callbacks=SimpleNamespace()
        )
        manager = ToolsManager(setup, registry, context=ctx)  # type: ignore[arg-type]
        return _env(await manager.tools_manager(UpdateAction(setup_id="setups:duda", name="x", content=content)))

    async def test_an_update_keeping_the_stored_hidden_field_passes(self) -> None:
        env = await self._update({"site_quota": 4, "processed_knowledge_files": self._PROCESSED})
        assert env["metadata"]["success"] is True

    async def test_an_update_changing_the_hidden_field_is_refused(self) -> None:
        env = await self._update({"site_quota": 4, "processed_knowledge_files": {"file_ids": []}})
        assert env["metadata"]["success"] is False
        assert "processed_knowledge_files: Extra inputs are not permitted" in env["error"]

    async def test_an_update_adding_an_undeclared_field_is_refused(self) -> None:
        env = await self._update({"site_quota": 4, "processed_knowledge_files": self._PROCESSED, "other": 1})
        assert env["metadata"]["success"] is False
        assert "other: Extra inputs are not permitted" in env["error"]


@pytest.mark.validation
class TestActionNameHardening:
    """The action's own ``name`` (outside ``content``) also rejects control characters.

    Without this the name bypasses the content validator, reaching persistence where a NUL byte or
    ANSI escape is silently stripped — altering the value with no error to the caller.
    """

    async def test_update_name_with_control_char_is_refused(self) -> None:
        env = _env(
            await KinsManager(*_stores()).kins_manager({
                "action": "update",
                "setup_id": "setups:isaac",
                "name": "Bad\x00name",
                "content": {"x": 1},
            })
        )
        assert env["metadata"]["success"] is False
        assert "name" in env["error"]

    async def test_service_create_name_with_ansi_escape_is_refused(self) -> None:
        env = _env(
            await ServicesManager(*_stores()).services_manager({
                "action": "create",
                "name": "svc\x1b[31m",
                "content": {"a": 1},
                "structure": {},
            })
        )
        assert env["metadata"] == {"success": False, "tool": "services_manager"}
        assert env["error"].startswith("refused: name: ")

    async def test_update_clean_name_still_passes(self) -> None:
        env = _env(
            await KinsManager(*_stores()).kins_manager({
                "action": "update",
                "setup_id": "setups:isaac",
                "name": "Clean Name",
                "content": {"x": 1},
            })
        )
        assert env["metadata"]["success"] is True


@pytest.mark.edge_case
class TestDeletedResourceIsFrozen:
    """A deleted id is archived and no longer resolvable, so writes on it are refused and leave its row as it is."""

    @pytest.mark.parametrize(
        "write",
        [
            UpdateServiceAction(setup_id="setups:nikita", name="zombie", content={"k": "v"}, structure={}),
            PatchServiceAction(setup_id="setups:nikita", path="branding", value=False, structure={}),
            ChangeVisibilityAction(setup_id="setups:nikita", visibility="public"),
            SetServiceVersionAction(setup_id="setups:nikita", setup_version_id="setups:nikita:v"),
        ],
        ids=lambda action: action.action,
    )
    async def test_a_write_after_delete_is_refused_and_resurrects_nothing(self, write: Any) -> None:
        setup, registry = _stores()
        svc = ServicesManager(setup, registry)
        assert _env(await svc.services_manager(DeleteAction(setup_id="setups:nikita")))["output"] is True
        archived = setup.setups["setups:nikita"].model_copy(deep=True)
        history = [version.model_copy(deep=True) for version in setup.versions.get("setups:nikita", [])]

        env = _env(await svc.services_manager(write))

        assert env == {
            "error": "setup_id = setups:nikita: DOESN'T EXIST",
            "metadata": {"success": False, "tool": write.action},
        }
        assert archived.status is RegistrySetupStatus.ARCHIVED
        assert setup.setups["setups:nikita"] == archived
        assert setup.versions.get("setups:nikita", []) == history


@pytest.mark.contract
class TestVisibilityVocabulary:
    """Visibility reads back in the vocabulary the caller writes."""

    async def test_change_visibility_echoes_input_form(self) -> None:
        env = _env(
            await ServicesManager(*_stores()).services_manager(
                ChangeVisibilityAction(setup_id="setups:nikita", visibility="internal")
            )
        )
        assert env["output"]["visibility"] == "internal"

    async def test_change_visibility_returns_reread_state_not_write_snapshot(self) -> None:
        """The response reflects the committed re-read, not change_visibility's pre-write snapshot."""
        setup, reg = _stores()
        base = setup.setups["setups:nikita"]
        stale = base.model_copy(deep=True)  # what change_visibility echoes (pre-write snapshot)
        stale.current_setup_version.version = "1.0.0"
        fresh = base.model_copy(deep=True, update={"visibility": Visibility.INTERNAL})  # committed state
        fresh.current_setup_version.version = "1.0.1"  # a concurrent update bumped the version

        setup.change_visibility = AsyncMock(return_value=stale)  # type: ignore[method-assign]
        setup.get_setup = AsyncMock(return_value=fresh)  # type: ignore[method-assign]

        env = _env(
            await ServicesManager(setup, reg).services_manager(
                ChangeVisibilityAction(setup_id="setups:nikita", visibility="internal")
            )
        )
        assert env["output"]["current_setup_version"]["version"] == "1.0.1"  # re-read, not the 1.0.0 snapshot
        assert env["output"]["visibility"] == "internal"


@pytest.mark.contract
class TestDegradation:
    async def test_search_permission_denied_is_distinct(self) -> None:
        class _Denied(DefaultRegistry):
            async def search_setups(self, *_args: object, **_kwargs: object) -> list:
                msg = "denied"
                raise PermissionDeniedError(msg)

        env = _env(await ToolsManager(DefaultSetup(), _Denied("", "", "")).tools_manager(SearchAction(query="")))
        assert env["error"] == "permission denied: search: denied"


@pytest.mark.validation
class TestQaContractFixes:
    """Client-side contract fixes from the services_manager campaign."""

    def test_visibility_rejects_unspecified(self) -> None:
        """The exposed visibility no longer offers 'unspecified' (rejected by the backend)."""
        with pytest.raises(ValidationError):
            ChangeVisibilityAction(setup_id="s", visibility="unspecified")  # type: ignore[arg-type]

    def test_create_rejects_empty_content(self) -> None:
        """An empty content is rejected client-side (schema declares minProperties: 1)."""
        with pytest.raises(ValidationError):
            CreateServiceAction(name="x", content={}, structure={})

    def test_update_rejects_empty_content(self) -> None:
        """Same non-empty content contract on update."""
        with pytest.raises(ValidationError):
            UpdateAction(setup_id="s", name="n", content={})

    def test_get_has_no_version_field(self) -> None:
        """The ignored/deprecated 'version' field is gone from get."""
        assert "version" not in GetAction.model_fields


@pytest.mark.contract
class TestSearchFilterSurface:
    """``search`` exposes the registry's whole filter surface, minus the type boundary."""

    @staticmethod
    def _recording() -> tuple[DefaultRegistry, dict[str, Any]]:
        """A registry that captures the kwargs the toolkit forwards."""
        seen: dict[str, Any] = {}

        class _Recording(DefaultRegistry):
            async def search_setups(self, **kwargs: Any) -> list:
                seen.update(kwargs)
                return []

        return _Recording("", "", ""), seen

    def test_every_registry_filter_is_llm_visible(self) -> None:
        exposed = set(SearchAction.model_json_schema()["properties"])
        assert exposed == {
            "action",
            "query",
            "setup_ids",
            "module_ids",
            "statuses",
            "visibilities",
            "tags",
            "sort_by",
            "descending",
            "limit",
            "offset",
        }

    async def test_filters_are_forwarded_verbatim(self) -> None:
        registry, seen = self._recording()
        await ToolsManager(DefaultSetup(), registry).tools_manager(
            SearchAction(
                query="q",
                setup_ids=["setups:a"],
                module_ids=["modules:b"],
                statuses=[RegistrySetupStatus.FAILED],
                visibilities=[RegistryVisibility.PUBLIC],
                tags=["rag"],
                sort_by=RegistrySortBy.NAME,
                descending=True,
                offset=20,
            )
        )
        assert seen["query"] == "q"
        assert seen["setup_ids"] == ["setups:a"]
        assert seen["module_ids"] == ["modules:b"]
        assert seen["statuses"] == [RegistrySetupStatus.FAILED]
        assert seen["visibilities"] == [RegistryVisibility.PUBLIC]
        assert seen["tags"] == ["rag"]
        assert seen["sort_by"] is RegistrySortBy.NAME
        assert seen["descending"] is True
        assert seen["offset"] == 20

    async def test_module_type_stays_pinned_to_the_manager(self) -> None:
        """The type boundary is not a caller-settable filter — it is the manager's identity."""
        registry, seen = self._recording()
        await KinsManager(DefaultSetup(), registry).kins_manager(SearchAction(query=""))
        assert seen["module_types"] == [RegistryModuleType.ARCHETYPE]

    async def test_status_defaults_to_the_invocable_pair(self) -> None:
        registry, seen = self._recording()
        await ToolsManager(DefaultSetup(), registry).tools_manager(SearchAction(query=""))
        assert seen["statuses"] == [RegistrySetupStatus.READY, RegistrySetupStatus.CONFIGURATION_SUCCEEDED]

    async def test_an_explicit_status_overrides_the_default(self) -> None:
        """Otherwise a broken setup would be unreachable through this surface."""
        registry, seen = self._recording()
        await ToolsManager(DefaultSetup(), registry).tools_manager(
            SearchAction(query="", statuses=[RegistrySetupStatus.FAILED])
        )
        assert seen["statuses"] == [RegistrySetupStatus.FAILED]

    async def test_tag_filter_narrows_the_result(self) -> None:
        env = _env(await ToolsManager(*_stores()).tools_manager(SearchAction(query="", tags=["web"])))
        assert [s["setup_id"] for s in env["output"]["setups"]] == ["setups:duda"]

    async def test_a_non_matching_tag_returns_nothing(self) -> None:
        env = _env(await ToolsManager(*_stores()).tools_manager(SearchAction(query="", tags=["nope"])))
        assert env["output"]["setups"] == []

    async def test_offset_pages_past_the_only_match(self) -> None:
        env = _env(await ToolsManager(*_stores()).tools_manager(SearchAction(query="", offset=1)))
        assert env["output"]["setups"] == []
        assert env["output"]["offset"] == 1

    def test_an_unknown_enum_value_is_rejected(self) -> None:
        with pytest.raises(ValidationError):
            SearchAction(query="", sort_by="sideways")


@pytest.mark.contract
class TestVersionHistory:
    """``update`` cuts versions; ``list_versions`` + ``set_version`` make them reachable."""

    @staticmethod
    async def _kin() -> tuple[KinsManager, str]:
        """A kins manager over one archetype setup whose content is ``{"tone": "good"}``."""
        setup, registry = DefaultSetup(), DefaultRegistry("", "", "")
        created = await setup.create_setup({"name": "isaac", "content": {"tone": "good"}})
        registry._modules["local"] = ModuleInfo(module_id="local", module_type=RegistryModuleType.ARCHETYPE)
        return KinsManager(setup, registry), created.id

    @staticmethod
    async def _content(manager: KinsManager, setup_id: str) -> Any:
        env = _env(await manager.kins_manager(GetAction(setup_id=setup_id)))
        return env["output"]["current_setup_version"]["content"]

    @staticmethod
    async def _documentation(manager: KinsManager, setup_id: str) -> Any:
        env = _env(await manager.kins_manager(GetAction(setup_id=setup_id)))
        return env["output"]["current_setup_version"]["documentation"]

    async def test_update_carries_documentation_over_when_omitted(self) -> None:
        """A content-only update must not blank the text the instance is searchable by."""
        setup, registry = DefaultSetup(), DefaultRegistry("", "", "")
        created = await setup.create_setup({
            "name": "isaac",
            "content": {"tone": "good"},
            "documentation": "the house voice",
        })
        registry._modules["local"] = ModuleInfo(module_id="local", module_type=RegistryModuleType.ARCHETYPE)
        manager = KinsManager(setup, registry)

        await manager.kins_manager(UpdateAction(setup_id=created.id, name="isaac", content={"tone": "loud"}))
        assert await self._documentation(manager, created.id) == "the house voice"

    async def test_update_replaces_documentation_when_given(self) -> None:
        manager, setup_id = await self._kin()
        await manager.kins_manager(
            UpdateAction(setup_id=setup_id, name="isaac", content={"tone": "loud"}, documentation="new text")
        )
        assert await self._documentation(manager, setup_id) == "new text"

    async def test_update_clears_documentation_on_an_explicit_empty_string(self) -> None:
        """Empty string is a deliberate clear, distinct from omitting the field."""
        setup, registry = DefaultSetup(), DefaultRegistry("", "", "")
        created = await setup.create_setup({
            "name": "isaac",
            "content": {"tone": "good"},
            "documentation": "the house voice",
        })
        registry._modules["local"] = ModuleInfo(module_id="local", module_type=RegistryModuleType.ARCHETYPE)
        manager = KinsManager(setup, registry)

        await manager.kins_manager(
            UpdateAction(setup_id=created.id, name="isaac", content={"tone": "loud"}, documentation="")
        )
        assert not await self._documentation(manager, created.id)

    async def test_update_activates_the_new_version_by_default(self) -> None:
        manager, setup_id = await self._kin()
        await manager.kins_manager(UpdateAction(setup_id=setup_id, name="isaac", content={"tone": "loud"}))
        assert await self._content(manager, setup_id) == {"tone": "loud"}

    async def test_update_can_stage_without_activating(self) -> None:
        manager, setup_id = await self._kin()
        await manager.kins_manager(
            UpdateAction(setup_id=setup_id, name="isaac", content={"tone": "loud"}, set_as_current=False)
        )
        assert await self._content(manager, setup_id) == {"tone": "good"}
        env = _env(await manager.kins_manager(ListVersionsAction(setup_id=setup_id)))
        assert env["output"]["total_count"] == 2

    async def test_list_versions_is_most_recent_first_and_flags_the_live_one(self) -> None:
        manager, setup_id = await self._kin()
        await manager.kins_manager(UpdateAction(setup_id=setup_id, name="isaac", content={"tone": "loud"}))
        env = _env(await manager.kins_manager(ListVersionsAction(setup_id=setup_id)))

        versions = env["output"]["versions"]
        assert [v["is_current"] for v in versions] == [True, False]
        assert env["output"]["current_setup_version_id"] == versions[0]["setup_version_id"]
        assert env["output"]["total_count"] == 2

    async def test_list_versions_never_returns_configuration_payloads(self) -> None:
        """History rows are metadata: dumping every past config would blow up the context window."""
        manager, setup_id = await self._kin()
        raw = await manager.kins_manager(ListVersionsAction(setup_id=setup_id))
        assert "content" not in _env(raw)["output"]["versions"][0]
        assert "tone" not in raw

    async def test_set_version_undoes_a_bad_update(self) -> None:
        manager, setup_id = await self._kin()
        await manager.kins_manager(UpdateAction(setup_id=setup_id, name="isaac", content={"tone": "BROKEN"}))
        env = _env(await manager.kins_manager(ListVersionsAction(setup_id=setup_id)))
        previous = next(v for v in env["output"]["versions"] if not v["is_current"])

        await manager.kins_manager(SetVersionAction(setup_id=setup_id, setup_version_id=previous["setup_version_id"]))
        assert await self._content(manager, setup_id) == {"tone": "good"}

    async def test_a_rollback_can_itself_be_rolled_forward(self) -> None:
        """set_version creates nothing, so returning to the newer version is another set_version."""
        manager, setup_id = await self._kin()
        await manager.kins_manager(UpdateAction(setup_id=setup_id, name="isaac", content={"tone": "new"}))
        env = _env(await manager.kins_manager(ListVersionsAction(setup_id=setup_id)))
        newer, older = env["output"]["versions"]

        await manager.kins_manager(SetVersionAction(setup_id=setup_id, setup_version_id=older["setup_version_id"]))
        await manager.kins_manager(SetVersionAction(setup_id=setup_id, setup_version_id=newer["setup_version_id"]))

        assert await self._content(manager, setup_id) == {"tone": "new"}
        assert _env(await manager.kins_manager(ListVersionsAction(setup_id=setup_id)))["output"]["total_count"] == 2


@pytest.mark.contract
class TestVersionActionsRespectTheTypeBoundary:
    """Version history is as type-scoped as the setup it belongs to."""

    def test_both_actions_are_on_every_manager(self) -> None:
        setup, registry = _stores()
        for manager, tool in (
            (ToolsManager(setup, registry), "tools_manager"),
            (ServicesManager(setup, registry), "services_manager"),
            (KinsManager(setup, registry), "kins_manager"),
        ):
            schema = json.dumps(manager.async_functions[tool].parameters)
            assert "list_versions" in schema
            assert "set_version" in schema


@pytest.mark.regression
class TestFlattenedCalls:
    """Models routinely flatten a nested union instead of nesting it; that must still dispatch.

    The tool schema declares one ``action`` property holding the union, but models send
    ``{"action": "search", "query": ""}`` at least as often as the nested form. Because the
    ``Function`` is registered with ``skip_entrypoint_processing``, agno splats those arguments
    straight onto the entrypoint — so anything it does not absorb dies as a ``TypeError`` inside
    agno, before validation can turn it into a correctable message.
    """

    async def test_the_flattened_form_dispatches(self) -> None:
        env = _env(await KinsManager(*_stores()).kins_manager(action="search", query="", limit=5))
        assert env["metadata"]["success"] is True
        assert env["metadata"]["tool"] == "search"

    async def test_the_flattened_form_matches_the_nested_one(self) -> None:
        flat = _env(await ToolsManager(*_stores()).tools_manager(action="search", query="duda"))
        nested = _env(await ToolsManager(*_stores()).tools_manager({"action": "search", "query": "duda"}))
        assert flat["output"] == nested["output"]

    async def test_a_bare_discriminator_needs_no_fields(self) -> None:
        env = _env(await KinsManager(*_stores()).kins_manager(action="search"))
        assert env["metadata"]["success"] is True

    async def test_the_inner_object_may_arrive_as_a_json_string(self) -> None:
        env = _env(await KinsManager(*_stores()).kins_manager('{"action": "search", "query": ""}'))
        assert env["metadata"]["success"] is True

    async def test_flattened_fields_reach_the_action(self) -> None:
        """Re-nesting must carry the values, not merely stop the TypeError."""
        seen: dict[str, Any] = {}

        class _Recording(DefaultRegistry):
            async def search_setups(self, **kwargs: Any) -> list:
                seen.update(kwargs)
                return []

        await ToolsManager(DefaultSetup(), _Recording("", "", "")).tools_manager(
            action="search", query="hello", limit=7, offset=3
        )
        assert seen["query"] == "hello"
        assert seen["offset"] == 3

    async def test_flattening_works_for_every_manager(self) -> None:
        setup, registry = _stores()
        for manager, call in (
            (ToolsManager(setup, registry), "tools_manager"),
            (ServicesManager(setup, registry), "services_manager"),
            (KinsManager(setup, registry), "kins_manager"),
        ):
            env = _env(await getattr(manager, call)(action="search", query=""))
            assert env["metadata"]["success"] is True, call

    async def test_flattening_works_for_the_new_version_actions(self) -> None:
        env = _env(await KinsManager(*_stores()).kins_manager(action="list_versions", setup_id="setups:isaac"))
        assert env["metadata"]["success"] is True
        assert env["output"]["total_count"] == 1

    async def test_an_invalid_flattened_field_still_fails_cleanly(self) -> None:
        """Absorbing the arguments must not turn a bad value into a silent success."""
        env = _env(await KinsManager(*_stores()).kins_manager(action="search", limit=999))
        assert env["metadata"]["success"] is False
        assert "limit" in env["error"]

    async def test_an_unknown_flattened_field_is_ignored_like_a_nested_one(self) -> None:
        """Extras are dropped, not refused — the action models keep pydantic's default policy.

        Worth pinning: re-nesting must not make the flattened path stricter than the nested one,
        or a call the model can already make today would start failing depending on how it framed
        the arguments.
        """
        setup, registry = _stores()
        flat = _env(await KinsManager(setup, registry).kins_manager(action="search", nonsense=1))
        nested = _env(await KinsManager(setup, registry).kins_manager({"action": "search", "nonsense": 1}))
        assert flat["metadata"]["success"] is True
        assert nested["metadata"]["success"] is True


@pytest.mark.security
class TestOrphanedSetups:
    """A setup whose backing module cannot be resolved must still be removable."""

    @staticmethod
    async def _orphan() -> tuple[DefaultSetup, DefaultRegistry, str]:
        """A setup whose ``module_id`` the registry has never heard of."""
        setup, registry = DefaultSetup(), DefaultRegistry("", "", "")
        created = await setup.create_setup({"name": "orphan", "content": {"a": 1}})
        return setup, registry, created.id

    async def test_delete_removes_an_orphan(self) -> None:
        """Otherwise the record is unremovable by anyone, forever."""
        setup, registry, setup_id = await self._orphan()
        env = _env(await ServicesManager(setup, registry).services_manager(DeleteAction(setup_id=setup_id)))
        assert env["metadata"]["success"] is True
        assert setup.setups[setup_id].status is RegistrySetupStatus.ARCHIVED

    async def test_reads_still_refuse_an_orphan(self) -> None:
        """Only delete is widened: an unknowable kind must not become a cross-type read."""
        setup, registry, setup_id = await self._orphan()
        manager = ServicesManager(setup, registry)
        for action in (GetAction(setup_id=setup_id), ListVersionsAction(setup_id=setup_id)):
            env = _env(await manager.services_manager(action))
            assert env["metadata"]["success"] is False

    async def test_a_registry_outage_does_not_authorise_a_delete(self) -> None:
        """The widening keys on NOT-FOUND, not on 'the registry call failed'.

        A transient outage must not destroy a healthy setup whose type simply could not be
        read at that moment — including one belonging to another manager.
        """
        setup, _registry, setup_id = await self._orphan()

        class _Unreachable(DefaultRegistry):
            async def discover_by_id(self, module_id: str) -> ModuleInfo:
                msg = "registry unreachable"
                raise RegistryServiceError(msg)

        env = _env(await ServicesManager(setup, _Unreachable("", "", "")).services_manager(DeleteAction(setup_id=setup_id)))
        assert env["metadata"]["success"] is False
        assert setup_id in setup.setups


@pytest.mark.contract
class TestAuthoredStructure:
    """The agent writes the key map; the SDK stores it verbatim and judges nothing."""

    async def test_create_stores_the_authored_summaries(self) -> None:
        setup, registry = _stores()
        svc = ServicesManager(setup, registry)
        authored = {"llm.provider": "which backend routes the call", "region": "where it runs"}

        env = _env(
            await svc.services_manager(
                CreateServiceAction(
                    name="N",
                    content={"llm": {"provider": "litellm"}, "region": "eu-west"},
                    structure=authored,
                )
            )
        )

        assert setup.setups[env["output"]["setup_id"]].current_setup_version.structure == authored

    async def test_structure_keys_are_resolved_in_one_pass(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """3000 entries took 9.6 s on the event loop when every key re-resolved the whole map (B5)."""
        calls: list[int] = []
        resolve = JsonStructure.resolve

        def counting(content: dict[str, Any], paths: list[str]) -> dict[str, Any]:
            calls.append(len(paths))
            return resolve(content, paths)

        monkeypatch.setattr(JsonStructure, "resolve", counting)
        CreateServiceAction(
            name="N", content={f"k{i}": {"v": i} for i in range(3000)}, structure={f"k{i}.v": "x" for i in range(3000)}
        )
        assert calls == [3000]

    async def test_a_map_entry_naming_nothing_is_refused(self) -> None:
        """An entry naming a key the content lacks would point search at nothing: create refuses it, as edits do."""
        with pytest.raises(ValidationError, match=r"structure keys are not in the configuration: \['llm.provider'\]"):
            CreateServiceAction(
                name="N",
                content={"region": "eu-west"},
                structure={"region": "where it runs", "llm.provider": "not in this document"},
            )

    async def test_update_refuses_a_map_entry_naming_nothing(self) -> None:
        with pytest.raises(ValidationError, match=r"structure keys are not in the configuration: \['ghost'\]"):
            UpdateServiceAction(setup_id="setups:1", name="N", content={"x": 1}, structure={"ghost": "nope"})

    async def test_a_dotted_list_index_in_the_map_is_stored_in_the_bracket_form(self) -> None:
        action = CreateServiceAction(name="N", content={"items": [{"title": "a"}]}, structure={"items.0.title": "t"})
        assert action.structure == {"items[0].title": "t"}

    async def test_update_replaces_the_map_with_the_one_supplied(self) -> None:
        setup, registry = _stores()
        svc = ServicesManager(setup, registry)
        created = _env(
            await svc.services_manager(CreateServiceAction(name="N", content={"a": "one"}, structure={"a": "the a knob"}))
        )

        setup_id = created["output"]["setup_id"]
        await svc.services_manager(
            UpdateServiceAction(
                setup_id=setup_id,
                name="N",
                content={"a": "two", "b": "new"},
                structure={"a": "the a knob", "b": "the b knob"},
            )
        )

        assert setup.setups[setup_id].current_setup_version.structure == {
            "a": "the a knob",
            "b": "the b knob",
        }

    def test_update_requires_a_structure(self) -> None:
        """Like create: an update rewrites the whole content, so it must describe it."""
        with pytest.raises(ValidationError, match="structure"):
            UpdateServiceAction(setup_id="setups:x", name="N", content={"a": "two"})  # type: ignore[call-arg]

    async def test_a_raw_update_without_a_structure_fails_cleanly(self) -> None:
        env = _env(
            await ServicesManager(*_stores()).services_manager({
                "action": "update",
                "setup_id": "setups:nikita",
                "name": "N",
                "content": {"a": "two"},
            })
        )

        assert env["metadata"]["success"] is False
        assert "structure" in env["error"]

    def test_create_requires_a_structure(self) -> None:
        with pytest.raises(ValidationError):
            CreateServiceAction(name="x", content={"a": 1})  # type: ignore[call-arg]

    def test_structure_is_a_services_only_field(self) -> None:
        """It describes a service's configuration; kins and tools never see it."""
        assert "structure" in UpdateServiceAction.model_fields
        assert "structure" not in UpdateAction.model_fields


@pytest.mark.contract
class TestScopedRead:
    """search shows the shape, load reads one key of it — the two-step read."""

    @staticmethod
    async def _service() -> tuple[ServicesManager, str]:
        """A services manager over one setup with a nested configuration and an authored map."""
        svc = ServicesManager(*_stores())
        created = _env(
            await svc.services_manager(
                CreateServiceAction(
                    name="N",
                    content={"llm": {"provider": "litellm", "model": "gpt-4o"}, "region": "eu-west"},
                    structure={"llm.model": "which model answers", "region": "where it runs"},
                )
            )
        )
        return svc, created["output"]["setup_id"]

    async def test_load_with_a_key_returns_only_that_key(self) -> None:
        """The read is narrowed at the setup service, so the response carries just the key."""
        svc, setup_id = await self._service()

        env = _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id, key="llm.model")))

        assert env["output"] == {"llm.model": "gpt-4o"}
        assert "litellm" not in json.dumps(env["output"])

    async def test_load_without_a_key_returns_the_whole_document(self) -> None:
        svc, setup_id = await self._service()

        env = _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id)))

        assert env["output"] == {"llm": {"provider": "litellm", "model": "gpt-4o"}, "region": "eu-west"}

    async def test_load_with_an_unknown_key_fails_with_not_found(self) -> None:
        """The backend answers NOT_FOUND for a key the configuration does not have.

        The declaration says so too: an agent told a bad key returns everything would guard
        against an over-read and never handle the failure it actually receives.
        """
        svc, setup_id = await self._service()

        envelope = json.loads(await svc.services_manager(LoadServiceAction(setup_id=setup_id, key="llm.nope")))

        assert envelope["metadata"]["success"] is False
        assert "no path llm.nope" in envelope["error"]
        assert "output" not in envelope

    @staticmethod
    async def _counted() -> tuple[ServicesManager, str, list[dict[str, Any]], AsyncMock]:
        """A service whose setup reads are recorded and whose registry lookups are counted."""
        setup, registry = _stores()
        svc = ServicesManager(setup, registry)
        created = _env(
            await svc.services_manager(
                CreateServiceAction(name="N", content={"a": {"b": 1}, "c": 2}, structure={"a.b": "b", "c": "c"})
            )
        )
        reads: list[dict[str, Any]] = []
        get_setup = setup.get_setup

        async def recorded(setup_dict: dict[str, Any]) -> SetupData:
            reads.append(setup_dict)
            return await get_setup(setup_dict)

        setup.get_setup = recorded  # type: ignore[method-assign]
        registry.discover_by_id = AsyncMock(wraps=registry.discover_by_id)  # type: ignore[method-assign]
        return svc, created["output"]["setup_id"], reads, registry.discover_by_id

    async def test_a_keyed_load_reads_only_its_part_once(self) -> None:
        """The kind check rides on the read the load needs: no whole-configuration download per page."""
        svc, setup_id, reads, _ = await self._counted()

        env = _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id, key="a.b")))

        assert env["output"] == {"a.b": 1}
        assert [read.get("structure_key") for read in reads] == ["a.b"]

    async def test_the_module_type_is_asked_once_per_process(self) -> None:
        svc, setup_id, _, discover = await self._counted()
        discover.reset_mock()

        for key in ("a.b", "c", "a.b"):
            await svc.services_manager(LoadServiceAction(setup_id=setup_id, key=key))

        assert discover.await_count == 1, "three pages, one registry lookup"

    async def test_a_cached_module_type_ages_out(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A removed module is not trusted for ever: the entry is read again after 10 minutes."""
        svc, setup_id, _, discover = await self._counted()
        await svc.services_manager(LoadServiceAction(setup_id=setup_id, key="c"))
        discover.reset_mock()
        later = time.monotonic() + 601
        monkeypatch.setattr(time, "monotonic", lambda: later)

        await svc.services_manager(LoadServiceAction(setup_id=setup_id, key="c"))

        assert discover.await_count == 1

    @pytest.mark.regression
    def test_the_declaration_matches_the_not_found(self) -> None:
        """Regression (QA D6): the load contract promised the whole document on a bad key."""
        schema = json.dumps(LoadServiceAction.model_json_schema())

        assert "not found" in schema
        assert "returns the whole document" not in schema

    @staticmethod
    async def _service_indexed(structure: dict[str, str]) -> tuple[ServicesManager, str]:
        """A services manager whose one setup carries ``structure``, indexed by the registry search too."""
        setup, registry = _stores()
        created = await setup.create_setup({
            "name": "N",
            "content": {"llm": {"model": "gpt-4o"}},
            "structure": structure,
        })

        class _WithMap(DefaultRegistry):
            async def search_setups(self, *args: Any, **kwargs: Any) -> list[SetupSummary]:
                return [
                    SetupSummary(
                        setup_id=created.id, name="N", module_type=RegistryModuleType.SERVICE, structure=structure
                    )
                ]

        indexed = _WithMap("", "", "")
        indexed._modules = registry._modules
        return ServicesManager(setup, indexed), created.id

    @pytest.mark.regression
    async def test_get_serves_the_structure_the_structure_action_serves(self) -> None:
        """Regression (QA D1): ``get`` showed ``{}`` over a 7-key map; the setup version now carries it."""
        svc, setup_id = await self._service_indexed({"llm.model": "which model answers"})

        got = _env(await svc.services_manager(GetServiceAction(setup_id=setup_id)))
        shape = _env(await svc.services_manager(StructureServiceAction(setup_id=setup_id)))

        assert got["output"]["current_setup_version"]["structure"] == {"llm.model": "which model answers"}
        assert got["output"]["current_setup_version"]["structure"] == shape["output"]

    @pytest.mark.regression
    async def test_get_keeps_the_key_when_no_map_is_indexed(self) -> None:
        """Regression (QA D1 replay): omitting the key moved D7's KeyError from search to get."""
        svc, setup_id = await self._service_indexed({})

        env = _env(await svc.services_manager(GetServiceAction(setup_id=setup_id)))

        assert env["output"]["current_setup_version"]["structure"] == {}

    @pytest.mark.regression
    async def test_set_version_serves_the_structure(self) -> None:
        """Regression (QA D1): the version a set_version activates serves its map too."""
        svc, setup_id = await self._service_indexed({"llm.model": "which model answers"})
        versions = _env(await svc.services_manager(ListVersionsAction(setup_id=setup_id)))["output"]["versions"]

        await svc.services_manager(
            SetServiceVersionAction(setup_id=setup_id, setup_version_id=versions[0]["setup_version_id"])
        )

        env = _env(await svc.services_manager(StructureServiceAction(setup_id=setup_id)))
        assert env["output"] == {"llm.model": "which model answers"}

    async def test_change_visibility_serves_the_structure(self) -> None:
        svc, setup_id = await self._service_indexed({"llm.model": "which model answers"})

        env = _env(await svc.services_manager(ChangeVisibilityAction(setup_id=setup_id, visibility="internal")))

        assert env["output"]["current_setup_version"]["structure"] == {"llm.model": "which model answers"}

    async def test_a_tools_get_carries_no_structure(self) -> None:
        """Tools have no map, so their reads never show the key — nor pay the search call."""
        setup, registry = _stores()
        registry.search_setups = AsyncMock()  # type: ignore[method-assign]

        env = _env(await ToolsManager(setup, registry).tools_manager(GetAction(setup_id="setups:duda")))

        assert "structure" not in env["output"]["current_setup_version"]
        registry.search_setups.assert_not_awaited()

    async def test_structure_returns_the_stored_map_and_no_content(self) -> None:
        setup, registry = _stores()
        created = await setup.create_setup({
            "name": "N",
            "content": {"llm": {"model": "gpt-4o"}},
            "structure": {"llm.model": "which model answers"},
        })

        class _WithMap(DefaultRegistry):
            async def search_setups(self, *args: Any, **kwargs: Any) -> list[SetupSummary]:
                return [
                    SetupSummary(
                        setup_id=created.id,
                        name="N",
                        module_type=RegistryModuleType.SERVICE,
                        structure=created.current_setup_version.structure,
                    )
                ]

        registry_with_map = _WithMap("", "", "")
        registry_with_map._modules = registry._modules
        raw = await ServicesManager(setup, registry_with_map).services_manager(StructureServiceAction(setup_id=created.id))

        assert _env(raw)["output"] == {"llm.model": "which model answers"}
        assert "gpt-4o" not in raw

    async def test_structure_reads_the_version_not_the_search_index(self) -> None:
        """The map comes from the current version, so a search summary that lags or carries none does not matter.

        DefaultRegistry mirrors no map, which is the legacy/backfill-pending case on the wire (DEV-949).
        """
        svc, setup_id = await self._service()

        assert _env(await svc.services_manager(StructureServiceAction(setup_id=setup_id)))["output"] == {
            "llm.model": "which model answers",
            "region": "where it runs",
        }

    async def test_structure_refuses_another_object_type(self) -> None:
        """The type gate applies to the shape read as much as to the content read."""
        raw = await ServicesManager(*_stores()).services_manager(StructureServiceAction(setup_id="setups:duda"))

        assert json.loads(raw)["metadata"]["success"] is False
        assert "not a service setup" in json.loads(raw)["error"]


@pytest.mark.edge_case
class TestStructurePaging:
    """``structure`` pages a large map, narrows it to a branch, and refuses it whole over the limit (DEV-949)."""

    @staticmethod
    async def _service(structure: dict[str, str] | None) -> tuple[ServicesManager, str]:
        setup, registry = _stores()
        created = await setup.create_setup({"name": "N", "content": {"a": 1}, "structure": structure})
        return ServicesManager(setup, registry), created.id

    @staticmethod
    async def _structure(manager: ServicesManager, setup_id: str, **fields: Any) -> dict[str, Any]:
        return _env(await manager.services_manager(StructureServiceAction(setup_id=setup_id, **fields)))

    @staticmethod
    def _big_map() -> dict[str, str]:
        return {f"items[{index}].name": "x" * 40 for index in reversed(range(100))}

    async def test_a_large_map_without_paging_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", "1000")
        manager, setup_id = await self._service(self._big_map())

        env = await self._structure(manager, setup_id)

        assert env["metadata"]["success"] is False
        assert "100 entries" in env["error"]
        assert "offset and limit" in env["error"]
        assert "search_structure" in env["error"]

    async def test_pages_entries_sorted_by_path(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", "1000")
        manager, setup_id = await self._service({"b": "second", "a": "first", "c": "third"})

        output = (await self._structure(manager, setup_id, offset=0, limit=2))["output"]

        assert output == {"entries": {"a": "first", "b": "second"}, "offset": 0, "total": 3, "next_offset": 2}
        assert list(output["entries"]) == ["a", "b"]

    async def test_a_page_stays_within_the_limit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", "1000")
        manager, setup_id = await self._service(self._big_map())

        output = (await self._structure(manager, setup_id, offset=0))["output"]

        assert 0 < len(output["entries"]) < 100
        assert len(json.dumps(output["entries"])) <= 1000
        assert output["total"] == 100
        assert output["next_offset"] == len(output["entries"])

    async def test_prefix_keeps_one_branch(self) -> None:
        manager, setup_id = await self._service({"a": "1", "a.b": "2", "a[0]": "3", "ab": "4", 'a["x.y"]': "5"})

        output = (await self._structure(manager, setup_id, prefix="a"))["output"]

        assert output == {"a": "1", "a.b": "2", "a[0]": "3", 'a["x.y"]': "5"}

    async def test_prefix_pages_its_branch(self) -> None:
        manager, setup_id = await self._service({"a.c": "1", "a.b": "2", "z": "3"})

        output = (await self._structure(manager, setup_id, prefix="a", offset=1))["output"]

        assert output == {"entries": {"a.c": "1"}, "offset": 1, "total": 2, "next_offset": None}

    async def test_prefix_matching_nothing_answers_an_empty_map(self) -> None:
        manager, setup_id = await self._service({"a": "1"})

        assert (await self._structure(manager, setup_id, prefix="zz"))["output"] == {}

    async def test_a_version_without_a_map_answers_an_empty_map(self) -> None:
        manager, setup_id = await self._service(None)

        assert (await self._structure(manager, setup_id))["output"] == {}
        assert (await self._structure(manager, setup_id, offset=0))["output"] == {
            "entries": {},
            "offset": 0,
            "total": 0,
            "next_offset": None,
        }

    async def test_a_small_map_is_unchanged(self) -> None:
        manager, setup_id = await self._service({"b": "2", "a": "1"})

        assert list((await self._structure(manager, setup_id))["output"].items()) == [("b", "2"), ("a", "1")]


@pytest.mark.unit
class TestSearchStructure:
    """``search_structure`` finds map entries by the words of their path or description, paged (DEV-949)."""

    _MAP: ClassVar[dict[str, str]] = {
        "catalog.products[0].sku": "P001 drill",
        "catalog.products[1].sku": "P002 hammer",
        "catalog.title": "Shop name",
        "pricing.currency": "Currency of every price, EUR",
    }

    @staticmethod
    async def _search(query: str, **fields: Any) -> dict[str, Any]:
        setup, registry = _stores()
        created = await setup.create_setup({"name": "N", "content": {"a": 1}, "structure": TestSearchStructure._MAP})
        manager = ServicesManager(setup, registry)
        return _env(
            await manager.services_manager(SearchStructureServiceAction(setup_id=created.id, query=query, **fields))
        )

    async def test_finds_an_entry_by_a_word_of_its_path(self) -> None:
        output = (await self._search("currency"))["output"]

        assert output == {
            "entries": {"pricing.currency": "Currency of every price, EUR"},
            "offset": 0,
            "total": 1,
            "next_offset": None,
        }

    async def test_finds_an_entry_by_a_word_of_its_description(self) -> None:
        assert (await self._search("hammer"))["output"]["entries"] == {"catalog.products[1].sku": "P002 hammer"}

    async def test_every_word_must_match(self) -> None:
        assert list((await self._search("catalog sku P001"))["output"]["entries"]) == ["catalog.products[0].sku"]

    async def test_is_case_insensitive(self) -> None:
        assert list((await self._search("SHOP"))["output"]["entries"]) == ["catalog.title"]

    async def test_results_are_paged_and_sorted_by_path(self) -> None:
        output = (await self._search("catalog", offset=1, limit=1))["output"]

        assert output == {
            "entries": {"catalog.products[1].sku": "P002 hammer"},
            "offset": 1,
            "total": 3,
            "next_offset": 2,
        }

    async def test_no_match_is_an_empty_page(self) -> None:
        assert (await self._search("nothing-like-this"))["output"] == {
            "entries": {},
            "offset": 0,
            "total": 0,
            "next_offset": None,
        }

    async def test_a_query_without_a_word_is_refused(self) -> None:
        """A blank query would match every entry; the model sends JSON, so it is refused as an invalid action."""
        raw = await ServicesManager(*_stores()).services_manager(
            action={"action": "search_structure", "setup_id": "setups:x", "query": "   "}  # type: ignore[arg-type]
        )

        assert json.loads(raw)["metadata"]["success"] is False
        assert "query" in json.loads(raw)["error"]

    async def test_refuses_a_tool_setup(self) -> None:
        raw = await ServicesManager(*_stores()).services_manager(
            SearchStructureServiceAction(setup_id="setups:duda", query="x")
        )

        assert json.loads(raw)["metadata"]["success"] is False
        assert "not a service setup" in json.loads(raw)["error"]


@pytest.mark.contract
class TestGetStructure:
    """``get`` returns a small map, refuses a large one, and drops it on ``structure=false`` (DEV-949)."""

    @staticmethod
    async def _get(stored: dict[str, str] | None, **fields: Any) -> dict[str, Any]:
        setup, registry = _stores()
        created = await setup.create_setup({"name": "N", "content": {"a": 1}, "structure": stored})
        manager = ServicesManager(setup, registry)
        return _env(await manager.services_manager(GetServiceAction(setup_id=created.id, **fields)))

    @staticmethod
    def _big_map() -> dict[str, str]:
        return {f"items[{index}].name": "x" * 40 for index in range(100)}

    async def test_a_small_map_is_returned_as_before(self) -> None:
        version = (await self._get({"a": "what a is"}))["output"]["current_setup_version"]

        assert version["structure"] == {"a": "what a is"}
        assert "structure_entries" not in version

    async def test_a_large_map_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", "1000")

        env = await self._get(self._big_map())

        assert env["metadata"]["success"] is False
        assert "100 entries" in env["error"]
        assert "structure=false" in env["error"]

    async def test_structure_false_drops_the_map_and_counts_it(self) -> None:
        version = (await self._get({"a": "what a is"}, structure=False))["output"]["current_setup_version"]

        assert "structure" not in version
        assert "content" not in version
        assert version["structure_entries"] == 1

    async def test_structure_false_on_a_large_map_succeeds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", "1000")

        env = await self._get(self._big_map(), structure=False)

        assert env["output"]["current_setup_version"]["structure_entries"] == 100
        assert "x" * 40 not in json.dumps(env)

    async def test_a_version_without_a_map_counts_zero(self) -> None:
        version = (await self._get(None, structure=False))["output"]["current_setup_version"]

        assert version["structure_entries"] == 0


@pytest.mark.edge_case
class TestSearchRowStructure:
    """A ``search`` row shows a small map, and a text in place of a map too large to show (DEV-949)."""

    @staticmethod
    async def _rows(structure: dict[str, str]) -> list[dict[str, Any]]:
        setup, registry = _stores()

        class _WithMap(DefaultRegistry):
            async def search_setups(self, *args: Any, **kwargs: Any) -> list[SetupSummary]:
                return [
                    SetupSummary(
                        setup_id="setups:big",
                        name="Big",
                        module_type=RegistryModuleType.SERVICE,
                        setup_version="1.0.0",
                        structure=structure,
                    )
                ]

        indexed = _WithMap("", "", "")
        indexed._modules = registry._modules
        env = _env(await ServicesManager(setup, indexed).services_manager(SearchAction(query="big")))
        return env["output"]["setups"]

    async def test_a_small_map_is_shown(self) -> None:
        assert (await self._rows({"a": "what a is"}))[0]["structure"] == {"a": "what a is"}

    async def test_a_large_map_is_replaced_by_a_text(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_STRUCTURE_MAX_CHARS", "1000")

        row = (await self._rows({f"items[{index}].name": "x" * 40 for index in range(100)}))[0]

        assert isinstance(row["structure"], str)
        assert "100 entries" in row["structure"]
        assert "structure action" in row["structure"]
        assert "x" * 40 not in json.dumps(row)


@pytest.mark.regression
class TestSearchRowsCarryTheStructure:
    """Discovery hands the shape over with the row, so choosing a scope costs no extra call."""

    @staticmethod
    def _registry_returning(structure: dict[str, str]) -> DefaultRegistry:
        """A registry whose single search hit carries ``structure``."""

        class _WithMap(DefaultRegistry):
            async def search_setups(self, *args: Any, **kwargs: Any) -> list[SetupSummary]:
                return [
                    SetupSummary(
                        setup_id="setups:nikita",
                        name="Nikita",
                        module_type=RegistryModuleType.SERVICE,
                        setup_version="1.0.0",
                        structure=structure,
                    )
                ]

        return _WithMap("", "", "")

    async def test_a_row_carries_the_stored_map(self) -> None:
        setup, _ = _stores()
        registry = self._registry_returning({"llm.model": "which model answers"})

        env = _env(await ServicesManager(setup, registry).services_manager(SearchAction(query="")))

        assert env["output"]["setups"][0]["structure"] == {"llm.model": "which model answers"}

    @pytest.mark.regression
    async def test_a_service_row_without_a_stored_map_renders_it_empty(self) -> None:
        """Regression (QA D7): every service row carries the key, so iterating rows cannot KeyError."""
        setup, _ = _stores()

        env = _env(await ServicesManager(setup, self._registry_returning({})).services_manager(SearchAction(query="")))

        assert env["output"]["setups"][0]["structure"] == {}

    @pytest.mark.regression
    async def test_a_row_never_carries_configuration_values(self) -> None:
        """Regression: a value-derived map on a search row would leak exactly what SetupSummary forbids.

        ``DefaultRegistry`` holds each setup's ``config``; deriving the map from it put
        secrets into search results. The map must come from what was authored, never from
        the values.
        """
        raw = await ToolsManager(*_stores()).tools_manager(SearchAction(query="duda"))

        assert "MUST-NOT-LEAK" not in raw
        assert "structure" not in json.loads(raw)["output"]["setups"][0]


@pytest.mark.validation
class TestStructureFieldValidation:
    """Schema-level contract of the fields the model fills in."""

    def test_create_rejects_a_non_string_summary(self) -> None:
        with pytest.raises(ValidationError):
            CreateServiceAction(name="n", content={"a": 1}, structure={"a": {"nested": "object"}})  # type: ignore[dict-item]

    def test_load_rejects_a_non_string_key(self) -> None:
        with pytest.raises(ValidationError):
            LoadServiceAction(setup_id="s", key=["llm.model"])  # type: ignore[arg-type]

    def test_structure_action_takes_a_setup_id_and_paging(self) -> None:
        assert set(StructureServiceAction.model_fields) - {"action"} == {"setup_id", "prefix", "offset", "limit"}


@pytest.mark.validation
class TestDocumentationCap:
    """The action schema carries the protocol's 300-character cap, so the agent sees it up front."""

    def test_create_rejects_documentation_over_the_cap(self) -> None:
        with pytest.raises(ValidationError, match="at most 300 characters"):
            CreateServiceAction(name="n", content={"a": 1}, structure={}, documentation="x" * 301)

    def test_update_rejects_documentation_over_the_cap(self) -> None:
        with pytest.raises(ValidationError, match="at most 300 characters"):
            UpdateAction(setup_id="s", name="n", content={"a": 1}, documentation="x" * 301)

    def test_documentation_at_the_cap_is_accepted(self) -> None:
        assert (
            len(CreateServiceAction(name="n", content={"a": 1}, structure={}, documentation="x" * 300).documentation)
            == 300
        )

    def test_the_cap_is_declared_in_the_schema(self) -> None:
        assert CreateServiceAction.model_json_schema()["properties"]["documentation"]["maxLength"] == 300

    async def test_a_raw_call_over_the_cap_fails_cleanly(self) -> None:
        raw = await ServicesManager(*_stores()).services_manager({
            "action": "create",
            "name": "n",
            "content": {"a": 1},
            "structure": {},
            "documentation": "x" * 301,
        })

        envelope = json.loads(raw)
        assert envelope["metadata"]["success"] is False
        assert "documentation" in envelope["error"]


@pytest.mark.edge_case
class TestScopedReadBoundaries:
    """Boundaries of the two-step read that the happy path does not reach."""

    @staticmethod
    async def _service(content: dict[str, Any], structure: dict[str, str]) -> tuple[ServicesManager, str]:
        """A services manager over one setup with the given content and authored map."""
        svc = ServicesManager(*_stores())
        created = _env(await svc.services_manager(CreateServiceAction(name="N", content=content, structure=structure)))
        return svc, created["output"]["setup_id"]

    async def test_a_key_naming_a_section_returns_the_whole_section(self) -> None:
        """Containers stay fetchable, so an author may scope at section level."""
        svc, setup_id = await self._service({"llm": {"model": "gpt-4o", "temp": 0.2}}, {"llm": "model routing"})

        env = _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id, key="llm")))

        assert env["output"] == {"llm": {"model": "gpt-4o", "temp": 0.2}}

    async def test_a_quoted_key_survives_the_round_trip(self) -> None:
        """The one real interop risk: a dotted key must not be split naively."""
        svc, setup_id = await self._service({"limits": {"max.tokens": 8000}}, {'limits["max.tokens"]': "ceiling"})

        env = _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id, key='limits["max.tokens"]')))

        assert env["output"] == {'limits["max.tokens"]': 8000}

    async def test_a_malformed_key_fails_instead_of_returning_everything(self) -> None:
        """An unparseable path is a caller bug, so it is refused rather than read.

        Distinct from a merely *unresolvable* key, which the wire answers with NOT_FOUND.
        Here the path cannot be decoded at all.
        """
        svc, setup_id = await self._service({"a": 1}, {"a": "the a knob"})

        envelope = json.loads(await svc.services_manager(LoadServiceAction(setup_id=setup_id, key='a["')))

        assert envelope["metadata"]["success"] is False
        assert "malformed path" in envelope["error"]
        # A fail envelope carries no output key at all — asserting on its contents would
        # pass no matter what the action did.
        assert "output" not in envelope

    async def test_a_key_resolving_to_null_is_not_confused_with_a_miss(self) -> None:
        """A stored null is a real value; only an absent path is an error."""
        svc, setup_id = await self._service({"proxy": None}, {"proxy": "upstream proxy, unset by default"})

        env = _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id, key="proxy")))

        assert env["metadata"]["success"] is True
        assert env["output"] == {"proxy": None}

    async def test_an_empty_map_is_stored_as_empty(self) -> None:
        """Nothing is derived on the agent's behalf: an empty map stays empty.

        Asserted on the store: the create response is a receipt, and a later ``get`` cannot show
        the map (GetSetupResponse has no structure field, and both strategies mirror that).
        """
        setup, registry = _stores()
        svc = ServicesManager(setup, registry)

        created = _env(await svc.services_manager(CreateServiceAction(name="N", content={"a": "one"}, structure={})))

        assert setup.setups[created["output"]["setup_id"]].current_setup_version.structure == {}


@pytest.mark.regression
class TestConfigurationIsNotRewritten:
    """A service's own data must survive the envelope untouched.

    ``_jsonable`` rewrites ``visibility`` from the proto spelling (``VISIBILITY_INTERNAL``)
    to the caller's (``internal``) so a round-trip matches. That is right for a setup, and
    wrong for a *configuration*: ``load`` and ``structure`` return the service's own JSON,
    where a key called ``visibility`` belongs to the service and means whatever it says.
    The rewrite is confined to the model branch for that reason; these pin it.
    """

    @staticmethod
    async def _service_with(content: dict[str, Any], structure: dict[str, str]) -> tuple[ServicesManager, str]:
        """A services manager over one setup carrying the given configuration."""
        svc = ServicesManager(*_stores())
        created = _env(await svc.services_manager(CreateServiceAction(name="N", content=content, structure=structure)))
        return svc, created["output"]["setup_id"]

    async def test_load_returns_a_visibility_key_verbatim(self) -> None:
        content = {"visibility": "VISIBILITY_PRIVATE", "region": "eu"}
        svc, setup_id = await self._service_with(content, {"visibility": "who may call the upstream"})

        env = _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id)))

        assert env["output"]["visibility"] == "VISIBILITY_PRIVATE"

    async def test_a_scoped_load_returns_a_visibility_key_verbatim(self) -> None:
        content = {"visibility": "VISIBILITY_INTERNAL"}
        svc, setup_id = await self._service_with(content, {"visibility": "who may call the upstream"})

        env = _env(await svc.services_manager(LoadServiceAction(setup_id=setup_id, key="visibility")))

        assert env["output"] == {"visibility": "VISIBILITY_INTERNAL"}

    async def test_a_setup_visibility_is_still_normalised(self) -> None:
        """The rewrite the configuration must escape is the one a setup still needs."""
        svc, setup_id = await self._service_with({"a": 1}, {"a": "knob"})
        await svc.services_manager(ChangeVisibilityAction(setup_id=setup_id, visibility="internal"))

        env = _env(await svc.services_manager(GetServiceAction(setup_id=setup_id)))

        assert env["output"]["visibility"] == "internal"


@pytest.mark.contract
class TestPatchAndAppend:
    """``patch`` changes one existing element, ``append`` adds one; both cut a new version."""

    _BASE_MAP: ClassVar[dict[str, str]] = {"llm.model": "which model answers", "tools": "what it may call"}

    @classmethod
    async def _service(cls) -> tuple[ServicesManager, str]:
        """A services manager over one service with a key map and documentation."""
        manager = ServicesManager(*_stores())
        created = _env(
            await manager.services_manager(
                CreateServiceAction(
                    name="Brand",
                    content={"llm": {"model": "small"}, "tools": ["search"]},
                    documentation="the house voice",
                    structure=cls._BASE_MAP,
                )
            )
        )
        return manager, created["output"]["setup_id"]

    @staticmethod
    async def _current(manager: ServicesManager, setup_id: str) -> dict[str, Any]:
        version = _env(await manager.services_manager(GetServiceAction(setup_id=setup_id)))["output"]
        version = version["current_setup_version"]
        version["content"] = _env(await manager.services_manager(LoadServiceAction(setup_id=setup_id)))["output"]
        return version

    @staticmethod
    async def _version_count(manager: ServicesManager, setup_id: str) -> int:
        return _env(await manager.services_manager(ListVersionsAction(setup_id=setup_id)))["output"]["total_count"]

    async def test_patch_changes_one_key_and_keeps_the_rest(self) -> None:
        manager, setup_id = await self._service()

        env = _env(
            await manager.services_manager(
                PatchServiceAction(
                    setup_id=setup_id, path="llm.model", value="large", structure={"llm.model": "which model answers"}
                )
            )
        )

        assert env["metadata"]["success"] is True
        assert (await self._current(manager, setup_id))["content"] == {"llm": {"model": "large"}, "tools": ["search"]}
        assert await self._version_count(manager, setup_id) == 2

    async def test_patch_refuses_an_absent_path_and_cuts_nothing(self) -> None:
        """Patch never creates, so a mistyped key cannot slip a stray entry into the service."""
        manager, setup_id = await self._service()

        env = _env(
            await manager.services_manager(PatchServiceAction(setup_id=setup_id, path="llm.modle", value="x", structure={}))
        )

        assert env["metadata"]["success"] is False
        assert "append" in env["error"]
        assert await self._version_count(manager, setup_id) == 1

    async def test_append_adds_a_new_key_and_its_entry(self) -> None:
        manager, setup_id = await self._service()

        await manager.services_manager(
            AppendServiceAction(
                setup_id=setup_id, path="llm.temperature", value=0.2, structure={"llm.temperature": "how creative"}
            )
        )

        current = await self._current(manager, setup_id)
        assert current["content"]["llm"] == {"model": "small", "temperature": 0.2}
        assert current["structure"] == {**self._BASE_MAP, "llm.temperature": "how creative"}

    async def test_append_pushes_onto_a_list_and_describes_the_new_item(self) -> None:
        manager, setup_id = await self._service()

        await manager.services_manager(
            AppendServiceAction(
                setup_id=setup_id, path="tools", value="fetch", structure={"tools[1]": "the page fetcher"}
            )
        )

        current = await self._current(manager, setup_id)
        assert current["content"]["tools"] == ["search", "fetch"]
        assert current["structure"] == {**self._BASE_MAP, "tools[1]": "the page fetcher"}

    async def test_append_refuses_an_existing_value_and_cuts_nothing(self) -> None:
        manager, setup_id = await self._service()

        env = _env(
            await manager.services_manager(AppendServiceAction(setup_id=setup_id, path="llm", value="x", structure={}))
        )

        assert env["metadata"]["success"] is False
        assert "patch" in env["error"]
        assert await self._version_count(manager, setup_id) == 1

    async def test_a_patched_section_is_described_again(self) -> None:
        """Replacing a section removes its keys, so their entries go and the call's own come in."""
        manager, setup_id = await self._service()

        await manager.services_manager(
            PatchServiceAction(
                setup_id=setup_id,
                path="llm",
                value={"name": "large", "temperature": 0.2},
                structure={"llm.name": "which model answers", "llm.temperature": "how creative"},
            )
        )

        assert (await self._current(manager, setup_id))["structure"] == {
            "tools": "what it may call",
            "llm.name": "which model answers",
            "llm.temperature": "how creative",
        }

    async def test_an_empty_map_leaves_the_edited_element_undescribed(self) -> None:
        """The call describes what it writes, as on create: an empty map means no entry for it."""
        manager, setup_id = await self._service()

        await manager.services_manager(PatchServiceAction(setup_id=setup_id, path="llm.model", value="large", structure={}))

        assert (await self._current(manager, setup_id))["structure"] == {"tools": "what it may call"}

    async def test_entries_outside_the_edited_element_are_kept(self) -> None:
        manager, setup_id = await self._service()

        await manager.services_manager(
            AppendServiceAction(setup_id=setup_id, path="region", value="eu", structure={"region": "where it runs"})
        )

        assert (await self._current(manager, setup_id))["structure"] == {**self._BASE_MAP, "region": "where it runs"}

    async def test_an_entry_guessing_the_wrong_list_index_is_refused_and_names_the_real_one(self) -> None:
        """A push lands at the end; an entry keyed elsewhere would describe another item."""
        manager, setup_id = await self._service()

        env = _env(
            await manager.services_manager(
                AppendServiceAction(
                    setup_id=setup_id, path="tools", value="fetch", structure={"tools[0]": "the page fetcher"}
                )
            )
        )

        assert env["metadata"]["success"] is False
        assert "tools[1]" in env["error"]
        assert await self._version_count(manager, setup_id) == 1

    async def test_an_entry_naming_a_missing_key_is_refused(self) -> None:
        manager, setup_id = await self._service()

        env = _env(
            await manager.services_manager(
                PatchServiceAction(
                    setup_id=setup_id, path="llm", value={"name": "large"}, structure={"llm.model": "stale"}
                )
            )
        )

        assert env["metadata"]["success"] is False
        assert "llm.model" in env["error"]
        assert await self._version_count(manager, setup_id) == 1

    @pytest.mark.parametrize("action_class", [PatchServiceAction, AppendServiceAction])
    def test_a_structure_is_required(self, action_class: type[PatchServiceAction]) -> None:
        """Like create: an action that can add or remove keys must say what it writes."""
        with pytest.raises(ValidationError, match="structure"):
            action_class(setup_id="setups:x", path="a", value=1)  # type: ignore[call-arg]

    @pytest.mark.parametrize("action", ["patch", "append"])
    async def test_a_raw_call_without_a_structure_fails_cleanly(self, action: str) -> None:
        manager, setup_id = await self._service()

        env = _env(
            await manager.services_manager({"action": action, "setup_id": setup_id, "path": "region", "value": "eu"})
        )

        assert env["metadata"]["success"] is False
        assert "structure" in env["error"]

    @pytest.mark.parametrize(
        "action",
        [
            PatchServiceAction(setup_id="", path="llm.model", value="large", structure={}),
            AppendServiceAction(setup_id="", path="region", value="eu", structure={}),
        ],
    )
    async def test_the_name_and_documentation_carry_over(self, action: PatchServiceAction) -> None:
        """Unlike update, the configuration and its documentation never have to be resent."""
        manager, setup_id = await self._service()

        await manager.services_manager(action.model_copy(update={"setup_id": setup_id}))

        env = _env(await manager.services_manager(GetServiceAction(setup_id=setup_id)))
        assert env["output"]["name"] == "Brand"
        assert env["output"]["current_setup_version"]["documentation"] == "the house voice"

    async def test_an_edit_can_start_from_an_older_version(self) -> None:
        manager, setup_id = await self._service()
        first = (await self._current(manager, setup_id))["id"]
        await manager.services_manager(
            UpdateServiceAction(
                setup_id=setup_id, name="Brand", content={"llm": {"model": "BROKEN"}}, structure={"llm": "broken"}
            )
        )

        await manager.services_manager(
            AppendServiceAction(
                setup_id=setup_id,
                setup_version_id=first,
                path="region",
                value="eu",
                structure={"region": "where it runs"},
            )
        )

        current = await self._current(manager, setup_id)
        assert current["content"] == {"llm": {"model": "small"}, "tools": ["search"], "region": "eu"}
        assert current["structure"] == {**self._BASE_MAP, "region": "where it runs"}
        assert await self._version_count(manager, setup_id) == 3

    async def test_a_version_of_another_setup_is_refused(self) -> None:
        manager, setup_id = await self._service()
        other = _env(
            await manager.services_manager(CreateServiceAction(name="Other", content={"llm": {"model": "x"}}, structure={}))
        )
        foreign = other["output"]["setup_version_id"]

        env = _env(
            await manager.services_manager(
                PatchServiceAction(setup_id=setup_id, setup_version_id=foreign, path="llm.model", value="x", structure={})
            )
        )

        assert env["metadata"]["success"] is False
        assert "is not a version of" in env["error"]
        assert await self._version_count(manager, setup_id) == 1

    async def test_an_edit_can_be_staged_without_activating(self) -> None:
        manager, setup_id = await self._service()

        await manager.services_manager(
            PatchServiceAction(setup_id=setup_id, path="llm.model", value="large", structure={}, set_as_current=False)
        )

        assert (await self._current(manager, setup_id))["content"]["llm"]["model"] == "small"
        assert await self._version_count(manager, setup_id) == 2

    async def test_a_tool_setup_is_refused(self) -> None:
        env = _env(
            await ServicesManager(*_stores()).services_manager(
                PatchServiceAction(setup_id="setups:duda", path="secret", value="x", structure={})
            )
        )

        assert env["metadata"]["success"] is False
        assert "kind mismatch" in env["error"]

    async def test_a_key_persistence_would_mangle_is_refused(self) -> None:
        manager, setup_id = await self._service()

        env = _env(
            await manager.services_manager(
                AppendServiceAction(setup_id=setup_id, path="mood\U0001f525", value=1, structure={})
            )
        )

        assert env["metadata"]["success"] is False
        assert await self._version_count(manager, setup_id) == 1

    async def test_a_raw_flattened_call_dispatches(self) -> None:
        """Exactly what the model sends: the action's fields as siblings of the discriminator."""
        manager, setup_id = await self._service()

        env = _env(
            await manager.services_manager(
                "patch", setup_id=setup_id, path="llm.model", value="large", structure={"llm.model": "the model"}
            )
        )

        assert env["metadata"]["success"] is True
        assert (await self._current(manager, setup_id))["content"]["llm"]["model"] == "large"

    async def test_a_null_value_is_written_not_dropped(self) -> None:
        manager, setup_id = await self._service()

        await manager.services_manager({
            "action": "patch",
            "setup_id": setup_id,
            "path": "llm.model",
            "value": None,
            "structure": {},
        })

        assert (await self._current(manager, setup_id))["content"]["llm"] == {"model": None}


@pytest.mark.security
class TestPatchAndAppendSurface:
    """``patch`` and ``append`` are cache-invalidating writes, and exist on services only."""

    async def test_both_actions_are_services_only(self) -> None:
        setup, registry = _stores()
        for action in ("patch", "append"):
            env = _env(
                await KinsManager(setup, registry).kins_manager({
                    "action": action,
                    "setup_id": "setups:isaac",
                    "path": "agent",
                    "value": "y",
                    "structure": {},
                })
            )
            assert env["metadata"]["success"] is False


@pytest.mark.contract
class TestRemoveAction:
    """``remove`` deletes one element and keeps the map describing what is left."""

    _BASE_MAP: ClassVar[dict[str, str]] = {
        "llm.model": "which model answers",
        "tools[1]": "the fetcher",
        "tools[2]": "the browser",
    }

    @classmethod
    async def _service(cls) -> tuple[ServicesManager, str]:
        manager = ServicesManager(*_stores())
        created = _env(
            await manager.services_manager(
                CreateServiceAction(
                    name="Brand",
                    content={"llm": {"model": "small"}, "tools": ["search", "fetch", "browse"]},
                    documentation="the house voice",
                    structure=cls._BASE_MAP,
                )
            )
        )
        return manager, created["output"]["setup_id"]

    @staticmethod
    async def _current(manager: ServicesManager, setup_id: str) -> dict[str, Any]:
        version = _env(await manager.services_manager(GetServiceAction(setup_id=setup_id)))["output"]
        version = version["current_setup_version"]
        version["content"] = _env(await manager.services_manager(LoadServiceAction(setup_id=setup_id)))["output"]
        return version

    @staticmethod
    async def _version_count(manager: ServicesManager, setup_id: str) -> int:
        return _env(await manager.services_manager(ListVersionsAction(setup_id=setup_id)))["output"]["total_count"]

    async def test_removes_a_key_and_its_entry(self) -> None:
        manager, setup_id = await self._service()

        env = _env(await manager.services_manager(RemoveServiceAction(setup_id=setup_id, path="llm.model")))

        assert env["metadata"]["success"] is True
        current = await self._current(manager, setup_id)
        assert current["content"] == {"llm": {}, "tools": ["search", "fetch", "browse"]}
        assert current["structure"] == {"tools[1]": "the fetcher", "tools[2]": "the browser"}
        assert await self._version_count(manager, setup_id) == 2

    async def test_removing_a_list_item_renumbers_the_later_entries(self) -> None:
        """The browser moved from tools[2] to tools[1]; its entry must follow it, not vanish or lie."""
        manager, setup_id = await self._service()

        await manager.services_manager(RemoveServiceAction(setup_id=setup_id, path="tools[1]"))

        current = await self._current(manager, setup_id)
        assert current["content"]["tools"] == ["search", "browse"]
        assert current["structure"] == {"llm.model": "which model answers", "tools[1]": "the browser"}

    async def test_an_absent_path_is_refused_and_cuts_nothing(self) -> None:
        manager, setup_id = await self._service()

        env = _env(await manager.services_manager(RemoveServiceAction(setup_id=setup_id, path="llm.modle")))

        assert env["metadata"]["success"] is False
        assert "not found" in env["error"]
        assert await self._version_count(manager, setup_id) == 1

    async def test_an_empty_path_fails_cleanly(self) -> None:
        manager, setup_id = await self._service()

        env = _env(await manager.services_manager({"action": "remove", "setup_id": setup_id, "path": ""}))

        assert env["metadata"]["success"] is False
        assert "path" in env["error"]

    async def test_the_name_and_documentation_carry_over(self) -> None:
        manager, setup_id = await self._service()

        await manager.services_manager(RemoveServiceAction(setup_id=setup_id, path="tools[0]"))

        env = _env(await manager.services_manager(GetServiceAction(setup_id=setup_id)))
        assert env["output"]["name"] == "Brand"
        assert env["output"]["current_setup_version"]["documentation"] == "the house voice"

    async def test_a_removal_can_start_from_an_older_version(self) -> None:
        manager, setup_id = await self._service()
        first = (await self._current(manager, setup_id))["id"]
        await manager.services_manager(
            UpdateServiceAction(setup_id=setup_id, name="Brand", content={"llm": {"model": "BROKEN"}}, structure={})
        )

        await manager.services_manager(RemoveServiceAction(setup_id=setup_id, setup_version_id=first, path="tools[0]"))

        current = await self._current(manager, setup_id)
        assert current["content"] == {"llm": {"model": "small"}, "tools": ["fetch", "browse"]}
        assert current["structure"] == {
            "llm.model": "which model answers",
            "tools[0]": "the fetcher",
            "tools[1]": "the browser",
        }

    async def test_a_removal_can_be_staged_without_activating(self) -> None:
        manager, setup_id = await self._service()

        await manager.services_manager(RemoveServiceAction(setup_id=setup_id, path="llm", set_as_current=False))

        assert "llm" in (await self._current(manager, setup_id))["content"]
        assert await self._version_count(manager, setup_id) == 2

    async def test_a_tool_setup_is_refused(self) -> None:
        env = _env(
            await ServicesManager(*_stores()).services_manager(RemoveServiceAction(setup_id="setups:duda", path="secret"))
        )

        assert env["metadata"]["success"] is False
        assert "kind mismatch" in env["error"]

    async def test_a_raw_flattened_call_dispatches(self) -> None:
        manager, setup_id = await self._service()

        env = _env(await manager.services_manager("remove", setup_id=setup_id, path="llm.model"))

        assert env["metadata"]["success"] is True
        assert (await self._current(manager, setup_id))["content"]["llm"] == {}

    def test_it_takes_no_value_and_no_map(self) -> None:
        """Nothing is written, so there is nothing to describe: the map is updated from the removal."""
        assert "value" not in RemoveServiceAction.model_fields
        assert "structure" not in RemoveServiceAction.model_fields

    async def test_it_is_services_only(self) -> None:
        env = _env(
            await KinsManager(*_stores()).kins_manager({
                "action": "remove",
                "setup_id": "setups:isaac",
                "path": "agent",
            })
        )

        assert env["metadata"]["success"] is False


@pytest.mark.regression
class TestDottedListIndex:
    """A list index joined with "." (``items.0.title``, as Gemini writes it) is used as ``items[0].title``.

    The backend resolves only the bracket form: a dotted entry stored by create named nothing, and patch,
    append and remove refused the dotted path as not found (campaign r1, D-DOTIDX).
    """

    _CONTENT: ClassVar[dict[str, Any]] = {"items": [{"title": "a"}, {"title": "b"}]}

    @classmethod
    async def _service(cls, structure: dict[str, str]) -> tuple[ServicesManager, str]:
        manager = ServicesManager(*_stores())
        created = await manager.services_manager(
            CreateServiceAction(name="Catalog", content=cls._CONTENT, structure=structure)
        )
        return manager, _env(created)["output"]["setup_id"]

    @staticmethod
    async def _read(manager: ServicesManager, setup_id: str) -> tuple[dict[str, Any], dict[str, str]]:
        content = _env(await manager.services_manager(LoadServiceAction(setup_id=setup_id)))["output"]
        structure = _env(await manager.services_manager(StructureServiceAction(setup_id=setup_id)))["output"]
        return content, structure

    @pytest.mark.regression
    async def test_create_stores_the_bracket_form(self) -> None:
        manager, setup_id = await self._service({"items": "the items", "items.0.title": "first title"})

        assert (await self._read(manager, setup_id))[1] == {"items": "the items", "items[0].title": "first title"}

    @pytest.mark.regression
    async def test_update_stores_the_bracket_form(self) -> None:
        manager, setup_id = await self._service({})

        await manager.services_manager(
            UpdateServiceAction(
                setup_id=setup_id, name="Catalog", content=self._CONTENT, structure={"items.1.title": "second"}
            )
        )

        assert (await self._read(manager, setup_id))[1] == {"items[1].title": "second"}

    @pytest.mark.regression
    async def test_patch_takes_a_dotted_index(self) -> None:
        manager, setup_id = await self._service({})

        env = _env(
            await manager.services_manager(
                PatchServiceAction(
                    setup_id=setup_id, path="items.1.title", value="B", structure={"items.1.title": "second title"}
                )
            )
        )

        content, structure = await self._read(manager, setup_id)
        assert env["output"]["path"] == "items[1].title"
        assert content["items"][1] == {"title": "B"}
        assert structure == {"items[1].title": "second title"}

    async def test_append_takes_a_dotted_index_in_its_structure(self) -> None:
        manager, setup_id = await self._service({})

        env = _env(
            await manager.services_manager(
                AppendServiceAction(
                    setup_id=setup_id, path="items", value={"title": "c"}, structure={"items.2": "third item"}
                )
            )
        )

        assert env["output"]["path"] == "items[2]"
        assert (await self._read(manager, setup_id))[1] == {"items[2]": "third item"}

    @pytest.mark.regression
    async def test_remove_takes_a_dotted_index(self) -> None:
        manager, setup_id = await self._service({})

        env = _env(await manager.services_manager(RemoveServiceAction(setup_id=setup_id, path="items.0")))

        assert env["output"]["path"] == "items[0]"
        assert (await self._read(manager, setup_id))[0]["items"] == [{"title": "b"}]

    async def test_update_structure_takes_a_dotted_index(self) -> None:
        manager, setup_id = await self._service({})

        await manager.services_manager(
            UpdateStructureServiceAction(setup_id=setup_id, entries={"items.0.title": "first title"})
        )

        assert (await self._read(manager, setup_id))[1] == {"items[0].title": "first title"}

    @pytest.mark.regression
    async def test_load_takes_a_dotted_index(self) -> None:
        manager, setup_id = await self._service({})

        env = _env(await manager.services_manager(LoadServiceAction(setup_id=setup_id, key="items.1.title")))

        assert list(env["output"].values()) == ["b"]

    @pytest.mark.regression
    async def test_a_generate_section_takes_a_dotted_index(self) -> None:
        manager, setup_id = await self._service({"items[0]": "the first item"})
        manager.bind_writer(_Writer({"first": ['{"title": "A"}']}))  # type: ignore[arg-type]

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[ServiceSection(path="items.0", instructions="write first", summary="the new first")],
                )
            )
        )

        content, structure = await self._read(manager, setup_id)
        assert env["output"]["sections"][0]["path"] == "items[0]"
        assert content["items"] == [{"title": "A"}, {"title": "b"}]
        assert structure == {"items[0]": "the new first"}


@pytest.mark.regression
class TestStructureOrder:
    """A paged map lists a list's items in index order: ``items[2]`` before ``items[10]`` (DEV-1154)."""

    @staticmethod
    async def _service() -> tuple[ServicesManager, str]:
        manager = ServicesManager(*_stores())
        created = await manager.services_manager(
            CreateServiceAction(
                name="Catalog",
                content={"items": [{"title": str(index)} for index in range(12)]},
                structure={f"items[{index}].title": f"title {index}" for index in range(12)},
            )
        )
        return manager, _env(created)["output"]["setup_id"]

    async def test_a_structure_page_sorts_indexes_as_numbers(self) -> None:
        manager, setup_id = await self._service()

        env = _env(await manager.services_manager(StructureServiceAction(setup_id=setup_id, offset=0)))

        assert list(env["output"]["entries"]) == [f"items[{index}].title" for index in range(12)]

    async def test_a_search_page_sorts_indexes_as_numbers(self) -> None:
        manager, setup_id = await self._service()

        env = _env(await manager.services_manager(SearchStructureServiceAction(setup_id=setup_id, query="title")))

        assert list(env["output"]["entries"]) == [f"items[{index}].title" for index in range(12)]


@pytest.mark.contract
class TestWriteReceipts:
    """A service write answers a short receipt, never the configuration (DEV-937).

    Echoing the whole service after every write made a long edit loop fill the model's context.
    """

    _BIG = "x" * 5000

    @staticmethod
    async def _service() -> tuple[ServicesManager, str]:
        manager = ServicesManager(*_stores())
        created = _env(
            await manager.services_manager(
                CreateServiceAction(name="Catalog", content={"products": ["first"]}, structure={})
            )
        )
        return manager, created["output"]["setup_id"]

    @staticmethod
    async def _current(manager: ServicesManager, setup_id: str) -> dict[str, Any]:
        version = _env(await manager.services_manager(GetServiceAction(setup_id=setup_id)))["output"]
        version = version["current_setup_version"]
        version["content"] = _env(await manager.services_manager(LoadServiceAction(setup_id=setup_id)))["output"]
        return version

    async def test_create_answers_a_receipt(self) -> None:
        manager = ServicesManager(*_stores())
        content = {"products": [self._BIG]}

        raw = await manager.services_manager(CreateServiceAction(name="Catalog", content=content, structure={}))

        output = _env(raw)["output"]
        current = await self._current(manager, output["setup_id"])
        assert output == {
            "setup_id": output["setup_id"],
            "setup_version_id": current["id"],
            "version": current["version"],
            "path": "",
            "content_chars": len(json.dumps(content, ensure_ascii=False)),
        }
        assert self._BIG not in raw

    @pytest.mark.parametrize(
        ("action", "path"),
        [
            (PatchServiceAction(setup_id="", path="products[0]", value=_BIG, structure={}), "products[0]"),
            (AppendServiceAction(setup_id="", path="products", value=_BIG, structure={}), "products[1]"),
            (AppendServiceAction(setup_id="", path="notes", value=_BIG, structure={}), "notes"),
        ],
    )
    async def test_an_edit_answers_the_path_it_wrote(self, action: PatchServiceAction, path: str) -> None:
        """An item pushed onto a list is named by the index it landed at, for the next edit to use."""
        manager, setup_id = await self._service()

        raw = await manager.services_manager(action.model_copy(update={"setup_id": setup_id}))

        output = _env(raw)["output"]
        current = await self._current(manager, setup_id)
        assert output == {
            "setup_id": setup_id,
            "setup_version_id": current["id"],
            "version": current["version"],
            "path": path,
            "content_chars": len(json.dumps(current["content"], ensure_ascii=False)),
        }
        assert self._BIG not in raw

    async def test_remove_answers_a_receipt(self) -> None:
        manager, setup_id = await self._service()

        output = _env(await manager.services_manager(RemoveServiceAction(setup_id=setup_id, path="products[0]")))["output"]

        assert output["path"] == "products[0]"
        assert output["content_chars"] == len(json.dumps({"products": []}))

    async def test_update_answers_a_receipt(self) -> None:
        manager, setup_id = await self._service()
        content = {"products": [self._BIG, self._BIG]}

        raw = await manager.services_manager(
            UpdateServiceAction(setup_id=setup_id, name="Catalog", content=content, structure={})
        )

        output = _env(raw)["output"]
        assert output["setup_version_id"] == (await self._current(manager, setup_id))["id"]
        assert output["content_chars"] == len(json.dumps(content, ensure_ascii=False))
        assert self._BIG not in raw

    @pytest.mark.regression
    async def test_set_version_answers_a_receipt(self) -> None:
        """set_version echoed the whole configuration of the version it activated (campaign r1, D-SETVERSION-FULL)."""
        manager, setup_id = await self._service()
        first = await self._current(manager, setup_id)
        await manager.services_manager(
            UpdateServiceAction(setup_id=setup_id, name="Catalog", content={"products": [self._BIG]}, structure={})
        )

        raw = await manager.services_manager({
            "action": "set_version",
            "setup_id": setup_id,
            "setup_version_id": first["id"],
        })

        assert _env(raw)["output"] == {
            "setup_id": setup_id,
            "setup_version_id": first["id"],
            "version": first["version"],
            "path": "",
            "content_chars": len(json.dumps(first["content"], ensure_ascii=False)),
        }
        assert (await self._current(manager, setup_id))["id"] == first["id"]

    @pytest.mark.regression
    @pytest.mark.parametrize(
        "action",
        [
            PatchServiceAction(setup_id="", path="products[0]", value="staged", structure={}, set_as_current=False),
            AppendServiceAction(setup_id="", path="products", value="staged", structure={}, set_as_current=False),
            RemoveServiceAction(setup_id="", path="products[0]", set_as_current=False),
            UpdateServiceAction(
                setup_id="", name="Catalog", content={"products": ["staged"]}, structure={}, set_as_current=False
            ),
        ],
    )
    async def test_a_staged_write_answers_the_version_it_cut(self, action: UpdateAction) -> None:
        """A staged write answered the still-active version, so set_version on its id activated nothing."""
        manager, setup_id = await self._service()
        live = await self._current(manager, setup_id)

        output = _env(await manager.services_manager(action.model_copy(update={"setup_id": setup_id})))["output"]

        assert output["setup_version_id"] != live["id"]
        assert (await self._current(manager, setup_id))["id"] == live["id"]
        await manager.services_manager({
            "action": "set_version",
            "setup_id": setup_id,
            "setup_version_id": output["setup_version_id"],
        })
        staged = await self._current(manager, setup_id)
        assert (staged["id"], staged["version"]) == (output["setup_version_id"], output["version"])
        assert output["content_chars"] == len(json.dumps(staged["content"], ensure_ascii=False))

    async def test_a_kin_set_version_still_answers_the_setup(self) -> None:
        """Only service writes answer receipts; the kins and tools managers keep their answers (DEV-937)."""
        manager = KinsManager(*_stores())

        env = _env(
            await manager.kins_manager(SetVersionAction(setup_id="setups:isaac", setup_version_id="setups:isaac:v"))
        )

        assert env["output"]["current_setup_version"]["content"] == {"agent": "x"}

    async def test_a_tool_update_still_answers_the_setup(self) -> None:
        """Receipts are a services change: tools and kins keep their full answer."""
        output = _env(
            await KinsManager(*_stores()).kins_manager(
                UpdateAction(setup_id="setups:isaac", name="Isaac", content={"agent": "y"})
            )
        )["output"]

        assert output["current_setup_version"]["content"] == {"agent": "y"}


@pytest.mark.concurrency
class TestServiceWriteLock:
    """Parallel writes on one service run one after the other, each from the other's result (DEV-938).

    The store yields between the read and the write, as the gRPC setup service does, so without the lock
    every parallel edit starts from the same base and only the last one survives.
    """

    @staticmethod
    async def _yielding_service(content: dict[str, Any]) -> tuple[ServicesManager, DefaultSetup, str]:
        setup, registry = _stores()
        manager = ServicesManager(setup, registry)
        created = _env(await manager.services_manager(CreateServiceAction(name="Catalog", content=content, structure={})))
        write = setup.write_revision

        async def slow_write(data: dict[str, Any]) -> SetupWrite:
            await asyncio.sleep(0)
            return await write(data)

        setup.write_revision = slow_write  # type: ignore[method-assign]
        return manager, setup, created["output"]["setup_id"]

    async def test_parallel_appends_on_one_service_all_land(self) -> None:
        manager, setup, setup_id = await self._yielding_service({"products": []})

        envelopes = await asyncio.gather(
            *(
                manager.services_manager(
                    AppendServiceAction(setup_id=setup_id, path="products", value={"id": index}, structure={})
                )
                for index in range(5)
            )
        )

        assert all(_env(raw)["output"]["path"].startswith("products[") for raw in envelopes)
        products = setup.setups[setup_id].current_setup_version.content["products"]
        assert sorted(item["id"] for item in products) == [0, 1, 2, 3, 4]

    async def test_parallel_patch_and_remove_keep_both(self) -> None:
        manager, setup, setup_id = await self._yielding_service({"a": 1, "b": 2})

        await asyncio.gather(
            manager.services_manager(PatchServiceAction(setup_id=setup_id, path="a", value=10, structure={})),
            manager.services_manager(RemoveServiceAction(setup_id=setup_id, path="b")),
        )

        assert setup.setups[setup_id].current_setup_version.content == {"a": 10}

    async def test_a_waiting_write_logs_the_validate_marker(self, caplog: pytest.LogCaptureFixture) -> None:
        manager, _, setup_id = await self._yielding_service({"products": []})

        with caplog.at_level("INFO"):
            await asyncio.gather(
                *(
                    manager.services_manager(
                        AppendServiceAction(setup_id=setup_id, path="products", value=index, structure={})
                    )
                    for index in range(2)
                )
            )

        assert "[VALIDATE SERVICE-WRITE-LOCK]" in caplog.text


@pytest.mark.concurrency
class TestSetVersionLock:
    """``set_version`` takes the service's lock, so it never lands between a write's read and its save."""

    @pytest.mark.regression
    async def test_a_concurrent_patch_and_set_version_serialize(self) -> None:
        manager, setup, setup_id = await TestServiceWriteLock._yielding_service({"a": 1})
        version_id = setup.setups[setup_id].current_setup_version.id
        steps: list[str] = []
        write, activate = setup.write_revision, setup.set_current_setup_version

        async def traced_write(data: dict[str, Any]) -> SetupWrite:
            steps.append("write-start")
            saved = await write(data)
            steps.append("write-end")
            return saved

        async def traced_activate(data: dict[str, Any]) -> SetupData:
            steps.append("activate")
            return await activate(data)

        setup.write_revision = traced_write  # type: ignore[method-assign]
        setup.set_current_setup_version = traced_activate  # type: ignore[method-assign]

        await asyncio.gather(
            manager.services_manager(PatchServiceAction(setup_id=setup_id, path="a", value=2, structure={})),
            manager.services_manager(SetServiceVersionAction(setup_id=setup_id, setup_version_id=version_id)),
        )

        assert steps in (["write-start", "write-end", "activate"], ["activate", "write-start", "write-end"])


@pytest.mark.validation
class TestRefusalWording:
    """A validator's refusal reaches the model as ``refused: <reason>``, without pydantic's framing."""

    async def test_a_model_validator_refusal_is_clean(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level("INFO"):
            env = _env(
                await ServicesManager(*_stores()).services_manager(
                    {"action": "create", "name": "Catalog", "content": {"a": 1}, "structure": {"nope": "x"}}  # type: ignore[arg-type]
                )
            )

        assert env["metadata"]["success"] is False
        assert env["error"].startswith("refused: 1 structure keys are not in the configuration")
        assert "Value error" not in env["error"]
        assert "[VALIDATE REFUSAL-CLEAN-REASON]" in caplog.text

    async def test_a_field_refusal_keeps_the_field_name(self) -> None:
        env = _env(
            await KinsManager(*_stores()).kins_manager({
                "action": "update",
                "setup_id": "setups:isaac",
                "name": "Bad\x00name",
                "content": {"x": 1},
            })
        )

        assert env["error"].startswith("refused: name: ")

    async def test_a_schema_error_stays_an_invalid_action(self) -> None:
        env = _env(await KinsManager(*_stores()).kins_manager({"action": "update", "setup_id": "setups:isaac"}))

        assert env["error"].startswith("invalid action: update.")


@pytest.mark.contract
class TestBatchAndTextAppend:
    """``append`` pushes several list items in one call, and adds text at the end of a text (DEV-938)."""

    @staticmethod
    async def _service(content: dict[str, Any], structure: dict[str, str]) -> tuple[ServicesManager, DefaultSetup, str]:
        setup, registry = _stores()
        manager = ServicesManager(setup, registry)
        created = _env(
            await manager.services_manager(CreateServiceAction(name="Catalog", content=content, structure=structure))
        )
        return manager, setup, created["output"]["setup_id"]

    async def test_items_push_every_item(self) -> None:
        manager, setup, setup_id = await self._service({"products": [0, 1, 2]}, {})

        env = _env(
            await manager.services_manager(
                AppendServiceAction(setup_id=setup_id, path="products", items=list(range(3, 23)), structure={})
            )
        )

        assert setup.setups[setup_id].current_setup_version.content["products"] == list(range(23))
        assert env["output"]["path"] == "products[22]"

    async def test_items_create_a_missing_list(self) -> None:
        manager, setup, setup_id = await self._service({"title": "x"}, {})

        env = _env(
            await manager.services_manager(
                AppendServiceAction(
                    setup_id=setup_id, path="catalog.products", items=[{"id": 1}, {"id": 2}, {"id": 3}], structure={}
                )
            )
        )

        assert setup.setups[setup_id].current_setup_version.content == {
            "title": "x",
            "catalog": {"products": [{"id": 1}, {"id": 2}, {"id": 3}]},
        }
        assert env["output"]["path"] == "catalog.products[2]", "the receipt names the last item pushed"

    async def test_items_map_entry_names_the_list_and_keeps_the_others(self) -> None:
        manager, setup, setup_id = await self._service({"products": [{"id": 0}]}, {"products[0]": "the first one"})

        await manager.services_manager(
            AppendServiceAction(
                setup_id=setup_id,
                path="products",
                items=[{"id": 1}],
                structure={"products": "catalog, each product {id}", "products[1].id": "its id"},
            )
        )

        assert setup.setups[setup_id].current_setup_version.structure == {
            "products[0]": "the first one",
            "products": "catalog, each product {id}",
            "products[1].id": "its id",
        }

    async def test_items_structure_outside_the_list_is_refused(self) -> None:
        manager, setup, setup_id = await self._service({"products": [], "other": 1}, {})

        env = _env(
            await manager.services_manager(
                AppendServiceAction(setup_id=setup_id, path="products", items=[1], structure={"other": "elsewhere"})
            )
        )

        assert env["metadata"]["success"] is False
        assert setup.setups[setup_id].current_setup_version.content["products"] == []

    async def test_items_on_a_non_list_is_refused(self) -> None:
        manager, _, setup_id = await self._service({"title": "x"}, {})

        env = _env(
            await manager.services_manager(AppendServiceAction(setup_id=setup_id, path="title", items=[1], structure={}))
        )

        assert env["metadata"]["success"] is False
        assert "patch" in env["error"]

    @pytest.mark.parametrize(
        "fields",
        [{"value": 1, "items": [1]}, {"value": None, "items": [1]}, {}, {"items": None}, {"items": []}],
        ids=["both", "a null value and items", "neither", "null items", "no items"],
    )
    async def test_value_xor_items(self, fields: dict[str, Any]) -> None:
        manager, setup, setup_id = await self._service({"products": []}, {})

        env = _env(
            await manager.services_manager({
                "action": "append",
                "setup_id": setup_id,
                "path": "products",
                "structure": {},
                **fields,
            })
        )

        assert env["metadata"]["success"] is False
        assert "items" in env["error"]
        assert setup.setups[setup_id].current_setup_version.content == {"products": []}

    async def test_a_null_value_is_still_one_value(self) -> None:
        manager, setup, setup_id = await self._service({"products": []}, {})

        await manager.services_manager({
            "action": "append",
            "setup_id": setup_id,
            "path": "products",
            "value": None,
            "structure": {},
        })

        assert setup.setups[setup_id].current_setup_version.content == {"products": [None]}

    async def test_text_value_on_a_text_is_concatenated(self) -> None:
        manager, setup, setup_id = await self._service({"notes": "abc"}, {"notes": "free notes"})

        env = _env(
            await manager.services_manager(AppendServiceAction(setup_id=setup_id, path="notes", value="def", structure={}))
        )

        version = setup.setups[setup_id].current_setup_version
        assert version.content == {"notes": "abcdef"}
        assert version.structure == {"notes": "free notes"}
        assert env["output"]["path"] == "notes"

    async def test_non_text_value_on_a_text_is_refused(self) -> None:
        manager, _, setup_id = await self._service({"notes": "abc"}, {})

        env = _env(
            await manager.services_manager(AppendServiceAction(setup_id=setup_id, path="notes", value=1, structure={}))
        )

        assert env["metadata"]["success"] is False
        assert "patch" in env["error"]


@pytest.mark.edge_case
class TestPagedLoad:
    """``load`` reads a large list, text or object page by page, and refuses a huge part unpaged (DEV-938, DEV-949)."""

    @staticmethod
    async def _service(content: dict[str, Any]) -> tuple[ServicesManager, str]:
        manager = ServicesManager(*_stores())
        created = _env(await manager.services_manager(CreateServiceAction(name="Big", content=content, structure={})))
        return manager, created["output"]["setup_id"]

    @staticmethod
    async def _load(manager: ServicesManager, setup_id: str, **fields: Any) -> dict[str, Any]:
        return _env(await manager.services_manager(LoadServiceAction(setup_id=setup_id, **fields)))

    async def test_a_list_page(self) -> None:
        manager, setup_id = await self._service({"products": list(range(50))})

        env = await self._load(manager, setup_id, key="products", offset=10, limit=5)

        assert env["output"] == {"page": [10, 11, 12, 13, 14], "offset": 10, "total": 50, "next_offset": 15}

    async def test_the_last_page_has_no_next(self) -> None:
        manager, setup_id = await self._service({"products": list(range(50))})

        env = await self._load(manager, setup_id, key="products", offset=48, limit=5)

        assert env["output"] == {"page": [48, 49], "offset": 48, "total": 50, "next_offset": None}

    async def test_an_offset_past_the_end_is_an_empty_page(self) -> None:
        manager, setup_id = await self._service({"products": list(range(3))})

        env = await self._load(manager, setup_id, key="products", offset=10, limit=5)

        assert env["output"] == {"page": [], "offset": 10, "total": 3, "next_offset": None}

    async def test_a_text_page(self) -> None:
        text = "".join(str(index % 10) for index in range(100))
        manager, setup_id = await self._service({"notes": text})

        output = (await self._load(manager, setup_id, key="notes", offset=90, limit=20))["output"]

        # The page opens on the last characters before the offset asked (a fifth of this tiny page).
        assert (output["page"], output["offset"], output["total"], output["next_offset"]) == (text[85:], 85, 100, None)
        assert output["part"].startswith("characters 85-100 of 100; its first 5 characters repeat")

    async def test_a_scalar_cannot_be_paged(self) -> None:
        manager, setup_id = await self._service({"title": 3})

        env = await self._load(manager, setup_id, key="title", offset=0, limit=5)

        assert env["metadata"]["success"] is False
        assert "a list, a text or an object" in env["error"]

    async def test_an_object_pages_by_its_keys(self) -> None:
        manager, setup_id = await self._service({"catalog": {"b": 1, "a": 2, "c": 3}})

        env = await self._load(manager, setup_id, key="catalog", offset=1, limit=1)

        assert env["output"] == {"page": {"b": 1}, "offset": 1, "total": 3, "next_offset": 2}

    async def test_the_whole_configuration_pages_by_its_keys(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        manager, setup_id = await self._service({f"sku{index:04d}": "w" * 50 for index in range(200)})

        output = (await self._load(manager, setup_id, offset=0))["output"]

        assert 0 < len(output["page"]) < 200
        assert len(json.dumps(output["page"])) <= 1000
        assert next(iter(output["page"])) == "sku0000"
        assert output["total"] == 200
        assert output["next_offset"] == len(output["page"])

    async def test_a_large_list_without_paging_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        manager, setup_id = await self._service({"products": ["x" * 98] * 30})

        env = await self._load(manager, setup_id, key="products")

        assert env["metadata"]["success"] is False
        assert "products is a list of 30 items" in env["error"]
        assert "offset and limit" in env["error"]
        assert "x" * 98 not in json.dumps(env)

    async def test_a_large_text_without_paging_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        manager, setup_id = await self._service({"notes": "y" * 5000})

        env = await self._load(manager, setup_id, key="notes")

        assert env["metadata"]["success"] is False
        assert "notes is a text of 5000 characters" in env["error"]

    async def test_a_large_configuration_without_paging_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        manager, setup_id = await self._service({"products": ["z" * 100] * 20, "title": "Shop", "meta": {"a": 1}})

        env = await self._load(manager, setup_id)

        assert env["metadata"]["success"] is False
        assert "The configuration is an object of 3 keys" in env["error"]
        assert "narrower key" in env["error"]

    async def test_a_large_nested_object_without_paging_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        manager, setup_id = await self._service({"shop": {"products": ["z" * 100] * 20, "title": "Shop"}})

        env = await self._load(manager, setup_id, key="shop")

        assert env["metadata"]["success"] is False
        assert "shop is an object of 2 keys" in env["error"]

    async def test_a_page_of_one_oversized_value_names_its_key(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Paging an object never hands back one value larger than a page: it names the key to load (review #1)."""
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        manager, setup_id = await self._service({"catalog": {"products": ["x" * 98] * 30}, "meta": 1})

        env = await self._load(manager, setup_id, offset=0)

        assert env["metadata"]["success"] is False
        assert "load key catalog" in env["error"]
        assert "offset 1" in env["error"]
        assert "x" * 98 not in json.dumps(env)

    async def test_a_page_of_one_oversized_item_names_its_index(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        manager, setup_id = await self._service({"products": [{"a": "x" * 2000}, 1]})

        env = await self._load(manager, setup_id, key="products", offset=0)

        assert env["metadata"]["success"] is False
        assert "load key products[0]" in env["error"]

    async def test_a_nested_list_is_paged(self) -> None:
        """The setup service answers a keyed read as ``{key: part}``, whatever the key's depth."""
        manager, setup_id = await self._service({"catalog": {"products": list(range(50))}})

        env = await self._load(manager, setup_id, key="catalog.products", offset=10, limit=5)

        assert env["output"] == {"page": [10, 11, 12, 13, 14], "offset": 10, "total": 50, "next_offset": 15}

    async def test_a_bracket_quoted_text_is_paged(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_TEXT_OVERLAP_CHARS", "0")
        manager, setup_id = await self._service({"limits": {"max.tokens": "abcdef"}})

        output = (await self._load(manager, setup_id, key='limits["max.tokens"]', offset=2))["output"]

        assert (output["page"], output["offset"], output["total"], output["next_offset"]) == ("cdef", 2, 6, None)

    async def test_a_limit_never_exceeds_one_page(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        manager, setup_id = await self._service({"products": ["x" * 98] * 30, "notes": "y" * 5000})

        listed = (await self._load(manager, setup_id, key="products", offset=0, limit=30))["output"]
        text = (await self._load(manager, setup_id, key="notes", offset=0, limit=5000))["output"]

        assert len(json.dumps(listed["page"])) <= 1000
        assert listed["next_offset"] == len(listed["page"])
        assert 0 < len(json.dumps(text["page"])) <= 1000

    async def test_a_small_load_is_unchanged(self) -> None:
        manager, setup_id = await self._service({"products": [1, 2], "title": "Shop"})

        assert (await self._load(manager, setup_id))["output"] == {"products": [1, 2], "title": "Shop"}
        assert (await self._load(manager, setup_id, key="products"))["output"] == {"products": [1, 2]}

    async def test_service_get_has_no_content(self) -> None:
        manager, setup_id = await self._service({"products": ["secret-item"] * 3})

        raw = await manager.services_manager(GetServiceAction(setup_id=setup_id))

        version = _env(raw)["output"]["current_setup_version"]
        assert "content" not in version
        assert version["content_chars"] == len(json.dumps({"products": ["secret-item"] * 3}))
        assert "secret-item" not in raw

    async def test_tool_and_kin_get_keep_the_content(self) -> None:
        setup, registry = _stores()

        tool = _env(await ToolsManager(setup, registry).tools_manager(GetAction(setup_id="setups:duda")))
        kin = _env(await KinsManager(setup, registry).kins_manager(GetAction(setup_id="setups:isaac")))

        assert tool["output"]["current_setup_version"]["content"] == {"secret": "MUST-NOT-LEAK"}
        assert kin["output"]["current_setup_version"]["content"] == {"agent": "x"}


@pytest.mark.edge_case
class TestTextPages:
    """A long text is paged at natural boundaries; each page opens on the end of the previous one (DEV-949)."""

    _TEXT: ClassVar[str] = "".join(f"Sentence number {index} talks about the catalog. " for index in range(400))

    @staticmethod
    async def _read(monkeypatch: pytest.MonkeyPatch, text: str, offset: int, overlap: str = "100") -> dict[str, Any]:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_TEXT_OVERLAP_CHARS", overlap)
        setup, registry = _stores()
        created = await setup.create_setup({"name": "N", "content": {"notes": text}, "structure": {}})
        manager = ServicesManager(setup, registry)
        env = await manager.services_manager(LoadServiceAction(setup_id=created.id, key="notes", offset=offset))
        return _env(env)["output"]

    async def _page(self, monkeypatch: pytest.MonkeyPatch, offset: int, overlap: str = "100") -> dict[str, Any]:
        return await self._read(monkeypatch, self._TEXT, offset, overlap)

    async def test_a_page_ends_on_a_sentence(self, monkeypatch: pytest.MonkeyPatch) -> None:
        page = (await self._page(monkeypatch, 0))["page"]

        assert page.rstrip().endswith("catalog.")
        assert len(json.dumps(page)) <= 1000

    async def test_the_next_page_opens_on_the_end_of_this_one(self, monkeypatch: pytest.MonkeyPatch) -> None:
        first = await self._page(monkeypatch, 0)
        second = await self._page(monkeypatch, first["next_offset"])
        repeated = first["next_offset"] - second["offset"]

        assert first["next_offset"] == len(first["page"])
        assert 0 < repeated <= 100
        assert first["page"].endswith(second["page"][:repeated])
        assert f"its first {repeated} characters repeat the end of the previous page" in second["part"]
        assert len(json.dumps(second["page"])) <= 1000

    async def test_part_says_which_characters_and_what_follows(self, monkeypatch: pytest.MonkeyPatch) -> None:
        output = await self._page(monkeypatch, 0)

        assert output["part"].startswith(f"characters 0-{len(output['page'])} of {len(self._TEXT)}")
        assert f"next page starts at {output['next_offset']}" in output["part"]

    async def test_following_next_offset_reads_the_whole_text(self, monkeypatch: pytest.MonkeyPatch) -> None:
        read, offset = "", 0
        while offset is not None:
            output = await self._page(monkeypatch, offset)
            read = read[: output["offset"]] + output["page"]
            offset = output["next_offset"]

        assert read == self._TEXT
        assert "last page" in output["part"]

    async def test_without_overlap_a_page_starts_where_asked(self, monkeypatch: pytest.MonkeyPatch) -> None:
        first = await self._page(monkeypatch, 0, overlap="0")
        second = await self._page(monkeypatch, first["next_offset"], overlap="0")

        assert second["offset"] == first["next_offset"]

    async def test_an_offset_past_the_end_is_an_empty_last_page(self, monkeypatch: pytest.MonkeyPatch) -> None:
        output = await self._page(monkeypatch, len(self._TEXT) + 5)

        assert (output["page"], output["next_offset"]) == ("", None)

    @pytest.mark.regression
    @pytest.mark.parametrize(
        "text",
        [
            "".join(f"Phrase {index} : le câblage du boîtier est vérifié. " for index in range(300)),
            "".join(f"第{index}章。机器人检查了电缆。🙂👨‍👩‍👧 " for index in range(300)),
            '"' * 3000,
            "\x01" * 3000,
            "x" * 5000,
            "\\n" * 2000,
            "\n\n".join(['Line with "quotes" and \\backslashes\\ in it.'] * 200),
        ],
        ids=["accents", "cjk-emoji", "quotes", "control", "no-boundary", "backslash-n", "mixed"],
    )
    @pytest.mark.parametrize(
        ("page_chars", "limit", "overlap"), [(1000, None, "100"), (1000, 100, "500"), (300, 40, "0")]
    )
    async def test_every_page_fits_and_the_text_rebuilds(
        self, monkeypatch: pytest.MonkeyPatch, text: str, page_chars: int, limit: int | None, overlap: str
    ) -> None:
        """A page reached 95 012 JSON characters for a 20 000 budget, and an escaped overlap moved backward (B5, B6)."""
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", str(page_chars))
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_TEXT_OVERLAP_CHARS", overlap)
        setup, registry = _stores()
        created = await setup.create_setup({"name": "N", "content": {"notes": text}, "structure": {}})
        manager = ServicesManager(setup, registry)
        capacity = min(page_chars, (limit or page_chars) + 2)
        read, offset, previous_start, pages = "", 0, -1, 0
        while offset is not None:
            output = _env(
                await manager.services_manager(
                    LoadServiceAction(setup_id=created.id, key="notes", offset=offset, limit=limit or 1_000_000)
                )
            )["output"]
            page = output["page"]
            assert len(page) == 1 or len(json.dumps(page, ensure_ascii=False)) <= capacity
            assert output["offset"] > previous_start
            assert output["offset"] <= offset
            assert len(json.dumps(text[output["offset"] : offset], ensure_ascii=False)) - 2 <= capacity // 4
            assert read[output["offset"] :] == page[: offset - output["offset"]]
            read = read[: output["offset"]] + page
            previous_start, offset, pages = output["offset"], output["next_offset"], pages + 1
            assert pages <= len(text)

        assert read == text

    async def test_pages_overlap_even_at_a_long_paragraph_boundary(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The splitter alone repeats only the blank line when a paragraph is longer than the overlap (Litmus D3)."""
        paragraph = "This fairly long sentence describes one precise maintenance step of the box. " * 4
        text = "\n\n".join([paragraph] * 6)
        first = await self._read(monkeypatch, text, 0)
        second = await self._read(monkeypatch, text, first["next_offset"])

        assert 20 < first["next_offset"] - second["offset"] <= 100

    async def test_pages_never_shrink_before_a_boundary(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A page ending on a paragraph followed by one too long to fit must not make the next pages shrink."""
        text = "A short closing paragraph of a few words.\n\n" + " ".join(["longword"] * 600)
        offset, pages = 0, 0
        while offset is not None:
            output = await self._read(monkeypatch, text, offset)
            assert output["next_offset"] is None or output["next_offset"] > offset
            offset, pages = output["next_offset"], pages + 1

        assert pages <= 8

    async def test_the_page_estimate_matches_the_pages_read(self, monkeypatch: pytest.MonkeyPatch) -> None:
        first = await self._page(monkeypatch, 0)
        pages, offset = 0, first["next_offset"]
        while offset is not None:
            offset = (await self._page(monkeypatch, offset))["next_offset"]
            pages += 1
        estimate = int(first["part"].split("about ")[1].split(" more")[0])

        assert abs(estimate - pages) <= 1

    @pytest.mark.parametrize(
        ("limit", "overlap"),
        [(None, "100"), (100, "500"), (60, "20000")],
        ids=["full pages", "overlap over a quarter page", "overlap over the whole budget"],
    )
    async def test_each_page_opens_on_a_whole_word_and_announces_what_follows(
        self, monkeypatch: pytest.MonkeyPatch, limit: int | None, overlap: str
    ) -> None:
        """The repeated lead starts on a word and weighs at most a quarter page, so the estimate stays positive."""
        text = self._TEXT[:8000]
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "1000")
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_TEXT_OVERLAP_CHARS", overlap)
        setup, registry = _stores()
        created = await setup.create_setup({"name": "N", "content": {"notes": text}, "structure": {}})
        manager = ServicesManager(setup, registry)
        pages: list[tuple[int, dict[str, Any]]] = []
        offset: int | None = 0
        while offset is not None:
            action = LoadServiceAction(setup_id=created.id, key="notes", offset=offset, limit=limit)
            pages.append((offset, _env(await manager.services_manager(action))["output"]))
            offset = pages[-1][1]["next_offset"]

        repeated = [output for asked, output in pages if output["offset"] < asked]
        assert len(repeated) >= len(pages) // 2 > 1
        assert [output["page"][:12] for output in repeated if text[output["offset"] - 1] != " "] == []
        assert [output["page"][:12] for output in repeated if text[output["offset"]] == " "] == []
        estimates = [int(output["part"].split("about ")[1].split(" more")[0]) for _, output in pages[:-1]]
        remaining = range(len(pages) - 1, 0, -1)
        assert [
            (estimate, left)
            for estimate, left in zip(estimates, remaining, strict=True)
            if not 1 <= estimate <= left + 1
        ] == []
        assert "last page" in pages[-1][1]["part"]

    @pytest.mark.regression
    async def test_a_short_page_does_not_inflate_the_estimate(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A page ending early on a paragraph said "about 2254 more pages" for a few (campaign r1, D-PAGES)."""
        text = "A short closing paragraph of a few words.\n\n" + " ".join(["longword"] * 600)
        first = await self._read(monkeypatch, text, 0)
        pages, offset = 0, first["next_offset"]
        while offset is not None:
            offset = (await self._read(monkeypatch, text, offset))["next_offset"]
            pages += 1
        estimate = int(first["part"].split("about ")[1].split(" more")[0])

        assert abs(estimate - pages) <= 1

    @staticmethod
    async def _pages(monkeypatch: pytest.MonkeyPatch, text: str, limit: int) -> list[dict[str, Any]]:
        """Read ``text`` page by page with ``limit`` and no overlap, failing on a page that does not move on.

        Returns:
            Every page answer, in order.
        """
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_TEXT_OVERLAP_CHARS", "0")
        setup, registry = _stores()
        created = await setup.create_setup({"name": "N", "content": {"notes": text}, "structure": {}})
        manager = ServicesManager(setup, registry)
        pages: list[dict[str, Any]] = []
        offset: int | None = 0
        while offset is not None:
            action = LoadServiceAction(setup_id=created.id, key="notes", offset=offset, limit=limit)
            pages.append(_env(await manager.services_manager(action))["output"])
            assert pages[-1]["next_offset"] is None or pages[-1]["next_offset"] > offset, pages[-1]
            offset = pages[-1]["next_offset"]
        return pages

    async def test_a_short_text_whose_escapes_overflow_the_page_is_cut_on_its_last_whole_word(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """35 characters fit a limit of 35, not as JSON: the splitter hands it back whole and the cut finds a word."""
        text = "Copy C:\\new\\data to D:\\old\\logs now"
        assert len(text) == 35 < len(json.dumps(text))
        # semantic-text-splitter < 0.33.6 hands a short text back whole, whatever its JSON size
        whole = SimpleNamespace(from_callback=lambda *_a, **_kw: SimpleNamespace(chunks=lambda text: [text]))
        monkeypatch.setattr("digitalkin.community.agno.toolkits.registry.services.action.TextSplitter", whole)

        pages = await self._pages(monkeypatch, text, 35)

        assert [page["page"] for page in pages] == ["Copy C:\\new\\data to ", "D:\\old\\logs now"]
        assert [len(json.dumps(page["page"])) <= 37 for page in pages] == [True, True]
        assert pages[0]["part"] == "characters 0-20 of 35; about 1 more pages; the next page starts at 20"

    async def test_a_limit_of_one_reads_one_character_per_page_even_an_escaped_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A character longer than its page as JSON still makes a page: the cut never falls below one character."""
        text = '"\x01é\\\n'

        pages = await self._pages(monkeypatch, text, 1)

        assert [(page["offset"], page["page"]) for page in pages] == list(enumerate(text))
        assert pages[-1]["next_offset"] is None

    @pytest.mark.parametrize("limit", [1, 2, 4])
    async def test_the_estimate_of_full_small_pages_matches_the_pages_read(
        self, monkeypatch: pytest.MonkeyPatch, limit: int
    ) -> None:
        """Every page is full (no boundary to end early on), so the estimate has nothing to excuse it."""
        text = "abcdefghijklmnopqrstuvwxyzabcdefghijklmn"

        pages = await self._pages(monkeypatch, text, limit)

        assert [len(page["page"]) for page in pages[:-1]] == [limit] * (len(pages) - 1)
        estimate = int(pages[0]["part"].split("about ")[1].split(" more")[0])
        assert abs(estimate - (len(pages) - 1)) <= 1, pages[0]["part"]


class _Writer:
    """A stand-in writer model: streams one reply per section, keyed by its instructions (``write <key>``).

    A reply is a text, streamed in two pieces, or an exception to raise. It records every request, the
    peak number of calls in flight, and how many calls were cancelled. It only streams: a writer called
    without streaming fails.
    """

    def __init__(self, replies: dict[str, list[Any]], delay: float = 0.0) -> None:
        self.replies = replies
        self.delay = delay
        self.requests: list[list[Message]] = []
        self.in_flight = 0
        self.peak = 0
        self.cancelled = 0

    async def ainvoke_stream(self, messages: list[Message], assistant_message: Message) -> AsyncIterator[ModelResponse]:
        assert assistant_message.role == "assistant"
        self.requests.append(messages)
        key = str(messages[1].content).rsplit("\n", 1)[-1].removeprefix("write ")
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        try:
            await asyncio.sleep(self.delay)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.in_flight -= 1
        reply = self.replies[key].pop(0)
        if isinstance(reply, BaseException):
            raise reply
        half = len(reply) // 2
        yield ModelResponse(content=reply[:half])
        yield ModelResponse(reasoning_content="not part of the section")
        yield ModelResponse(content=reply[half:])


@pytest.mark.unit
class TestGenerate:
    """``generate`` writes every section with its own model call and saves them as one version (DEV-938)."""

    @staticmethod
    async def _service(
        writer: _Writer | None, content: dict[str, Any] | None = None
    ) -> tuple[ServicesManager, DefaultSetup, str]:
        setup, registry = _stores()
        manager = ServicesManager(setup, registry)
        if writer is not None:
            manager.bind_writer(writer)  # type: ignore[arg-type]
        created = _env(
            await manager.services_manager(
                CreateServiceAction(
                    name="Shop",
                    content=content or {"title": "x"},
                    structure={"title": "the name"} if "title" in (content or {"title": "x"}) else {},
                )
            )
        )
        return manager, setup, created["output"]["setup_id"]

    @staticmethod
    def _section(path: str, key: str, summary: str = "") -> ServiceSection:
        return ServiceSection(path=path, instructions=f"write {key}", summary=summary or f"about {path}")

    @staticmethod
    def _products(start: int, count: int) -> str:
        return json.dumps([{"id": index} for index in range(start, start + count)])

    async def test_sections_are_merged_into_one_version(self) -> None:
        writer = _Writer({
            "first": [self._products(0, 12)],
            "second": [self._products(12, 12)],
            "intro": ['"Welcome"'],
        })
        manager, setup, setup_id = await self._service(writer, {"title": "x", "products": []})

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="a shop",
                    sections=[
                        self._section("products", "first", "catalog, each {id}"),
                        self._section("products", "second", "catalog, each {id}"),
                        self._section("intro", "intro", "the welcome text"),
                    ],
                )
            )
        )

        version = setup.setups[setup_id].current_setup_version
        assert sorted(item["id"] for item in version.content["products"]) == list(range(24))
        assert version.content["intro"] == "Welcome"
        assert version.structure == {"title": "the name", "products": "catalog, each {id}", "intro": "the welcome text"}
        assert _env(await manager.services_manager(ListVersionsAction(setup_id=setup_id)))["output"]["total_count"] == 2
        output = env["output"]
        assert output["setup_version_id"] == version.id
        assert output["sections"][0] == {
            "section": 0,
            "path": "products",
            "chars": len(self._products(0, 12)),
            "items": 12,
        }
        assert output["failed"] == []
        assert "Welcome" not in json.dumps(output)

    async def test_a_described_list_keeps_its_entry(self) -> None:
        """A retry pushing one slice onto a list must not replace the whole list's description by the slice's."""
        writer = _Writer({"slice": [self._products(0, 2)]})
        setup, registry = _stores()
        manager = ServicesManager(setup, registry)
        manager.bind_writer(writer)  # type: ignore[arg-type]
        setup_id = _env(
            await manager.services_manager(
                CreateServiceAction(name="Shop", content={"products": []}, structure={"products": "the catalog"})
            )
        )["output"]["setup_id"]

        await manager.services_manager(
            GenerateServiceAction(
                setup_id=setup_id, brief="b", sections=[self._section("products", "slice", "products P441 to P450")]
            )
        )

        assert setup.setups[setup_id].current_setup_version.structure == {"products": "the catalog"}

    async def test_500_items_are_all_pushed(self) -> None:
        writer = _Writer({f"part{index:02d}": [self._products(index * 12, 12)] for index in range(42)})
        manager, setup, setup_id = await self._service(writer, {"products": []})

        await manager.services_manager(
            GenerateServiceAction(
                setup_id=setup_id,
                brief="a shop",
                sections=[self._section("products", f"part{index:02d}") for index in range(42)],
            )
        )

        assert len(setup.setups[setup_id].current_setup_version.content["products"]) == 504

    async def test_an_existing_non_list_is_replaced(self) -> None:
        writer = _Writer({"title": ['"Better title"']})
        manager, setup, setup_id = await self._service(writer)

        await manager.services_manager(
            GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("title", "title")])
        )

        assert setup.setups[setup_id].current_setup_version.content == {"title": "Better title"}

    async def test_a_list_reply_on_a_missing_path_creates_the_list(self) -> None:
        writer = _Writer({"items": [self._products(0, 3)]})
        manager, setup, setup_id = await self._service(writer)

        await manager.services_manager(
            GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("catalog.products", "items")])
        )

        assert setup.setups[setup_id].current_setup_version.content["catalog"] == {
            "products": [{"id": 0}, {"id": 1}, {"id": 2}]
        }

    @pytest.mark.regression
    async def test_a_list_wrapped_in_its_own_key_is_unwrapped(self) -> None:
        """A writer answering ``{"products": [...]}`` for the list ``products`` pushes the items, not the object."""
        writer = _Writer({"slice": [json.dumps({"products": json.loads(self._products(0, 2))})]})
        manager, setup, setup_id = await self._service(writer, {"products": [{"id": -1}]})

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("products", "slice")])
            )
        )

        assert setup.setups[setup_id].current_setup_version.content["products"] == [{"id": -1}, {"id": 0}, {"id": 1}]
        assert env["output"]["sections"][0]["items"] == 2

    async def test_an_item_holding_another_key_is_kept_whole(self) -> None:
        writer = _Writer({"slice": ['{"members": [1, 2]}']})
        manager, setup, setup_id = await self._service(writer, {"groups": []})

        await manager.services_manager(
            GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("groups", "slice")])
        )

        assert setup.setups[setup_id].current_setup_version.content["groups"] == [{"members": [1, 2]}]

    @pytest.mark.regression
    async def test_a_reply_cut_at_the_output_limit_is_not_asked_again(self) -> None:
        """Asking the same size again is cut again: the section fails at once and says to split it."""
        cut = self._products(0, 40)[:-30]
        writer = _Writer({"big": [cut, cut], "intro": ['"Welcome"']})
        manager, _, setup_id = await self._service(writer, {"products": []})

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[self._section("products", "big"), self._section("intro", "intro")],
                )
            )
        )

        assert len(writer.requests) == 2, "one call per section, no retry of the cut one"
        [failed] = env["output"]["failed"]
        assert failed["path"] == "products"
        assert "output limit" in failed["reason"]
        assert "split" in failed["reason"]

    async def test_invalid_json_is_retried_once(self) -> None:
        writer = _Writer({"intro": ["Sure! here it is", '"Welcome"']})
        manager, setup, setup_id = await self._service(writer)

        await manager.services_manager(
            GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("intro", "intro")])
        )

        assert setup.setups[setup_id].current_setup_version.content["intro"] == "Welcome"
        assert len(writer.requests) == 2
        assert "not valid JSON" in str(writer.requests[1][-1].content)

    async def test_a_code_fence_is_unwrapped(self) -> None:
        writer = _Writer({"intro": ['```json\n{"a": 1}\n```']})
        manager, setup, setup_id = await self._service(writer)

        await manager.services_manager(
            GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("intro", "intro")])
        )

        assert setup.setups[setup_id].current_setup_version.content["intro"] == {"a": 1}

    async def test_a_failed_section_is_reported_and_the_others_saved(self, caplog: pytest.LogCaptureFixture) -> None:
        writer = _Writer({
            "slow": [TimeoutError("cut by the proxy")],
            "chatty": ["no json", "still no json"],
            "intro": ['"Welcome"'],
        })
        manager, setup, setup_id = await self._service(writer)

        with caplog.at_level("WARNING"):
            output = _env(
                await manager.services_manager(
                    GenerateServiceAction(
                        setup_id=setup_id,
                        brief="b",
                        sections=[
                            self._section("a", "slow"),
                            self._section("b", "chatty"),
                            self._section("intro", "intro"),
                        ],
                    )
                )
            )["output"]

        assert setup.setups[setup_id].current_setup_version.content == {"title": "x", "intro": "Welcome"}
        assert [item["path"] for item in output["failed"]] == ["a", "b"]
        assert [item["section"] for item in output["failed"]] == [0, 1]
        assert [item["instructions"] for item in output["failed"]] == ["write slow", "write chatty"]
        assert "cut by the proxy" in output["failed"][0]["reason"]
        assert "JSON" in output["failed"][1]["reason"]
        assert "split" in output["hint"].lower()
        # The instructions are the user's text: the log gives their length, the envelope gives them back.
        assert "generate: section 0 at a failed" in caplog.text
        assert "instructions of 10 chars" in caplog.text
        assert "instructions of 12 chars" in caplog.text
        assert "write slow" not in caplog.text
        assert "write chatty" not in caplog.text

    async def test_failed_sections_on_one_list_are_told_apart(self) -> None:
        """Sections filling one list share a path; the receipt names which ones failed, to redo only those."""
        writer = _Writer({"p1": [self._products(0, 2)], "p2": ["x", "y"], "p3": [self._products(4, 2)]})
        manager, _, setup_id = await self._service(writer, {"products": []})

        output = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[self._section("products", key) for key in ("p1", "p2", "p3")],
                )
            )
        )["output"]

        assert output["failed"] == [
            {
                "section": 1,
                "path": "products",
                "instructions": "write p2",
                "reason": output["failed"][0]["reason"],
                "at": 2,
            }
        ]
        assert [item["section"] for item in output["sections"]] == [0, 2]

    async def test_all_sections_failed_saves_nothing(self) -> None:
        writer = _Writer({"slow": [TimeoutError("cut")]})
        manager, _setup, setup_id = await self._service(writer)

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("a", "slow")])
            )
        )

        assert env["metadata"]["success"] is False
        assert "cut" in env["error"]
        assert _env(await manager.services_manager(ListVersionsAction(setup_id=setup_id)))["output"]["total_count"] == 1

    async def test_concurrency_is_bounded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_WRITER_CONCURRENCY", "2")
        writer = _Writer({f"part{index}": ["1"] for index in range(6)}, delay=0.01)
        manager, _, setup_id = await self._service(writer, {"numbers": []})

        await manager.services_manager(
            GenerateServiceAction(
                setup_id=setup_id, brief="b", sections=[self._section("numbers", f"part{index}") for index in range(6)]
            )
        )

        assert manager._ctx_data.writer.peak == 2  # type: ignore[union-attr]  # bind_writer keeps a copy
        assert len(writer.requests) == 6

    async def test_no_writer_is_refused(self) -> None:
        manager, _, setup_id = await self._service(None)

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("a", "a")])
            )
        )

        assert env["metadata"]["success"] is False
        assert "model" in env["error"]

    async def test_cancel_stops_pending_writers(self) -> None:
        writer = _Writer({f"part{index}": ["1"] for index in range(3)}, delay=10)
        manager, setup, setup_id = await self._service(writer)
        before = setup.setups[setup_id].current_setup_version.id

        task = asyncio.ensure_future(
            manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[self._section(f"k{index}", f"part{index}") for index in range(3)],
                )
            )
        )
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert manager._ctx_data.writer.cancelled == 3  # type: ignore[union-attr]  # bind_writer keeps a copy
        assert setup.setups[setup_id].current_setup_version.id == before

    async def test_a_mission_cancelled_mid_run_saves_nothing(self) -> None:
        """A section refused because the mission was cancelled stops the whole write, not just that section."""
        writer = _Writer({
            "intro": ['"Welcome"'],
            "late": [RunCancelledException("task cancelled before model request")],
        })
        manager, setup, setup_id = await self._service(writer)
        before = setup.setups[setup_id].current_setup_version.id

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id, brief="b", sections=[self._section("intro", "intro"), self._section("x", "late")]
                )
            )
        )

        assert env["metadata"]["success"] is False
        assert setup.setups[setup_id].current_setup_version.id == before

    async def test_merge_uses_the_version_current_at_save_time(self) -> None:
        writer = _Writer({"items": [self._products(0, 2)]}, delay=0.05)
        manager, setup, setup_id = await self._service(writer, {"products": []})

        generating = asyncio.ensure_future(
            manager.services_manager(
                GenerateServiceAction(setup_id=setup_id, brief="b", sections=[self._section("products", "items")])
            )
        )
        await asyncio.sleep(0)
        await manager.services_manager(
            AppendServiceAction(setup_id=setup_id, path="products", value={"id": 99}, structure={})
        )
        await generating

        assert sorted(item["id"] for item in setup.setups[setup_id].current_setup_version.content["products"]) == [
            0,
            1,
            99,
        ]

    async def test_writer_prompt_carries_brief_outline_and_instructions(self) -> None:
        writer = _Writer({"intro": ['"Welcome"'], "rules": ['"Be nice"']})
        manager, _, setup_id = await self._service(writer)

        await manager.services_manager(
            GenerateServiceAction(
                setup_id=setup_id,
                brief="A shop for owls",
                sections=[
                    self._section("intro", "intro", "the welcome"),
                    self._section("rules", "rules", "house rules"),
                ],
            )
        )

        prompt = str(writer.requests[0][1].content)
        assert "A shop for owls" in prompt
        assert "- intro: the welcome" in prompt
        assert "- rules: house rules" in prompt
        assert "`intro`" in prompt
        assert "write intro" in prompt
        assert "JSON" in str(writer.requests[0][0].content)


@pytest.mark.regression
class TestGenerateSectionLayout:
    """``generate`` keeps every section where it belongs: no part inside another, slices redone in place (review)."""

    @pytest.mark.regression
    @pytest.mark.parametrize(("outer", "inner"), [("catalog", "catalog.products"), ("items", "items[0].name")])
    async def test_nested_sections_are_refused_before_any_writer_call(self, outer: str, inner: str) -> None:
        """A section inside another one was overwritten by it and still reported written (review B3)."""
        writer = _Writer({"outer": ['{"a": 1}'], "inner": ['"x"']})
        manager, _, setup_id = await TestGenerate._service(writer)

        env = _env(
            await manager.services_manager(
                action={  # type: ignore[arg-type]
                    "action": "generate",
                    "setup_id": setup_id,
                    "brief": "b",
                    "sections": [
                        {"path": inner, "instructions": "write inner", "summary": "s"},
                        {"path": outer, "instructions": "write outer", "summary": "s"},
                    ],
                }
            )
        )

        assert env["metadata"]["success"] is False
        assert inner in env["error"]
        assert outer in env["error"]
        assert writer.requests == []

    @pytest.mark.regression
    async def test_a_second_section_on_one_value_fails_instead_of_overwriting(self) -> None:
        """Two sections on one non-list path: the last one silently replaced the first (review B3)."""
        writer = _Writer({"first": ['"first text"'], "second": ['"second text"']})
        manager, setup, setup_id = await TestGenerate._service(writer)

        output = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[TestGenerate._section("intro", "first"), TestGenerate._section("intro", "second")],
                )
            )
        )["output"]

        assert setup.setups[setup_id].current_setup_version.content["intro"] == "first text"
        assert [(item["section"], item["path"]) for item in output["sections"]] == [(0, "intro")]
        assert [(item["section"], item["path"]) for item in output["failed"]] == [(1, "intro")]
        assert "already wrote" in output["failed"][0]["reason"]

    @pytest.mark.regression
    async def test_failed_slices_redone_with_at_land_in_order(self) -> None:
        """A redone slice was pushed after the later ones: the chapters ended out of order (DEV-981 run, B4)."""
        writer = _Writer(
            {
                "s0": [TestGenerate._products(0, 2)],
                "s1": [ValueError("boom")],
                "s2": [ValueError("boom")],
                "s3": [TestGenerate._products(6, 2)],
                "redo1": [TestGenerate._products(2, 2)],
                "redo2": [TestGenerate._products(4, 2)],
            },
            delay=0.0,
        )
        manager, setup, setup_id = await TestGenerate._service(writer, {"products": []})

        first = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[TestGenerate._section("products", f"s{index}") for index in range(4)],
                )
            )
        )["output"]
        assert [item["at"] for item in first["failed"]] == [2, 2]
        await manager.services_manager(
            GenerateServiceAction(
                setup_id=setup_id,
                brief="b",
                sections=[
                    ServiceSection(path="products", instructions="write redo1", summary="s", at=first["failed"][0]["at"]),
                    ServiceSection(path="products", instructions="write redo2", summary="s", at=first["failed"][1]["at"]),
                ],
            )
        )

        products = setup.setups[setup_id].current_setup_version.content["products"]
        assert [item["id"] for item in products] == list(range(8))

    async def test_at_on_a_value_that_is_not_a_list_fails_the_section(self) -> None:
        writer = _Writer({"intro": ['"Welcome"'], "title": ['"T"']})
        manager, setup, setup_id = await TestGenerate._service(writer)

        output = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[
                        ServiceSection(path="title", instructions="write title", summary="s", at=0),
                        TestGenerate._section("intro", "intro"),
                    ],
                )
            )
        )["output"]

        assert [item["path"] for item in output["failed"]] == ["title"]
        assert "list" in output["failed"][0]["reason"]
        assert setup.setups[setup_id].current_setup_version.content["title"] == "x"

    @pytest.mark.regression
    async def test_concurrency_is_bounded_across_parallel_generates(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The writer limit was per call: two parallel generates ran twice the limit against the proxy (B9)."""
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_WRITER_CONCURRENCY", "2")
        writer = _Writer({f"part{index}": ["1"] for index in range(8)}, delay=0.01)
        manager, _, setup_id = await TestGenerate._service(writer, {"numbers": []})

        await asyncio.gather(
            *(
                manager.services_manager(
                    GenerateServiceAction(
                        setup_id=setup_id,
                        brief="b",
                        sections=[
                            TestGenerate._section("numbers", f"part{index}") for index in range(start, start + 4)
                        ],
                    )
                )
                for start in (0, 4)
            )
        )

        assert manager._ctx_data.writer.peak == 2  # type: ignore[union-attr]  # bind_writer keeps a copy
        assert len(writer.requests) == 8


@pytest.mark.concurrency
class TestServiceWriteLockScope:
    """The per-service lock serializes one service only, and a cancelled write never holds it (review)."""

    async def test_two_services_never_wait_on_each_other(self) -> None:
        setup, registry = _stores()
        manager = ServicesManager(setup, registry)
        first, second = [
            _env(await manager.services_manager(CreateServiceAction(name=name, content={"items": []}, structure={})))[
                "output"
            ]["setup_id"]
            for name in ("A", "B")
        ]
        write, release = setup.write_revision, asyncio.Event()

        async def held_write(data: dict[str, Any]) -> SetupWrite:
            if data["setup_id"] == first:
                await release.wait()
            return await write(data)

        setup.write_revision = held_write  # type: ignore[method-assign]
        held = asyncio.ensure_future(
            manager.services_manager(AppendServiceAction(setup_id=first, path="items", value=1, structure={}))
        )
        await asyncio.sleep(0)

        other = await asyncio.wait_for(
            manager.services_manager(AppendServiceAction(setup_id=second, path="items", value=2, structure={})), 1
        )

        assert _env(other)["metadata"]["success"] is True, "service B wrote while service A held its lock"
        release.set()
        assert _env(await held)["metadata"]["success"] is True

    async def test_a_write_cancelled_while_waiting_frees_the_service(self) -> None:
        manager, setup, setup_id = await TestServiceWriteLock._yielding_service({"items": []})
        write, release = setup.write_revision, asyncio.Event()

        async def held_write(data: dict[str, Any]) -> SetupWrite:
            await release.wait()
            return await write(data)

        setup.write_revision = held_write  # type: ignore[method-assign]
        holder = asyncio.ensure_future(
            manager.services_manager(AppendServiceAction(setup_id=setup_id, path="items", value="kept", structure={}))
        )
        waiter = asyncio.ensure_future(
            manager.services_manager(AppendServiceAction(setup_id=setup_id, path="items", value="lost", structure={}))
        )
        await asyncio.sleep(0.01)
        waiter.cancel()
        release.set()
        await holder
        with pytest.raises(asyncio.CancelledError):
            await waiter

        after = await asyncio.wait_for(
            manager.services_manager(AppendServiceAction(setup_id=setup_id, path="items", value="next", structure={})),
            1,
        )

        assert _env(after)["metadata"]["success"] is True, "the cancelled waiter did not keep the lock"
        assert setup.setups[setup_id].current_setup_version.content["items"] == ["kept", "next"]


class _OutOfOrderWriter(_Writer):
    """A writer whose sections finish in the reverse of their start order."""

    def __init__(self, replies: dict[str, list[Any]], delays: dict[str, float]) -> None:
        super().__init__(replies)
        self.delays = delays

    async def ainvoke_stream(self, messages: list[Message], assistant_message: Message) -> AsyncIterator[ModelResponse]:
        key = str(messages[1].content).rsplit("\n", 1)[-1].removeprefix("write ")
        await asyncio.sleep(self.delays[key])
        async for chunk in super().ainvoke_stream(messages, assistant_message):
            yield chunk


@pytest.mark.concurrency
class TestGenerateOrderAndMarkers:
    """``generate`` keeps the section order whatever finishes first, and logs its validation markers."""

    @pytest.mark.regression
    async def test_slices_land_in_section_order_not_completion_order(self) -> None:
        writer = _OutOfOrderWriter(
            {f"s{index}": [TestGenerate._products(index * 3, 3)] for index in range(4)},
            {"s0": 0.04, "s1": 0.03, "s2": 0.02, "s3": 0.0},
        )
        manager, setup, setup_id = await TestGenerate._service(writer, {"products": []})

        output = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[TestGenerate._section("products", f"s{index}") for index in range(4)],
                )
            )
        )["output"]

        ids = [item["id"] for item in setup.setups[setup_id].current_setup_version.content["products"]]
        assert ids == list(range(12)), "sections are merged in their order, not as they finish"
        assert [item["section"] for item in output["sections"]] == [0, 1, 2, 3]

    async def test_writer_stream_and_generate_at_are_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        writer = _Writer({"first": [TestGenerate._products(0, 2)], "redo": [TestGenerate._products(2, 2)]})
        manager, _, setup_id = await TestGenerate._service(writer, {"products": []})

        with caplog.at_level("INFO"):
            await manager.services_manager(
                GenerateServiceAction(setup_id=setup_id, brief="b", sections=[TestGenerate._section("products", "first")])
            )
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[ServiceSection(path="products", instructions="write redo", summary="s", at=0)],
                )
            )

        assert "[VALIDATE WRITER-STREAM]" in caplog.text
        assert "[VALIDATE GENERATE-AT]" in caplog.text


@pytest.mark.unit
class TestValidateMarkers:
    """Each read and receipt fix logs its production validation marker (docs/validation_checklist.md)."""

    async def test_staged_and_set_version_receipts_log_their_markers(self, caplog: pytest.LogCaptureFixture) -> None:
        manager, setup_id = await TestWriteReceipts._service()

        with caplog.at_level("INFO"):
            staged = _env(
                await manager.services_manager(
                    PatchServiceAction(
                        setup_id=setup_id, path="products[0]", value="x", structure={}, set_as_current=False
                    )
                )
            )["output"]
            await manager.services_manager({
                "action": "set_version",
                "setup_id": setup_id,
                "setup_version_id": staged["setup_version_id"],
            })

        assert "[VALIDATE DRAFT-WRITE]" in caplog.text
        assert "[VALIDATE SET-VERSION-RECEIPT]" in caplog.text

    async def test_text_pages_log_their_estimate_and_fit(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "300")
        # semantic-text-splitter < 0.33.6 hands a short text back whole, whatever its JSON size
        whole = SimpleNamespace(from_callback=lambda *_a, **_kw: SimpleNamespace(chunks=lambda text: [text]))
        monkeypatch.setattr("digitalkin.community.agno.toolkits.registry.services.action.TextSplitter", whole)
        setup, registry = _stores()
        created = await setup.create_setup({"name": "N", "content": {"notes": '"' * 200}, "structure": {}})
        manager = ServicesManager(setup, registry)

        with caplog.at_level("INFO"):
            await manager.services_manager(LoadServiceAction(setup_id=created.id, key="notes", offset=0))

        assert "[VALIDATE PAGE-ESTIMATE]" in caplog.text
        assert "[VALIDATE TEXT-PAGE-FIT]" in caplog.text

    async def test_a_refused_escaped_text_logs_its_marker(self, caplog: pytest.LogCaptureFixture) -> None:
        manager, setup_id = await TestEscapedTextIsRefused._service()

        with caplog.at_level("WARNING"):
            await TestEscapedTextIsRefused._call(
                manager,
                {"action": "patch", "setup_id": setup_id, "path": "note", "value": "a\\nb\\nc", "structure": {}},
            )

        assert "[VALIDATE ESCAPED-TEXT-REFUSED]" in caplog.text


@pytest.mark.unit
class TestWriterModel:
    """The generate writer is a copy of the agent's model: same request settings, no history compactor.

    Its reasoning is the agent's, untouched: the writer serves any kin's model, reasoning or not.
    """

    def test_the_writer_keeps_the_agent_request_settings(self) -> None:
        model = SafeLiteLLM(id="claude-sonnet-5", request_params={"num_retries": 0}, compactor=Mock())
        manager = ServicesManager(Mock(), Mock())

        manager.bind_writer(model)

        writer = manager._ctx_data.writer
        assert isinstance(writer, SafeLiteLLM)
        assert writer is not model
        assert writer.compactor is None
        assert writer.request_params == {"num_retries": 0}


@pytest.mark.validation
class TestEscapedTextIsRefused:
    r"""A text a model escaped twice (``\\n``, ``\\u00e9`` written out) is refused before any write."""

    @staticmethod
    async def _call(manager: ServicesManager, action: dict[str, Any]) -> dict[str, Any]:
        return _env(await manager.services_manager(action=action))  # type: ignore[arg-type]

    @staticmethod
    async def _service() -> tuple[ServicesManager, str]:
        manager = ServicesManager(*_stores())
        created = _env(
            await manager.services_manager(CreateServiceAction(name="N", content={"note": "x", "items": []}, structure={}))
        )
        return manager, created["output"]["setup_id"]

    async def test_append_refuses_an_escaped_text(self) -> None:
        manager, setup_id = await self._service()

        env = await self._call(
            manager,
            {
                "action": "append",
                "setup_id": setup_id,
                "path": "note",
                "value": "\\n\\nChapitre 2 : c\\u00e2blage",
                "structure": {},
            },
        )

        assert env["metadata"]["success"] is False
        assert "escape sequences" in env["error"]

    async def test_append_refuses_an_escaped_item(self) -> None:
        manager, setup_id = await self._service()

        env = await self._call(
            manager,
            {"action": "append", "setup_id": setup_id, "path": "items", "items": ["ok", "caf\\u00e9"], "structure": {}},
        )

        assert env["metadata"]["success"] is False
        assert "escape sequences" in env["error"]

    async def test_patch_refuses_an_escaped_text(self) -> None:
        manager, setup_id = await self._service()

        env = await self._call(
            manager,
            {"action": "patch", "setup_id": setup_id, "path": "note", "value": "a\\nb\\nc", "structure": {}},
        )

        assert env["metadata"]["success"] is False
        assert "escape sequences" in env["error"]

    async def test_create_refuses_escaped_content(self) -> None:
        env = await self._call(
            ServicesManager(*_stores()),
            {"action": "create", "name": "N", "content": {"notice": "c\\u00e2blage"}, "structure": {}},
        )

        assert env["metadata"]["success"] is False
        assert "'notice'" in env["error"]

    async def test_a_real_text_is_appended(self) -> None:
        manager, setup_id = await self._service()

        env = await self._call(
            manager,
            {"action": "append", "setup_id": setup_id, "path": "note", "value": "\nDeuxième ligne", "structure": {}},
        )

        assert env["metadata"]["success"] is True

    async def test_a_generated_escaped_section_fails(self) -> None:
        writer = _Writer({"intro": ['"Chapitre 1 \\\\u00e9t\\\\u00e9"'], "title": ['"Clean title"']})
        manager, setup, setup_id = await TestGenerate._service(writer)

        output = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id=setup_id,
                    brief="b",
                    sections=[TestGenerate._section("intro", "intro"), TestGenerate._section("title", "title")],
                )
            )
        )["output"]

        assert [item["path"] for item in output["failed"]] == ["intro"]
        assert "escape sequences" in output["failed"][0]["reason"]
        assert setup.setups[setup_id].current_setup_version.content["title"] == "Clean title"

    @pytest.mark.regression
    @pytest.mark.parametrize(
        "text", ["print('a\\nb\\nc')", "C:\\Users\\nina\\notes", "s = '\\u00e9'", "^\\d+\\n\\s*\\n$"]
    )
    async def test_intended_backslashes_are_kept_when_flagged(self, text: str) -> None:
        """Code, a Windows path or a regex was refused with no way through (review 2026-11-24, B2)."""
        manager, setup_id = await self._service()
        call = {"action": "patch", "setup_id": setup_id, "path": "note", "value": text, "structure": {}}

        refused = await self._call(manager, call)
        kept = await self._call(manager, {**call, "literal_escapes": True})

        assert refused["metadata"]["success"] is False
        assert "literal_escapes" in refused["error"]
        assert kept["metadata"]["success"] is True
        loaded = _env(await manager.services_manager(LoadServiceAction(setup_id=setup_id, key="note")))["output"]
        assert loaded == {"note": text}

    async def test_create_keeps_flagged_code(self) -> None:
        env = await self._call(
            ServicesManager(*_stores()),
            {
                "action": "create",
                "name": "N",
                "content": {"snippet": "print('a\\nb\\nc')"},
                "structure": {},
                "literal_escapes": True,
            },
        )

        assert env["metadata"]["success"] is True

    @pytest.mark.regression
    async def test_a_kin_prompt_with_backslashes_is_not_checked(self) -> None:
        """The guard ran on every manager's ``content``: a kin prompt quoting code could not be saved."""
        env = _env(
            await KinsManager(*_stores()).kins_manager(
                UpdateAction(setup_id="setups:isaac", name="Isaac", content={"agent": "use print('a\\nb\\nc')"})
            )
        )

        assert env["metadata"]["success"] is True

    def test_only_service_writes_offer_the_flag(self) -> None:
        for action in (CreateServiceAction, UpdateServiceAction, PatchServiceAction, AppendServiceAction):
            assert "literal_escapes" in action.model_json_schema()["properties"]
        for action in (UpdateAction, LoadServiceAction, RemoveServiceAction, GetServiceAction):
            assert "literal_escapes" not in action.model_json_schema()["properties"]

    def test_value_is_typed_in_the_schema(self) -> None:
        """An untyped ``value`` left the model free to send an escaped copy of a text."""
        value = AppendServiceAction.model_json_schema()["properties"]["value"]

        assert {"string", "number", "boolean", "array", "object", "null"} <= {
            branch.get("type") for branch in value["anyOf"]
        }


@pytest.mark.contract
class TestUpdateStructure:
    """``update_structure`` merges map entries into a new version, leaving the content untouched."""

    @staticmethod
    async def _service() -> tuple[ServicesManager, DefaultSetup, str]:
        setup, registry = _stores()
        created = await setup.create_setup({
            "name": "Shop",
            "content": {"products": [{"id": "P1"}, {"id": "P2"}], "limits": {"max.tokens": 3}},
            "structure": {"products": "Products P441 to P450", "products[1]": "old P2"},
            "documentation": "doc",
        })
        return ServicesManager(setup, registry), setup, created.id

    @staticmethod
    async def _update(manager: ServicesManager, setup_id: str, entries: dict[str, str]) -> dict[str, Any]:
        return _env(
            await manager.services_manager(
                action={"action": "update_structure", "setup_id": setup_id, "entries": entries}
            )  # type: ignore[arg-type]
        )

    async def test_entries_are_merged_and_the_content_kept(self) -> None:
        manager, setup, setup_id = await self._service()
        before = setup.setups[setup_id].current_setup_version

        env = await self._update(manager, setup_id, {"products[0]": "P1 drill", "products": "All 2 products"})

        after = setup.setups[setup_id].current_setup_version
        assert env["metadata"]["success"] is True
        assert after.id != before.id
        assert after.content == before.content
        assert after.documentation == "doc"
        assert after.structure == {"products": "All 2 products", "products[0]": "P1 drill", "products[1]": "old P2"}

    async def test_batches_add_up(self) -> None:
        manager, setup, setup_id = await self._service()

        await self._update(manager, setup_id, {"products[0]": "P1"})
        await self._update(manager, setup_id, {"products[1]": "P2"})

        structure = setup.setups[setup_id].current_setup_version.structure
        assert (structure["products[0]"], structure["products[1]"]) == ("P1", "P2")

    async def test_an_empty_description_removes_the_entry(self) -> None:
        manager, setup, setup_id = await self._service()

        env = await self._update(manager, setup_id, {"products[1]": "", "products[9]": ""})

        assert env["metadata"]["success"] is True, "an entry to remove need not name an existing path"
        assert setup.setups[setup_id].current_setup_version.structure == {"products": "Products P441 to P450"}

    async def test_an_unknown_path_is_refused_and_nothing_written(self) -> None:
        manager, setup, setup_id = await self._service()
        before = setup.setups[setup_id].current_setup_version.id

        env = await self._update(manager, setup_id, {"products[0]": "ok", "products[7]": "no such item"})

        assert env["metadata"]["success"] is False
        assert "products[7]" in env["error"]
        assert setup.setups[setup_id].current_setup_version.id == before

    async def test_a_bracket_quoted_key_is_accepted(self) -> None:
        manager, setup, setup_id = await self._service()

        env = await self._update(manager, setup_id, {'limits["max.tokens"]': "token cap"})

        assert env["metadata"]["success"] is True
        assert setup.setups[setup_id].current_setup_version.structure['limits["max.tokens"]'] == "token cap"

    async def test_a_long_description_is_clipped(self) -> None:
        manager, setup, setup_id = await self._service()

        await self._update(manager, setup_id, {"products[0]": "x" * 5000, "products": "y" * 512})

        structure = setup.setups[setup_id].current_setup_version.structure
        assert structure["products[0]"] == "x" * 511 + "…", "trimmed to 512 characters, the cut shown"
        assert structure["products"] == "y" * 512, "a description at the limit is kept whole"
        assert structure["products[1]"] == "old P2"

    async def test_the_receipt_carries_no_map(self) -> None:
        manager, _, setup_id = await self._service()

        output = (await self._update(manager, setup_id, {"products[0]": "P1"}))["output"]

        assert "structure" not in output
        assert output["setup_id"] == setup_id

    async def test_a_tool_setup_is_refused(self) -> None:
        env = await self._update(ServicesManager(*_stores()), "setups:duda", {"secret": "x"})

        assert env["metadata"]["success"] is False
        assert "not a service setup" in env["error"]

    async def test_entries_are_required(self) -> None:
        manager, _, setup_id = await self._service()

        assert (await self._update(manager, setup_id, {}))["metadata"]["success"] is False

    def test_update_structure_reaches_the_model(self) -> None:
        function = ServicesManager(*_stores()).async_functions["services_manager"]

        assert "UpdateStructureServiceAction" in json.loads(json.dumps(function.parameters))["$defs"]
        assert "'update_structure'" in function.description

    async def test_a_patch_refusal_points_at_update_structure(self) -> None:
        manager, _, setup_id = await self._service()

        env = _env(
            await manager.services_manager(
                action={  # type: ignore[arg-type]
                    "action": "patch",
                    "setup_id": setup_id,
                    "path": "limits",
                    "value": {"max.tokens": 3},
                    "structure": {"products[0]": "P1"},
                }
            )
        )

        assert "use update_structure" in env["error"]


@pytest.mark.unit
class TestDisplayLabels:
    """Managers label themselves and resolve the called action's label per call."""

    @pytest.mark.parametrize(
        "args",
        [
            {"action": {"action": "create", "name": "x"}},
            {"action": '{"action": "create", "name": "x"}'},
            {"action": "create", "name": "x"},
        ],
    )
    def test_manager_labels(self, args: dict[str, Any]) -> None:
        assert ServicesManager(*_stores()).display_labels("services_manager", args) == ("Services Manager", "Create")

    @pytest.mark.parametrize(
        "args",
        [None, {}, {"action": "not json"}, {"action": "{broken"}, {"action": {"action": "nope!"}}, {"action": 3}],
    )
    def test_manager_labels_fallback(self, args: dict[str, Any] | None) -> None:
        assert ServicesManager(*_stores()).display_labels("services_manager", args) == ("Services Manager", None)

    def test_unknown_identifier_action_is_humanized(self) -> None:
        labels = ServicesManager(*_stores()).display_labels("services_manager", {"action": {"action": "do_thing"}})
        assert labels == ("Services Manager", "Do thing")

    def test_each_manager_has_its_label(self) -> None:
        setup, reg = _stores()
        args = {"action": {"action": "change_visibility"}}
        assert ToolsManager(setup, reg).display_labels("tools_manager", args) == ("Tools Manager", "Change visibility")
        assert KinsManager(setup, reg).display_labels("kins_manager", args) == ("Kins Manager", "Change visibility")

    def test_inherited_action_keeps_its_label(self) -> None:
        args = {"action": {"action": "update"}}
        assert ServicesManager(*_stores()).display_labels("services_manager", args) == ("Services Manager", "Update")

    def test_manager_llm_schema_has_no_display_name(self) -> None:
        fn = ServicesManager(*_stores()).async_functions["services_manager"]
        dumped = json.dumps(fn.to_dict(), ensure_ascii=False)
        assert "display_name" not in dumped


@pytest.mark.unit
class TestDraftBase:
    """DEV-941: ``base`` resolves the version an action reads, and the envelope names it."""

    @staticmethod
    def _ctx(setup: InProcessSetup, registry: DefaultRegistry, mission: str) -> RegistryActionCtx:
        context = SimpleNamespace(session=SimpleNamespace(current_ids=lambda: {"mission_id": mission}))
        return RegistryActionCtx(
            setup=setup,
            registry=registry,
            module_type=RegistryModuleType.SERVICE,
            context=context,  # type: ignore[arg-type]
        )

    async def _open_draft(self, setup: InProcessSetup, mission: str) -> str:
        write = await setup.write_revision({
            "setup_id": "setups:nikita",
            "name": "Nikita",
            "content": {"draft": 1},
            "draft": True,
            "mission_id": mission,
        })
        return write.setup_version_id

    async def test_base_is_own_draft(self) -> None:
        setup, registry = _draft_stores()
        draft_id = await self._open_draft(setup, "missions:m1")
        ctx = self._ctx(setup, registry, "missions:m1")

        version, target = await ctx.base(await setup.get_setup({"setup_id": "setups:nikita"}))

        assert version.id == draft_id
        assert version.content == {"draft": 1}
        assert target.target == "draft"
        assert target.draft_id == draft_id
        assert target.held_by_other_mission is False

    async def test_base_is_own_draft_when_the_mission_id_comes_back_escaped(self) -> None:
        setup, registry = _draft_stores()
        draft_id = await self._open_draft(setup, "missions:⟨8f2e-4a1b⟩")

        _, target = await self._ctx(setup, registry, "missions:8f2e-4a1b").base(
            await setup.get_setup({"setup_id": "setups:nikita"})
        )

        assert target.target == "draft"
        assert target.draft_id == draft_id

    async def test_a_bracketed_number_is_another_mission(self) -> None:
        setup, registry = _draft_stores()
        await self._open_draft(setup, "missions:⟨1⟩")
        ctx = self._ctx(setup, registry, "missions:1")

        assert ctx.owns_draft(await setup.get_setup({"setup_id": "setups:nikita"})) is False

    async def test_base_is_published_when_draft_belongs_to_other_mission(self) -> None:
        setup, registry = _draft_stores()
        await self._open_draft(setup, "missions:m2")
        ctx = self._ctx(setup, registry, "missions:m1")

        saved = await setup.get_setup({"setup_id": "setups:nikita"})
        version, target = await ctx.base(saved)

        assert version.id == saved.current_setup_version.id
        assert target.target == "published"
        assert target.held_by_other_mission is True
        assert target.draft_id is None
        assert target.draft_expires_at == saved.draft_expires_at

    async def test_base_is_published_unheld_when_other_missions_draft_expired(self) -> None:
        setup, registry = _draft_stores()
        await self._open_draft(setup, "missions:m2")
        saved = await setup.get_setup({"setup_id": "setups:nikita"})
        expired = saved.model_copy(
            update={"draft_expires_at": dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=1)}
        )

        version, target = await self._ctx(setup, registry, "missions:m1").base(expired)

        assert version.id == saved.current_setup_version.id
        assert target.model_dump(exclude_none=True) == {"target": "published", "held_by_other_mission": False}

    async def test_base_is_own_draft_even_expired(self) -> None:
        setup, registry = _draft_stores()
        draft_id = await self._open_draft(setup, "missions:m1")
        saved = await setup.get_setup({"setup_id": "setups:nikita"})
        expired = saved.model_copy(
            update={"draft_expires_at": dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=1)}
        )

        version, target = await self._ctx(setup, registry, "missions:m1").base(expired)

        assert (version.id, target.target, target.draft_id) == (draft_id, "draft", draft_id)

    async def test_base_is_published_without_draft(self) -> None:
        setup, registry = _draft_stores()
        saved = await setup.get_setup({"setup_id": "setups:nikita"})

        version, target = await self._ctx(setup, registry, "missions:m1").base(saved)

        assert version.id == saved.current_setup_version.id
        assert target.model_dump(exclude_none=True) == {"target": "published", "held_by_other_mission": False}

    def test_mission_id_is_empty_without_a_context(self) -> None:
        setup, registry = _draft_stores()

        ctx = RegistryActionCtx(setup=setup, registry=registry, module_type=RegistryModuleType.SERVICE)

        assert not ctx.mission_id()

    async def test_envelope_carries_target_when_action_sets_it(self) -> None:
        action = ListVersionsAction(setup_id="setups:nikita")
        action._target = DraftTarget(target="draft", draft_id="v1")

        env = _env(await ServicesManager(*_draft_stores()).services_manager(action))

        assert env["metadata"]["target"] == {"target": "draft", "draft_id": "v1", "held_by_other_mission": False}

    async def test_envelope_has_no_target_for_kins_manager(self) -> None:
        env = _env(await KinsManager(*_draft_stores()).kins_manager(GetAction(setup_id="setups:isaac")))

        assert env["metadata"]["success"] is True
        assert "target" not in env["metadata"]


@pytest.mark.unit
class TestDraftLifecycle:
    """DEV-941: ``open_draft`` / ``publish_draft`` / ``discard_draft``."""

    @staticmethod
    def _manager(setup: InProcessSetup, registry: DefaultRegistry, mission: str = "missions:m1") -> ServicesManager:
        context = SimpleNamespace(
            session=SimpleNamespace(current_ids=lambda: {"mission_id": mission}), callbacks=SimpleNamespace()
        )
        return ServicesManager(setup, registry, context)  # type: ignore[arg-type]

    @staticmethod
    async def _edit(manager: ServicesManager, value: int) -> None:
        await manager.services_manager(
            PatchServiceAction(setup_id="setups:nikita", path="branding", value=value, structure={})
        )

    async def test_open_patch_publish_gives_one_version(self) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        before = len((await setup.list_setup_versions({"setup_id": "setups:nikita"})).setup_versions)

        opened = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))
        for value in (2, 3):
            await self._edit(manager, value)
        mid = await setup.get_setup({"setup_id": "setups:nikita"})
        published = _env(await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita")))

        assert opened["metadata"]["success"] is True
        assert opened["metadata"]["target"]["target"] == "draft"
        assert mid.current_setup_version.content == {"branding": True}
        assert published["metadata"]["success"] is True
        assert published["metadata"]["target"]["target"] == "published"
        assert published["output"]["content_chars"] == len(json.dumps({"branding": 3}))
        after = await setup.get_setup({"setup_id": "setups:nikita"})
        assert after.current_setup_version.content == {"branding": 3}
        assert len((await setup.list_setup_versions({"setup_id": "setups:nikita"})).setup_versions) == before + 1
        assert not after.draft_setup_version_id

    async def test_open_draft_twice_resumes(self) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)

        first = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))
        second = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))

        assert first["output"]["draft_id"] == second["output"]["draft_id"]
        assert second["output"]["setup_id"] == "setups:nikita"
        assert second["output"]["expires_at"]

    async def test_publish_refused_keeps_draft_open(self) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        opened = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))
        real = setup.write_revision
        setup.write_revision = AsyncMock(side_effect=SetupServiceError("refused: too big"))  # type: ignore[method-assign]

        env = _env(await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita")))
        setup.write_revision = real  # type: ignore[method-assign]
        saved = await setup.get_setup({"setup_id": "setups:nikita"})
        _, target = await RegistryActionCtx(
            setup=setup,
            registry=registry,
            module_type=RegistryModuleType.SERVICE,
            context=SimpleNamespace(session=SimpleNamespace(current_ids=lambda: {"mission_id": "missions:m1"})),  # type: ignore[arg-type]
        ).base(saved)

        assert env["metadata"]["success"] is False
        assert "refused: too big" in json.dumps(env)
        assert saved.draft_setup_version_id == opened["output"]["draft_id"]
        assert target.target == "draft"

    async def test_publish_and_discard_without_draft_refused_without_service_call(self) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        setup.write_revision = AsyncMock()  # type: ignore[method-assign]
        setup.delete_setup_version = AsyncMock()  # type: ignore[method-assign]

        for action in (
            PublishDraftServiceAction(setup_id="setups:nikita"),
            DiscardDraftServiceAction(setup_id="setups:nikita"),
        ):
            env = _env(await manager.services_manager(action))
            assert env["metadata"]["success"] is False
            assert "no draft of this mission is open on setups:nikita; open_draft first" in json.dumps(env)

        setup.write_revision.assert_not_called()
        setup.delete_setup_version.assert_not_called()

    async def test_discard_draft_restores_published_view(self) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        opened = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))
        await self._edit(manager, 9)

        discarded = _env(await manager.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita")))
        saved = await setup.get_setup({"setup_id": "setups:nikita"})

        assert discarded["output"] == {"setup_id": "setups:nikita", "discarded": opened["output"]["draft_id"]}
        assert discarded["metadata"]["target"]["target"] == "published"
        assert not saved.draft_setup_version_id
        assert saved.current_setup_version.content == {"branding": True}


@pytest.mark.unit
class TestDraftActions:
    """DEV-941: every ``services_manager`` action reads and writes this mission's open draft."""

    @staticmethod
    def _manager(setup: InProcessSetup, registry: DefaultRegistry, mission: str = "missions:m1") -> ServicesManager:
        context = SimpleNamespace(
            session=SimpleNamespace(current_ids=lambda: {"mission_id": mission}), callbacks=SimpleNamespace()
        )
        return ServicesManager(setup, registry, context)  # type: ignore[arg-type]

    @classmethod
    async def _opened(cls, mission: str = "missions:m1") -> tuple[ServicesManager, InProcessSetup, str]:
        setup, registry = _draft_stores()
        manager = cls._manager(setup, registry, mission)
        opened = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))
        return manager, setup, opened["output"]["draft_id"]

    @pytest.mark.parametrize(
        ("action", "content", "structure"),
        [
            (PatchServiceAction(setup_id="setups:nikita", path="branding", value=2, structure={}), {"branding": 2}, {}),
            (
                AppendServiceAction(setup_id="setups:nikita", path="extra", value=1, structure={}),
                {"branding": True, "extra": 1},
                {},
            ),
            (
                UpdateStructureServiceAction(setup_id="setups:nikita", entries={"branding": "the brand"}),
                {"branding": True},
                {"branding": "the brand"},
            ),
            (
                UpdateServiceAction(setup_id="setups:nikita", name="Nikita", content={"x": 1}, structure={}),
                {"x": 1},
                {},
            ),
        ],
    )
    async def test_each_write_targets_open_draft(
        self, action: Any, content: dict[str, Any], structure: dict[str, str]
    ) -> None:
        manager, setup, draft_id = await self._opened()
        before = len((await setup.list_setup_versions({"setup_id": "setups:nikita"})).setup_versions)

        env = _env(await manager.services_manager(action))

        published = await setup.get_setup({"setup_id": "setups:nikita"})
        draft = await setup.get_setup_version({"setup_version_id": draft_id})
        assert env["metadata"]["success"] is True, env
        assert env["metadata"]["target"]["target"] == "draft"
        assert env["output"]["setup_version_id"] == draft_id
        assert env["output"]["content_chars"] == len(json.dumps(content))
        assert published.current_setup_version.content == {"branding": True}
        assert len((await setup.list_setup_versions({"setup_id": "setups:nikita"})).setup_versions) == before
        assert draft.content == content
        assert (draft.structure or {}) == structure

    async def test_expired_draft_stays_the_holders_target(self) -> None:
        manager, setup, draft_id = await self._opened()
        setup.age_draft("setups:nikita", 3601)

        env = _env(
            await manager.services_manager(
                PatchServiceAction(setup_id="setups:nikita", path="branding", value=2, structure={})
            )
        )

        assert env["metadata"]["success"] is True, env
        assert env["metadata"]["target"]["target"] == "draft"
        assert env["output"]["setup_version_id"] == draft_id
        assert (await setup.get_setup({"setup_id": "setups:nikita"})).current_setup_version.content == {
            "branding": True
        }
        assert (await setup.get_setup_version({"setup_version_id": draft_id})).content == {"branding": 2}

    async def test_generate_writes_into_draft(self) -> None:
        manager, setup, draft_id = await self._opened()
        manager.bind_writer(_Writer({"intro": ['"Welcome"']}))  # type: ignore[arg-type]

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id="setups:nikita",
                    brief="a brand",
                    sections=[ServiceSection(path="intro", instructions="write intro", summary="the welcome")],
                )
            )
        )

        published = await setup.get_setup({"setup_id": "setups:nikita"})
        draft = await setup.get_setup_version({"setup_version_id": draft_id})
        assert env["metadata"]["success"] is True, env
        assert env["metadata"]["target"]["target"] == "draft"
        assert env["output"]["setup_version_id"] == draft_id
        assert published.current_setup_version.content == {"branding": True}
        assert draft.content == {"branding": True, "intro": "Welcome"}
        assert draft.structure == {"intro": "the welcome"}

    async def test_load_structure_get_read_the_draft(self) -> None:
        manager, _, _ = await self._opened()
        await manager.services_manager(
            PatchServiceAction(
                setup_id="setups:nikita", path="branding", value="fresh", structure={"branding": "the brand"}
            )
        )

        loaded = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita")))
        keyed = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita", key="branding")))
        shape = _env(await manager.services_manager(StructureServiceAction(setup_id="setups:nikita")))
        found = _env(await manager.services_manager(SearchStructureServiceAction(setup_id="setups:nikita", query="brand")))
        got = _env(await manager.services_manager(GetServiceAction(setup_id="setups:nikita")))

        assert loaded["output"] == {"branding": "fresh"}
        assert keyed["output"] == {"branding": "fresh"}
        assert shape["output"] == {"branding": "the brand"}
        assert found["output"]["total"] == 1
        assert got["output"]["current_setup_version"]["content_chars"] == len(json.dumps({"branding": "fresh"}))
        assert got["output"]["current_setup_version"]["structure"] == {"branding": "the brand"}
        for env in (loaded, keyed, shape, found, got):
            assert env["metadata"]["target"]["target"] == "draft"

    async def test_keyed_load_reads_a_key_only_the_draft_has(self) -> None:
        manager, _, _ = await self._opened()
        await manager.services_manager(AppendServiceAction(setup_id="setups:nikita", path="extra", value=1, structure={}))

        env = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita", key="extra")))

        assert env["output"] == {"extra": 1}
        assert env["metadata"]["target"]["target"] == "draft"

    async def test_keyed_load_on_draft_missing_key_is_no_path(self) -> None:
        manager, _, _ = await self._opened()

        env = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita", key="nope")))

        assert env["metadata"]["success"] is False
        assert "no path nope" in env["error"]

    async def test_reads_with_foreign_draft_say_published_and_held(self) -> None:
        setup, registry = _draft_stores()
        await self._manager(setup, registry, "missions:m2").services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))

        env = _env(await self._manager(setup, registry, "missions:m1").services_manager(LoadServiceAction(setup_id="setups:nikita")))

        assert env["output"] == {"branding": True}
        assert env["metadata"]["target"]["target"] == "published"
        assert env["metadata"]["target"]["held_by_other_mission"] is True
        assert env["metadata"]["target"]["draft_expires_at"]

    async def test_write_with_foreign_draft_returns_back_refusal(self) -> None:
        setup, registry = _draft_stores()
        await self._manager(setup, registry, "missions:m2").services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))

        env = _env(
            await self._manager(setup, registry, "missions:m1").services_manager(
                PatchServiceAction(setup_id="setups:nikita", path="branding", value=2, structure={})
            )
        )

        assert env["metadata"]["success"] is False
        assert "already being edited" in env["error"]
        assert (await setup.get_setup({"setup_id": "setups:nikita"})).current_setup_version.content == {
            "branding": True
        }

    async def test_open_draft_with_foreign_draft_carries_back_refusal(self) -> None:
        setup, registry = _draft_stores()
        await self._manager(setup, registry, "missions:m2").services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        env = _env(
            await self._manager(setup, registry, "missions:m1").services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        )

        assert env["metadata"]["success"] is False
        assert "already being edited" in env["error"]

    async def test_setup_version_id_is_refused_while_a_draft_is_open(self) -> None:
        manager, _, _ = await self._opened()

        env = _env(
            await manager.services_manager(
                PatchServiceAction(
                    setup_id="setups:nikita",
                    path="branding",
                    value=2,
                    structure={},
                    setup_version_id="setup_versions:nikita",
                )
            )
        )

        assert env["metadata"]["success"] is False
        assert "a draft is open on setups:nikita: edit the draft or publish/discard it first" in env["error"]

    async def test_staged_write_receipt_uses_returned_id(self) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        setup.list_setup_versions = AsyncMock(wraps=setup.list_setup_versions)  # type: ignore[method-assign]

        env = _env(
            await manager.services_manager(
                PatchServiceAction(setup_id="setups:nikita", path="branding", value=2, structure={}, set_as_current=False)
            )
        )

        published = await setup.get_setup({"setup_id": "setups:nikita"})
        setup.list_setup_versions.assert_not_called()
        assert env["output"]["setup_version_id"] != published.current_setup_version.id
        assert published.current_setup_version.content == {"branding": True}
        assert (await setup.get_setup_version({"setup_version_id": env["output"]["setup_version_id"]})).content == {
            "branding": 2
        }

    async def test_refused_publish_keeps_the_draft_the_next_load_reads(self) -> None:
        manager, setup, _ = await self._opened()
        await manager.services_manager(PatchServiceAction(setup_id="setups:nikita", path="branding", value=2, structure={}))
        real = setup.write_revision
        setup.write_revision = AsyncMock(side_effect=SetupServiceError("refused: too big"))  # type: ignore[method-assign]
        refused = _env(await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita")))
        setup.write_revision = real  # type: ignore[method-assign]

        loaded = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita")))

        assert refused["metadata"]["success"] is False
        assert loaded["output"] == {"branding": 2}
        assert loaded["metadata"]["target"]["target"] == "draft"

    async def test_discard_draft_when_delete_fails_is_a_clear_refusal(self) -> None:
        manager, setup, draft_id = await self._opened()
        setup.delete_setup_version = AsyncMock(side_effect=SetupServiceError("gone"))  # type: ignore[method-assign]

        env = _env(await manager.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita")))

        assert env["metadata"]["success"] is False
        assert "gone" in env["error"]
        assert (await setup.get_setup({"setup_id": "setups:nikita"})).draft_setup_version_id == draft_id


class _HookedWriter(_Writer):
    """A writer that runs ``hook`` once, while its sections are being written, before it answers."""

    def __init__(self, replies: dict[str, list[Any]], hook: Any) -> None:
        super().__init__(replies)
        self.hook = hook

    async def ainvoke_stream(self, messages: list[Message], assistant_message: Message) -> AsyncIterator[ModelResponse]:
        hook, self.hook = self.hook, None
        if hook is not None:
            await hook()
        async for chunk in super().ainvoke_stream(messages, assistant_message):
            yield chunk


@pytest.mark.unit
class TestDraftFixWave:
    """DEV-941 final review: in-call race, renames, targets, foreign drafts, refusal texts."""

    _manager = staticmethod(TestDraftActions._manager)

    @classmethod
    async def _opened(cls, mission: str = "missions:m1") -> tuple[ServicesManager, InProcessSetup, str]:
        return await TestDraftActions._opened(mission)

    @pytest.mark.parametrize("close", [DiscardDraftServiceAction, PublishDraftServiceAction])
    async def test_a_draft_closed_during_generate_saves_nothing(self, close: type, caplog: Any) -> None:
        manager, setup, draft_id = await self._opened()
        before = [version.id for version in setup.backend.versions["setups:nikita"]]
        published = (await setup.get_setup({"setup_id": "setups:nikita"})).current_setup_version.id

        async def close_the_draft() -> None:
            closed = _env(await manager.services_manager(close(setup_id="setups:nikita")))
            assert closed["metadata"]["success"] is True, closed

        manager.bind_writer(_HookedWriter({"intro": ['"Welcome"']}, close_the_draft))  # type: ignore[arg-type]
        section = ServiceSection(path="intro", instructions="write intro", summary="the welcome")

        with caplog.at_level("INFO"):
            env = _env(
                await manager.services_manager(
                    GenerateServiceAction(setup_id="setups:nikita", brief="a brand", sections=[section])
                )
            )

        after = await setup.get_setup({"setup_id": "setups:nikita"})
        assert env["metadata"]["success"] is False
        assert "the draft was published or discarded during generate; nothing saved" in env["error"]
        assert after.draft_setup_version_id is None
        assert "intro" not in after.current_setup_version.content
        published_now = [version.id for version in setup.backend.versions["setups:nikita"]]
        # Only the closing action may cut a version (publish), and generate never makes one current.
        assert published_now[: len(before)] == before
        assert len(published_now) == len(before) + (close is PublishDraftServiceAction)
        if close is DiscardDraftServiceAction:
            assert after.current_setup_version.id == published
        assert f"[VALIDATE GENERATE-DRAFT-GONE] setups:nikita: draft {draft_id} closed" in caplog.text

    async def test_generate_without_a_draft_still_saves_a_published_version(self) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        manager.bind_writer(_Writer({"intro": ['"Welcome"']}))  # type: ignore[arg-type]

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id="setups:nikita",
                    brief="a brand",
                    sections=[ServiceSection(path="intro", instructions="write intro", summary="the welcome")],
                )
            )
        )

        assert env["metadata"]["success"] is True, env
        assert (await setup.get_setup({"setup_id": "setups:nikita"})).current_setup_version.content == {
            "branding": True,
            "intro": "Welcome",
        }

    async def test_update_refuses_a_rename_while_a_draft_is_open(self, caplog: Any) -> None:
        manager, setup, draft_id = await self._opened()

        with caplog.at_level("INFO"):
            env = _env(
                await manager.services_manager(
                    UpdateServiceAction(setup_id="setups:nikita", name="Renamed", content={"x": 1}, structure={})
                )
            )

        assert env["metadata"]["success"] is False
        assert "pass the new name to publish_draft" in env["error"]
        assert (await setup.get_setup_version({"setup_version_id": draft_id})).content == {"branding": True}
        assert (await setup.get_setup({"setup_id": "setups:nikita"})).name == "Nikita"
        assert "[VALIDATE DRAFT-NO-RENAME] setups:nikita" in caplog.text

    async def test_update_keeping_the_name_writes_the_draft_and_publish_keeps_the_name(self) -> None:
        manager, setup, draft_id = await self._opened()

        env = _env(
            await manager.services_manager(
                UpdateServiceAction(setup_id="setups:nikita", name="Nikita", content={"x": 1}, structure={})
            )
        )
        published = _env(await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita")))

        assert env["output"]["setup_version_id"] == draft_id
        assert published["metadata"]["success"] is True, published
        saved = await setup.get_setup({"setup_id": "setups:nikita"})
        assert (saved.name, saved.current_setup_version.content) == ("Nikita", {"x": 1})

    async def test_a_draft_write_never_renames_the_setup(self) -> None:
        setup, _ = _draft_stores()

        await setup.write_revision({
            "setup_id": "setups:nikita",
            "name": "Draft name",
            "content": {"x": 1},
            "draft": True,
            "mission_id": "missions:m1",
        })

        assert (await setup.get_setup({"setup_id": "setups:nikita"})).name == "Nikita"

    async def test_create_and_set_version_carry_a_published_target(self) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)

        created = _env(await manager.services_manager(CreateServiceAction(name="Fresh", content={"a": 1}, structure={})))
        activated = _env(
            await manager.services_manager(
                SetServiceVersionAction(setup_id="setups:nikita", setup_version_id="setup_versions:nikita")
            )
        )

        for env in (created, activated):
            assert env["metadata"]["success"] is True, env
            assert env["metadata"]["target"] == {"target": "published", "held_by_other_mission": False}

    async def test_an_edit_from_a_draft_version_id_is_refused(self, caplog: Any) -> None:
        setup, registry = _draft_stores()
        await self._manager(setup, registry, "missions:m2").services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        foreign = (await setup.get_setup({"setup_id": "setups:nikita"})).draft_setup_version_id
        assert foreign is not None

        with caplog.at_level("INFO"):
            env = _env(
                await self._manager(setup, registry, "missions:m1").services_manager(
                    PatchServiceAction(
                        setup_id="setups:nikita", path="branding", value=2, structure={}, setup_version_id=foreign
                    )
                )
            )

        assert env["metadata"]["success"] is False
        assert f"{foreign} is a draft, not a version to edit; refused" in env["error"]
        assert "[VALIDATE DRAFT-VERSION-ID-REFUSED] setups:nikita" in caplog.text

    async def test_get_never_shows_another_missions_draft_ids(self) -> None:
        setup, registry = _draft_stores()
        await self._manager(setup, registry, "missions:m2").services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))

        env = _env(await self._manager(setup, registry, "missions:m1").services_manager(GetServiceAction(setup_id="setups:nikita")))

        assert env["metadata"]["success"] is True, env
        for field in ("draft_setup_version_id", "draft_mission_id", "draft_expires_at"):
            assert field not in env["output"]
        assert "missions:m2" not in json.dumps(env["output"])
        assert env["metadata"]["target"]["held_by_other_mission"] is True
        assert env["metadata"]["target"]["draft_expires_at"]
        assert "draft_id" not in env["metadata"]["target"]

    async def test_own_draft_target_carries_its_expiry(self) -> None:
        manager, setup, draft_id = await self._opened()

        env = _env(await manager.services_manager(GetServiceAction(setup_id="setups:nikita")))

        expires = (await setup.get_setup({"setup_id": "setups:nikita"})).draft_expires_at
        assert expires is not None
        assert env["metadata"]["target"]["draft_id"] == draft_id
        assert dt.datetime.fromisoformat(env["metadata"]["target"]["draft_expires_at"].replace("Z", "+00:00")) == expires

    async def test_discard_passes_the_setup_services_refusal_through(self) -> None:
        manager, setup, draft_id = await self._opened()
        text = "FAILED_PRECONDITION: the draft is held by another mission"
        setup.delete_setup_version = AsyncMock(side_effect=SetupServiceError(text))  # type: ignore[method-assign]

        env = _env(await manager.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita")))

        assert env["metadata"]["success"] is False
        assert text in env["error"]
        setup.delete_setup_version.assert_awaited_once_with({"setup_version_id": draft_id})

    async def test_discard_of_a_draft_already_gone_counts_as_discarded(self) -> None:
        manager, setup, draft_id = await self._opened()
        real = setup.delete_setup_version

        async def gone_first(setup_dict: dict[str, Any]) -> bool:
            setup.backend.drafts.pop("setups:nikita")
            return await real(setup_dict)

        setup.delete_setup_version = gone_first  # type: ignore[method-assign]

        env = _env(await manager.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita")))

        assert env["metadata"]["success"] is True, env
        assert env["output"] == {"setup_id": "setups:nikita", "discarded": draft_id}

    async def test_draft_base_log_says_whether_another_mission_holds_the_draft(self, caplog: Any) -> None:
        setup, registry = _draft_stores()
        await self._manager(setup, registry, "missions:m2").services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))

        with caplog.at_level("INFO"):
            await self._manager(setup, registry, "missions:m1").services_manager(LoadServiceAction(setup_id="setups:nikita"))

        assert "[VALIDATE DRAFT-BASE] setups:nikita reads published (draft None, held_by_other_mission True)" in (
            caplog.text
        )

    def test_the_tool_text_says_a_replaced_draft_refuses_the_next_write_once(self) -> None:
        description = (ServicesManager(*_draft_stores()).async_functions["services_manager"].description or "").lower()

        assert "your next write is then refused once: read the service with 'get' before writing again" in description
        assert "after 1 h without a write, another mission can replace the draft" in description
        assert "every action on a service's content carries 'target'" in description


@pytest.mark.unit
class TestDraftMagicboxWave:
    """DEV-941 magicbox run: rename on publish, published reads, fresh expiry, minutes left."""

    @staticmethod
    async def _opened() -> tuple[ServicesManager, InProcessSetup]:
        setup, registry = _draft_stores()
        context = SimpleNamespace(
            session=SimpleNamespace(current_ids=lambda: {"mission_id": "missions:m1"}), callbacks=SimpleNamespace()
        )
        manager = ServicesManager(setup, registry, context)  # type: ignore[arg-type]
        await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        await manager.services_manager(
            PatchServiceAction(setup_id="setups:nikita", path="branding", value=7, structure={})
        )
        return manager, setup

    async def test_publish_draft_renames_in_the_published_version(self) -> None:
        manager, setup = await self._opened()
        before = len((await setup.list_setup_versions({"setup_id": "setups:nikita"})).setup_versions)

        env = _env(
            await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita", name="Nikita Pro"))
        )

        saved = await setup.get_setup({"setup_id": "setups:nikita"})
        assert env["metadata"]["success"] is True
        assert (saved.name, saved.current_setup_version.content) == ("Nikita Pro", {"branding": 7})
        assert len((await setup.list_setup_versions({"setup_id": "setups:nikita"})).setup_versions) == before + 1

    async def test_publish_draft_keeps_the_name_without_one(self) -> None:
        manager, setup = await self._opened()

        await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita"))

        assert (await setup.get_setup({"setup_id": "setups:nikita"})).name == "Nikita"

    async def test_load_and_get_read_the_published_version_on_request(self) -> None:
        manager, _ = await self._opened()

        draft = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita")))
        published = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita", published=True)))
        keyed = _env(
            await manager.services_manager(LoadServiceAction(setup_id="setups:nikita", key="branding", published=True))
        )
        got = _env(await manager.services_manager(GetServiceAction(setup_id="setups:nikita", published=True)))

        assert (draft["output"], draft["metadata"]["target"]["target"]) == ({"branding": 7}, "draft")
        assert (published["output"], published["metadata"]["target"]["target"]) == ({"branding": True}, "published")
        assert keyed["output"] == {"branding": True}
        assert got["output"]["current_setup_version"]["content_chars"] == len(json.dumps({"branding": True}))
        assert got["metadata"]["target"]["held_by_other_mission"] is False

    @pytest.mark.parametrize(
        "action",
        [
            PatchServiceAction(setup_id="setups:nikita", path="branding", value=8, structure={}),
            UpdateServiceAction(setup_id="setups:nikita", name="Nikita", content={"branding": 9}, structure={}),
            GenerateServiceAction(
                setup_id="setups:nikita",
                brief="a brand",
                sections=[ServiceSection(path="intro", instructions="write intro", summary="the welcome")],
            ),
        ],
        ids=["patch", "update", "generate"],
    )
    async def test_a_draft_write_reports_the_expiry_it_set(self, action: Any) -> None:
        manager, setup = await self._opened()
        manager.bind_writer(_Writer({"intro": ['"Welcome"']}))  # type: ignore[arg-type]
        later = dt.datetime(2099, 1, 1, tzinfo=dt.timezone.utc)
        real = setup.write_revision

        async def renewed(payload: dict[str, Any]) -> SetupWrite:
            return (await real(payload)).model_copy(update={"draft_expires_at": later})

        setup.write_revision = renewed  # type: ignore[method-assign]
        env = _env(await manager.services_manager(action))

        assert env["metadata"]["success"] is True, env
        assert env["metadata"]["target"]["target"] == "draft"
        assert env["metadata"]["target"]["draft_expires_at"] == later.isoformat().replace("+00:00", "Z")

    async def test_a_draft_write_answers_its_expiry(self) -> None:
        setup, _ = _draft_stores()

        write = await setup.write_revision({
            "setup_id": "setups:nikita",
            "name": "Nikita",
            "content": {"draft": 1},
            "draft": True,
            "mission_id": "missions:m1",
        })

        assert write.draft_expires_at is not None
        assert write.draft_expires_at == (await setup.get_setup({"setup_id": "setups:nikita"})).draft_expires_at

    @pytest.mark.parametrize(("seconds", "minutes"), [(30 * 60 + 5, 30), (59, 0), (-10, 0)])
    def test_target_says_the_minutes_left(self, seconds: int, minutes: int) -> None:
        expires = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=seconds)

        dumped = DraftTarget(target="draft", draft_id="v1", draft_expires_at=expires).model_dump(mode="json")

        assert dumped["draft_expires_in_minutes"] == minutes

    def test_target_without_expiry_has_no_minutes(self) -> None:
        assert "draft_expires_in_minutes" not in DraftTarget(target="published").model_dump(exclude_none=True)


@pytest.mark.unit
class TestForeignDraftStaysHidden:
    """A session never learns another session's draft id or mission, and never changes that draft."""

    _manager = staticmethod(TestDraftActions._manager)

    @classmethod
    async def _held_by_m2(cls) -> tuple[ServicesManager, InProcessSetup, str]:
        """Return m1's manager over a service whose draft m2 holds, and that draft's id."""
        _, setup, draft_id = await TestDraftActions._opened("missions:m2")
        return cls._manager(setup, _draft_stores()[1], "missions:m1"), setup, draft_id

    @pytest.mark.parametrize(
        "action",
        [
            OpenDraftServiceAction(setup_id="setups:nikita"),
            PatchServiceAction(setup_id="setups:nikita", path="branding", value=2, structure={}),
            AppendServiceAction(setup_id="setups:nikita", path="extra", value=1, structure={}),
            RemoveServiceAction(setup_id="setups:nikita", path="branding"),
            UpdateStructureServiceAction(setup_id="setups:nikita", entries={"branding": "the brand"}),
            UpdateServiceAction(setup_id="setups:nikita", name="Nikita", content={"x": 1}, structure={}),
            GenerateServiceAction(
                setup_id="setups:nikita",
                brief="a brand",
                sections=[ServiceSection(path="intro", instructions="write intro", summary="the welcome")],
            ),
            PublishDraftServiceAction(setup_id="setups:nikita"),
            DiscardDraftServiceAction(setup_id="setups:nikita"),
        ],
        ids=lambda action: action.action,
    )
    async def test_every_write_is_refused_without_naming_the_draft(self, action: Any) -> None:
        manager, setup, draft_id = await self._held_by_m2()
        manager.bind_writer(_Writer({"intro": ['"Welcome"']}))  # type: ignore[arg-type]
        before = (setup.backend.drafts["setups:nikita"], list(setup.backend.versions["setups:nikita"]))

        answer = await manager.services_manager(action)

        assert _env(answer)["metadata"]["success"] is False
        assert draft_id not in answer
        assert (setup.backend.drafts["setups:nikita"], setup.backend.versions["setups:nikita"]) == before

    @pytest.mark.parametrize("draft_id", ["setup_versions:8f2e4a1b", "setup_versions:⟨8f2e-4a1b⟩"])
    async def test_the_backends_refusal_hides_the_draft_id(self, draft_id: str, caplog: Any) -> None:
        manager, setup, _ = await self._held_by_m2()
        # Horizon's own text (SetupDraftInProgressError).
        text = (
            f"Une autre version de ce service est déjà en cours d'édition (brouillon `{draft_id}`, dernière écriture "
            "`2026-12-23T10:00:00.000Z`, expire à `2026-12-23T11:00:00.000Z`). Ne réessaie pas : demande à "
            "l'utilisateur s'il veut supprimer ce brouillon."
        )
        setup.write_revision = AsyncMock(  # type: ignore[method-assign]
            side_effect=ServerError(f"[UpdateSetup] FAILED_PRECONDITION: {text}")
        )

        with caplog.at_level("INFO"):
            env = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))

        assert env["metadata"]["success"] is False
        assert "8f2e" not in env["error"]
        assert "expire à `2026-12-23T11:00:00.000Z`" in env["error"]
        assert "Ne réessaie pas" in env["error"]
        assert draft_id in caplog.text

    async def test_change_visibility_answers_without_the_draft_fields(self) -> None:
        manager, _, draft_id = await self._held_by_m2()

        answer = await manager.services_manager(ChangeVisibilityAction(setup_id="setups:nikita", visibility="internal"))

        assert _env(answer)["metadata"]["success"] is True
        assert draft_id not in answer
        assert not {"draft_setup_version_id", "draft_mission_id", "draft_expires_at"} & _env(answer)["output"].keys()


@pytest.mark.unit
class TestDraftTraffic:
    """What a draft action asks of the setup service, and how the hour without a write is counted."""

    _manager = staticmethod(TestDraftActions._manager)

    async def test_discard_never_reads_the_drafts_content(self) -> None:
        manager, setup, _ = await TestDraftActions._opened()
        setup.sent()

        await manager.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita"))

        assert setup.sent() == ["GetSetup", "DeleteSetupVersion"]

    async def test_publish_reads_the_draft_once(self) -> None:
        manager, setup, _ = await TestDraftActions._opened()
        setup.sent()

        await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita"))

        assert setup.sent() == ["GetSetup", "GetSetupVersion", "UpdateSetup"]

    async def test_resuming_a_live_draft_writes_nothing_and_keeps_its_expiry(self) -> None:
        manager, setup, draft_id = await TestDraftActions._opened()
        setup.age_draft("setups:nikita", 1800)
        expires = (await setup.get_setup({"setup_id": "setups:nikita"})).draft_expires_at
        setup.sent()

        env = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))

        assert setup.sent() == ["GetSetup"]
        assert expires is not None
        assert env["output"]["draft_id"] == draft_id
        assert env["output"]["expires_at"] == expires.isoformat()
        assert env["output"]["expires_in_minutes"] in {29, 30}
        assert env["metadata"]["target"]["draft_id"] == draft_id

    @pytest.mark.parametrize(("age", "renewed"), [(2940, False), (3060, True), (3590, True)])
    async def test_resuming_renews_the_hour_only_near_its_end(self, age: int, renewed: bool) -> None:
        """The hour is renewed under 10 minutes left (3000 s of age), so no other mission takes the draft next."""
        manager, setup, draft_id = await TestDraftActions._opened()
        await TestDraftLifecycle._edit(manager, 5)
        setup.age_draft("setups:nikita", age)
        setup.sent()

        output = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))["output"]

        assert setup.sent() == (["GetSetup", "GetSetupVersion", "UpdateSetup"] if renewed else ["GetSetup"])
        assert (output["draft_id"], output["resumed"]) == (draft_id, True)
        assert (output["expires_in_minutes"] >= 58) is renewed
        assert (await setup.get_setup_version({"setup_version_id": draft_id})).content == {"branding": 5}

    async def test_resuming_an_expired_draft_renews_it_with_its_content(self) -> None:
        manager, setup, draft_id = await TestDraftActions._opened()
        await TestDraftLifecycle._edit(manager, 5)
        setup.age_draft("setups:nikita", 3601)

        env = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))

        assert env["output"]["draft_id"] == draft_id
        assert env["output"]["expires_in_minutes"] >= 58
        assert (await setup.get_setup_version({"setup_version_id": draft_id})).content == {"branding": 5}

    async def test_each_write_renews_the_hour(self) -> None:
        manager, setup, _ = await TestDraftActions._opened()
        setup.age_draft("setups:nikita", 3000)

        env = _env(
            await manager.services_manager(
                PatchServiceAction(setup_id="setups:nikita", path="branding", value=2, structure={})
            )
        )

        assert env["metadata"]["target"]["draft_expires_in_minutes"] >= 58

    @pytest.mark.parametrize(("age", "taken"), [(3500, False), (3601, True)])
    async def test_another_mission_takes_over_only_once_the_hour_is_past(self, age: int, taken: bool) -> None:
        _, setup, draft_id = await TestDraftActions._opened("missions:m2")
        setup.age_draft("setups:nikita", age)

        env = _env(
            await self._manager(setup, _draft_stores()[1]).services_manager(
                OpenDraftServiceAction(setup_id="setups:nikita")
            )
        )

        assert env["metadata"]["success"] is taken
        saved = await setup.get_setup({"setup_id": "setups:nikita"})
        assert saved.draft_mission_id == ("missions:m1" if taken else "missions:m2")
        assert (saved.draft_setup_version_id == draft_id) is not taken

    async def test_500_products_in_several_calls_give_one_published_version(self) -> None:
        """DEV-941's acceptance: a large catalog written part by part never piles up versions."""
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        products = [{"sku": f"P{n:03d}", "name": f"product {n}", "price": n / 4} for n in range(500)]
        await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        await manager.services_manager(
            PatchServiceAction(
                setup_id="setups:nikita", path="branding", value=[], structure={"branding": "the products"}
            )
        )

        for start in range(0, 500, 50):
            env = _env(
                await manager.services_manager(
                    AppendServiceAction(
                        setup_id="setups:nikita", path="branding", items=products[start : start + 50], structure={}
                    )
                )
            )
            assert env["metadata"]["success"] is True, env
        during = await setup.get_setup({"setup_id": "setups:nikita"})
        await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita"))

        after = await setup.get_setup({"setup_id": "setups:nikita"})
        assert during.current_setup_version.content == {"branding": True}
        assert after.current_setup_version.content == {"branding": products}
        assert after.draft_setup_version_id is None
        assert (await setup.list_setup_versions({"setup_id": "setups:nikita"})).total_count == 2


@pytest.mark.unit
class TestDraftHonestAnswers:
    """What a draft action answers is what the setup service holds: nothing lost, applied or refused in silence."""

    _manager = staticmethod(TestDraftActions._manager)

    @staticmethod
    async def _described(setup: InProcessSetup) -> None:
        """Publish a version of the service with a documentation and a map."""
        await setup.write_revision({
            "setup_id": "setups:nikita",
            "name": "Nikita",
            "content": {"branding": True, "tone": "warm"},
            "documentation": "the house voice",
            "structure": {"tone": "how it speaks"},
        })

    async def test_open_draft_carries_the_whole_published_version(self) -> None:
        setup, registry = _draft_stores()
        await self._described(setup)

        env = _env(
            await self._manager(setup, registry).services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        )

        draft = await setup.get_setup_version({"setup_version_id": env["output"]["draft_id"]})
        assert draft.draft is True
        assert draft.content == {"branding": True, "tone": "warm"}
        assert draft.documentation == "the house voice"
        assert draft.structure == {"tone": "how it speaks"}

    @pytest.mark.parametrize("current", [True, False])
    async def test_publish_carries_the_whole_draft_and_activates_it_only_on_request(self, current: bool) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        await self._described(setup)
        served = (await setup.get_setup({"setup_id": "setups:nikita"})).current_setup_version.id
        await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        await manager.services_manager(
            UpdateServiceAction(
                setup_id="setups:nikita",
                name="Nikita",
                content={"tone": "cold"},
                documentation="the new voice",
                structure={"tone": "how it now speaks"},
            )
        )

        env = _env(
            await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita", set_as_current=current))
        )

        version = await setup.get_setup_version({"setup_version_id": env["output"]["setup_version_id"]})
        saved = await setup.get_setup({"setup_id": "setups:nikita"})
        assert version.draft is False
        assert version.content == {"tone": "cold"}
        assert version.documentation == "the new voice"
        assert version.structure == {"tone": "how it now speaks"}
        assert saved.current_setup_version.id == (version.id if current else served)

    async def test_open_draft_says_whether_it_resumes(self) -> None:
        manager, setup, draft_id = await TestDraftActions._opened()
        action = OpenDraftServiceAction(setup_id="setups:nikita")

        live = _env(await manager.services_manager(action))["output"]
        setup.age_draft("setups:nikita", 3601)
        expired = _env(await manager.services_manager(action))["output"]
        await manager.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita"))
        new = _env(await manager.services_manager(action))["output"]

        assert [live["resumed"], expired["resumed"], new["resumed"]] == [True, True, False]
        assert live["draft_id"] == expired["draft_id"] == draft_id != new["draft_id"]

    async def test_a_mission_reopening_after_losing_its_draft_is_told_it_is_new(self) -> None:
        manager, setup, _ = await TestDraftActions._opened()
        await TestDraftLifecycle._edit(manager, 5)
        setup.age_draft("setups:nikita", 3601)
        other = self._manager(setup, _draft_stores()[1], "missions:m2")
        await other.services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        await other.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita"))

        env = _env(await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita")))

        assert env["output"]["resumed"] is False
        assert (await setup.get_setup_version({"setup_version_id": env["output"]["draft_id"]})).content == {
            "branding": True
        }

    async def test_a_lost_draft_refuses_the_next_plain_write_once(self) -> None:
        manager, setup, _ = await TestDraftActions._opened()
        setup.age_draft("setups:nikita", 3601)
        other = self._manager(setup, _draft_stores()[1], "missions:m2")
        await other.services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))
        await other.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita"))
        setup.backend.caller_mission = "missions:m1"
        patch = PatchServiceAction(setup_id="setups:nikita", path="branding", value=8, structure={})

        first = _env(await manager.services_manager(patch))
        between = (await setup.get_setup({"setup_id": "setups:nikita"})).current_setup_version.content
        second = _env(await manager.services_manager(patch))

        assert first["metadata"]["success"] is False
        assert "Read the service again (get)" in first["error"]
        assert between == {"branding": True}
        assert second["metadata"]["success"] is True, second

    @pytest.mark.parametrize("current", [True, False])
    async def test_a_publish_whose_answer_is_lost_answers_the_version_it_cut(self, current: bool) -> None:
        manager, setup, draft_id = await TestDraftActions._opened()
        await TestDraftLifecycle._edit(manager, 5)
        setup.stub.lose_answer.add("UpdateSetup")

        env = _env(
            await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita", set_as_current=current))
        )

        versions = await setup.list_setup_versions({"setup_id": "setups:nikita"})
        assert env["metadata"]["success"] is True, env
        assert env["output"]["setup_version_id"] == draft_id
        assert env["output"]["version"] == versions.setup_versions[0].version
        assert versions.total_count == 2

    async def test_a_discard_whose_answer_is_lost_succeeds(self) -> None:
        manager, setup, draft_id = await TestDraftActions._opened()
        setup.stub.lose_answer.add("DeleteSetupVersion")

        env = _env(await manager.services_manager(DiscardDraftServiceAction(setup_id="setups:nikita")))

        assert env["metadata"]["success"] is True, env
        assert env["output"]["discarded"] == draft_id
        assert not setup.backend.drafts

    async def test_publishing_a_draft_replaced_meanwhile_is_refused_and_publishes_nothing(self) -> None:
        manager, setup, _ = await TestDraftActions._opened()
        real = setup.write_revision

        async def replaced_first(payload: dict[str, Any]) -> SetupWrite:
            setup.backend.drafts.pop("setups:nikita")
            return await real(payload)

        setup.write_revision = replaced_first  # type: ignore[method-assign]

        env = _env(await manager.services_manager(PublishDraftServiceAction(setup_id="setups:nikita")))

        assert env["metadata"]["success"] is False
        assert "the draft of setups:nikita no longer exists" in env["error"]
        assert (await setup.list_setup_versions({"setup_id": "setups:nikita"})).total_count == 1

    async def test_a_read_racing_a_discard_answers_a_clear_refusal(self) -> None:
        manager, setup, draft_id = await TestDraftActions._opened()
        real = setup.get_setup

        async def closed_after(payload: dict[str, Any]) -> Any:
            answer = await real(payload)
            setup.backend.drafts.pop("setups:nikita", None)
            return answer

        setup.get_setup = closed_after  # type: ignore[method-assign]

        env = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita")))

        assert env["metadata"]["success"] is False
        assert "read the service again with 'get'" in env["error"]
        assert "gRPC" not in env["error"]
        assert draft_id not in env["error"]

    @pytest.mark.parametrize("drafted", [True, False])
    async def test_removing_the_last_key_is_refused_and_changes_nothing(self, drafted: bool) -> None:
        setup, registry = _draft_stores()
        manager = self._manager(setup, registry)
        if drafted:
            await manager.services_manager(OpenDraftServiceAction(setup_id="setups:nikita"))

        env = _env(
            await manager.services_manager(RemoveServiceAction(setup_id="setups:nikita", path="branding"))
        )

        assert env["metadata"]["success"] is False
        assert "keep at least one key" in env["error"]
        loaded = _env(await manager.services_manager(LoadServiceAction(setup_id="setups:nikita")))
        assert loaded["output"] == {"branding": True}

    async def test_set_version_says_another_mission_holds_a_draft(self) -> None:
        _, setup, draft_id = await TestDraftActions._opened("missions:m2")

        answer = await self._manager(setup, _draft_stores()[1]).services_manager(
            SetServiceVersionAction(setup_id="setups:nikita", setup_version_id="setup_versions:nikita")
        )

        assert _env(answer)["metadata"]["success"] is True
        assert _env(answer)["metadata"]["target"]["held_by_other_mission"] is True
        assert draft_id not in answer

    async def test_generate_on_a_held_service_calls_no_writer(self) -> None:
        _, setup, _ = await TestDraftActions._opened("missions:m2")
        manager = self._manager(setup, _draft_stores()[1])
        writer = _Writer({"intro": ['"Welcome"']})
        writer.ainvoke_stream = Mock(side_effect=AssertionError("a section was written"))  # type: ignore[method-assign]
        manager.bind_writer(writer)  # type: ignore[arg-type]

        env = _env(
            await manager.services_manager(
                GenerateServiceAction(
                    setup_id="setups:nikita",
                    brief="a brand",
                    sections=[ServiceSection(path="intro", instructions="write intro", summary="the welcome")],
                )
            )
        )

        assert env["metadata"]["success"] is False
        assert "another mission holds a draft of setups:nikita" in env["error"]
        writer.ainvoke_stream.assert_not_called()

    @pytest.mark.parametrize(
        "action",
        [
            UpdateServiceAction(setup_id="setups:nikita", name="Renamed", content={"x": 1}, structure={}),
            PatchServiceAction(
                setup_id="setups:nikita", path="branding", value=2, structure={}, setup_version_id="setup_versions:nikita"
            ),
        ],
        ids=["rename", "version-id"],
    )
    async def test_a_refusal_known_from_the_setup_never_downloads_the_draft(self, action: Any) -> None:
        manager, setup, _ = await TestDraftActions._opened()
        setup.sent()

        env = _env(await manager.services_manager(action))

        assert env["metadata"]["success"] is False
        assert setup.sent() == ["GetSetup"]
