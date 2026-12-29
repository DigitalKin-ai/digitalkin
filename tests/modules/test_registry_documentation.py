"""Registration payload of a module: the enforced documentation, its trigger table and the seven schemas.

Built from a real module with real trigger handlers (``tests/modules/_test_base_module.py``), then sent
through the real ``RegisterModuleRequest`` protobuf and its ``protovalidate`` rules, which is where the
registry reads it.
"""

import asyncio
import json
from pathlib import Path
from typing import Any, ClassVar

import protovalidate
import pytest
from agentic_mesh_protocol.registry.v1 import registry_dto_pb2
from google.protobuf import json_format
from tests.modules._test_base_module import LcAlphaInput, LcHarness

from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.services.registry import ModuleInfo, RegistryModuleType
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.archetype_module import ArchetypeModule
from digitalkin.modules.tool_module import ToolModule
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.cost.cost_strategy import CostConfig
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.registry.exceptions import RegistryServiceError

pytestmark = [pytest.mark.comp_modules]


@pytest.fixture(autouse=True)
def _isolated_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Local services write next to the working directory."""
    monkeypatch.chdir(tmp_path)


class LcRegistration:
    """Builds modules as they are at registration time."""

    schema_readers: ClassVar[dict[str, str]] = {
        "input_schema": "input",
        "output_schema": "output",
        "setup_schema": "setup",
        "secret_schema": "secret",
        "config_setup_schema": "config_setup",
        "cost_schema": "cost",
    }

    @staticmethod
    def module_cls(base: type[BaseModule] = BaseModule, **attributes: Any) -> type[BaseModule]:
        """A harness module with class attributes replaced.

        Returns:
            The module class.
        """
        return type("RegisteredModule", (LcHarness.module_cls(base),), attributes)

    @staticmethod
    async def published(module_cls: type[BaseModule]) -> dict[str, dict[str, Any]]:
        """Every schema the module serves in ``llm_format``, keyed like the registration request.

        Returns:
            The parsed schemas.
        """
        return {
            "input_schema": json.loads(await module_cls.get_input_format(llm_format=True)),
            "select_input_schema": json.loads(await module_cls.get_select_input_format()),
            "output_schema": json.loads(await module_cls.get_output_format(llm_format=True)),
            "setup_schema": json.loads(await module_cls.get_setup_format(llm_format=True)),
            "secret_schema": json.loads(await module_cls.get_secret_format(llm_format=True)),
            "config_setup_schema": json.loads(await module_cls.get_config_setup_format(llm_format=True)),
            "cost_schema": json.loads(await module_cls.get_cost_format(llm_format=True)),
        }


@pytest.mark.contract
class TestDocumentation:
    """``build_registry_documentation``: author description, then the table of the module's own triggers."""

    def test_description_then_triggers_sorted_by_protocol_without_the_sdk_healthchecks(self) -> None:
        """``lc_beta`` was registered first and has no description: it comes second, described by its protocol."""
        assert LcHarness.module_cls().build_registry_documentation() == (
            "Runs the lifecycle test triggers.\n"
            "\n"
            "## Triggers\n"
            "\n"
            "| Trigger | Description |\n"
            "| --- | --- |\n"
            "| lc_alpha | Echo a message. |\n"
            "| lc_beta | lc_beta |"
        )

    def test_a_protocol_with_two_handlers_is_listed_once(self) -> None:
        module_cls = LcHarness.module_cls()

        class SecondAlpha(TriggerHandler):
            protocol = "lc_alpha"
            description = "Never shown: the first registered handler describes the protocol."
            input_format = LcAlphaInput

            async def handle(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
                """Never dispatched."""

        module_cls.register(SecondAlpha)

        assert module_cls.build_registry_documentation().splitlines()[6:] == [
            "| lc_alpha | Echo a message. |",
            "| lc_beta | lc_beta |",
        ]

    def test_a_module_without_own_trigger_says_so(self) -> None:
        module_cls = LcHarness.module_cls()
        for protocol in ("lc_alpha", "lc_beta"):
            del module_cls.triggers_discoverer._trigger_handlers_cls[protocol]

        assert module_cls.build_registry_documentation() == (
            "Runs the lifecycle test triggers.\n\n## Triggers\n\n_No triggers._"
        )

    @pytest.mark.parametrize(
        ("description", "metadata", "first_line"),
        [
            ("  Summarises contracts.\n", {"description": "From metadata."}, "Summarises contracts."),
            ("", {"description": "  From metadata.  "}, "From metadata."),
            ("Class wins.", {}, "Class wins."),
        ],
    )
    def test_class_description_wins_over_metadata_and_is_stripped(
        self, description: str, metadata: dict[str, str], first_line: str
    ) -> None:
        module_cls = LcRegistration.module_cls(description=description, metadata=metadata)

        documentation = module_cls.build_registry_documentation()

        assert documentation.split("\n\n## Triggers\n\n")[0] == first_line

    @pytest.mark.parametrize(
        ("description", "metadata"),
        [("", {}), ("  \n\t", {}), ("", {"description": "  "}), ("", {"module_id": "modules:lc"})],
    )
    def test_a_module_without_description_cannot_be_documented(
        self, description: str, metadata: dict[str, str]
    ) -> None:
        """Blank counts as absent, in the class attribute and in the metadata alike; the error names the class."""
        module_cls = LcRegistration.module_cls(description=description, metadata=metadata)

        with pytest.raises(ValueError, match=r"^RegisteredModule must define a non-empty 'description'"):
            module_cls.build_registry_documentation()


@pytest.mark.contract
class TestRegistrySchemas:
    """``build_registry_schemas``: every schema ``ModuleService`` serves but the user-info one."""

    async def test_each_request_field_holds_the_llm_form_the_module_serves(self) -> None:
        """All seven, compared one to one: a swap between two fields (setup / config setup) must show."""
        module_cls = LcRegistration.module_cls(
            services_config_params={
                "cost": {
                    "config": {"search": CostConfig(cost_name="search", cost_type="API_CALL", unit="call", rate=0.5)}
                }
            }
        )

        schemas = await module_cls.build_registry_schemas()

        assert list(schemas) == [
            "input_schema",
            "select_input_schema",
            "output_schema",
            "setup_schema",
            "secret_schema",
            "config_setup_schema",
            "cost_schema",
        ]
        assert schemas == await LcRegistration.published(module_cls)
        assert len({json.dumps(schema, sort_keys=True) for schema in schemas.values()}) == 7
        assert list(schemas["secret_schema"]) == ["json_schema", "ui_schema"]
        assert list(schemas["config_setup_schema"]) == ["json_schema", "ui_schema"]
        assert list(schemas["setup_schema"]) == ["json_schema"]
        assert "timeout" in schemas["config_setup_schema"]["json_schema"]["properties"]
        assert "timeout" not in schemas["setup_schema"]["json_schema"]["properties"]

    @pytest.mark.parametrize(
        ("undeclared", "emptied"),
        [
            ({"secret_format": None}, {"secret_schema"}),
            ({"setup_format": None}, {"setup_schema", "config_setup_schema"}),
            ({"input_format": None, "output_format": None}, {"input_schema", "output_schema"}),
            ({"select_format": None}, {"select_input_schema"}),
        ],
    )
    async def test_an_undeclared_schema_is_sent_empty_and_the_others_whole(
        self, undeclared: dict[str, None], emptied: set[str], caplog: pytest.LogCaptureFixture
    ) -> None:
        """The registry requires each field: registration goes through, and nothing is logged as an error."""
        reference = await LcHarness.module_cls().build_registry_schemas()
        module_cls = LcRegistration.module_cls(**undeclared)

        with caplog.at_level("DEBUG", logger="digitalkin"):
            schemas = await module_cls.build_registry_schemas()

        emptied |= {"cost_schema"}
        assert {name for name, schema in schemas.items() if schema == {}} == emptied
        assert {name: schema for name, schema in schemas.items() if name not in emptied} == {
            name: schema for name, schema in reference.items() if name not in emptied
        }
        assert [record for record in caplog.records if record.levelname == "ERROR"] == []
        logged = {record.args[0] for record in caplog.records if "sent empty" in record.msg}
        assert logged == emptied - {"cost_schema", "select_input_schema"}

    async def test_a_schema_that_fails_to_build_is_sent_empty_and_logged_as_an_error(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        async def broken(*, llm_format: bool) -> str:  # ruff: ignore[unused-async]
            msg = f"recursive model (llm_format={llm_format})"
            raise RecursionError(msg)

        reference = await LcHarness.module_cls().build_registry_schemas()
        module_cls = LcRegistration.module_cls(get_output_format=broken)

        with caplog.at_level("INFO", logger="digitalkin"):
            schemas = await module_cls.build_registry_schemas()

        assert schemas == {**reference, "output_schema": {}}
        (record,) = [record for record in caplog.records if record.levelname == "ERROR"]
        assert record.getMessage() == (
            "Registry schema output_schema of RegisteredModule could not be built, sent empty: "
            "RecursionError('recursive model (llm_format=True)')"
        )

    async def test_a_cancellation_during_the_build_is_not_swallowed_as_an_empty_schema(self) -> None:
        async def cancelled(*, llm_format: bool) -> str:  # ruff: ignore[unused-async]
            raise asyncio.CancelledError

        module_cls = LcRegistration.module_cls(get_setup_format=cancelled)

        with pytest.raises(asyncio.CancelledError):
            await module_cls.build_registry_schemas()


@pytest.mark.contract
class TestRegisterModuleRequest:
    """The payload inside the real protobuf request, under the registry's validation rules."""

    @staticmethod
    async def request(module_cls: type[BaseModule]) -> registry_dto_pb2.RegisterModuleRequest:
        """Build, serialize and parse back the registration request of ``module_cls``.

        Returns:
            The request as the registry receives it.
        """
        request = registry_dto_pb2.RegisterModuleRequest(
            module_id="modules:lc",
            address="localhost",
            port=50051,
            version="1.0.0",
            type="SERVICE",
            documentation=module_cls.build_registry_documentation(),
        )
        json_format.ParseDict(await module_cls.build_registry_schemas(), request)
        return registry_dto_pb2.RegisterModuleRequest.FromString(request.SerializeToString())

    async def test_a_full_module_passes_validation_and_its_schemas_survive_the_struct_round_trip(self) -> None:
        module_cls = LcRegistration.module_cls(
            services_config_params={
                "cost": {
                    "config": {
                        "search": CostConfig(cost_name="search", cost_type="API_CALL", unit="call", rate=0.000003)
                    }
                }
            }
        )

        request = await self.request(module_cls)

        assert protovalidate.collect_violations(request) == []
        received = json_format.MessageToDict(request, preserving_proto_field_name=True)
        assert {name: received[name] for name in await module_cls.build_registry_schemas()} == (
            await module_cls.build_registry_schemas()
        )
        assert received["cost_schema"]["json_schema"]["costs"]["search"]["rate"] == pytest.approx(0.000003, rel=1e-12)
        assert received["documentation"].startswith("Runs the lifecycle test triggers.\n\n## Triggers\n\n| Trigger |")

    async def test_a_module_declaring_no_format_at_all_still_registers(self) -> None:
        """Every schema field is required by the registry: undeclared ones go as present, empty objects."""
        module_cls = LcRegistration.module_cls(
            input_format=None, output_format=None, setup_format=None, secret_format=None, select_format=None
        )

        request = await self.request(module_cls)

        assert protovalidate.collect_violations(request) == []
        received = json_format.MessageToDict(request, preserving_proto_field_name=True)
        names = (*LcRegistration.schema_readers, "select_input_schema")
        assert all(request.HasField(name) for name in names)
        assert {name: received[name] for name in names} == {key: {} for key in names}

    async def test_a_request_without_the_schema_fields_is_what_validation_refuses(self) -> None:
        """Guards the test above: the rules really require the fields ``build_registry_schemas`` fills."""
        request = registry_dto_pb2.RegisterModuleRequest(
            module_id="modules:lc", address="localhost", port=50051, version="1.0.0", type="SERVICE"
        )

        violated = {
            violation.proto.field.elements[0].field_name for violation in protovalidate.collect_violations(request)
        }

        assert violated >= {"input_schema", "output_schema", "setup_schema", "secret_schema"}


@pytest.mark.unit
class TestLocalRegistration:
    """The payload handed to the LOCAL registry, and the type each module base registers as."""

    @pytest.mark.parametrize(
        ("base", "module_type"),
        [
            (ToolModule, RegistryModuleType.TOOL_MODULE),
            (ArchetypeModule, RegistryModuleType.ARCHETYPE),
        ],
    )
    async def test_default_registry_keeps_documentation_type_and_address(
        self, base: type[BaseModule], module_type: RegistryModuleType
    ) -> None:
        module_cls = LcHarness.module_cls(base)
        registry = DefaultRegistry("missions:lc", "setups:lc", "setup_versions:lc")
        registry.add_module(ModuleInfo(module_id="modules:lc", module_name="lc", module_type=module_type))
        documentation = module_cls.build_registry_documentation()

        registered = await registry.register(
            "modules:lc",
            "10.0.0.7",
            50061,
            "1.0.7",
            module_type=module_cls.registry_type,
            documentation=documentation,
            schemas=await module_cls.build_registry_schemas(),
        )
        found = await registry.discover_by_id("modules:lc")

        assert module_cls.registry_type is module_type
        assert registered == found
        assert (found.module_id, found.address, found.port, found.version) == ("modules:lc", "10.0.0.7", 50061, "1.0.7")
        assert found.module_type == module_type
        assert found.documentation == documentation
        # Registration leaves the catalog row's status alone, as the registry service does.
        assert found.status is None

    async def test_a_base_module_declares_no_type_and_its_registration_is_refused(self) -> None:
        """The registry refuses an UNSPECIFIED type: only a ``ToolModule`` or an ``ArchetypeModule`` registers."""
        module_cls = LcHarness.module_cls(BaseModule)
        registry = DefaultRegistry("missions:lc", "setups:lc", "setup_versions:lc")
        registry.add_module(ModuleInfo(module_id="modules:lc", module_name="lc"))

        with pytest.raises(RegistryServiceError, match="module_type UNSPECIFIED"):
            await registry.register(
                "modules:lc",
                "10.0.0.7",
                50061,
                "1.0.7",
                module_type=module_cls.registry_type,
                documentation=module_cls.build_registry_documentation(),
                schemas=await module_cls.build_registry_schemas(),
            )

        assert module_cls.registry_type is RegistryModuleType.UNSPECIFIED
        assert (await registry.discover_by_id("modules:lc")).address == ""

    async def test_re_registering_without_documentation_keeps_the_previous_one(self) -> None:
        registry = DefaultRegistry("missions:lc", "setups:lc", "setup_versions:lc")
        schemas = await LcHarness.module_cls(ToolModule).build_registry_schemas()
        for module_id in ("modules:lc", "modules:other"):
            registry.add_module(
                ModuleInfo(module_id=module_id, module_name=module_id, module_type=RegistryModuleType.TOOL_MODULE)
            )
        await registry.register(
            "modules:lc", "10.0.0.7", 50061, "1.0.7", RegistryModuleType.TOOL_MODULE, "indexed docs", schemas
        )
        await registry.register(
            "modules:other", "10.0.0.8", 50062, "0.1.0", RegistryModuleType.TOOL_MODULE, "other docs", schemas
        )

        await registry.register("modules:lc", "10.0.0.9", 50063, "1.0.8", RegistryModuleType.TOOL_MODULE, "", schemas)
        found = await registry.discover_by_id("modules:lc")

        assert (found.address, found.port, found.version) == ("10.0.0.9", 50063, "1.0.8")
        assert (found.documentation, found.module_type) == ("indexed docs", RegistryModuleType.TOOL_MODULE)
        assert (await registry.discover_by_id("modules:other")).documentation == "other docs"
