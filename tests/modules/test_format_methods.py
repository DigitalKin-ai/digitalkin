"""``BaseModule.get_*_format``: the schemas a module publishes, read back as a consumer reads them.

A real module (``tests/modules/_test_base_module.py``) with two triggers, a setup holding plain, config-only,
hidden and dynamic fields, and two cost entries publishes its formats; each test parses the JSON string and
checks the whole relevant part of it, in raw and in ``llm_format`` form.
"""

import json
from typing import Annotated, Any, ClassVar

import pytest
from pydantic import BaseModel, Field
from tests.modules._test_base_module import LcHarness

from digitalkin.models.module.module_types import SetupModel
from digitalkin.models.module.select_schema import SelectSchema
from digitalkin.modules._base_module import BaseModule
from digitalkin.services.cost.cost_strategy import CostConfig
from digitalkin.utils import Dynamic

pytestmark = [pytest.mark.comp_modules]


class _Models:
    """What a remote catalogue answers, changed by a test between two schema reads."""

    available: ClassVar[list[str]] = ["small"]

    @classmethod
    async def fetch(cls) -> list[str]:
        """Fetcher of the ``model`` field.

        Returns:
            The models available now.
        """
        return list(cls.available)


class _FormatSetup(SetupModel):
    """Plain, config-only (dynamic, with a widget), widget-only and hidden fields."""

    name: str = Field(default="plain")
    model: Annotated[str, Dynamic(enum=_Models.fetch)] = Field(
        default="small", json_schema_extra={"config": True, "ui:widget": "select"}
    )
    notes: str = Field(default="", json_schema_extra={"ui:widget": "textarea"})
    internal: str = Field(default="", json_schema_extra={"ui:widget": "hidden"})


class _LiveSetup(SetupModel):
    """Two fields fed by the catalogue: one asked at config time only, one also part of the runtime setup."""

    model: Annotated[str, Dynamic(enum=_Models.fetch)] = Field(default="small", json_schema_extra={"config": True})
    voice: Annotated[str, Dynamic(enum=_Models.fetch)] = Field(default="small")


class _FormatSecret(BaseModel):
    """Two secrets, one with a widget."""

    api_key: str = Field(default="", json_schema_extra={"ui:widget": "password"})
    region: str = Field(default="eu")


class _Formats:
    """Builds the module under test and reads its formats."""

    @staticmethod
    def module_cls(**attributes: Any) -> type[BaseModule]:
        """A harness module publishing ``_FormatSetup`` / ``_FormatSecret`` and two costs.

        Returns:
            The module class.
        """
        return type(
            "FormatModule",
            (LcHarness.module_cls(),),
            {
                "setup_format": _FormatSetup,
                "secret_format": _FormatSecret,
                "services_config_params": {
                    "cost": {
                        "config": {
                            "llm_in": CostConfig(
                                cost_name="input tokens",
                                cost_type="TOKEN_INPUT",
                                description="Prompt tokens",
                                unit="token",
                                rate=0.000003,
                            ),
                            "search": CostConfig(cost_name="search call", cost_type="API_CALL", unit="call", rate=0.01),
                            "cache_hit": CostConfig(cost_name="cache hit", cost_type="OTHER", unit="call", rate=0.0),
                        }
                    }
                },
                **attributes,
            },
        )

    @staticmethod
    def reader(module_cls: type[BaseModule], name: str) -> Any:
        """The ``get_<name>_format`` classmethod of a module.

        Returns:
            The bound method.
        """
        return {
            "input": module_cls.get_input_format,
            "output": module_cls.get_output_format,
            "setup": module_cls.get_setup_format,
            "config_setup": module_cls.get_config_setup_format,
            "secret": module_cls.get_secret_format,
            "cost": module_cls.get_cost_format,
        }[name]

    @classmethod
    async def read(cls, module_cls: type[BaseModule], name: str, *, llm_format: bool) -> dict[str, Any]:
        """Parse one published format.

        Returns:
            The parsed JSON.
        """
        return json.loads(await cls.reader(module_cls, name)(llm_format=llm_format))

    @classmethod
    def ui_keys(cls, node: Any) -> list[str]:
        """Every ``ui:*`` key found anywhere in a schema.

        Returns:
            The keys.
        """
        if isinstance(node, dict):
            return [key for key in node if key.startswith("ui:")] + [
                found for value in node.values() for found in cls.ui_keys(value)
            ]
        if isinstance(node, list):
            return [found for value in node for found in cls.ui_keys(value)]
        return []


@pytest.fixture(autouse=True)
def _catalogue() -> None:
    """Each test starts from the one-model catalogue."""
    _Models.available = ["small"]


@pytest.mark.contract
class TestInputAndOutputFormats:
    """The module's triggers plus the SDK utility protocols, as one discriminated union under ``root``."""

    @pytest.mark.parametrize("discover", [True, False])
    async def test_input_union_is_the_module_triggers_then_the_healthchecks(self, discover: bool) -> None:
        """Published the same before and after ``discover()``: schema serving does not depend on it."""
        module_cls = LcHarness.module_cls(discover=discover)

        schema = await _Formats.read(module_cls, "input", llm_format=False)

        assert schema["title"] == "LcInputUtilities"
        assert schema["required"] == ["root"]
        assert schema["properties"]["root"]["discriminator"] == {
            "propertyName": "protocol",
            "mapping": {
                "lc_alpha": "#/$defs/LcAlphaInput",
                "lc_beta": "#/$defs/LcBetaInput",
                "healthcheck_ping": "#/$defs/HealthcheckPingInput",
                "healthcheck_services": "#/$defs/HealthcheckServicesInput",
                "healthcheck_status": "#/$defs/HealthcheckStatusInput",
            },
        }
        assert [ref["$ref"] for ref in schema["properties"]["root"]["oneOf"]] == [
            "#/$defs/LcAlphaInput",
            "#/$defs/LcBetaInput",
            "#/$defs/HealthcheckPingInput",
            "#/$defs/HealthcheckServicesInput",
            "#/$defs/HealthcheckStatusInput",
        ]
        assert schema["$defs"]["LcBetaInput"]["properties"]["count"] == {
            "default": 0,
            "title": "Count",
            "type": "integer",
        }

    async def test_input_advertises_optional_cost_limits_of_both_kinds(self) -> None:
        schema = await _Formats.read(LcHarness.module_cls(), "input", llm_format=False)

        limits = schema["properties"]["cost_limits"]
        assert limits["default"] is None
        assert limits["anyOf"][0]["items"]["discriminator"]["mapping"] == {
            "amount": "#/$defs/AmountLimit",
            "quantity": "#/$defs/QuantityLimit",
        }
        assert limits["anyOf"][1] == {"type": "null"}
        assert "cost_limits" not in schema["required"]

    async def test_display_name_is_published_on_the_trigger_and_never_as_a_parameter(self) -> None:
        schema = await _Formats.read(LcHarness.module_cls(), "input", llm_format=False)

        assert {
            name: definition.get("display_name")
            for name, definition in schema["$defs"].items()
            if name.startswith(("Lc", "Healthcheck"))
        } == {
            "LcAlphaInput": "Echo",
            "LcBetaInput": "Double",
            "HealthcheckPingInput": None,
            "HealthcheckServicesInput": None,
            "HealthcheckStatusInput": None,
        }
        assert "display_name" not in schema["$defs"]["LcAlphaInput"]["properties"]

    async def test_output_union_adds_the_frames_a_module_emits_and_not_the_gateway_s(self) -> None:
        schema = await _Formats.read(LcHarness.module_cls(), "output", llm_format=False)

        mapping = schema["properties"]["root"]["discriminator"]["mapping"]
        assert schema["title"] == "LcOutputUtilities"
        assert {protocol: mapping.get(protocol) for protocol in ("lc_alpha", "lc_beta")} == {
            "lc_alpha": "#/$defs/LcAlphaOutput",
            "lc_beta": "#/$defs/LcBetaOutput",
        }
        assert {"stream.end", "stream.cancelled", "healthcheck_ping", "healthcheck_services", "healthcheck_status"} <= (
            set(mapping)
        )
        assert set(mapping).isdisjoint({"stream.start", "stream.error", "stream.init", "stream.resume"})
        assert "cost_limits" not in schema["properties"]

    @pytest.mark.parametrize("name", ["input", "output"])
    async def test_llm_format_wraps_the_same_schema_definitions_included(self, name: str) -> None:
        """Tool extraction reads the triggers from ``$defs``: the LLM form must keep them."""
        module_cls = LcHarness.module_cls()

        raw = await _Formats.read(module_cls, name, llm_format=False)
        llm = await _Formats.read(module_cls, name, llm_format=True)

        assert list(llm) == ["json_schema"]
        assert llm["json_schema"] == raw
        assert len(raw["$defs"]) >= 5


@pytest.mark.contract
class TestSetupFormats:
    """Config-setup form: config fields in, hidden ones out. Runtime setup: the reverse."""

    async def test_config_setup_form_shows_config_fields_and_hides_runtime_only_ones(self) -> None:
        schema = await _Formats.read(_Formats.module_cls(), "config_setup", llm_format=False)

        assert schema["properties"] == {
            "name": {"default": "plain", "title": "Name", "type": "string"},
            "model": {
                "config": True,
                "default": "small",
                "enum": ["small"],
                "title": "Model",
                "type": "string",
                "ui:widget": "select",
            },
            "notes": {"default": "", "title": "Notes", "type": "string", "ui:widget": "textarea"},
        }

    async def test_runtime_setup_shows_hidden_fields_and_hides_config_only_ones(self) -> None:
        schema = await _Formats.read(_Formats.module_cls(), "setup", llm_format=False)

        assert list(schema["properties"]) == ["resolved_tools", "name", "notes", "internal"]
        assert schema["properties"]["internal"] == {
            "default": "",
            "title": "Internal",
            "type": "string",
            "ui:widget": "hidden",
        }
        assert schema["properties"]["resolved_tools"]["ui:widget"] == "hidden"

    async def test_llm_config_setup_form_moves_every_widget_hint_to_the_ui_schema(self) -> None:
        llm = await _Formats.read(_Formats.module_cls(), "config_setup", llm_format=True)

        assert list(llm) == ["json_schema", "ui_schema"]
        assert llm["ui_schema"] == {"model": {"ui:widget": "select"}, "notes": {"ui:widget": "textarea"}}
        assert _Formats.ui_keys(llm["json_schema"]) == []
        assert llm["json_schema"]["properties"]["model"] == {
            "config": True,
            "default": "small",
            "enum": ["small"],
            "title": "Model",
            "type": "string",
        }

    async def test_llm_runtime_setup_is_the_json_schema_alone_without_widget_hints(self) -> None:
        llm = await _Formats.read(_Formats.module_cls(), "setup", llm_format=True)

        assert list(llm) == ["json_schema"]
        assert _Formats.ui_keys(llm["json_schema"]) == []
        assert list(llm["json_schema"]["properties"]) == ["resolved_tools", "name", "notes", "internal"]

    @pytest.mark.parametrize("name", ["config_setup", "setup"])
    @pytest.mark.parametrize("llm_format", [False, True])
    async def test_dynamic_values_are_fetched_again_on_every_read(self, name: str, llm_format: bool) -> None:
        """Schemas are served at discovery time: a value cached from the first read would be stale.

        ``voice`` is part of both forms, so the runtime setup is checked as well as the config-setup form.
        """
        module_cls = _Formats.module_cls(setup_format=_LiveSetup)

        first = await _Formats.read(module_cls, name, llm_format=llm_format)
        _Models.available = ["small", "large"]
        second = await _Formats.read(module_cls, name, llm_format=llm_format)
        _Models.available = ["large"]
        third = await _Formats.read(module_cls, name, llm_format=llm_format)

        properties = [(form["json_schema"] if llm_format else form)["properties"] for form in (first, second, third)]
        assert [prop["voice"]["enum"] for prop in properties] == [["small"], ["small", "large"], ["large"]]
        assert [("model" in prop) for prop in properties] == [name == "config_setup"] * 3


@pytest.mark.contract
class TestSecretAndCostFormats:
    """Secrets with their widget hints; costs as declared in ``services_config_params``."""

    async def test_secret_raw_keeps_hints_inline_and_llm_splits_them_out(self) -> None:
        module_cls = _Formats.module_cls()

        raw = await _Formats.read(module_cls, "secret", llm_format=False)
        llm = await _Formats.read(module_cls, "secret", llm_format=True)

        assert raw["properties"] == {
            "api_key": {"default": "", "title": "Api Key", "type": "string", "ui:widget": "password"},
            "region": {"default": "eu", "title": "Region", "type": "string"},
        }
        assert llm == {
            "json_schema": {
                "description": "Two secrets, one with a widget.",
                "properties": {
                    "api_key": {"default": "", "title": "Api Key", "type": "string"},
                    "region": {"default": "eu", "title": "Region", "type": "string"},
                },
                "title": "_FormatSecret",
                "type": "object",
            },
            "ui_schema": {"api_key": {"ui:widget": "password"}},
        }

    async def test_cost_format_lists_every_declared_cost_under_its_config_key(self) -> None:
        """A free cost (rate 0) is a declared rate, not a missing one: it is published as ``0``."""
        module_cls = _Formats.module_cls()
        costs = {
            "llm_in": {
                "name": "input tokens",
                "type": "TOKEN_INPUT",
                "description": "Prompt tokens",
                "unit": "token",
                "rate": 0.000003,
            },
            "search": {"name": "search call", "type": "API_CALL", "description": None, "unit": "call", "rate": 0.01},
            "cache_hit": {"name": "cache hit", "type": "OTHER", "description": None, "unit": "call", "rate": 0.0},
        }

        assert await _Formats.read(module_cls, "cost", llm_format=False) == costs
        assert await _Formats.read(module_cls, "cost", llm_format=True) == {
            "json_schema": {"costs": costs},
            "ui_schema": {},
        }

    @pytest.mark.parametrize(
        "params",
        [{}, {"cost": None}, {"cost": {}}, {"cost": {"config": {}}}, {"storage": {"config": {}}}],
    )
    @pytest.mark.parametrize("llm_format", [False, True])
    async def test_a_module_without_cost_publishes_an_empty_object(
        self, params: dict[str, Any], llm_format: bool
    ) -> None:
        module_cls = _Formats.module_cls(services_config_params=params)

        assert await _Formats.read(module_cls, "cost", llm_format=llm_format) == {}


@pytest.mark.contract
class TestSelectInputFormat:
    """The trigger-selection form of a real module: its own triggers, never the SDK's."""

    async def test_generated_form_lists_module_triggers_in_registration_order_without_healthchecks(self) -> None:
        """A trigger without description is described by its protocol."""
        form = json.loads(await LcHarness.module_cls().get_select_input_format())

        assert form == {
            "json_schema": {
                "type": "object",
                "title": "Trigger Selection",
                "properties": {
                    "lc_beta": {"type": "boolean", "title": "lc_beta", "description": "lc_beta", "default": True},
                    "lc_alpha": {
                        "type": "boolean",
                        "title": "lc_alpha",
                        "description": "Echo a message.",
                        "default": True,
                    },
                },
            },
            "ui_schema": {"lc_beta": {"ui:widget": "checkbox"}, "lc_alpha": {"ui:widget": "checkbox"}},
        }

    async def test_a_custom_select_format_replaces_the_generated_form(self) -> None:
        class OnlyAlpha(SelectSchema):
            lc_alpha: bool = Field(default=False, title="Echo")

        form = json.loads(await _Formats.module_cls(select_format=OnlyAlpha).get_select_input_format())

        assert form["json_schema"]["properties"] == {"lc_alpha": {"default": False, "title": "Echo", "type": "boolean"}}
        assert form["ui_schema"] == {"lc_alpha": {"ui:widget": "checkbox"}}

    async def test_a_disabled_select_format_and_a_module_with_only_utility_triggers_publish_an_empty_object(
        self,
    ) -> None:
        disabled = _Formats.module_cls(select_format=None)
        utility_only = LcHarness.module_cls()
        for protocol in ("lc_alpha", "lc_beta"):
            del utility_only.triggers_discoverer._trigger_handlers_cls[protocol]

        assert json.loads(await disabled.get_select_input_format()) == {}
        assert json.loads(await utility_only.get_select_input_format()) == {}


@pytest.mark.edge_case
class TestUndeclaredFormats:
    """A module that declares no format for a schema answers ``NotImplementedError``, not a crash."""

    @pytest.mark.parametrize(
        ("name", "attribute"),
        [
            ("input", "input_format"),
            ("output", "output_format"),
            ("secret", "secret_format"),
            ("setup", "setup_format"),
            ("config_setup", "setup_format"),
        ],
    )
    @pytest.mark.parametrize("llm_format", [False, True])
    async def test_undeclared_format_is_not_implemented(self, name: str, attribute: str, llm_format: bool) -> None:
        module_cls = _Formats.module_cls(**{attribute: None})

        with pytest.raises(NotImplementedError):
            await _Formats.reader(module_cls, name)(llm_format=llm_format)

    @pytest.mark.parametrize(
        ("name", "attribute"),
        [
            ("input", "input_format"),
            ("output", "output_format"),
            ("secret", "secret_format"),
            ("setup", "setup_format"),
            ("config_setup", "setup_format"),
        ],
    )
    async def test_the_error_names_the_module_class(self, name: str, attribute: str) -> None:
        """The message is what the registration log shows for an undeclared schema: it must say whose."""
        module_cls = _Formats.module_cls(**{attribute: None})

        with pytest.raises(NotImplementedError) as refusal:
            await _Formats.reader(module_cls, name)(llm_format=False)

        assert "FormatModule" in str(refusal.value)
        assert "%s" not in str(refusal.value)
