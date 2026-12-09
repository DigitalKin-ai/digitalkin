"""SetupModel.get_clean_model: field filtering, the setup class's own behaviour, caching and dynamic refresh.

Setups carry every kind of field at once (plain, config, hidden, both, required, factory-built) and nested
models sit in every container the refresh has to rebuild; the published JSON schema is compared whole.
"""

import logging
from collections.abc import Iterator
from typing import Annotated, Any, ClassVar, Optional

import pytest
from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    computed_field,
    field_serializer,
    field_validator,
    model_validator,
)
from tests.modules.tool_slice_support import InMemoryRegistry, LogTap, SchemaCommunication, Schemas

from digitalkin.models.module import base_types, module_types, setup_types
from digitalkin.models.module.module_types import SetupModel
from digitalkin.models.module.tool_reference import tool_reference_input
from digitalkin.utils import Dynamic
from digitalkin.utils.dynamic_schema import DynamicSchemaResolver

pytestmark = [pytest.mark.comp_modules]

FLAG_COMBINATIONS = [(True, True), (False, True), (True, False), (False, False)]


@pytest.fixture(autouse=True)
def clean_model_cache() -> Iterator[None]:
    """The clean-model cache is process-wide: every test starts and leaves it empty."""
    SetupModel.clear_clean_model_cache()
    yield
    SetupModel.clear_clean_model_cache()


class Counter:
    """A fetcher that counts its calls and answers the next value each time."""

    def __init__(self, *answers: list[str]) -> None:
        self.answers = answers
        self.calls = 0

    def __call__(self) -> list[str]:
        self.calls += 1
        return self.answers[min(self.calls, len(self.answers)) - 1]


@pytest.mark.validation
class TestCleanModelFiltering:
    """Which fields the clean model publishes, per ``config_fields``/``hidden_fields``."""

    @staticmethod
    def setup_class_under_test() -> type[SetupModel]:
        def callable_extra(schema: dict[str, Any]) -> None:
            schema["example"] = "from a callable"

        class Mixed(SetupModel):
            plain: str = "p"
            cfg: str = Field(default="c", json_schema_extra={"config": True})
            hid: int = Field(default=1, json_schema_extra={"ui:widget": "hidden"})
            both: bool = Field(default=True, json_schema_extra={"config": True, "ui:widget": "hidden"})
            neither: str = Field(default="n", json_schema_extra={"config": False, "ui:widget": "select"})
            called: str = Field(default="x", json_schema_extra=callable_extra)

        return Mixed

    @pytest.mark.parametrize("force", [False, True], ids=["cached", "forced"])
    @pytest.mark.parametrize(
        ("config_fields", "hidden_fields", "published"),
        [
            (True, True, ["both", "called", "cfg", "hid", "neither", "plain", "resolved_tools"]),
            (False, True, ["called", "hid", "neither", "plain", "resolved_tools"]),
            (True, False, ["called", "cfg", "neither", "plain"]),
            (False, False, ["called", "neither", "plain"]),
        ],
    )
    async def test_published_and_dumped_fields(
        self, config_fields: bool, hidden_fields: bool, published: list[str], force: bool
    ) -> None:
        clean = await self.setup_class_under_test().get_clean_model(
            config_fields=config_fields, hidden_fields=hidden_fields, force=force
        )

        assert sorted(clean.model_json_schema()["properties"]) == published
        stored = {"plain": "P", "cfg": "C", "hid": 2, "both": False, "neither": "N", "called": "X"}
        instance = clean(**stored)
        # resolved_tools is runtime state: published as a hidden field, never dumped.
        assert instance.model_dump() == {key: stored[key] for key in published if key != "resolved_tools"}
        # A filtered-out field is hidden, not deleted: the stored value is still there for the module.
        assert {key: instance.__dict__[key] for key in stored} == stored

    async def test_a_filtered_out_field_becomes_optional_and_keeps_its_default(self) -> None:
        class Setup(SetupModel):
            name: str
            token: str = Field(json_schema_extra={"config": True})
            scopes: list[str] = Field(default_factory=lambda: ["read"], json_schema_extra={"config": True})
            retries: int = Field(default=7, json_schema_extra={"config": True})

        with LogTap.capture() as logs:
            runtime = await Setup.get_clean_model(config_fields=False, hidden_fields=False)
            config = await Setup.get_clean_model(config_fields=True, hidden_fields=False)
            await Setup.get_clean_model(config_fields=True, hidden_fields=True)

        assert logs.at(logging.DEBUG, "[VALIDATE SETUP-CLEAN-ON-CLASS]") == [
            "[VALIDATE SETUP-CLEAN-ON-CLASS] Setup clean model hides ['resolved_tools', 'retries', 'scopes', 'token']",
            "[VALIDATE SETUP-CLEAN-ON-CLASS] Setup clean model hides ['resolved_tools']",
            "[VALIDATE SETUP-CLEAN-ON-CLASS] Setup clean model hides []",
        ]
        first, second = runtime(name="a"), runtime(name="b")
        assert (first.token, first.scopes, first.retries) == (None, ["read"], 7)
        assert first.scopes is not second.scopes
        assert runtime.model_json_schema()["required"] == ["name"]
        assert first.model_dump() == {"name": "a"}
        # The values a clean instance holds validate again: the None standing in for a required field is accepted.
        again = runtime.model_validate({name: first.__dict__[name] for name in ("name", "token", "scopes", "retries")})
        assert (again.token, again.scopes, again.retries) == (None, ["read"], 7)

        assert config.model_json_schema()["required"] == ["name", "token"]
        with pytest.raises(ValidationError) as caught:
            config(name="a")
        assert [(e["type"], e["loc"]) for e in caught.value.errors()] == [("missing", ("token",))]
        with pytest.raises(ValidationError) as caught:
            runtime(token="t")  # ruff: ignore[hardcoded-password-func-arg]
        assert [(e["type"], e["loc"]) for e in caught.value.errors()] == [("missing", ("name",))]


@pytest.mark.regression
class TestCleanModelKeepsSetupBehaviour:
    """1.0.7: the clean model is a subclass of the module's setup class, not a rebuild from ``SetupModel``."""

    async def test_methods_properties_classmethods_and_class_attributes_survive_every_filter(self) -> None:
        """tool-storage's setup.check_write() raised AttributeError on the clean model (1.0.7.dev4)."""

        class StorageSetup(SetupModel):
            RESERVED: ClassVar[frozenset[str]] = frozenset({"mission"})
            write_collections: list[str] = Field(default_factory=list)
            secret: str = Field(default="s", json_schema_extra={"config": True})

            def check_write(self, collection: str) -> bool:
                return collection in self.write_collections and collection not in self.RESERVED

            @property
            def writable(self) -> int:
                return len(self.write_collections)

            @classmethod
            def label(cls) -> str:
                return cls.__name__

        for config_fields, hidden_fields in FLAG_COMBINATIONS:
            clean = await StorageSetup.get_clean_model(config_fields=config_fields, hidden_fields=hidden_fields)
            setup = clean(write_collections=["notes", "mission"])
            assert issubclass(clean, StorageSetup)
            assert clean is not StorageSetup
            assert [setup.check_write(name) for name in ("notes", "mission", "other")] == [True, False, False]
            assert (setup.writable, clean.label(), clean.RESERVED) == (2, "StorageSetup", frozenset({"mission"}))

    async def test_zero_arg_super_and_a_two_level_hierarchy_work(self) -> None:
        """Child(Base(SetupModel)) raised an MRO TypeError: SetupModel was placed before Base."""

        class Base(SetupModel):
            mode: str = "local"
            token: str = Field(default="t", json_schema_extra={"config": True})

            @field_validator("mode", mode="before")
            @classmethod
            def _legacy_mode(cls, value: object) -> object:
                return "local" if value == "rest" else value

            def describe(self) -> str:
                return f"mode={self.mode}"

        class Child(Base):
            limit: int = 3
            hidden: int = Field(default=0, json_schema_extra={"ui:widget": "hidden"})

            def describe(self) -> str:
                return f"child limit={self.limit} " + super().describe()

        for config_fields, hidden_fields in FLAG_COMBINATIONS:
            clean = await Child.get_clean_model(config_fields=config_fields, hidden_fields=hidden_fields, force=True)
            assert clean.__mro__[1:4] == (Child, Base, SetupModel)
            assert clean(mode="rest", limit=5).describe() == "child limit=5 mode=local"
            assert clean(mode="remote").describe() == "child limit=3 mode=remote"

    @staticmethod
    def validated_setup() -> type[SetupModel]:
        class LegacySetup(SetupModel):
            mode: str = "local"
            low: int = 0
            high: int = 10
            secret: str = Field(default="s", json_schema_extra={"config": True})
            label: str = Field(default="l", json_schema_extra={"config": True})

            @field_validator("mode", mode="before")
            @classmethod
            def _legacy_mode(cls, value: object) -> object:
                return "local" if value == "rest" else value

            @field_validator("secret", "mode")
            @classmethod
            def _upper(cls, value: str) -> str:
                return value.upper()

            @field_serializer("label")
            def _mask(self, value: str) -> str:
                return "***"

            @model_validator(mode="after")
            def _ordered(self) -> "LegacySetup":
                if self.low > self.high:
                    msg = "low must be <= high"
                    raise ValueError(msg)
                return self

        return LegacySetup

    @pytest.mark.parametrize("config_fields", [True, False])
    async def test_field_and_model_validators_run_on_the_clean_model(self, config_fields: bool) -> None:
        clean = await self.validated_setup().get_clean_model(config_fields=config_fields, hidden_fields=True)

        assert clean(mode="rest").mode == "LOCAL"
        assert clean(mode="grpc", low=3, high=3).mode == "GRPC"
        with pytest.raises(ValidationError, match="low must be <= high"):
            clean(low=5, high=4)
        # A validator shared with a filtered-out field still runs on the stored value of that field.
        assert clean(secret="abc").secret == "ABC"  # ruff: ignore[hardcoded-password-func-arg]

    async def test_a_filtered_out_field_is_left_out_of_the_dump_and_a_kept_one_is_serialized_by_the_setup(
        self,
    ) -> None:
        setup_class = self.validated_setup()
        runtime = await setup_class.get_clean_model(config_fields=False, hidden_fields=False)
        config = await setup_class.get_clean_model(config_fields=True, hidden_fields=False)

        stored = {"mode": "rest", "label": "visible", "secret": "x", "low": 1}
        assert runtime(**stored).model_dump() == {"mode": "LOCAL", "low": 1, "high": 10}
        assert config(**stored).model_dump() == {"mode": "LOCAL", "low": 1, "high": 10, "secret": "X", "label": "***"}

    async def test_the_runtime_clean_model_still_resolves_the_tools_of_the_setup(self) -> None:
        class ArchetypeSetup(SetupModel):
            api_key: str = Field(default="k", json_schema_extra={"config": True})
            tools: tool_reference_input(max_tools=3)  # type: ignore[valid-type]

        registry = InMemoryRegistry()
        registry.add_tool("setups:a", "modules:a", "Tool A")
        registry.add_tool("setups:b", "modules:b", "Tool B")
        communication = SchemaCommunication({
            "modules:a": Schemas.handwritten("search"),
            "modules:b": Schemas.handwritten("read", "write"),
        })
        clean = await ArchetypeSetup.get_clean_model(config_fields=False, hidden_fields=True)
        setup = clean(
            api_key="stored",
            tools=[
                {"setupId": "setups:b", "triggers": {"write": True, "read": False}},
                {"setupId": "setups:a", "triggers": {"search": True}},
            ],
        )

        cache = await setup.build_tool_cache(registry, communication)

        assert {sid: [t.name for t in info.tools] for sid, info in cache.entries.items()} == {
            "setups:b": ["read", "write"],
            "setups:a": ["search"],
        }
        assert setup.model_dump() == {
            "tools": [
                {"setupId": "setups:b", "triggers": {"write": True, "read": False}},
                {"setupId": "setups:a", "triggers": {"search": True}},
            ]
        }


@pytest.mark.edge_case
class TestCleanModelAcceptsStoredPayloads:
    """A stored setup payload carries every field; the runtime clean model must still accept it."""

    async def test_a_forbid_setup_validates_its_full_stored_payload_and_still_refuses_unknown_keys(self) -> None:
        class Strict(SetupModel):
            model_config = ConfigDict(extra="forbid")
            name: str = "a"
            api_base: str = Field(default="https://x", json_schema_extra={"config": True})
            internal: int = Field(default=0, json_schema_extra={"ui:widget": "hidden"})

        clean = await Strict.get_clean_model(config_fields=False, hidden_fields=False, force=True)

        setup = clean(name="b", api_base="https://y", internal=4, resolved_tools={})
        assert (setup.name, setup.api_base, setup.internal) == ("b", "https://y", 4)
        assert setup.model_dump() == {"name": "b"}
        assert clean.model_json_schema()["additionalProperties"] is False
        with pytest.raises(ValidationError) as caught:
            clean(name="b", api_bse="typo")
        assert [(e["type"], e["loc"]) for e in caught.value.errors()] == [("extra_forbidden", ("api_bse",))]

    @staticmethod
    def aliased_setup(extra: str) -> type[SetupModel]:
        class Aliased(SetupModel):
            model_config = ConfigDict(extra=extra)  # type: ignore[typeddict-item]
            name: str = "a"
            api_base: str = Field(default="https://default", alias="apiBase", json_schema_extra={"config": True})
            region: str = Field(default="eu", alias="regionCode")

        return Aliased

    @pytest.mark.parametrize("extra", ["ignore", "forbid"])
    async def test_a_published_field_is_read_under_its_alias_on_every_clean_model(self, extra: str) -> None:
        setup_class = self.aliased_setup(extra)

        for config_fields, hidden_fields in FLAG_COMBINATIONS:
            clean = await setup_class.get_clean_model(config_fields=config_fields, hidden_fields=hidden_fields)
            assert clean(name="b", regionCode="us").region == "us"
            assert "regionCode" in clean.model_json_schema()["properties"]
        config = await setup_class.get_clean_model(config_fields=True, hidden_fields=True)
        assert config(apiBase="https://stored").api_base == "https://stored"

    @pytest.mark.parametrize("extra", ["ignore", "forbid"])
    async def test_a_filtered_out_field_is_still_read_under_its_alias(self, extra: str) -> None:
        runtime = await self.aliased_setup(extra).get_clean_model(config_fields=False, hidden_fields=True)

        setup = runtime(name="b", apiBase="https://stored", regionCode="us")

        assert (setup.api_base, setup.region) == ("https://stored", "us")
        assert setup.model_dump() == {"name": "b", "region": "us"}

    async def test_a_required_and_a_factory_field_keep_their_alias_when_filtered_out(self) -> None:
        class Mixed(SetupModel):
            model_config = ConfigDict(extra="forbid")
            name: str = "a"
            token: str = Field(alias="apiToken", serialization_alias="tok", json_schema_extra={"config": True})
            tags: list[str] = Field(
                default_factory=list,
                validation_alias=AliasChoices("tagList", "tags"),
                json_schema_extra={"config": True},
            )

        runtime = await Mixed.get_clean_model(config_fields=False, hidden_fields=True)

        setup = runtime(name="b", apiToken="t", tagList=["x"])
        assert (setup.token, setup.tags) == ("t", ["x"])
        assert runtime(name="b").token is None
        assert not {"token", "apiToken", "tags", "tagList"} & runtime.model_json_schema()["properties"].keys()
        assert setup.model_dump(by_alias=True) == {"name": "b"}

    async def test_computed_field_and_post_init_read_a_filtered_out_field(self) -> None:
        class Derived(SetupModel):
            name: str = "a"
            region: str = Field(default="eu", json_schema_extra={"config": True})
            _seen: str = ""

            @computed_field  # type: ignore[prop-decorator]
            @property
            def endpoint(self) -> str:
                return f"{self.region}.api"

            def model_post_init(self, context: object, /) -> None:
                self._seen = self.region or "none"

        clean = await Derived.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        stored, defaulted = clean(name="b", region="us"), clean(name="b")
        assert (stored.endpoint, stored._seen) == ("us.api", "us")
        assert (defaulted.endpoint, defaulted._seen) == ("eu.api", "eu")
        assert stored.model_dump() == {"name": "b", "endpoint": "us.api"}


@pytest.mark.contract
class TestCleanModelPublishedSchema:
    """The JSON schema the registry and the frontend receive."""

    async def test_the_config_schema_of_a_documented_setup(self) -> None:
        """Snapshot of the schema the pre-subclass clean model produced for the same setup."""

        class Doc(SetupModel):
            """Documented setup."""

            model_config = ConfigDict(json_schema_extra={"ui:order": ["name", "secret"]})
            name: str = Field(default="x", title="Name", description="d")
            secret: str = Field(default="s", json_schema_extra={"config": True})
            hid: int = Field(default=1, json_schema_extra={"ui:widget": "hidden"})
            pick: Annotated[str, Dynamic(enum=lambda: ["a", "b"])] = Field(default="a")

            @field_validator("secret")
            @classmethod
            def _up(cls, value: str) -> str:
                return value.upper()

        runtime = await Doc.get_clean_model(config_fields=False, hidden_fields=False, force=True)
        config = await Doc.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        name = {"default": "x", "description": "d", "title": "Name", "type": "string"}
        pick = {"default": "a", "enum": ["a", "b"], "title": "Pick", "type": "string"}
        frame = {"title": "Doc", "type": "object", "ui:order": ["name", "secret"]}
        assert runtime.model_json_schema() == {**frame, "properties": {"name": name, "pick": pick}}
        assert config.model_json_schema() == {
            **frame,
            "properties": {
                "name": name,
                "secret": {"config": True, "default": "s", "title": "Secret", "type": "string"},
                "pick": pick,
            },
        }

    async def test_a_tool_selection_field_publishes_the_selection_widget_and_no_resolved_tool_definition(
        self,
    ) -> None:
        class ArchetypeSetup(SetupModel):
            name: str = "agent"
            my_tools: tool_reference_input(setup_ids=["setups:1"], min_tools=1, max_tools=2)  # type: ignore[valid-type]

        visible = (await ArchetypeSetup.get_clean_model(config_fields=True, hidden_fields=False)).model_json_schema()
        with_hidden = (await ArchetypeSetup.get_clean_model(config_fields=True, hidden_fields=True)).model_json_schema()

        assert visible == {
            "title": "ArchetypeSetup",
            "type": "object",
            "required": ["my_tools"],
            "properties": {
                "name": {"default": "agent", "title": "Name", "type": "string"},
                "my_tools": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 2,
                    "items": {
                        "type": "object",
                        "properties": {
                            "setupId": {"type": "string"},
                            "triggers": {
                                "type": "object",
                                "additionalProperties": {"type": "boolean"},
                                "maxProperties": 100,
                            },
                        },
                        "required": ["setupId", "triggers"],
                    },
                    "ui:widget": "toolSelect",
                    "ui:options": {
                        "setupIds": ["setups:1"],
                        "tagIds": [],
                        "categories": [],
                        "moduleIds": [],
                        "showModules": False,
                    },
                },
            },
        }
        assert with_hidden["properties"]["my_tools"] == visible["properties"]["my_tools"]
        assert with_hidden["properties"]["resolved_tools"]["ui:widget"] == "hidden"
        assert sorted(with_hidden["$defs"]) == [
            "RegistryModuleStatus",
            "RegistryModuleType",
            "ToolDefinition",
            "ToolModuleInfo",
        ]


@pytest.mark.unit
class TestCleanModelCache:
    """Without ``force`` a clean model is built once per (setup class, flags); ``force`` neither reads nor writes it."""

    @staticmethod
    def make(name: str = "Setup") -> type[SetupModel]:
        return type(name, (SetupModel,), {"__annotations__": {"value": int}, "value": 1})

    async def test_one_class_per_setup_and_flags(self) -> None:
        first, twin = self.make(), self.make()

        models = {
            (cls, flags): await cls.get_clean_model(config_fields=flags[0], hidden_fields=flags[1])
            for cls in (first, twin)
            for flags in FLAG_COMBINATIONS
        }

        assert len(set(models.values())) == 8
        for (cls, flags), model in models.items():
            assert await cls.get_clean_model(config_fields=flags[0], hidden_fields=flags[1]) is model
            assert issubclass(model, cls)

    async def test_force_builds_a_new_model_and_leaves_the_cached_one_in_place(self) -> None:
        fetcher = Counter(["a"], ["a", "b"])

        class Setup(SetupModel):
            pick: Annotated[str, Dynamic(enum=fetcher)] = "a"

        cached = await Setup.get_clean_model(config_fields=True, hidden_fields=False)
        forced = await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)
        forced_again = await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert fetcher.calls == 2
        assert len({cached, forced, forced_again}) == 3
        assert await Setup.get_clean_model(config_fields=True, hidden_fields=False) is cached
        assert "enum" not in cached.model_json_schema()["properties"]["pick"]
        assert forced.model_json_schema()["properties"]["pick"]["enum"] == ["a"]
        assert forced_again.model_json_schema()["properties"]["pick"]["enum"] == ["a", "b"]

    async def test_clearing_the_cache_rebuilds_on_the_next_call(self) -> None:
        setup_class = self.make()
        before = await setup_class.get_clean_model(config_fields=True, hidden_fields=True)

        SetupModel.clear_clean_model_cache()
        after = await setup_class.get_clean_model(config_fields=True, hidden_fields=True)

        assert after is not before
        assert await setup_class.get_clean_model(config_fields=True, hidden_fields=True) is after

    @pytest.mark.edge_case
    async def test_the_cache_is_bounded_and_drops_its_oldest_entry_first(self) -> None:
        classes = [self.make(f"Setup{index}") for index in range(66)]
        models = [await cls.get_clean_model(config_fields=True, hidden_fields=True) for cls in classes[:64]]

        # 64 entries: the 65th evicts the first, the 66th the second; the rest stay.
        await classes[64].get_clean_model(config_fields=True, hidden_fields=True)
        await classes[65].get_clean_model(config_fields=True, hidden_fields=True)

        assert len(SetupModel._clean_model_cache) == 64
        assert await classes[63].get_clean_model(config_fields=True, hidden_fields=True) is models[63]
        assert await classes[2].get_clean_model(config_fields=True, hidden_fields=True) is models[2]
        assert await classes[0].get_clean_model(config_fields=True, hidden_fields=True) is not models[0]
        assert len(SetupModel._clean_model_cache) == 64


@pytest.mark.unit
class TestDynamicRefresh:
    """``force=True`` calls the fetchers of the published fields and writes their answers into the schema."""

    async def test_sync_and_async_fetchers_are_each_called_once_and_only_add_their_key(self) -> None:
        sync_fetcher = Counter(["gpt-4", "claude"])
        async_calls = 0

        async def async_fetcher() -> list[str]:  # ruff: ignore[unused-async]
            nonlocal async_calls
            async_calls += 1
            return ["eu", "us"]

        class Setup(SetupModel):
            model_name: Annotated[str, Dynamic(enum=sync_fetcher)] = Field(
                default="gpt-4", title="Model", description="LLM", json_schema_extra={"ui:widget": "dropdown"}
            )
            region: Annotated[str, Dynamic(enum=async_fetcher, examples=lambda: ["eu"])] = "eu"
            static: int = 3

        forced = await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert (sync_fetcher.calls, async_calls) == (1, 1)
        assert forced.model_json_schema()["properties"] == {
            "model_name": {
                "default": "gpt-4",
                "title": "Model",
                "description": "LLM",
                "type": "string",
                "ui:widget": "dropdown",
                "enum": ["gpt-4", "claude"],
            },
            "region": {"default": "eu", "title": "Region", "type": "string", "enum": ["eu", "us"], "examples": ["eu"]},
            "static": {"default": 3, "title": "Static", "type": "integer"},
        }
        assert [DynamicSchemaResolver.has_dynamic(forced.model_fields[name]) for name in ("model_name", "region")] == [
            False,
            False,
        ]
        # The setup class itself is untouched: its fetchers stay for the next refresh.
        assert DynamicSchemaResolver.has_dynamic(Setup.model_fields["model_name"])
        assert "enum" not in Setup.model_json_schema()["properties"]["model_name"]

    async def test_without_force_no_fetcher_runs_and_nothing_is_resolved(self) -> None:
        fetcher = Counter(["a", "b"])

        class Setup(SetupModel):
            pick: Annotated[str, Dynamic(enum=fetcher)] = "a"

        clean = await Setup.get_clean_model(config_fields=True, hidden_fields=False)

        assert fetcher.calls == 0
        assert clean.model_json_schema()["properties"] == {"pick": {"default": "a", "title": "Pick", "type": "string"}}
        assert DynamicSchemaResolver.has_dynamic(clean.model_fields["pick"])

    async def test_a_failing_fetcher_leaves_its_field_as_declared_and_the_others_refreshed(self) -> None:
        good = Counter(["x", "y"])

        def failing() -> list[str]:
            msg = "provider down"
            raise RuntimeError(msg)

        class Setup(SetupModel):
            broken: Annotated[str, Dynamic(enum=failing)] = Field(
                default="d", json_schema_extra={"ui:widget": "select"}
            )
            half: Annotated[str, Dynamic(enum=failing, examples=lambda: ["e"])] = "h"
            fine: Annotated[str, Dynamic(enum=good)] = "x"

        with LogTap.capture() as logs:
            forced = await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert forced.model_json_schema()["properties"] == {
            "broken": {"default": "d", "title": "Broken", "type": "string", "ui:widget": "select"},
            "half": {"default": "h", "title": "Half", "type": "string", "examples": ["e"]},
            "fine": {"default": "x", "title": "Fine", "type": "string", "enum": ["x", "y"]},
        }
        assert good.calls == 1
        assert forced(broken="anything").broken == "anything"
        assert sorted(logs.at(logging.WARNING, "Failed to resolve")) == [
            "Failed to resolve 'enum' for field 'broken': provider down",
            "Failed to resolve 'enum' for field 'half': provider down",
        ]

    async def test_a_fetched_value_replaces_the_placeholder_declared_under_the_same_key(self) -> None:
        fetcher = Counter(["live-1", "live-2"])

        class Setup(SetupModel):
            pick: Annotated[str, Dynamic(enum=fetcher)] = Field(
                default="live-1", json_schema_extra={"enum": ["placeholder"], "ui:widget": "select"}
            )

        forced = await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert forced.model_json_schema()["properties"]["pick"] == {
            "default": "live-1",
            "title": "Pick",
            "type": "string",
            "enum": ["live-1", "live-2"],
            "ui:widget": "select",
        }
        assert Setup.model_json_schema()["properties"]["pick"]["enum"] == ["placeholder"]

    @pytest.mark.parametrize(("config_fields", "hidden_fields"), FLAG_COMBINATIONS)
    async def test_the_fetcher_of_a_filtered_out_field_is_not_called(
        self, config_fields: bool, hidden_fields: bool
    ) -> None:
        config_fetcher, hidden_fetcher, plain_fetcher = Counter(["c"]), Counter(["h"]), Counter(["p"])

        class Setup(SetupModel):
            cfg: Annotated[str, Dynamic(enum=config_fetcher)] = Field(default="c", json_schema_extra={"config": True})
            hid: Annotated[str, Dynamic(enum=hidden_fetcher)] = Field(
                default="h", json_schema_extra={"ui:widget": "hidden"}
            )
            plain: Annotated[str, Dynamic(enum=plain_fetcher)] = "p"

        await Setup.get_clean_model(config_fields=config_fields, hidden_fields=hidden_fields, force=True)

        assert (config_fetcher.calls, hidden_fetcher.calls, plain_fetcher.calls) == (
            int(config_fields),
            int(hidden_fields),
            1,
        )


class Item(BaseModel):
    kind: Annotated[str, Dynamic(enum=lambda: ["k1", "k2"])] = "k1"
    size: int = 1


class Other(BaseModel):
    flavor: Annotated[str, Dynamic(enum=lambda: ["f1", "f2"])] = "f1"


class Tag(BaseModel):
    model_config = ConfigDict(frozen=True)
    label: Annotated[str, Dynamic(enum=lambda: ["t1", "t2"])] = "t1"


class Ordered(BaseModel):
    model_config = ConfigDict(json_schema_extra={"ui:order": ["second", "first"]})
    first: str = "a"
    second: Annotated[str, Dynamic(enum=lambda: ["s1", "s2"])] = "s1"


class Middle(BaseModel):
    model_config = ConfigDict(json_schema_extra={"ui:order": ["deep", "label"]})
    label: Annotated[str, Dynamic(enum=lambda: ["m1", "m2"])] = "m1"
    deep: Ordered = Field(default_factory=Ordered)


class Documented(BaseModel):
    """A nested block with its own rules."""

    model_config = ConfigDict(extra="forbid")
    level: Annotated[str, Dynamic(enum=lambda: ["low", "high"])] = "low"
    count: int = 0

    @field_validator("count")
    @classmethod
    def _positive(cls, value: int) -> int:
        if value < 0:
            msg = "count must be positive"
            raise ValueError(msg)
        return value


class Audited:
    """A plain mixin a nested block inherits from."""

    def audit(self) -> str:
        return f"audited:{type(self).__name__}"


class MixedIn(BaseModel, Audited):
    kind: Annotated[str, Dynamic(enum=lambda: ["k1", "k2"])] = "k1"


class BaseBlock(BaseModel):
    region: str = "eu"

    def where(self) -> str:
        return f"in {self.region}"


class DerivedBlock(BaseBlock):
    tier: Annotated[str, Dynamic(enum=lambda: ["t1", "t2"])] = "t1"


class StaticBlock(BaseModel):
    """A block without any dynamic field."""

    model_config = ConfigDict(extra="forbid")
    count: int = 0

    @field_validator("count")
    @classmethod
    def _positive(cls, value: int) -> int:
        if value < 0:
            msg = "count must be positive"
            raise ValueError(msg)
        return value


@pytest.mark.edge_case
class TestNestedDynamicRefresh:
    """Refreshing a nested model's dynamic field changes that field alone, whatever container holds the model."""

    ENUMS: ClassVar[dict[tuple[str, str], list[str]]] = {
        ("Item", "kind"): ["k1", "k2"],
        ("Other", "flavor"): ["f1", "f2"],
        ("Ordered", "second"): ["s1", "s2"],
        ("Middle", "label"): ["m1", "m2"],
        ("Documented", "level"): ["low", "high"],
        ("MixedIn", "kind"): ["k1", "k2"],
        ("DerivedBlock", "tier"): ["t1", "t2"],
        ("Tag", "label"): ["t1", "t2"],
    }

    @classmethod
    async def published(cls, annotation: Any, default: Any) -> tuple[dict[str, Any], dict[str, Any], type[SetupModel]]:
        """Schema before refresh with the fetched enums written in, schema after refresh, and the refreshed model."""
        setup_class = type(
            "Holder",
            (SetupModel,),
            {"__annotations__": {"name": str, "held": annotation}, "name": "n", "held": default},
        )
        declared = (await setup_class.get_clean_model(config_fields=True, hidden_fields=False)).model_json_schema()
        for (definition, field), values in cls.ENUMS.items():
            if definition in declared.get("$defs", {}):
                declared["$defs"][definition]["properties"][field]["enum"] = values
        forced = await setup_class.get_clean_model(config_fields=True, hidden_fields=False, force=True)
        return declared, forced.model_json_schema(), forced

    @pytest.mark.parametrize(
        ("annotation", "default"),
        [
            pytest.param(Item, Field(default_factory=Item), id="direct"),
            pytest.param(list[Item], Field(default_factory=list), id="list"),
            pytest.param(dict[str, Item], Field(default_factory=dict), id="dict"),
            pytest.param(tuple[Item, ...], (), id="tuple"),
            pytest.param(set[Tag], Field(default_factory=set), id="set"),
            pytest.param(frozenset[Tag], Field(default_factory=frozenset), id="frozenset"),
            pytest.param(Item | Other, Field(default_factory=Item), id="union-of-two-models"),
            pytest.param(Item | Other | None, None, id="optional-union-of-two-models"),
            pytest.param(Ordered, Field(default_factory=Ordered), id="model-with-its-own-ui-order"),
            pytest.param(Middle, Field(default_factory=Middle), id="three-levels-with-ui-order"),
            pytest.param(list[Middle], Field(default_factory=list), id="list-of-three-levels"),
            pytest.param(MixedIn, Field(default_factory=MixedIn), id="model-with-a-plain-mixin"),
            pytest.param(DerivedBlock, Field(default_factory=DerivedBlock), id="model-inheriting-from-another-model"),
            *(
                pytest.param(annotation, default, id=label)
                for label, annotation, default in (
                    ("optional-list", list[Item] | None, None),
                    ("optional-dict", dict[str, Item] | None, None),
                    ("list-of-a-union", list[Item | Other], Field(default_factory=list)),
                    ("dict-of-lists", dict[str, list[Item]], Field(default_factory=dict)),
                    ("optional-tuple", tuple[Item, ...] | None, None),
                    ("optional-list-of-a-union", list[Item | Other] | None, None),
                    ("list-of-lists-of-dicts", list[list[dict[str, Item]]], Field(default_factory=list)),
                    ("dict-of-optional", dict[str, Item | None], Field(default_factory=dict)),
                    (
                        "second-model-of-a-fixed-tuple",
                        tuple[Item, Other],
                        Field(default_factory=lambda: (Item(), Other())),
                    ),
                )
            ),
            pytest.param(Item | None, None, id="optional"),
            pytest.param(Optional[Item], None, id="typing-optional"),  # ruff: ignore[non-pep604-annotation-optional]
            pytest.param(str | Item, "inline", id="union-with-a-scalar"),
            pytest.param(Documented, Field(default_factory=Documented), id="model-with-docstring-and-forbid"),
        ],
    )
    async def test_only_the_dynamic_enum_changes_in_the_published_schema(self, annotation: Any, default: Any) -> None:
        declared, refreshed, _ = await self.published(annotation, default)

        assert refreshed == declared

    async def test_a_refreshed_container_of_unions_validates_every_branch(self) -> None:
        _, _, forced = await self.published(dict[str, list[Item | Other]] | None, None)

        held = forced(held={"a": [{"kind": "k2"}, {"flavor": "f2"}]}).held
        assert [type(x).__name__ for x in held["a"]] == ["Item", "Other"]
        assert forced(held=None).held is None

    async def test_a_self_referencing_model_is_refreshed_once_and_terminates(self) -> None:
        class Node(BaseModel):
            kind: Annotated[str, Dynamic(enum=lambda: ["k1", "k2"])] = "k1"
            children: list["Node"] = []

        Node.model_rebuild()
        setup_class = type("Tree", (SetupModel,), {"__annotations__": {"root": Node | None}, "root": None})

        forced = await setup_class.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert forced(root={"kind": "k2", "children": [{"kind": "k1"}]}).root.children[0].kind == "k1"

    async def test_a_model_met_twice_is_refreshed_once(self) -> None:
        calls: list[int] = []

        class Counted(BaseModel):
            kind: Annotated[str, Dynamic(enum=lambda: calls.append(1) or ["k1"])] = "k1"

        class Twice(SetupModel):
            first: Counted = Field(default_factory=Counted)
            others: list[Counted | None] = Field(default_factory=list)

        forced = await Twice.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert calls == [1]
        assert (
            forced.model_fields["first"].annotation is forced.model_fields["others"].annotation.__args__[0].__args__[0]
        )

    async def test_an_optional_nested_model_still_accepts_null_after_refresh(self) -> None:
        _, _, forced = await self.published(Item | Other | None, None)

        assert forced(held=None).held is None
        assert forced(held={"flavor": "f2"}).held.flavor == "f2"
        assert forced(held={"kind": "k2", "size": 4}).model_dump()["held"] == {"kind": "k2", "size": 4}

    async def test_a_refreshed_nested_model_keeps_the_plain_mixin_it_inherits_from(self) -> None:
        _, _, forced = await self.published(MixedIn, Field(default_factory=MixedIn))

        held = forced(held={"kind": "k2"}).held
        assert isinstance(held, Audited)
        assert (held.audit(), held.kind) == ("audited:MixedIn", "k2")

    async def test_a_refreshed_nested_model_keeps_the_fields_and_methods_of_its_parent_model(self) -> None:
        _, _, forced = await self.published(DerivedBlock, Field(default_factory=DerivedBlock))

        held = forced(held={"region": "us", "tier": "t2"}).held
        assert (held.where(), held.tier) == ("in us", "t2")

    async def test_a_nested_model_without_dynamic_fields_is_published_and_validated_as_declared(self) -> None:
        """Only a model holding a dynamic field is rebuilt: a static neighbour keeps its class, rules and schema."""

        class Holder(SetupModel):
            block: StaticBlock = Field(default_factory=StaticBlock)
            blocks: list[StaticBlock] = Field(default_factory=list)
            item: Item = Field(default_factory=Item)

        forced = await Holder.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert forced.model_fields["block"].annotation is StaticBlock
        assert forced.model_fields["blocks"].annotation == list[StaticBlock]
        assert forced.model_fields["item"].annotation is not Item
        definitions = forced.model_json_schema()["$defs"]
        assert definitions["StaticBlock"] == {
            "title": "StaticBlock",
            "description": "A block without any dynamic field.",
            "type": "object",
            "additionalProperties": False,
            "properties": {"count": {"default": 0, "title": "Count", "type": "integer"}},
        }
        assert definitions["Item"]["properties"]["kind"]["enum"] == ["k1", "k2"]
        with pytest.raises(ValidationError, match="count must be positive"):
            forced(blocks=[{"count": 1}, {"count": -1}])

    async def test_every_forced_refresh_asks_the_nested_fetchers_again_and_leaves_the_declared_models_alone(
        self,
    ) -> None:
        """The provider's answer changes between two schema requests: the second schema must show it."""
        answers = ["v1"]

        class Leaf(BaseModel):
            kind: Annotated[str, Dynamic(enum=lambda: list(answers))] = "v1"

        class Branch(BaseModel):
            leaf: Leaf = Field(default_factory=Leaf)

        class Holder(SetupModel):
            branch: Branch = Field(default_factory=Branch)
            leaves: list[Leaf] = Field(default_factory=list)

        first = await Holder.get_clean_model(config_fields=True, hidden_fields=False, force=True)
        answers.append("v2")
        second = await Holder.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert first.model_json_schema()["$defs"]["Leaf"]["properties"]["kind"]["enum"] == ["v1"]
        assert second.model_json_schema()["$defs"]["Leaf"]["properties"]["kind"]["enum"] == ["v1", "v2"]
        assert Holder.model_fields["branch"].annotation is Branch
        assert Holder.model_fields["leaves"].annotation == list[Leaf]
        assert Branch.model_fields["leaf"].annotation is Leaf
        assert DynamicSchemaResolver.has_dynamic(Leaf.model_fields["kind"])
        assert "enum" not in Holder.model_json_schema()["$defs"]["Leaf"]["properties"]["kind"]

    async def test_a_refreshed_nested_model_keeps_validating_like_the_declared_one(self) -> None:
        _, _, forced = await self.published(Documented, Field(default_factory=Documented))

        with pytest.raises(ValidationError, match="count must be positive"):
            forced(held={"count": -1})
        with pytest.raises(ValidationError):
            forced(held={"unknown": 1})


class First(BaseModel):
    a: int = 0


class Second(BaseModel):
    b: int = 0


@pytest.mark.smoke
class TestModuleTypesFacade:
    """``module_types`` re-exports the types from their homes: importing from either path gives the same class."""

    def test_every_re_export_is_the_object_of_its_home_module(self) -> None:
        assert module_types.SetupModel is setup_types.SetupModel
        assert {name: vars(module_types)[name] for name in module_types.__all__ if name != "SetupModel"} == {
            name: vars(base_types)[name]
            for name in (
                "DataModel",
                "DataTrigger",
                "DataTriggerT",
                "InputModelT",
                "OutputModelT",
                "SecretModelT",
                "SetupModelT",
            )
        }
        assert sorted(module_types.__all__) == [
            "DataModel",
            "DataTrigger",
            "DataTriggerT",
            "InputModelT",
            "OutputModelT",
            "SecretModelT",
            "SetupModel",
            "SetupModelT",
        ]
