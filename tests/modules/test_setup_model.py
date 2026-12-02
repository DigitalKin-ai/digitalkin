"""Integration tests for SetupModel with dynamic schema support."""

from typing import Annotated, ClassVar

import pytest
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    computed_field,
    field_serializer,
    field_validator,
    model_validator,
)

from digitalkin.models.module.module_types import SetupModel
from digitalkin.models.module.tool_reference import tool_reference_input
from digitalkin.utils import Dynamic
from digitalkin.utils.dynamic_schema import DynamicSchemaResolver


class TestSetupModelGetCleanModel:
    """get_clean_model filters fields and keeps the setup class's own behaviour."""

    async def test_the_clean_model_keeps_methods_properties_and_class_attributes(self) -> None:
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

        for config_fields in (True, False):
            clean = await StorageSetup.get_clean_model(config_fields=config_fields, hidden_fields=True, force=True)
            setup = clean(write_collections=["notes", "mission"])
            assert setup.check_write("notes") is True
            assert setup.check_write("mission") is False
            assert setup.writable == 2
            assert clean.label() == "StorageSetup"
            assert ("secret" in clean.model_json_schema()["properties"]) is config_fields

    async def test_an_override_of_a_setup_model_method_still_wins(self) -> None:
        class Custom(SetupModel):
            x: int = 1

            def model_dump_summary(self) -> str:
                return f"x={self.x}"

        clean = await Custom.get_clean_model(config_fields=True, hidden_fields=True, force=True)
        assert clean(x=3).model_dump_summary() == "x=3"

    async def test_zero_arg_super_in_a_setup_method_works_on_the_clean_model(self) -> None:
        class Base(SetupModel):
            x: int = 1

            def describe(self) -> str:
                return f"x={self.x}"

        class Child(Base):
            secret: str = Field(default="s", json_schema_extra={"config": True})

            def describe(self) -> str:
                return "child " + super().describe()

        clean = await Child.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        assert issubclass(clean, Child)
        assert clean(x=2).describe() == "child x=2"

    @pytest.mark.regression
    async def test_a_two_level_setup_hierarchy_builds_its_clean_model(self) -> None:
        """Child(Base(SetupModel)) raised an MRO TypeError: SetupModel was placed before Base."""

        class Base(SetupModel):
            mode: str = "local"
            token: str = Field(default="t", json_schema_extra={"config": True})

            @field_validator("mode", mode="before")
            @classmethod
            def _legacy_mode(cls, value: object) -> object:
                return "local" if value == "rest" else value

            def is_local(self) -> bool:
                return self.mode == "local"

        class Child(Base):
            limit: int = 3
            hidden: int = Field(default=0, json_schema_extra={"ui:widget": "hidden"})

        for config_fields, hidden_fields in ((True, True), (False, True), (True, False), (False, False)):
            clean = await Child.get_clean_model(config_fields=config_fields, hidden_fields=hidden_fields, force=True)
            setup = clean(mode="rest", limit=5)
            assert setup.is_local() is True
            assert setup.limit == 5
            props = clean.model_json_schema()["properties"]
            assert ("token" in props) is config_fields
            assert ("hidden" in props) is hidden_fields

    async def test_a_validator_shared_with_an_excluded_field_still_runs_on_the_kept_one(self) -> None:
        class Setup(SetupModel):
            name: str = "a"
            label: str = Field(default="s", json_schema_extra={"config": True})

            @field_validator("name", "label")
            @classmethod
            def _upper(cls, value: str) -> str:
                return value.upper()

        clean = await Setup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        assert "label" not in clean.model_json_schema()["properties"]
        assert clean(name="bob").name == "BOB"
        assert Setup(label="x").label == "X"

    async def test_a_serializer_of_an_excluded_field_is_dropped(self) -> None:
        class Setup(SetupModel):
            name: str = "a"
            secret: str = Field(default="s", json_schema_extra={"config": True})

            @field_serializer("secret")
            def _mask(self, value: str) -> str:
                return "***"

        clean = await Setup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        assert clean(name="b").model_dump() == {"name": "b"}
        assert Setup().model_dump()["secret"] == "***"

    async def test_the_clean_model_json_schema_is_unchanged(self) -> None:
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

        clean = await Doc.get_clean_model(config_fields=False, hidden_fields=False, force=True)

        assert clean.model_json_schema() == {
            "properties": {
                "name": {"default": "x", "description": "d", "title": "Name", "type": "string"},
                "pick": {"default": "a", "enum": ["a", "b"], "title": "Pick", "type": "string"},
            },
            "title": "Doc",
            "type": "object",
            "ui:order": ["name", "secret"],
        }
        assert list(clean.model_json_schema()["properties"]) == ["name", "pick"]

    """Tests for SetupModel.get_clean_model() with force parameter."""

    @pytest.mark.asyncio
    async def test_get_clean_model_without_force_basic(self) -> None:
        """Test basic get_clean_model without force parameter."""

        class TestSetup(SetupModel):
            name: str = Field(default="test")
            value: int = Field(default=42)

        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True)

        assert "name" in model.model_fields
        assert "value" in model.model_fields

    @pytest.mark.asyncio
    async def test_get_clean_model_filters_config_fields(self) -> None:
        """Test that config fields are properly filtered."""

        class TestSetup(SetupModel):
            normal_field: str = Field(default="normal")
            config_field: str = Field(
                default="config",
                json_schema_extra={"config": True},
            )

        # Without config_fields=True, config field should be excluded
        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True)
        assert "normal_field" in model.model_fields
        assert "config_field" not in model.model_json_schema()["properties"]
        assert "config_field" not in model().model_dump()

        # With config_fields=True, config field should be included
        model_with_config = await TestSetup.get_clean_model(config_fields=True, hidden_fields=False)
        assert "config_field" in model_with_config.model_fields

    @pytest.mark.asyncio
    async def test_get_clean_model_filters_hidden_fields(self) -> None:
        """Test that hidden fields are properly filtered via hidden_fields parameter."""

        class TestSetup(SetupModel):
            visible_field: str = Field(default="visible")
            hidden_field: str = Field(
                default="hidden",
                json_schema_extra={"ui:widget": "hidden"},
            )

        # hidden_fields=False excludes hidden fields
        model = await TestSetup.get_clean_model(config_fields=True, hidden_fields=False)
        assert "visible_field" in model.model_fields
        assert "hidden_field" not in model.model_json_schema()["properties"]
        assert "hidden_field" not in model().model_dump()

        # hidden_fields=True includes hidden fields
        model_with_hidden = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True)
        assert "hidden_field" in model_with_hidden.model_fields

    @pytest.mark.asyncio
    async def test_get_clean_model_with_force_sync_fetcher(self) -> None:
        """Test that force=True calls sync fetcher."""
        call_count = 0

        def sync_fetcher() -> list[str]:
            nonlocal call_count
            call_count += 1
            return ["model1", "model2", "model3"]

        class TestSetup(SetupModel):
            model_name: Annotated[str, Dynamic(enum=sync_fetcher)] = Field(default="model1")

        # Call with force=True
        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # Fetcher should have been called
        assert call_count == 1

        # Check that the field's json_schema_extra has the resolved enum
        field_info = model.model_fields["model_name"]
        extra = field_info.json_schema_extra

        # Enum should be resolved in json_schema_extra
        assert extra["enum"] == ["model1", "model2", "model3"]

        # Dynamic metadata should be removed after resolution
        assert not DynamicSchemaResolver.has_dynamic(field_info)

    @pytest.mark.asyncio
    async def test_get_clean_model_with_force_async_fetcher(self) -> None:
        """Test that force=True calls async fetcher."""

        async def async_fetcher() -> list[str]:  # ruff: ignore[unused-async]
            return ["async_opt1", "async_opt2"]

        class TestSetup(SetupModel):
            option: Annotated[str, Dynamic(enum=async_fetcher)] = Field(default="async_opt1")

        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        field_info = model.model_fields["option"]
        extra = field_info.json_schema_extra

        assert extra["enum"] == ["async_opt1", "async_opt2"]
        assert not DynamicSchemaResolver.has_dynamic(field_info)

    @pytest.mark.asyncio
    async def test_get_clean_model_force_false_preserves_fetchers(self) -> None:
        """Test that force=False doesn't call fetchers."""
        call_count = 0

        def fetcher() -> list[str]:
            nonlocal call_count
            call_count += 1
            return ["a", "b"]

        class TestSetup(SetupModel):
            field: Annotated[str, Dynamic(enum=fetcher)] = Field(default="a")

        await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=False)

        # Fetcher should NOT have been called
        assert call_count == 0

    @pytest.mark.asyncio
    async def test_get_clean_model_fetcher_error_graceful_fallback(self) -> None:
        """Test that fetcher errors are handled gracefully."""

        def failing_fetcher() -> list[str]:
            msg = "Fetcher failed"
            raise RuntimeError(msg)

        class TestSetup(SetupModel):
            field: Annotated[str, Dynamic(enum=failing_fetcher)] = Field(default="default")

        # Should not raise, should handle gracefully
        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        assert model is not None
        assert "field" in model.model_fields

    @pytest.mark.asyncio
    async def test_get_clean_model_multiple_dynamic_fields(self) -> None:
        """Test that multiple dynamic fields are all refreshed."""
        calls: list[str] = []

        def fetcher_a() -> list[str]:
            calls.append("a")
            return ["opt_a1", "opt_a2"]

        def fetcher_b() -> list[str]:
            calls.append("b")
            return ["opt_b1", "opt_b2"]

        class TestSetup(SetupModel):
            field_a: Annotated[str, Dynamic(enum=fetcher_a)] = Field(default="opt_a1")
            field_b: Annotated[str, Dynamic(enum=fetcher_b)] = Field(default="opt_b1")

        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # Both fetchers should have been called
        assert "a" in calls
        assert "b" in calls

        # Both fields should have resolved enums
        assert model.model_fields["field_a"].json_schema_extra["enum"] == ["opt_a1", "opt_a2"]
        assert model.model_fields["field_b"].json_schema_extra["enum"] == ["opt_b1", "opt_b2"]

    @pytest.mark.asyncio
    async def test_get_clean_model_preserves_static_with_dynamic(self) -> None:
        """Test that static values are preserved alongside dynamic ones."""

        class TestSetup(SetupModel):
            field: Annotated[str, Dynamic(enum=lambda: ["opt1", "opt2"])] = Field(
                default="opt1",
                json_schema_extra={
                    "config": True,
                    "ui:widget": "dropdown",
                },
            )

        model = await TestSetup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        field_info = model.model_fields["field"]
        extra = field_info.json_schema_extra

        # Static values should be preserved
        assert extra["config"] is True
        assert extra["ui:widget"] == "dropdown"
        # Dynamic value should be resolved
        assert extra["enum"] == ["opt1", "opt2"]
        # Dynamic metadata should be removed
        assert not DynamicSchemaResolver.has_dynamic(field_info)

    @pytest.mark.asyncio
    async def test_get_clean_model_preserves_other_field_attributes(self) -> None:
        """Test that other FieldInfo attributes are preserved during refresh."""

        class TestSetup(SetupModel):
            field: Annotated[str, Dynamic(enum=lambda: ["a", "b"])] = Field(
                default="default_value",
                title="My Field",
                description="A test field",
            )

        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        field_info = model.model_fields["field"]

        # Core attributes should be preserved
        assert field_info.default == "default_value"
        assert field_info.title == "My Field"
        assert field_info.description == "A test field"


class TestCleanModelKeepsValidators:
    """The clean model is what a module receives at runtime: the setup class's validators must still run."""

    @staticmethod
    def _setup_class() -> type[SetupModel]:
        class LegacySetup(SetupModel):
            mode: str = Field(default="local")
            low: int = Field(default=0)
            high: int = Field(default=10)
            secret: str = Field(default="s", json_schema_extra={"config": True})

            @field_validator("mode", mode="before")
            @classmethod
            def _legacy_mode(cls, value: object) -> object:
                return "local" if value == "rest" else value

            @field_validator("secret")
            @classmethod
            def _upper_secret(cls, value: str) -> str:
                return value.upper()

            @model_validator(mode="after")
            def _ordered(self) -> "LegacySetup":
                if self.low > self.high:
                    msg = "low must be <= high"
                    raise ValueError(msg)
                return self

        return LegacySetup

    @pytest.mark.regression
    async def test_field_validator_runs_on_the_clean_model(self) -> None:
        model = await self._setup_class().get_clean_model(config_fields=False, hidden_fields=True)

        assert model(mode="rest").mode == "local"

    @pytest.mark.regression
    async def test_model_validator_runs_on_the_clean_model(self) -> None:
        model = await self._setup_class().get_clean_model(config_fields=False, hidden_fields=True)

        with pytest.raises(ValidationError, match="low must be <= high"):
            model(low=5, high=1)

    @pytest.mark.edge_case
    async def test_an_excluded_field_keeps_its_validator_without_running_it_on_the_default(self) -> None:
        """A filtered-out field stays declared (hidden): its validator runs on a stored value, not on the default."""
        model = await self._setup_class().get_clean_model(config_fields=False, hidden_fields=True, force=True)

        assert "secret" not in model.model_json_schema()["properties"]
        assert model(mode="rest").mode == "local"
        assert model(secret="abc").secret == "ABC"  # ruff: ignore[hardcoded-password-func-arg]

    async def test_validator_of_a_kept_config_field_runs(self) -> None:
        model = await self._setup_class().get_clean_model(config_fields=True, hidden_fields=True)

        assert model(secret="abc").secret == "ABC"  # ruff: ignore[hardcoded-password-func-arg]


class TestCleanModelAcceptsStoredPayloads:
    """A stored setup payload carries every field; the runtime clean model must still accept it."""

    async def test_a_forbid_setup_validates_its_full_stored_payload(self) -> None:
        class Strict(SetupModel):
            model_config = ConfigDict(extra="forbid")
            name: str = "a"
            api_base: str = Field(default="https://x", json_schema_extra={"config": True})

        clean = await Strict.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        setup = clean(name="b", api_base="https://y", resolved_tools={})
        assert setup.name == "b"
        assert "api_base" not in clean.model_json_schema()["properties"]
        assert "api_base" not in setup.model_dump()
        with pytest.raises(ValidationError):
            clean(name="b", unknown=1)

    async def test_computed_field_and_post_init_reading_an_excluded_field_work(self) -> None:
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

        stored = clean(name="b", region="us")
        assert (stored.endpoint, stored._seen) == ("us.api", "us")
        assert clean(name="b").endpoint == "eu.api"


class TestSetupModelSchema:
    """Tests for schema generation with dynamic fields."""

    @pytest.mark.asyncio
    async def test_schema_contains_resolved_enum(self) -> None:
        """Test that the generated schema contains resolved enum values."""

        class TestSetup(SetupModel):
            model_name: Annotated[str, Dynamic(enum=lambda: ["gpt-4", "gpt-3.5", "claude"])] = Field(default="gpt-4")

        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        schema = model.model_json_schema()

        # The schema should contain the enum values
        assert "properties" in schema
        assert "model_name" in schema["properties"]
        assert "enum" in schema["properties"]["model_name"]
        assert schema["properties"]["model_name"]["enum"] == ["gpt-4", "gpt-3.5", "claude"]

    @pytest.mark.asyncio
    async def test_schema_without_force_no_enum(self) -> None:
        """Test that schema without force doesn't call fetchers."""
        call_count = 0

        def fetcher() -> list[str]:
            nonlocal call_count
            call_count += 1
            return ["gpt-4", "gpt-3.5"]

        class TestSetup(SetupModel):
            model_name: Annotated[str, Dynamic(enum=fetcher)] = Field(default="gpt-4")

        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=False)

        # Fetcher should NOT have been called
        assert call_count == 0

        # The field should still have Dynamic metadata (not resolved)
        field_info = model.model_fields["model_name"]
        assert DynamicSchemaResolver.has_dynamic(field_info)


class TestNestedSetupModels:
    """Tests for nested SetupModel structures with dynamic fields."""

    @pytest.mark.asyncio
    async def test_nested_model_with_dynamic_field(self) -> None:
        """Test that nested models with dynamic fields work correctly."""

        class NestedConfig(BaseModel):
            nested_option: Annotated[str, Dynamic(enum=lambda: ["opt1", "opt2"])] = Field(default="opt1")

        class TestSetup(SetupModel):
            name: str = Field(default="test")
            config: NestedConfig = Field(default_factory=NestedConfig)

        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # Top-level fields should be present
        assert "name" in model.model_fields
        assert "config" in model.model_fields

        # Nested model's dynamic fields ARE refreshed by get_clean_model
        # when force=True. The config field should have the refreshed nested model.
        config_field = model.model_fields["config"]
        nested_annotation = config_field.annotation
        # The nested model's dynamic field should be resolved
        if hasattr(nested_annotation, "model_fields"):
            nested_field = nested_annotation.model_fields.get("nested_option")
            if nested_field:
                assert not DynamicSchemaResolver.has_dynamic(nested_field), "Nested dynamic field should be resolved"

    @pytest.mark.asyncio
    async def test_nested_model_refreshed_with_force(self) -> None:
        """Test that nested BaseModel dynamic fields are refreshed with force=True."""
        call_count = 0

        def nested_fetcher() -> list[str]:
            nonlocal call_count
            call_count += 1
            return ["nested_a", "nested_b"]

        class NestedConfig(BaseModel):
            nested_option: Annotated[str, Dynamic(enum=nested_fetcher)] = Field(default="nested_a")

        class TestSetup(SetupModel):
            config: NestedConfig = Field(default_factory=NestedConfig)

        model = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # The fetcher should have been called
        assert call_count == 1

        # The nested model's field should have resolved enum
        config_field = model.model_fields["config"]
        nested_model = config_field.annotation
        nested_field = nested_model.model_fields["nested_option"]
        assert nested_field.json_schema_extra["enum"] == ["nested_a", "nested_b"]
        assert not DynamicSchemaResolver.has_dynamic(nested_field)


class TestGenericTypeDetection:
    """Tests for generic type detection in SetupModel._get_base_model_type."""

    def test_detects_direct_base_model(self) -> None:
        """Test detection of direct BaseModel subclass."""

        class MyModel(BaseModel):
            field: str = "test"

        result = SetupModel._get_base_model_type(MyModel)
        assert result is MyModel

    def test_detects_optional_base_model(self) -> None:
        """Test detection of Optional[BaseModel]."""

        class MyModel(BaseModel):
            field: str = "test"

        result = SetupModel._get_base_model_type(MyModel | None)
        assert result is MyModel

    def test_detects_list_of_base_model(self) -> None:
        """Test detection of list[BaseModel]."""

        class MyModel(BaseModel):
            field: str = "test"

        result = SetupModel._get_base_model_type(list[MyModel])
        assert result is MyModel

    def test_detects_dict_value_base_model(self) -> None:
        """Test detection of dict[str, BaseModel]."""

        class MyModel(BaseModel):
            field: str = "test"

        result = SetupModel._get_base_model_type(dict[str, MyModel])
        assert result is MyModel

    def test_detects_set_of_base_model(self) -> None:
        """Test detection of set[BaseModel]."""

        class MyModel(BaseModel):
            field: str = "test"

        result = SetupModel._get_base_model_type(set[MyModel])
        assert result is MyModel

    def test_detects_tuple_of_base_model(self) -> None:
        """Test detection of tuple[BaseModel, ...]."""

        class MyModel(BaseModel):
            field: str = "test"

        result = SetupModel._get_base_model_type(tuple[MyModel, ...])
        assert result is MyModel

    def test_returns_none_for_plain_types(self) -> None:
        """Test returns None for non-BaseModel types."""
        assert SetupModel._get_base_model_type(str) is None
        assert SetupModel._get_base_model_type(int) is None
        assert SetupModel._get_base_model_type(list[str]) is None
        assert SetupModel._get_base_model_type(dict[str, int]) is None

    def test_returns_none_for_none_type(self) -> None:
        """Test returns None for None."""
        assert SetupModel._get_base_model_type(None) is None

    def test_detects_union_with_base_model(self) -> None:
        """Test detection of Union containing BaseModel."""

        class MyModel(BaseModel):
            field: str = "test"

        result = SetupModel._get_base_model_type(str | MyModel)
        assert result is MyModel

    @pytest.mark.asyncio
    async def test_list_nested_model_refreshed(self) -> None:
        """Test that list[BaseModel] with dynamic fields gets refreshed."""
        call_count = 0

        def item_fetcher() -> list[str]:
            nonlocal call_count
            call_count += 1
            return ["item_a", "item_b"]

        class ItemConfig(BaseModel):
            item_type: Annotated[str, Dynamic(enum=item_fetcher)] = Field(default="item_a")

        class TestSetup(SetupModel):
            items: list[ItemConfig] = Field(default_factory=list)

        await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # The nested fetcher should have been called
        assert call_count == 1

    @pytest.mark.asyncio
    async def test_optional_nested_model_refreshed(self) -> None:
        """Test that Optional[BaseModel] with dynamic fields gets refreshed."""
        call_count = 0

        def optional_fetcher() -> list[str]:
            nonlocal call_count
            call_count += 1
            return ["opt_a", "opt_b"]

        class OptionalConfig(BaseModel):
            opt_field: Annotated[str, Dynamic(enum=optional_fetcher)] = Field(default="opt_a")

        class TestSetup(SetupModel):
            optional_config: OptionalConfig | None = Field(default=None)

        await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # The nested fetcher should have been called
        assert call_count == 1

    @pytest.mark.asyncio
    async def test_dict_value_nested_model_refreshed(self) -> None:
        """Test that dict[str, BaseModel] with dynamic fields gets refreshed."""
        call_count = 0

        def dict_value_fetcher() -> list[str]:
            nonlocal call_count
            call_count += 1
            return ["val_a", "val_b"]

        class ValueConfig(BaseModel):
            value_type: Annotated[str, Dynamic(enum=dict_value_fetcher)] = Field(default="val_a")

        class TestSetup(SetupModel):
            configs: dict[str, ValueConfig] = Field(default_factory=dict)

        await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # The nested fetcher should have been called
        assert call_count == 1


class TestNestedModelUiOrder:
    """Tests for ui:order preservation in nested models."""

    @pytest.mark.asyncio
    async def test_nested_model_preserves_own_ui_order(self) -> None:
        """Test that nested model's ui:order is preserved, not overwritten by parent's."""

        class NestedConfig(BaseModel):
            """A nested configuration with its own ui:order."""

            model_config = ConfigDict(
                json_schema_extra={
                    "ui:order": ["field_b", "field_a"],
                }
            )

            field_a: str = Field(default="a")
            field_b: Annotated[str, Dynamic(enum=lambda: ["opt1", "opt2"])] = Field(default="opt1")

        class ParentSetup(SetupModel):
            """Parent setup with a different ui:order."""

            model_config = ConfigDict(
                json_schema_extra={
                    "ui:order": ["name", "config"],
                }
            )

            name: str = Field(default="test")
            config: NestedConfig = Field(default_factory=NestedConfig)

        model = await ParentSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # Parent's ui:order should be preserved
        parent_extra = model.model_config.get("json_schema_extra", {})
        assert parent_extra.get("ui:order") == ["name", "config"]

        # Nested model's ui:order should be preserved (not parent's)
        config_field = model.model_fields["config"]
        nested_model = config_field.annotation
        nested_extra = nested_model.model_config.get("json_schema_extra", {})
        assert nested_extra.get("ui:order") == ["field_b", "field_a"], (
            "Nested model should preserve its own ui:order, not inherit parent's"
        )

    @pytest.mark.asyncio
    async def test_deeply_nested_model_ui_order_preserved(self) -> None:
        """Test that deeply nested models preserve their ui:order at all levels."""

        class DeepNested(BaseModel):
            """Deepest level config."""

            model_config = ConfigDict(
                json_schema_extra={
                    "ui:order": ["deep_z", "deep_y"],
                }
            )

            deep_y: str = Field(default="y")
            deep_z: Annotated[str, Dynamic(enum=lambda: ["z1", "z2"])] = Field(default="z1")

        class MiddleNested(BaseModel):
            """Middle level config."""

            model_config = ConfigDict(
                json_schema_extra={
                    "ui:order": ["middle_b", "deep_config"],
                }
            )

            deep_config: DeepNested = Field(default_factory=DeepNested)
            middle_b: Annotated[str, Dynamic(enum=lambda: ["m1", "m2"])] = Field(default="m1")

        class RootSetup(SetupModel):
            """Root setup model."""

            model_config = ConfigDict(
                json_schema_extra={
                    "ui:order": ["root_field", "middle_config"],
                }
            )

            root_field: str = Field(default="root")
            middle_config: MiddleNested = Field(default_factory=MiddleNested)

        model = await RootSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        # Check root level ui:order
        root_extra = model.model_config.get("json_schema_extra", {})
        assert root_extra.get("ui:order") == ["root_field", "middle_config"]

        # Check middle level ui:order
        middle_model = model.model_fields["middle_config"].annotation
        middle_extra = middle_model.model_config.get("json_schema_extra", {})
        assert middle_extra.get("ui:order") == ["middle_b", "deep_config"]

        # Check deep level ui:order
        deep_model = middle_model.model_fields["deep_config"].annotation
        deep_extra = deep_model.model_config.get("json_schema_extra", {})
        assert deep_extra.get("ui:order") == ["deep_z", "deep_y"]


class TestCleanModelSchemaIsolation:
    """Tests that get_clean_model produces schemas without SetupModel internals."""

    @pytest.mark.asyncio
    async def test_clean_model_inherits_setup_model(self) -> None:
        """Clean model should inherit from SetupModel and have its methods."""

        class ToolSetup(SetupModel):
            enabled: bool = Field(default=True)

        model = await ToolSetup.get_clean_model(config_fields=False, hidden_fields=True)

        assert issubclass(model, SetupModel)
        assert "resolved_tools" in model.model_fields
        instance = model(enabled=True)
        assert await instance.build_tool_cache() is not None

    @pytest.mark.asyncio
    async def test_clean_model_schema_only_contains_declared_fields(self) -> None:
        """Clean model schema properties should match declared fields plus inherited resolved_tools."""

        class SimpleSetup(SetupModel):
            name: str = Field(default="test")
            value: int = Field(default=42)

        model = await SimpleSetup.get_clean_model(config_fields=False, hidden_fields=True)
        schema = model.model_json_schema()

        properties = schema.get("properties", {})
        assert {"name", "value"}.issubset(set(properties.keys()))

    @pytest.mark.asyncio
    async def test_clean_model_with_default_includes_resolved_tools(self) -> None:
        """Clean model with default config_fields=False should include resolved_tools."""

        class ToolSetup(SetupModel):
            enabled: bool = Field(default=True)

        model = await ToolSetup.get_clean_model(config_fields=False, hidden_fields=True)

        assert "resolved_tools" in model.model_fields

    @pytest.mark.asyncio
    async def test_clean_model_with_tool_reference_field(self) -> None:
        """Clean model with tool_reference_input field produces valid schema without ToolModuleInfo defs."""

        class ArchetypeSetup(SetupModel):
            name: str = Field(default="test")
            my_tools: tool_reference_input()  # type: ignore[valid-type]

        model = await ArchetypeSetup.get_clean_model(config_fields=False, hidden_fields=True)
        schema = model.model_json_schema()

        # Tool reference field should be in properties with custom array schema
        properties = schema.get("properties", {})
        assert "my_tools" in properties
        assert properties["my_tools"]["type"] == "array"
        assert properties["my_tools"]["items"]["properties"]["setupId"]["type"] == "string"
        assert properties["my_tools"]["ui:widget"] == "toolSelect"

        # resolved_tools is inherited from SetupModel base
        assert "resolved_tools" in model.model_fields


class TestCleanModelCallableExtra:
    """Tests for get_clean_model with non-dict json_schema_extra (callable)."""

    @pytest.mark.asyncio
    async def test_callable_json_schema_extra_treated_as_not_config_not_hidden(self) -> None:
        """Fields with callable json_schema_extra should not be treated as config or hidden."""

        def custom_extra(schema: dict) -> None:
            schema["example"] = "hello"

        class TestSetup(SetupModel):
            normal: str = Field(default="normal")
            custom: str = Field(default="custom", json_schema_extra=custom_extra)

        # config_fields=True: callable extra → not config, not hidden → included
        model = await TestSetup.get_clean_model(config_fields=True, hidden_fields=False, force=True)
        assert "custom" in model.model_fields

        # config_fields=False: callable extra → not config → included
        model2 = await TestSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)
        assert "custom" in model2.model_fields
