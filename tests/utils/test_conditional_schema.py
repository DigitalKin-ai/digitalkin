"""Conditional field visibility: the emitted JSON Schema, judged by a JSON Schema validator.

The contract (``docs/module_authoring.md``): ``Conditional(trigger=..., show_when=...)`` in
``Annotated`` metadata, with ``ConditionalSchemaMixin`` as a base, emits ``if``/``then`` clauses so a
form shows the field only when the trigger matches. The clauses are checked twice: as exact
documents, and by what ``jsonschema`` (an implementation the SDK does not own) accepts and refuses.
"""

from enum import Enum
from typing import Annotated, Any, Literal

import jsonschema
import pytest
from annotated_types import MinLen
from hypothesis import given
from hypothesis import strategies as st
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, ValidationError
from pydantic.json_schema import SkipJsonSchema

from digitalkin.utils.conditional_schema import Conditional, ConditionalField, ConditionalSchemaMixin
from digitalkin.utils.schema_splitter import SchemaSplitter

pytestmark = [pytest.mark.comp_utils]


class Engine(str, Enum):
    """Search engines, published through a ``$ref``."""

    DUCKDUCKGO = "duckduckgo"
    TAVILY = "tavily"


class Retry(BaseModel):
    """Nested model, published through a ``$ref``."""

    attempts: int = 3


class Tools(ConditionalSchemaMixin):
    """Every decision of the mixin in one model: bool, const, enum, grouping, required, ``$ref``."""

    model_config = ConfigDict(json_schema_extra={"ui:order": ["mode", "web_search", "engine"]})

    mode: Literal["basic", "standard", "advanced"] = "basic"
    web_search: bool = Field(..., title="Web search")
    engine: Annotated[Engine, Conditional(trigger="web_search", show_when=True)] = Field(
        default=Engine.DUCKDUCKGO,
        description="Search engine",
        json_schema_extra={"ui:widget": "select"},
    )
    offline_note: Annotated[str, Conditional(trigger="web_search", show_when=False, required_when_shown=False)] = "n/a"
    name: str = "agent"
    retry: Annotated[Retry, Conditional(trigger="mode", show_when=["standard", "advanced"])] = Field(
        default_factory=Retry
    )
    api_key: Annotated[str, MinLen(4), Conditional(trigger="web_search", show_when=True)] = Field(...)
    expert_flag: Annotated[bool, Conditional(trigger="mode", show_when=["advanced"], required_when_shown=False)] = False
    # Optional, in the same group as the two required fields above: the group's required list names only those.
    region: Annotated[str, Conditional(trigger="web_search", show_when=True, required_when_shown=False)] = "eu"


class ToolsValidity:
    """What the contract says a ``Tools`` document must satisfy, written without the schema."""

    @staticmethod
    def expected(doc: dict[str, Any]) -> bool:
        """Tell whether ``doc`` respects the visibility rules of ``Tools``.

        Args:
            doc: Candidate setup content.

        Returns:
            True when the always-visible fields are valid and every shown field is valid.
        """
        if "web_search" not in doc or not isinstance(doc["web_search"], bool):
            return False
        if "mode" in doc and doc["mode"] not in {"basic", "standard", "advanced"}:
            return False
        if "name" in doc and not isinstance(doc["name"], str):
            return False
        search_on = doc["web_search"] is True
        search_off = doc["web_search"] is False
        mode = doc.get("mode")
        if search_on:
            if doc.get("engine") not in {"duckduckgo", "tavily"}:
                return False
            if not isinstance(doc.get("api_key"), str) or len(doc["api_key"]) < 4:
                return False
            if "region" in doc and not isinstance(doc["region"], str):
                return False
        if search_off and "offline_note" in doc and not isinstance(doc["offline_note"], str):
            return False
        if mode in {"standard", "advanced"}:
            retry = doc.get("retry")
            if not isinstance(retry, dict):
                return False
            if "attempts" in retry and (isinstance(retry["attempts"], bool) or not isinstance(retry["attempts"], int)):
                return False
        return not (mode == "advanced" and "expert_flag" in doc and not isinstance(doc["expert_flag"], bool))


@pytest.mark.unit
class TestConditionalFieldNormalization:
    """``show_when`` accepts a bool, a string or a list; only a one-item list is collapsed."""

    @pytest.mark.parametrize(
        ("given_value", "stored"),
        [
            (True, True),
            (False, False),
            ("advanced", "advanced"),
            (["advanced"], "advanced"),
            (["standard", "advanced"], ["standard", "advanced"]),
            (["advanced", "standard"], ["advanced", "standard"]),
            ([], []),
        ],
    )
    def test_show_when_is_stored_as_the_contract_says(self, given_value: Any, stored: Any) -> None:
        cond = ConditionalField(trigger="mode", show_when=given_value)

        assert cond.show_when == stored
        assert type(cond.show_when) is type(stored)
        assert (cond.trigger, cond.required_when_shown) == ("mode", True)

    def test_conditional_is_the_documented_alias(self) -> None:
        from digitalkin.utils import Conditional as ExportedConditional

        assert ExportedConditional is ConditionalField
        assert Conditional is ConditionalField


@pytest.mark.unit
class TestMetadataLookup:
    """The marker is found wherever it sits in the ``Annotated`` metadata."""

    def test_marker_is_found_behind_other_metadata(self) -> None:
        cond = ConditionalField(trigger="enabled", show_when=True)

        class Model(BaseModel):
            plain: str = "v"
            constrained: Annotated[str, MinLen(2), "note"] = "vv"
            option: Annotated[str, MinLen(2), "note", cond, "trailing"] = "vv"

        assert ConditionalSchemaMixin.get_conditional_metadata(Model.model_fields["option"]) is cond
        assert ConditionalSchemaMixin.has_conditional(Model.model_fields["option"]) is True
        for name in ("plain", "constrained"):
            assert ConditionalSchemaMixin.get_conditional_metadata(Model.model_fields[name]) is None
            assert ConditionalSchemaMixin.has_conditional(Model.model_fields[name]) is False


@pytest.mark.contract
class TestGeneratedSchema:
    """The exact document handed to react-jsonschema-form."""

    def test_full_document(self) -> None:
        schema = Tools.model_json_schema()

        assert schema == {
            "description": "Every decision of the mixin in one model: bool, const, enum, grouping, required, ``$ref``.",
            "title": "Tools",
            "type": "object",
            "ui:order": ["mode", "web_search", "engine"],
            "properties": {
                "mode": {
                    "default": "basic",
                    "enum": ["basic", "standard", "advanced"],
                    "title": "Mode",
                    "type": "string",
                },
                "web_search": {"title": "Web search", "type": "boolean"},
                "name": {"default": "agent", "title": "Name", "type": "string"},
            },
            "required": ["web_search"],
            "allOf": [
                {
                    "if": {"properties": {"web_search": {"const": True}}, "required": ["web_search"]},
                    "then": {
                        "properties": {
                            "engine": {
                                "description": "Search engine",
                                "enum": ["duckduckgo", "tavily"],
                                "title": "Engine",
                                "type": "string",
                                "default": "duckduckgo",
                                "ui:widget": "select",
                            },
                            "api_key": {"minLength": 4, "title": "Api Key", "type": "string"},
                            "region": {"default": "eu", "title": "Region", "type": "string"},
                        },
                        "required": ["engine", "api_key"],
                    },
                },
                {
                    "if": {"properties": {"web_search": {"const": False}}, "required": ["web_search"]},
                    "then": {
                        "properties": {"offline_note": {"default": "n/a", "title": "Offline Note", "type": "string"}}
                    },
                },
                {
                    "if": {
                        "properties": {"mode": {"enum": ["standard", "advanced"]}},
                        "required": ["mode"],
                    },
                    "then": {
                        "properties": {
                            "retry": {
                                "description": "Nested model, published through a ``$ref``.",
                                "properties": {"attempts": {"default": 3, "title": "Attempts", "type": "integer"}},
                                "title": "Retry",
                                "type": "object",
                            }
                        },
                        "required": ["retry"],
                    },
                },
                {
                    "if": {"properties": {"mode": {"const": "advanced"}}, "required": ["mode"]},
                    "then": {
                        "properties": {"expert_flag": {"default": False, "title": "Expert Flag", "type": "boolean"}}
                    },
                },
            ],
        }
        # Dict equality ignores order; the form renders fields in this order.
        assert list(schema["properties"]) == ["mode", "web_search", "name"]
        assert list(schema["allOf"][0]["then"]["properties"]) == ["engine", "api_key", "region"]

    def test_false_trigger_is_a_real_const_not_a_missing_clause(self) -> None:
        """``show_when=False`` is falsy: a truthiness check would emit ``const: True`` or nothing."""
        clause = Tools.model_json_schema()["allOf"][1]["if"]["properties"]["web_search"]

        assert clause == {"const": False}
        assert clause["const"] is False

    def test_the_document_is_a_valid_json_schema(self) -> None:
        jsonschema.Draft202012Validator.check_schema(Tools.model_json_schema())

    def test_generation_is_repeatable_and_leaves_the_model_intact(self) -> None:
        """The mixin deletes properties from the document it is given; a second call must not see that."""
        first = Tools.model_json_schema()
        second = Tools.model_json_schema()

        assert first == second
        assert first is not second
        assert list(Tools.model_fields) == [
            "mode",
            "web_search",
            "engine",
            "offline_note",
            "name",
            "retry",
            "api_key",
            "expert_flag",
            "region",
        ]
        assert Tools(web_search=True, api_key="sk-1234").engine is Engine.DUCKDUCKGO

    def test_model_without_conditionals_is_published_like_a_plain_model(self) -> None:
        class Plain(BaseModel):
            name: str = "x"
            count: int = Field(..., ge=1)

        class Mixed(ConditionalSchemaMixin):
            name: str = "x"
            count: int = Field(..., ge=1)

        expected = Plain.model_json_schema()
        expected["title"] = "Mixed"

        assert Mixed.model_json_schema() == expected
        assert "allOf" not in Mixed.model_json_schema()

    def test_field_less_model_is_published(self) -> None:
        class Empty(ConditionalSchemaMixin):
            pass

        assert Empty.model_json_schema() == {"properties": {}, "title": "Empty", "type": "object"}

    def test_all_of_declared_by_the_author_is_kept_and_the_clauses_come_after_it(self) -> None:
        """``json_schema_extra`` may already carry an ``allOf``: the mixin appends, it does not start over."""
        own_rule = {"if": {"required": ["proxy"]}, "then": {"required": ["region"]}}

        class Rules(ConditionalSchemaMixin):
            model_config = ConfigDict(json_schema_extra={"allOf": [own_rule]})

            enabled: bool = False
            proxy: str = ""
            region: str = ""
            option: Annotated[str, Conditional(trigger="enabled", show_when=True)] = "v"
            fallback: Annotated[str, Conditional(trigger="enabled", show_when=False, required_when_shown=False)] = "w"

        schema = Rules.model_json_schema()

        assert schema["allOf"] == [
            own_rule,
            {
                "if": {"properties": {"enabled": {"const": True}}, "required": ["enabled"]},
                "then": {
                    "properties": {"option": {"default": "v", "title": "Option", "type": "string"}},
                    "required": ["option"],
                },
            },
            {
                "if": {"properties": {"enabled": {"const": False}}, "required": ["enabled"]},
                "then": {"properties": {"fallback": {"default": "w", "title": "Fallback", "type": "string"}}},
            },
        ]
        validator = jsonschema.Draft202012Validator(schema)
        # The author's rule still applies, next to the generated ones.
        assert [e.message for e in validator.iter_errors({"enabled": True, "option": "x", "proxy": "p"})] == [
            "'region' is a required property"
        ]
        assert validator.is_valid({"enabled": True, "option": "x", "proxy": "p", "region": "eu"})

    def test_generation_is_repeatable_when_the_author_declares_an_all_of(self) -> None:
        own_rule = {"if": {"required": ["proxy"]}, "then": {"required": ["region"]}}

        class Rules(ConditionalSchemaMixin):
            model_config = ConfigDict(json_schema_extra={"allOf": [own_rule]})

            enabled: bool = False
            proxy: str = ""
            region: str = ""
            option: Annotated[str, Conditional(trigger="enabled", show_when=True)] = "v"

        first = Rules.model_json_schema()
        second = Rules.model_json_schema()
        third = Rules.model_json_schema(mode="serialization")

        assert [len(schema["allOf"]) for schema in (first, second, third)] == [2, 2, 2]
        assert Rules.model_config["json_schema_extra"] == {"allOf": [own_rule]}

    def test_aliased_field_is_still_conditional(self) -> None:
        class Aliased(ConditionalSchemaMixin):
            enabled: bool = False
            api_key: Annotated[str, Conditional(trigger="enabled", show_when=True)] = Field(default="k", alias="apiKey")

        schema = Aliased.model_json_schema()

        assert list(schema["properties"]) == ["enabled"]
        assert schema["allOf"] == [
            {
                "if": {"properties": {"enabled": {"const": True}}, "required": ["enabled"]},
                "then": {
                    "properties": {"apiKey": {"default": "k", "title": "Apikey", "type": "string"}},
                    "required": ["apiKey"],
                },
            }
        ]

    @pytest.mark.parametrize(
        ("mode", "by_alias", "published"),
        [
            pytest.param("validation", True, ["bb", "c"], id="first-alias-choice"),
            pytest.param("serialization", True, ["b", "cc"], id="serialization-alias"),
            pytest.param("validation", False, ["b", "c"], id="python-names-when-aliases-are-off"),
        ],
    )
    def test_field_is_conditional_under_the_name_the_schema_publishes(
        self, mode: Literal["validation", "serialization"], *, by_alias: bool, published: list[str]
    ) -> None:
        class Aliased(ConditionalSchemaMixin):
            enabled: bool = False
            b: Annotated[str, Conditional(trigger="enabled", show_when=True)] = Field(
                default="v", validation_alias=AliasChoices("bb", "b2")
            )
            c: Annotated[str, Conditional(trigger="enabled", show_when=True)] = Field(
                default="w", serialization_alias="cc"
            )

        schema = Aliased.model_json_schema(mode=mode, by_alias=by_alias)

        assert list(schema["properties"]) == ["enabled"]
        assert list(schema["allOf"][0]["then"]["properties"]) == published
        assert set(schema.get("required", [])) <= {"enabled"}


@pytest.mark.validation
class TestVisibilitySemantics:
    """What a JSON Schema validator accepts once the clauses are in place."""

    @pytest.mark.parametrize(
        ("doc", "errors"),
        [
            pytest.param(
                {"web_search": True, "engine": "tavily", "api_key": "sk-1234"},
                [],
                id="shown-and-filled",
            ),
            pytest.param(
                {"web_search": True},
                ["'engine' is a required property", "'api_key' is a required property"],
                id="shown-fields-become-required",
            ),
            pytest.param(
                {"web_search": True, "engine": "bing", "api_key": "sk-1234"},
                ["'bing' is not one of ['duckduckgo', 'tavily']"],
                id="shown-field-keeps-its-enum",
            ),
            pytest.param(
                {"web_search": True, "engine": "tavily", "api_key": "sk"},
                ["'sk' is too short"],
                id="shown-field-keeps-its-constraint",
            ),
            pytest.param(
                {"web_search": True, "engine": "tavily", "api_key": "sk-1234", "region": 5},
                ["5 is not of type 'string'"],
                id="optional-field-next-to-required-ones-is-validated-not-required",
            ),
            pytest.param({"web_search": False}, [], id="hidden-fields-are-not-required"),
            pytest.param(
                {"web_search": False, "engine": "bing", "api_key": 3},
                [],
                id="hidden-fields-are-not-validated",
            ),
            pytest.param(
                {"web_search": False, "offline_note": 7},
                ["7 is not of type 'string'"],
                id="false-trigger-shows-its-own-field",
            ),
            pytest.param(
                {"web_search": True, "engine": "tavily", "api_key": "sk-1234", "offline_note": 7},
                [],
                id="false-trigger-field-hidden-when-true",
            ),
            pytest.param(
                {"web_search": False, "mode": "standard"},
                ["'retry' is a required property"],
                id="enum-trigger-first-value",
            ),
            pytest.param(
                {"web_search": False, "mode": "advanced"},
                ["'retry' is a required property"],
                id="enum-trigger-last-value",
            ),
            pytest.param(
                {"web_search": False, "mode": "advanced", "retry": {"attempts": "many"}, "expert_flag": "yes"},
                ["'many' is not of type 'integer'", "'yes' is not of type 'boolean'"],
                id="resolved-ref-and-one-item-list-are-enforced",
            ),
            pytest.param(
                {"web_search": False, "mode": "standard", "retry": {}, "expert_flag": "yes"},
                [],
                id="one-item-list-does-not-leak-to-other-values",
            ),
            pytest.param({"web_search": False, "mode": "basic"}, [], id="enum-trigger-unlisted-value"),
            pytest.param(
                {"mode": "standard", "retry": {}},
                ["'web_search' is a required property"],
                id="unconditional-required-survives",
            ),
        ],
    )
    def test_documents_are_judged_by_the_trigger_value(self, doc: dict[str, Any], errors: list[str]) -> None:
        validator = jsonschema.Draft202012Validator(Tools.model_json_schema())

        assert sorted(error.message for error in validator.iter_errors(doc)) == sorted(errors)

    def test_shown_field_is_accepted_on_a_model_that_forbids_extras(self) -> None:
        class Strict(ConditionalSchemaMixin):
            model_config = ConfigDict(extra="forbid")

            enabled: bool = False
            option: Annotated[str, Conditional(trigger="enabled", show_when=True)] = "v"

        doc = {"enabled": True, "option": "chosen"}
        assert Strict.model_validate(doc).option == "chosen"

        validator = jsonschema.Draft202012Validator(Strict.model_json_schema())
        assert [error.message for error in validator.iter_errors(doc)] == []
        # The model still forbids extras: an undeclared key is refused by both.
        unknown = {"enabled": True, "option": "chosen", "other": 1}
        with pytest.raises(ValidationError):
            Strict.model_validate(unknown)
        assert not validator.is_valid(unknown)


@pytest.mark.property
class TestVisibilityProperty:
    """Any document: the schema and the visibility rules written by hand must agree."""

    @given(
        doc=st.fixed_dictionaries(
            {"web_search": st.booleans()},
            optional={
                "mode": st.sampled_from(["basic", "standard", "advanced", "expert"]),
                "name": st.one_of(st.text(max_size=3), st.integers()),
                "engine": st.sampled_from(["duckduckgo", "tavily", "bing", 3]),
                "api_key": st.one_of(st.text(max_size=6), st.integers()),
                "offline_note": st.one_of(st.text(max_size=3), st.integers()),
                "retry": st.one_of(
                    st.fixed_dictionaries({}, optional={"attempts": st.one_of(st.integers(), st.text(max_size=2))}),
                    st.text(max_size=2),
                ),
                "expert_flag": st.one_of(st.booleans(), st.text(max_size=2)),
                "region": st.one_of(st.text(max_size=2), st.integers()),
            },
        )
    )
    def test_schema_agrees_with_the_visibility_rules(self, doc: dict[str, Any]) -> None:
        validator = jsonschema.Draft202012Validator(Tools.model_json_schema())

        assert validator.is_valid(doc) is ToolsValidity.expected(doc), doc


@pytest.mark.edge_case
class TestInheritanceAndNesting:
    """Subclasses, nested models and the serialization schema go through the same rewrite."""

    def test_subclass_adds_conditions_on_an_inherited_trigger(self) -> None:
        class Base(ConditionalSchemaMixin):
            enabled: bool = False
            base_option: Annotated[str, Conditional(trigger="enabled", show_when=True)] = "b"

        class Child(Base):
            mode: Literal["a", "b"] = "a"
            child_option: Annotated[int, Conditional(trigger="enabled", show_when=True)] = 1
            b_only: Annotated[int, Conditional(trigger="mode", show_when="b", required_when_shown=False)] = 2

        schema = Child.model_json_schema()

        assert list(schema["properties"]) == ["enabled", "mode"]
        assert schema["allOf"] == [
            {
                "if": {"properties": {"enabled": {"const": True}}, "required": ["enabled"]},
                "then": {
                    "properties": {
                        "base_option": {"default": "b", "title": "Base Option", "type": "string"},
                        "child_option": {"default": 1, "title": "Child Option", "type": "integer"},
                    },
                    "required": ["base_option", "child_option"],
                },
            },
            {
                "if": {"properties": {"mode": {"const": "b"}}, "required": ["mode"]},
                "then": {"properties": {"b_only": {"default": 2, "title": "B Only", "type": "integer"}}},
            },
        ]
        # The parent's own schema is not polluted by the child's fields.
        assert list(Base.model_json_schema()["allOf"][0]["then"]["properties"]) == ["base_option"]

    def test_nested_mixin_model_keeps_its_clauses_under_defs(self) -> None:
        class Inner(ConditionalSchemaMixin):
            enabled: bool = False
            inner_option: Annotated[str, Conditional(trigger="enabled", show_when=True)] = "i"

        class Outer(ConditionalSchemaMixin):
            advanced: bool = False
            inner: Inner = Field(default_factory=Inner)
            tuning: Annotated[Inner, Conditional(trigger="advanced", show_when=True)] = Field(default_factory=Inner)

        schema = Outer.model_json_schema()
        inner_clauses = [
            {
                "if": {"properties": {"enabled": {"const": True}}, "required": ["enabled"]},
                "then": {
                    "properties": {"inner_option": {"default": "i", "title": "Inner Option", "type": "string"}},
                    "required": ["inner_option"],
                },
            }
        ]

        assert schema["$defs"]["Inner"]["allOf"] == inner_clauses
        assert list(schema["$defs"]["Inner"]["properties"]) == ["enabled"]
        assert schema["properties"] == {
            "advanced": {"default": False, "title": "Advanced", "type": "boolean"},
            "inner": {"$ref": "#/$defs/Inner"},
        }
        # The conditional nested field is inlined, clauses included.
        tuning = schema["allOf"][0]["then"]["properties"]["tuning"]
        assert tuning["allOf"] == inner_clauses
        assert list(tuning["properties"]) == ["enabled"]
        validator = jsonschema.Draft202012Validator(schema)
        assert [e.message for e in validator.iter_errors({"advanced": True, "tuning": {"enabled": True}})] == [
            "'inner_option' is a required property"
        ]
        assert validator.is_valid({"advanced": False, "tuning": {"enabled": True}})

    def test_conditional_field_left_out_of_the_schema_is_skipped_without_an_error(self) -> None:
        """A field pydantic does not publish has no property to move: the others still become conditional."""

        class Partly(ConditionalSchemaMixin):
            enabled: bool = False
            internal: Annotated[SkipJsonSchema[str], Conditional(trigger="enabled", show_when=True)] = "hidden"
            write_only: Annotated[str, Conditional(trigger="enabled", show_when=True)] = Field(
                default="w", exclude=True
            )
            option: Annotated[str, Conditional(trigger="enabled", show_when=True)] = "v"

        option = {"default": "v", "title": "Option", "type": "string"}
        write_only = {"default": "w", "title": "Write Only", "type": "string"}
        if_enabled = {"properties": {"enabled": {"const": True}}, "required": ["enabled"]}

        validation = Partly.model_json_schema()
        serialization = Partly.model_json_schema(mode="serialization")

        # Validation publishes the excluded field, serialization does not; neither publishes the skipped one.
        assert validation["allOf"] == [
            {
                "if": if_enabled,
                "then": {
                    "properties": {"write_only": write_only, "option": option},
                    "required": ["write_only", "option"],
                },
            }
        ]
        assert serialization["allOf"] == [
            {"if": if_enabled, "then": {"properties": {"option": option}, "required": ["option"]}}
        ]
        for schema in (validation, serialization):
            assert list(schema["properties"]) == ["enabled"]
            assert "internal" not in str(schema)

    def test_serialization_schema_is_rewritten_too(self) -> None:
        schema = Tools.model_json_schema(mode="serialization")

        assert list(schema["properties"]) == ["mode", "web_search", "name"]
        assert [clause["if"] for clause in schema["allOf"]] == [
            {"properties": {"web_search": {"const": True}}, "required": ["web_search"]},
            {"properties": {"web_search": {"const": False}}, "required": ["web_search"]},
            {"properties": {"mode": {"enum": ["standard", "advanced"]}}, "required": ["mode"]},
            {"properties": {"mode": {"const": "advanced"}}, "required": ["mode"]},
        ]
        # Serialization marks defaulted fields required; none of the moved fields may stay behind.
        assert set(schema["required"]) <= {"mode", "web_search", "name"}


@pytest.mark.contract
class TestSchemaSplitterInterop:
    """``SchemaSplitter`` reads the ``ui:*`` hints of fields that now live under ``allOf``."""

    def test_ui_hints_of_conditional_fields_reach_the_ui_schema(self) -> None:
        class Form(ConditionalSchemaMixin):
            model_config = ConfigDict(json_schema_extra={"ui:order": ["enabled", "engine", "other"]})

            enabled: bool = Field(..., json_schema_extra={"ui:widget": "checkbox"})
            engine: Annotated[Literal["a", "b"], Conditional(trigger="enabled", show_when=True)] = Field(
                default="a", json_schema_extra={"ui:widget": "GroupedIconSelectWidget", "ui:placeholder": "Pick..."}
            )
            other: bool = Field(default=False, json_schema_extra={"ui:widget": "radio"})

        json_schema, ui_schema = SchemaSplitter.split(Form.model_json_schema())

        assert ui_schema == {
            "ui:order": ["enabled", "engine", "other"],
            "enabled": {"ui:widget": "checkbox"},
            "engine": {"ui:widget": "GroupedIconSelectWidget", "ui:placeholder": "Pick..."},
            "other": {"ui:widget": "radio"},
        }
        assert json_schema["allOf"] == [
            {
                "if": {"properties": {"enabled": {"const": True}}, "required": ["enabled"]},
                "then": {
                    "properties": {"engine": {"default": "a", "enum": ["a", "b"], "title": "Engine", "type": "string"}},
                    "required": ["engine"],
                },
            }
        ]
        assert json_schema["properties"] == {
            "enabled": {"title": "Enabled", "type": "boolean"},
            "other": {"default": False, "title": "Other", "type": "boolean"},
        }
