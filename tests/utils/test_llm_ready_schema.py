"""Tests for the LLM-ready schema: keys in a fixed order, every ``$ref`` replaced by what it names.

The schema is sent to a model as a tool definition, so what counts is the exact document: nothing
a field said about itself may be lost on the way, and no ``$ref`` may be left for the model to chase.
"""

import copy
import json
from collections.abc import Callable
from enum import Enum
from typing import Any

import pytest
from pydantic import BaseModel, Field

from digitalkin.utils.llm_ready_schema import CustomOrderSchema, LlmReadySchema

pytestmark = [pytest.mark.comp_utils]


class Level(Enum):
    """An enum, which pydantic emits as a definition behind a ``$ref``."""

    LOW = "low"
    HIGH = "high"


class Address(BaseModel):
    """Where it is."""

    city: str = Field(description="City name")
    level: Level


class Person(BaseModel):
    """A model reaching one definition four ways: directly, optionally, in a list and in a mapping."""

    home: Address
    work: Address | None = None
    past: list[Address] = Field(default_factory=list)
    by_year: dict[str, Address] = Field(default_factory=dict)
    name: str = Field(default="", examples=["Ada"])


class Described(BaseModel):
    """A model whose reference carries a description and a default of its own."""

    home: Address = Field(description="Where the person lives now")
    level: Level = Field(default=Level.HIGH, description="How urgent")


class Category(BaseModel):
    """A model that refers to itself."""

    label: str = ""
    children: list["Category"] = Field(default_factory=list)


class Ticket(BaseModel):
    """Fields named like schema keywords, declared in an order of their own."""

    summary: str = ""
    type: str = ""
    description: str = ""
    title: str = ""
    zone: str = ""


class Walk:
    """Read a schema at any depth."""

    @classmethod
    def keys(cls, node: Any) -> set[str]:
        """Collect every object key used anywhere in ``node``.

        Returns:
            The keys, at any depth.
        """
        if isinstance(node, dict):
            return set(node) | {key for value in node.values() for key in cls.keys(value)}
        if isinstance(node, list):
            return {key for item in node for key in cls.keys(item)}
        return set()


@pytest.mark.unit
class TestCustomOrderSchema:
    """``sort`` puts title, description, type, examples and properties first, in that order, at every depth."""

    def test_preferred_keys_come_first_in_their_order_and_the_others_keep_theirs(self) -> None:
        """Every preferred key is given out of place, and the other keys in neither alphabetical order."""
        schema = {
            "required": ["a"],
            "properties": {"a": {"type": "string"}},
            "examples": [{"a": "x"}],
            "type": "object",
            "additionalProperties": False,
            "description": "A test",
            "$defs": {},
            "title": "Test",
        }

        ordered = CustomOrderSchema().sort(schema)

        assert list(ordered) == [
            "title",
            "description",
            "type",
            "examples",
            "properties",
            "required",
            "additionalProperties",
            "$defs",
        ]
        assert ordered == schema

    def test_absent_preferred_keys_are_not_invented(self) -> None:
        assert list(CustomOrderSchema().sort({"default": 1, "type": "string", "anyOf": []}).items()) == [
            ("type", "string"),
            ("default", 1),
            ("anyOf", []),
        ]

    def test_every_nested_object_is_ordered_through_objects_and_lists(self) -> None:
        schema = {
            "anyOf": [
                {"type": "string", "title": "A"},
                {"items": {"type": "integer", "description": "n", "title": "N"}, "type": "array"},
                [{"type": "null", "title": "deep in a list of lists"}],
                "scalar",
            ],
            "properties": {"field": {"default": 0, "type": "integer", "title": "Field"}},
        }

        ordered = CustomOrderSchema().sort(schema)

        assert json.dumps(ordered) == json.dumps({
            "properties": {"field": {"title": "Field", "type": "integer", "default": 0}},
            "anyOf": [
                {"title": "A", "type": "string"},
                {"type": "array", "items": {"title": "N", "description": "n", "type": "integer"}},
                [{"title": "deep in a list of lists", "type": "null"}],
                "scalar",
            ],
        })

    def test_the_input_keeps_its_own_order(self) -> None:
        schema = {"type": "object", "title": "T", "properties": {"a": {"type": "string", "title": "A"}}}
        before = json.dumps(schema)

        CustomOrderSchema().sort(schema)

        assert json.dumps(schema) == before

    @pytest.mark.parametrize("value", ["hello", 42, 0.5, True, None])
    def test_a_scalar_is_returned_as_it_is(self, value: Any) -> None:
        assert CustomOrderSchema().sort(value) is value

    def test_fields_keep_their_declared_order_whatever_their_names(self) -> None:
        """Under ``properties`` the keys are field names, and their order is the model's."""
        assert list(LlmReadySchema.llm_ready_schema(Ticket)["properties"]) == [
            "summary",
            "type",
            "description",
            "title",
            "zone",
        ]


@pytest.mark.unit
class TestInlineRefs:
    """``inline_refs`` replaces every local ``$ref`` by its definition and drops ``$defs``."""

    def test_every_reference_is_replaced_wherever_it_sits(self) -> None:
        """A chain of three definitions, reached from a property, a list of variants, items and a mapping."""
        schema = {
            "$defs": {
                "Unused": {"type": "boolean"},
                "Leaf": {"type": "string", "enum": ["a", "b"]},
                "Branch": {"type": "object", "properties": {"leaf": {"$ref": "#/$defs/Leaf"}}},
                "Trunk": {
                    "type": "object",
                    "properties": {"branches": {"type": "array", "items": {"$ref": "#/$defs/Branch"}}},
                },
            },
            "type": "object",
            "required": ["trunk"],
            "properties": {
                "plain": {"type": "integer"},
                "trunk": {"$ref": "#/$defs/Trunk"},
                "either": {"oneOf": [{"type": "null"}, {"$ref": "#/$defs/Leaf"}, {"$ref": "#/$defs/Branch"}]},
                "by_name": {"type": "object", "additionalProperties": {"$ref": "#/$defs/Leaf"}},
            },
        }
        leaf = {"type": "string", "enum": ["a", "b"]}
        branch = {"type": "object", "properties": {"leaf": leaf}}

        assert LlmReadySchema.inline_refs(schema) == {
            "type": "object",
            "required": ["trunk"],
            "properties": {
                "plain": {"type": "integer"},
                "trunk": {"type": "object", "properties": {"branches": {"type": "array", "items": branch}}},
                "either": {"oneOf": [{"type": "null"}, leaf, branch]},
                "by_name": {"type": "object", "additionalProperties": leaf},
            },
        }

    def test_the_given_schema_is_left_as_it_was(self) -> None:
        schema = {
            "$defs": {"X": {"type": "object", "properties": {"y": {"$ref": "#/$defs/Y"}}}, "Y": {"type": "string"}},
            "properties": {"field": {"$ref": "#/$defs/X"}, "list": {"anyOf": [{"$ref": "#/$defs/Y"}]}},
        }
        before = copy.deepcopy(schema)

        LlmReadySchema.inline_refs(schema)

        assert schema == before

    def test_a_schema_without_references_only_loses_its_definitions(self) -> None:
        schema = {"type": "object", "title": "T", "required": ["a"], "properties": {"a": {"type": "string"}}}

        assert LlmReadySchema.inline_refs({**schema, "$defs": {"Unused": {"type": "null"}}}) == schema
        assert LlmReadySchema.inline_refs(schema) == schema


@pytest.mark.edge_case
class TestInlineRefsAtTheEdges:
    """What is not a plain local reference: a shared definition, a remote one, data, a name, a cycle."""

    def test_two_uses_of_one_definition_do_not_share_an_object(self) -> None:
        """A caller editing one inlined copy (a description, a default) must not change the other or the input."""
        schema = {
            "$defs": {"Box": {"type": "object", "properties": {"size": {"type": "integer"}}}},
            "properties": {"first": {"$ref": "#/$defs/Box"}, "second": {"$ref": "#/$defs/Box"}},
        }

        inlined = LlmReadySchema.inline_refs(schema)
        inlined["properties"]["first"]["properties"]["size"]["type"] = "changed"

        assert inlined["properties"]["second"] == {"type": "object", "properties": {"size": {"type": "integer"}}}
        assert schema["$defs"]["Box"] == {"type": "object", "properties": {"size": {"type": "integer"}}}

    def test_a_reference_that_is_not_a_local_definition_is_kept(self) -> None:
        """Only ``#/$defs/...`` names something this schema holds."""
        schema = {
            "$defs": {"A": {"type": "string"}},
            "properties": {"remote": {"$ref": "https://example.test/schema.json#/A"}, "local": {"$ref": "#/$defs/A"}},
        }

        assert LlmReadySchema.inline_refs(schema) == {
            "properties": {"remote": {"$ref": "https://example.test/schema.json#/A"}, "local": {"type": "string"}}
        }

    def test_what_a_field_says_beside_its_reference_is_kept(self) -> None:
        """Pydantic writes a field's own description and default next to its ``$ref``."""
        schema = {
            "$defs": {"Box": {"type": "object", "title": "Box"}},
            "properties": {
                "first": {"type": "string"},
                "box": {"$ref": "#/$defs/Box", "description": "The box to ship", "default": {}},
            },
        }

        assert LlmReadySchema.inline_refs(schema)["properties"]["box"] == {
            "type": "object",
            "title": "Box",
            "description": "The box to ship",
            "default": {},
        }

    def test_a_true_definition_leaves_what_the_field_says(self) -> None:
        """JSON Schema allows ``true`` as a definition; an MCP server that sends one must not break the schema."""
        schema = {
            "$defs": {"Any": True},
            "properties": {
                "value": {"$ref": "#/$defs/Any", "description": "Anything"},
                "bare": {"$ref": "#/$defs/Any"},
            },
        }

        assert LlmReadySchema.inline_refs(schema) == {"properties": {"value": {"description": "Anything"}, "bare": {}}}

    def test_a_false_definition_still_accepts_nothing(self) -> None:
        """``false`` refuses every value: read as ``{}``, the model would be told that anything goes."""
        nothing = {"$ref": "#/$defs/No"}
        schema = {
            "$defs": {"No": False},
            "properties": {"old": {**nothing, "description": "Removed"}},
            "additionalProperties": nothing,
            "not": nothing,
        }

        assert LlmReadySchema.inline_refs(schema) == {
            "properties": {"old": {"description": "Removed", "not": {}}},
            "additionalProperties": False,
            "not": False,
        }

    def test_a_ref_key_inside_data_is_data(self) -> None:
        """A tool that takes a JSON pointer as input shows one in its default and its examples."""
        pointer = {"$ref": "#/$defs/Box", "note": "the value a caller sends"}
        link = {"type": "object", "default": pointer, "examples": [pointer], "const": pointer}
        schema = {
            "$defs": {"Box": {"type": "object", "title": "Box"}},
            "properties": {"first": {"type": "string"}, "link": link, "box": {"$ref": "#/$defs/Box"}},
        }

        assert LlmReadySchema.inline_refs(schema) == {
            "properties": {"first": {"type": "string"}, "link": link, "box": {"type": "object", "title": "Box"}}
        }

    def test_a_property_named_like_the_reference_keyword_is_a_property(self) -> None:
        """Under ``properties`` the keys are field names: a field aliased ``$ref`` is declared like any other."""
        schema = {
            "$defs": {"Box": {"type": "object"}},
            "properties": {"other": {"$ref": "#/$defs/Box"}, "$ref": {"type": "string", "title": "Ref"}},
        }

        assert LlmReadySchema.inline_refs(schema) == {
            "properties": {"other": {"type": "object"}, "$ref": {"type": "string", "title": "Ref"}}
        }

    @pytest.mark.parametrize(
        "place",
        [
            lambda ref: {"items": ref},
            lambda ref: {"prefixItems": [ref, {"type": "string"}]},
            lambda ref: {"additionalProperties": ref},
            lambda ref: {"patternProperties": {"^x": ref}},
            lambda ref: {"anyOf": [ref, {"type": "null"}]},
            lambda ref: {"allOf": [ref]},
            lambda ref: {"oneOf": [ref]},
            lambda ref: {"not": ref},
            lambda ref: {"if": ref, "then": ref, "else": ref},
        ],
        ids=[
            "items",
            "prefixItems",
            "additionalProperties",
            "patternProperties",
            "anyOf",
            "allOf",
            "oneOf",
            "not",
            "if",
        ],
    )
    def test_a_ref_is_resolved_wherever_a_subschema_is_expected(self, place: Callable[[dict], dict]) -> None:
        schema = {"$defs": {"Box": {"type": "object"}}, "properties": {"p": place({"$ref": "#/$defs/Box"})}}

        assert "$ref" not in str(LlmReadySchema.inline_refs(schema))

    def test_a_ref_in_an_enum_is_data(self) -> None:
        pointer = {"$ref": "#/$defs/Box"}
        schema = {"$defs": {"Box": {"type": "object"}}, "properties": {"p": {"enum": [pointer]}}}

        assert LlmReadySchema.inline_refs(schema) == {"properties": {"p": {"enum": [pointer]}}}

    def test_a_definition_that_refers_to_itself_ends(self) -> None:
        """What a self-reference becomes is not documented; that the call returns is the least it owes."""
        schema = {
            "$defs": {
                "Node": {
                    "type": "object",
                    "properties": {"next": {"anyOf": [{"$ref": "#/$defs/Node"}, {"type": "null"}]}},
                }
            },
            "properties": {"head": {"$ref": "#/$defs/Node"}},
        }

        inlined = LlmReadySchema.inline_refs(schema)

        assert inlined["properties"]["head"]["type"] == "object"


@pytest.mark.unit
class TestLlmReadySchema:
    """``llm_ready_schema`` on real models: the document a model provider receives."""

    def test_a_model_is_written_out_whole_in_the_llm_order(self) -> None:
        """Compared as text, so key order counts: one definition inlined directly, optionally, in a list, in a mapping."""
        level = {
            "title": "Level",
            "description": "An enum, which pydantic emits as a definition behind a ``$ref``.",
            "type": "string",
            "enum": ["low", "high"],
        }
        address = {
            "title": "Address",
            "description": "Where it is.",
            "type": "object",
            "properties": {
                "city": {"title": "City", "description": "City name", "type": "string"},
                "level": level,
            },
            "required": ["city", "level"],
        }

        schema = LlmReadySchema.llm_ready_schema(Person)

        assert json.dumps(schema, indent=1) == json.dumps(
            {
                "title": "Person",
                "description": "A model reaching one definition four ways: directly, optionally, in a list and in a mapping.",
                "type": "object",
                "properties": {
                    "home": address,
                    "work": {"anyOf": [address, {"type": "null"}], "default": None},
                    "past": {"title": "Past", "type": "array", "items": address},
                    "by_year": {"title": "By Year", "type": "object", "additionalProperties": address},
                    "name": {"title": "Name", "type": "string", "examples": ["Ada"], "default": ""},
                },
                "required": ["home"],
            },
            indent=1,
        )

    def test_no_reference_and_no_definition_is_left_at_any_depth(self) -> None:
        assert Walk.keys(Person.model_json_schema()) >= {"$ref", "$defs"}
        assert Walk.keys(LlmReadySchema.llm_ready_schema(Person)) & {"$ref", "$defs"} == set()

    def test_a_field_description_on_a_nested_model_reaches_the_llm(self) -> None:
        properties = LlmReadySchema.llm_ready_schema(Described)["properties"]

        assert properties["home"]["description"] == "Where the person lives now"
        assert (properties["level"]["description"], properties["level"]["default"]) == ("How urgent", "high")
        assert properties["level"]["enum"] == ["low", "high"]

    def test_a_model_that_refers_to_itself_gets_a_schema(self) -> None:
        schema = LlmReadySchema.llm_ready_schema(Category)

        assert schema["title"] == "Category"
        assert list(schema["properties"]) == ["label", "children"]
