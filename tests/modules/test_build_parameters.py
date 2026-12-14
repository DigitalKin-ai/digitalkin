"""``ToolModuleInfo.extract_tools_from_schema``: a tool module's published input schema turned into LLM tools.

The schema parsed here is a peer's: a tool module publishes it with ``get_input_format(llm_format=True)`` and
the caller receives it through a protobuf ``Struct``. So the extractor is fed what a real module publishes,
after a real ``Struct`` round trip, and hand-built schemas only for shapes other SDK versions or other
generators may send.
"""

import copy
import json
from enum import Enum
from typing import Any, Literal

import pytest
from google.protobuf import json_format, struct_pb2
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import BaseModel, Field

from digitalkin.models.module.base_types import DataModel, DataTrigger
from digitalkin.models.module.tool_cache import ToolDefinition, ToolModuleInfo
from digitalkin.modules.tool_module import ToolModule

pytestmark = [pytest.mark.comp_modules]


class _Category(str, Enum):
    BILLING = "billing"
    SUPPORT = "support"
    SALES = "sales"


class _CostBudget(BaseModel):
    """Spending bounds of one call."""

    max_cost_usd: float
    prefer_low_cost: bool = False


class _CitationQuery(BaseModel):
    journal: str
    author: str


class _TextPayload(BaseModel):
    kind: Literal["text"] = "text"
    body: str


class _PingPayload(BaseModel):
    kind: Literal["ping"] = "ping"


class _SearchTrigger(DataTrigger):
    """Search for information."""

    display_name = "Search"
    protocol: Literal["search"] = "search"
    query: str
    category: _Category
    limit: int = 1000
    cost_budget: _CostBudget | None = None
    json_path: str | None = Field(default=None, description="Dot-notation path")


class _CitMatchTrigger(DataTrigger):
    """Match citations."""

    display_name = "Match citations"
    protocol: Literal["cit_match"] = "cit_match"
    citations: list[_CitationQuery]
    payload: _TextPayload | _PingPayload = Field(discriminator="kind")


class _PatchTrigger(DataTrigger):
    """Patch a record."""

    display_name = "Patch"
    protocol: Literal["patch"] = "patch"
    patch: dict[str, Any] = Field(description="Merge-patch")
    arguments: dict[str, str] = Field(default_factory=dict)
    content: Any = Field(description="Any content")
    collection: str


class _PingTrigger(DataTrigger):
    display_name = "Ping"
    protocol: Literal["ping"] = "ping"


class _ToolInput(DataModel[_SearchTrigger | _CitMatchTrigger | _PatchTrigger | _PingTrigger]):
    root: _SearchTrigger | _CitMatchTrigger | _PatchTrigger | _PingTrigger = Field(discriminator="protocol")


class _PublishingModule(ToolModule):
    """A tool module as far as schema publication goes."""

    input_format = _ToolInput


class _Wire:
    """Carries a schema the way ``GetModuleInput`` does."""

    @staticmethod
    async def published() -> dict[str, Any]:
        """The module's ``llm_format`` input schema after a protobuf ``Struct`` round trip.

        Returns:
            The schema as the calling module receives it.
        """
        schema = json.loads(await _PublishingModule.get_input_format(llm_format=True))["json_schema"]
        message = struct_pb2.Struct()
        message.update(schema)
        return json_format.MessageToDict(struct_pb2.Struct.FromString(message.SerializeToString()))

    @staticmethod
    def unordered(parameters_schema: dict[str, Any]) -> dict[str, Any]:
        """A parameters schema with ``required`` sorted: a ``Struct`` does not keep the order of object keys.

        Returns:
            The comparable schema.
        """
        return {**parameters_schema, "required": sorted(parameters_schema["required"])}

    @classmethod
    def refs(cls, node: Any) -> list[str]:
        """Every ``$ref`` left anywhere in a schema.

        Returns:
            The references.
        """
        if isinstance(node, dict):
            return [value for key, value in node.items() if key == "$ref"] + [
                found for value in node.values() for found in cls.refs(value)
            ]
        if isinstance(node, list):
            return [found for value in node for found in cls.refs(value)]
        return []


@pytest.mark.wire
class TestPublishedSchemaToTools:
    """What a real tool module publishes, read back from the wire."""

    async def test_one_tool_per_module_trigger_and_none_for_sdk_protocols_or_helper_models(self) -> None:
        """``$defs`` also holds the healthchecks, the cost limits, an enum and nested models: none is a tool."""
        schema = await _Wire.published()
        assert {"HealthcheckPingInput", "QuantityLimit", "_Category", "_CostBudget", "_TextPayload"} <= set(
            schema["$defs"]
        )

        tools = ToolModuleInfo.extract_tools_from_schema(schema)

        assert sorted((tool.name, tool.display_name, tool.description) for tool in tools) == [
            ("cit_match", "Match citations", "Match citations."),
            ("patch", "Patch", "Patch a record."),
            ("ping", "Ping", ""),
            ("search", "Search", "Search for information."),
        ]

    async def test_parameters_are_self_contained_and_carry_no_envelope_field(self) -> None:
        tools = ToolModuleInfo.extract_tools_from_schema(await _Wire.published())

        for tool in tools:
            assert _Wire.refs(tool.parameters_schema) == []
            assert tool.parameters_schema["type"] == "object"
            assert tool.parameter_names.isdisjoint({"protocol", "created_at", "display_name"})
            assert set(tool.parameters_schema["required"]) <= tool.parameter_names

    async def test_search_parameters_inline_the_enum_and_the_optional_nested_model(self) -> None:
        tools = {tool.name: tool for tool in ToolModuleInfo.extract_tools_from_schema(await _Wire.published())}

        assert _Wire.unordered(tools["search"].parameters_schema) == {
            "type": "object",
            "properties": {
                "query": {"title": "Query", "type": "string"},
                "category": {"enum": ["billing", "support", "sales"], "title": "_Category", "type": "string"},
                "limit": {"default": 1000, "title": "Limit", "type": "integer"},
                "cost_budget": {
                    "anyOf": [
                        {
                            "description": "Spending bounds of one call.",
                            "properties": {
                                "max_cost_usd": {"title": "Max Cost Usd", "type": "number"},
                                "prefer_low_cost": {"default": False, "title": "Prefer Low Cost", "type": "boolean"},
                            },
                            "required": ["max_cost_usd"],
                            "title": "_CostBudget",
                            "type": "object",
                        },
                        {"type": "null"},
                    ],
                    "default": None,
                },
                "json_path": {
                    "anyOf": [{"type": "string"}, {"type": "null"}],
                    "default": None,
                    "description": "Dot-notation path",
                    "title": "Json Path",
                },
            },
            "required": ["category", "query"],
        }

    async def test_list_items_and_nested_discriminated_union_are_inlined_with_their_own_const_fields(self) -> None:
        """``kind`` is a const of a nested model, not the trigger's ``protocol``: it stays a parameter."""
        tools = {tool.name: tool for tool in ToolModuleInfo.extract_tools_from_schema(await _Wire.published())}

        properties = tools["cit_match"].parameters_schema["properties"]
        assert properties["citations"] == {
            "items": {
                "properties": {
                    "journal": {"title": "Journal", "type": "string"},
                    "author": {"title": "Author", "type": "string"},
                },
                "required": ["journal", "author"],
                "title": "_CitationQuery",
                "type": "object",
            },
            "title": "Citations",
            "type": "array",
        }
        variants = {variant["title"]: variant for variant in properties["payload"]["oneOf"]}
        assert variants["_TextPayload"]["properties"]["kind"] == {
            "const": "text",
            "default": "text",
            "title": "Kind",
            "type": "string",
        }
        assert variants["_TextPayload"]["required"] == ["body"]
        assert variants["_PingPayload"]["properties"]["kind"]["const"] == "ping"
        assert sorted(tools["cit_match"].parameters_schema["required"]) == ["citations", "payload"]

    async def test_free_form_fields_keep_their_shape(self) -> None:
        """``dict[str, Any]``, ``dict[str, str]`` and ``Any`` have no ``properties``: they must not be dropped."""
        tools = {tool.name: tool for tool in ToolModuleInfo.extract_tools_from_schema(await _Wire.published())}

        assert _Wire.unordered(tools["patch"].parameters_schema) == {
            "type": "object",
            "properties": {
                "patch": {
                    "additionalProperties": True,
                    "description": "Merge-patch",
                    "title": "Patch",
                    "type": "object",
                },
                "arguments": {"additionalProperties": {"type": "string"}, "title": "Arguments", "type": "object"},
                "content": {"description": "Any content", "title": "Content"},
                "collection": {"title": "Collection", "type": "string"},
            },
            "required": ["collection", "content", "patch"],
        }

    async def test_a_trigger_with_only_its_protocol_is_a_tool_without_parameters(self) -> None:
        tools = {tool.name: tool for tool in ToolModuleInfo.extract_tools_from_schema(await _Wire.published())}

        assert tools["ping"] == ToolDefinition(name="ping", description="", display_name="Ping")
        assert tools["ping"].parameters_schema == {"type": "object", "properties": {}, "required": []}
        assert tools["ping"].parameter_count == 0


@pytest.mark.edge_case
class TestForeignSchemas:
    """Schemas this SDK would not emit itself, as another version or generator may publish them."""

    @pytest.mark.parametrize(
        "schema",
        [
            {},
            {"$defs": {}},
            {"properties": {"root": {"$ref": "#/$defs/Missing"}}},
            {"$defs": {"Category": {"enum": ["a", "b"], "type": "string"}}},
            {"$defs": {"Loose": {"properties": {"protocol": {"type": "string"}, "q": {"type": "string"}}}}},
            {"$defs": {"Nested": {"properties": {"kind": {"const": "text"}, "body": {"type": "string"}}}}},
        ],
    )
    def test_no_protocol_const_no_tool(self, schema: dict[str, Any]) -> None:
        """A definition is a trigger only when its ``protocol`` is a constant: a free string names no tool."""
        assert ToolModuleInfo.extract_tools_from_schema(schema) == []

    def test_a_trigger_without_description_display_name_or_required_gets_defaults(self) -> None:
        schema = {
            "$defs": {
                "Zeta": {"properties": {"protocol": {"const": "zeta"}, "n": {"type": "integer"}}},
                "Alpha": {
                    "description": "First",
                    "display_name": "A",
                    "properties": {"protocol": {"const": "alpha", "default": "alpha"}},
                    "required": ["protocol"],
                },
            }
        }

        tools = ToolModuleInfo.extract_tools_from_schema(schema)

        assert tools == [
            ToolDefinition(
                name="zeta",
                description="",
                display_name=None,
                parameters_schema={"type": "object", "properties": {"n": {"type": "integer"}}, "required": []},
            ),
            ToolDefinition(name="alpha", description="First", display_name="A"),
        ]

    def test_extraction_leaves_the_received_schema_untouched(self) -> None:
        """The same schema dict is cached and extracted again: inlining must work on a copy."""
        schema = {
            "$defs": {
                "Budget": {"properties": {"max": {"type": "number"}}, "type": "object"},
                "Search": {
                    "properties": {
                        "protocol": {"const": "search"},
                        "created_at": {"type": "string"},
                        "budget": {"$ref": "#/$defs/Budget"},
                    },
                    "required": ["protocol", "budget"],
                },
            }
        }
        before = copy.deepcopy(schema)

        first = ToolModuleInfo.extract_tools_from_schema(schema)
        first[0].parameters_schema["properties"]["budget"]["properties"]["max"]["type"] = "string"
        second = ToolModuleInfo.extract_tools_from_schema(schema)

        assert schema == before
        assert second[0].parameters_schema == {
            "type": "object",
            "properties": {"budget": {"properties": {"max": {"type": "number"}}, "type": "object"}},
            "required": ["budget"],
        }


@pytest.mark.property
class TestBuildParametersProperty:
    """``_build_parameters_from_schema`` over arbitrary property sets."""

    names = st.sampled_from(["protocol", "created_at", "query", "limit", "patch", "kind", "Protocol", "created"])
    values = st.fixed_dictionaries(
        {},
        optional={
            "type": st.sampled_from(["string", "integer", "object"]),
            "const": st.text(max_size=4),
            "default": st.integers(min_value=2**53, max_value=2**54) | st.floats(allow_nan=False) | st.none(),
            "additionalProperties": st.booleans(),
        },
    )

    @settings(deadline=None)
    @given(properties=st.dictionaries(names, values, max_size=8), required=st.lists(names, unique=True, max_size=8))
    def test_keeps_every_property_but_the_two_envelope_fields_and_only_their_required_marks(
        self, properties: dict[str, dict[str, Any]], required: list[str]
    ) -> None:
        schema = {"properties": properties, "required": required, "description": "ignored"}
        before = copy.deepcopy(schema)

        result = ToolModuleInfo._build_parameters_from_schema(schema)

        kept = {name: value for name, value in properties.items() if name not in {"protocol", "created_at"}}
        assert result == {
            "type": "object",
            "properties": kept,
            "required": [name for name in kept if name in required],
        }
        assert list(result["properties"]) == list(kept)
        assert schema == before
        for name in kept:
            result["properties"][name]["x-mutated"] = True
        assert schema == before

    @pytest.mark.parametrize("schema", [{}, {"required": ["query"]}, {"properties": {}}, {"type": "string"}])
    def test_a_schema_without_properties_gives_an_empty_object(self, schema: dict[str, Any]) -> None:
        assert ToolModuleInfo._build_parameters_from_schema(schema) == {
            "type": "object",
            "properties": {},
            "required": [],
        }
