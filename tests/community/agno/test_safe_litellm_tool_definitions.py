"""SafeLiteLLM sends tool definitions every provider accepts.

agno serializes a tool with its persistence fields (``requires_confirmation``, ``external_execution``,
``approval_type``) inside ``function``: Mistral rejects unknown fields with a 422. Pydantic writes a
discriminated union as ``oneOf`` plus an OpenAPI ``discriminator``: Kimi on Bedrock rejects ``oneOf``.
"""

import copy
import logging
from typing import Annotated, Literal

import jsonschema
import pytest
from agno.tools.function import Function
from litellm.llms.vertex_ai.gemini.vertex_and_google_ai_studio_gemini import VertexGeminiConfig
from pydantic import BaseModel, Field, TypeAdapter

from digitalkin.community.agno.safe_litellm import SafeLiteLLM
from digitalkin.community.agno.toolkits import ServicesManager
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.setup.default_setup import DefaultSetup

pytestmark = [pytest.mark.comp_community]


class GetAction(BaseModel):
    action: Literal["get"]
    kin_id: str


class SearchAction(BaseModel):
    action: Literal["search"]
    query: str = ""


class ManagerArgs(BaseModel):
    action: Annotated[GetAction | SearchAction, Field(discriminator="action")]


def _manager_function(**flags: object) -> Function:
    return Function(
        name="kins_manager",
        description="Manage kins.",
        parameters=TypeAdapter(ManagerArgs).json_schema(),
        **flags,
    )


def _sent_tools(*functions: Function, **model_kwargs: object) -> list[dict]:
    model = SafeLiteLLM(id="mistral-large-4", **model_kwargs)
    return model.get_request_params(tools=model._format_tools(list(functions)))["tools"]


def _keys(node: object) -> set[str]:
    if isinstance(node, dict):
        return set(node) | {k for v in node.values() for k in _keys(v)}
    if isinstance(node, list):
        return {k for v in node for k in _keys(v)}
    return set()


def _dropped(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage().removeprefix("[VALIDATE TOOL-SCHEMA-PORTABLE] ")
        for r in caplog.records
        if r.getMessage().startswith("[VALIDATE TOOL-SCHEMA-PORTABLE]")
    ]


@pytest.mark.regression
class TestToolDefinitionFields:
    def test_agno_execution_fields_never_reach_the_request(self) -> None:
        function = _manager_function(requires_confirmation=False, external_execution=False, approval_type="audit")
        assert {"requires_confirmation", "external_execution", "approval_type"} <= set(function.to_dict())

        (sent,) = _sent_tools(function)

        assert set(sent["function"]) == {"name", "description", "parameters"}
        assert sent["type"] == "function"

    def test_strict_is_kept(self) -> None:
        (sent,) = _sent_tools(_manager_function(strict=True))

        assert sent["function"]["strict"] is True

    def test_each_dropped_field_is_logged_with_its_value(self, caplog: pytest.LogCaptureFixture) -> None:
        function = _manager_function(requires_confirmation=False, approval_type="audit")
        dropped = {k: v for k, v in function.to_dict().items() if k not in {"name", "description", "parameters"}}
        assert {"requires_confirmation": False, "approval_type": "audit"}.items() <= dropped.items()

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            _sent_tools(function)

        assert sorted(m for m in _dropped(caplog) if "discriminator" not in m) == sorted(
            f"Tool kins_manager: dropped {key}={value!r} from the model request" for key, value in dropped.items()
        )

    @pytest.mark.parametrize(
        "tool",
        [
            {"type": "web_search_preview", "search_context_size": "low"},
            {"type": "function", "function": "kins_manager"},
            {"type": "function"},
            {
                "type": "custom",
                "function": {"name": "x", "parameters": {"oneOf": [{"type": "string"}]}, "requires_confirmation": True},
            },
        ],
        ids=["hosted-tool", "function-not-an-object", "no-function", "another-type-carrying-a-function"],
    )
    def test_a_tool_that_is_not_a_function_definition_is_sent_as_given(self, tool: dict) -> None:
        model = SafeLiteLLM(id="mistral-large-4")

        sent = model.get_request_params(tools=[tool, *model._format_tools([_manager_function()])])["tools"]

        assert sent[0] == tool
        assert set(sent[1]["function"]) == {"name", "description", "parameters"}


@pytest.mark.validation
@pytest.mark.regression
class TestToolSchemaUnions:
    def test_pydantic_discriminated_union_is_sent_as_anyof(self) -> None:
        original = TypeAdapter(ManagerArgs).json_schema()
        union = original["properties"]["action"]
        assert set(union) == {"oneOf", "discriminator", "title"}

        (sent,) = _sent_tools(_manager_function())

        parameters = sent["function"]["parameters"]
        assert parameters["properties"]["action"] == {"anyOf": union["oneOf"], "title": union["title"]}
        assert parameters["$defs"] == original["$defs"]
        assert not {"oneOf", "discriminator"} & _keys(parameters)

    def test_a_union_nested_anywhere_in_the_schema_is_rewritten(self) -> None:
        branch = [{"type": "string"}, {"type": "integer"}]
        parameters = {
            "type": "object",
            "properties": {
                "batch": {"type": "array", "items": {"oneOf": branch}},
                "extra": {"type": "object", "additionalProperties": {"oneOf": branch, "discriminator": {"x": 1}}},
                "maybe": {"anyOf": [{"$ref": "#/$defs/Pick"}, {"type": "null"}]},
            },
            "$defs": {"Pick": {"oneOf": branch, "discriminator": {"propertyName": "kind"}}},
        }

        (sent,) = _sent_tools(Function(name="nested", parameters=parameters))

        assert sent["function"]["parameters"] == {
            "type": "object",
            "properties": {
                "batch": {"type": "array", "items": {"anyOf": branch}},
                "extra": {"type": "object", "additionalProperties": {"anyOf": branch}},
                "maybe": {"anyOf": [{"$ref": "#/$defs/Pick"}, {"type": "null"}]},
            },
            "$defs": {"Pick": {"anyOf": branch}},
        }

    @pytest.mark.parametrize("keys", [("allOf", "oneOf", "anyOf"), ("oneOf", "anyOf", "allOf")], ids=["first", "last"])
    def test_an_allof_that_is_not_a_list_is_read_as_its_one_member(self, keys: tuple[str, ...]) -> None:
        """An MCP server can send one: raising here fails every model request while its connection is loaded."""
        values = {"allOf": {"minLength": 1}, "oneOf": [{"type": "string"}], "anyOf": [{"type": "integer"}]}

        sent = SafeLiteLLM._portable_schema({key: values[key] for key in keys}, "x")

        assert sent["anyOf"] == [{"type": "integer"}]
        assert sorted(sent["allOf"], key=str) == [{"anyOf": [{"type": "string"}]}, {"minLength": 1}]

    def test_a_node_with_both_anyof_and_oneof_loses_its_oneof_and_accepts_the_same_values(self) -> None:
        parameters = {
            "type": "object",
            "properties": {
                "value": {
                    "anyOf": [{"type": "string"}, {"type": "integer"}],
                    "oneOf": [{"type": "string", "minLength": 2}, {"type": "number", "minimum": 10}],
                }
            },
        }

        (sent,) = _sent_tools(Function(name="both", parameters=parameters))

        sent_schema = sent["function"]["parameters"]
        assert "oneOf" not in _keys(sent_schema)
        for value, valid in [("ab", True), ("a", False), (12, True), (3, False), (None, False), (10.5, False)]:
            arguments = {"value": value}
            assert jsonschema.Draft202012Validator(parameters).is_valid(arguments) is valid
            assert jsonschema.Draft202012Validator(sent_schema).is_valid(arguments) is valid

    def test_a_node_with_both_anyof_and_oneof_keeps_both_constraints(self) -> None:
        """Whatever becomes of the ``oneOf``, the ``anyOf`` beside it must not be overwritten by it."""
        parameters = {
            "type": "object",
            "properties": {
                "value": {
                    "anyOf": [{"type": "string"}, {"type": "integer"}],
                    "oneOf": [{"type": "string", "minLength": 2}, {"type": "number", "minimum": 10}],
                }
            },
        }

        (sent,) = _sent_tools(Function(name="both", parameters=parameters))

        sent_schema = sent["function"]["parameters"]
        # 10.5 passes the oneOf's number branch: only the anyOf (string or integer) refuses it.
        for value, valid in [("ab", True), ("a", False), (12, True), (3, False), (None, False), (10.5, False)]:
            arguments = {"value": value}
            assert jsonschema.Draft202012Validator(parameters).is_valid(arguments) is valid
            assert jsonschema.Draft202012Validator(sent_schema).is_valid(arguments) is valid, value

    @pytest.mark.parametrize(
        ("arguments", "valid"),
        [
            ({"action": {"action": "get", "kin_id": "setups:1"}}, True),
            ({"action": {"action": "search"}}, True),
            ({"action": {"action": "get"}}, False),
            ({"action": {"action": "delete", "kin_id": "setups:1"}}, False),
            ({"action": "search"}, False),
        ],
    )
    def test_sent_schema_accepts_exactly_what_the_original_accepts(self, arguments: dict, valid: bool) -> None:
        original = TypeAdapter(ManagerArgs).json_schema()
        (sent,) = _sent_tools(_manager_function())

        assert jsonschema.Draft202012Validator(original).is_valid(arguments) is valid
        assert jsonschema.Draft202012Validator(sent["function"]["parameters"]).is_valid(arguments) is valid

    @pytest.mark.edge_case
    def test_names_and_data_spelled_like_keywords_are_kept(self) -> None:
        parameters = {
            "type": "object",
            "properties": {
                "oneOf": {"type": "string", "default": "discriminator"},
                "discriminator": {"type": "object", "default": {"oneOf": [1], "discriminator": "x"}},
                "mode": {"enum": [{"oneOf": "a"}], "examples": [{"discriminator": 1}], "const": {"oneOf": 2}},
            },
            "patternProperties": {"^oneOf_": {"type": "string"}},
            "$defs": {"discriminator": {"type": "string"}},
            "required": ["oneOf", "discriminator"],
        }

        (sent,) = _sent_tools(Function(name="odd_names", parameters=parameters))

        assert sent["function"]["parameters"] == parameters

    def test_discriminator_is_logged_when_dropped(self, caplog: pytest.LogCaptureFixture) -> None:
        discriminator = TypeAdapter(ManagerArgs).json_schema()["properties"]["action"]["discriminator"]

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            _sent_tools(_manager_function())

        assert [m for m in _dropped(caplog) if "discriminator" in m] == [
            f"Tool kins_manager: dropped discriminator={discriminator!r}"
        ]


@pytest.mark.unit
class TestToolDefinitionsElsewhere:
    def test_caller_tools_are_not_mutated(self) -> None:
        model = SafeLiteLLM(id="mistral-large-4", enable_prompt_caching=True)
        tools = model._format_tools([_manager_function(requires_confirmation=False)])
        before = copy.deepcopy(tools)

        model.get_request_params(tools=tools)

        assert tools == before

    def test_prompt_cache_marker_lands_on_the_cleaned_last_tool(self) -> None:
        sent = _sent_tools(
            Function(name="a", parameters={"type": "object", "properties": {}}),
            _manager_function(requires_confirmation=False),
            enable_prompt_caching=True,
        )

        assert "cache_control" not in sent[0]
        assert sent[1]["cache_control"] == {"type": "ephemeral"}
        assert "requires_confirmation" not in sent[1]["function"]

    def test_no_tools_sends_no_tools(self) -> None:
        assert "tools" not in SafeLiteLLM(id="mistral-large-4").get_request_params()

    def test_services_manager_reaches_the_request_with_every_action(self) -> None:
        function = ServicesManager(DefaultSetup(), DefaultRegistry("", "", "")).async_functions["services_manager"]
        original = function.to_dict()["parameters"]["properties"]["action"]

        (sent,) = _sent_tools(function)

        parameters = sent["function"]["parameters"]
        jsonschema.Draft202012Validator.check_schema(parameters)
        assert not {"oneOf", "discriminator"} & _keys(parameters)
        assert parameters["properties"]["action"]["anyOf"] == original["oneOf"]


@pytest.mark.regression
class TestGeminiNestedSchemas:
    """LiteLLM sends Gemini no nested ``allOf``, and nothing beside an ``anyOf``: see ``_gemini_schema``."""

    OBJECT = {"type": "object", "properties": {"id": {"type": "string"}, "url": {"type": "string"}}}
    EITHER = [{"required": ["id"]}, {"required": ["url"]}]

    @staticmethod
    def _received(node: dict, model_id: str = "gemini-3.8-flash") -> dict:
        """Return the node as Gemini receives it, after the SDK then LiteLLM."""
        parameters = {"type": "object", "properties": {"target": node}}
        model = SafeLiteLLM(id=model_id)
        tools = model.get_request_params(tools=model._format_tools([Function(name="t", parameters=parameters)]))[
            "tools"
        ]
        (declarations,) = VertexGeminiConfig()._map_function(value=copy.deepcopy(tools), optional_params={})
        return declarations["function_declarations"][0]["parameters"]["properties"]["target"]

    @pytest.mark.parametrize("union", ["oneOf", "anyOf"])
    def test_an_object_keeps_its_properties_beside_a_union(self, union: str) -> None:
        assert self._received({**self.OBJECT, union: self.EITHER}) == self.OBJECT

    def test_a_string_with_choices_stays_a_string(self) -> None:
        node = {"type": "string", "oneOf": [{"const": "a", "title": "A"}, {"const": "b", "title": "B"}]}

        assert self._received(node) == {"type": "string"}

    def test_allof_members_are_merged_into_their_node(self) -> None:
        nested = {"allOf": [{"properties": {"n": {"type": "integer"}}}], "required": ["url"]}
        node = {"description": "own", "allOf": [{**self.OBJECT, "description": "member"}, {"required": ["id"]}, nested]}

        assert self._received(node) == {
            "type": "object",
            "description": "own",
            "properties": {**self.OBJECT["properties"], "n": {"type": "integer"}},
            "required": ["id", "url"],
        }

    def test_a_union_of_complete_objects_is_kept(self) -> None:
        branches = [{"type": "object", "properties": {name: {"type": "string"}}} for name in ("a", "b")]

        assert self._received({"type": "object", "properties": {}, "oneOf": branches}) == {"anyOf": branches}

    def test_an_optional_field_is_still_nullable(self) -> None:
        assert self._received({"anyOf": [{"type": "string"}, {"type": "null"}], "default": None}) == {
            "anyOf": [{"type": "string", "nullable": True}]
        }

    def test_a_required_name_without_a_property_is_dropped_and_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            received = self._received({**self.OBJECT, "required": ["id", "ghost"]})

        assert received == {**self.OBJECT, "required": ["id"]}
        assert "[VALIDATE TOOL-SCHEMA-GEMINI] Tool t: dropped [\"required ['ghost']\"]" in caplog.messages

    def test_malformed_keywords_do_not_fail_the_request(self) -> None:
        node = {**self.OBJECT, "required": [{}, ["id"], "id"], "anyOf": {"a": 1}, "allOf": [True, None]}

        assert self._received(node) == {**self.OBJECT, "required": ["id"]}

    def test_a_property_named_like_a_keyword_is_kept(self) -> None:
        node = {"type": "object", "properties": {"anyOf": {"type": "string"}, "allOf": {"type": "string"}}}

        assert self._received(node) == node

    @staticmethod
    def _sent(parameters: dict) -> dict:
        model = SafeLiteLLM(id="gemini-3.8-flash")
        (sent,) = model.get_request_params(tools=model._format_tools([Function(name="t", parameters=parameters)]))[
            "tools"
        ]
        return sent["function"]["parameters"]

    @pytest.mark.parametrize("union", ["oneOf", "anyOf"])
    def test_a_union_beside_the_root_properties_is_dropped(self, union: str) -> None:
        """The deployed proxy sends a root union as is: Gemini then refuses every request that offers the tool."""
        parameters = {**self.OBJECT, union: self.EITHER, "required": ["id", "ghost"]}
        before = copy.deepcopy(parameters)

        assert self._sent(parameters) == {**self.OBJECT, "required": ["id"]}
        assert parameters == before

    def test_a_root_allof_is_merged(self) -> None:
        parameters = {"type": "object", "allOf": [self.OBJECT, {"required": ["id"]}]}

        assert self._sent(parameters) == {**self.OBJECT, "required": ["id"]}

    def test_the_branches_of_a_root_union_become_one_object(self) -> None:
        shared = {"team": {"type": "string"}}
        branches = [
            {"type": "object", "properties": {**shared, "kind": {"const": kind}, kind: {}}, "required": ["team", kind]}
            for kind in ("a", "b")
        ]

        assert self._sent({"oneOf": branches}) == {
            "type": "object",
            "properties": {**shared, "kind": {"anyOf": [{"const": "a"}, {"const": "b"}]}, "a": {}, "b": {}},
            "required": ["team"],
        }

    def test_another_model_still_gets_the_union_and_the_properties(self) -> None:
        node = {**self.OBJECT, "oneOf": self.EITHER}

        (sent,) = _sent_tools(Function(name="t", parameters={"type": "object", "properties": {"target": node}}))

        assert sent["function"]["parameters"]["properties"]["target"] == {**self.OBJECT, "anyOf": self.EITHER}
