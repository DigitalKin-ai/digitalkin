"""Content rules enforced on a setup's ``content`` before it is written."""

import copy
import datetime as dt
import enum
import re
from typing import Annotated, Any, ClassVar, Literal

import pytest
from google.protobuf import json_format, struct_pb2
from pydantic import BaseModel, Field, ValidationError

from digitalkin.utils.setup_content_validator import SetupContentValidator

_LIMIT = 4096


class TestRejectOversizedOutputFormatSpec:
    """``output_format_spec`` must stay under the length the written setup can carry."""

    def test_accepts_a_spec_under_the_limit(self) -> None:
        content = {"output_format_spec": "x" * (_LIMIT - 1)}
        assert SetupContentValidator.reject_oversized_output_format_spec(content) is content

    def test_rejects_a_spec_exactly_at_the_limit(self) -> None:
        """The boundary is exclusive: 4096 is already too long."""
        with pytest.raises(ValueError, match="must stay under 4096"):
            SetupContentValidator.reject_oversized_output_format_spec({"output_format_spec": "x" * _LIMIT})

    def test_rejects_a_spec_over_the_limit_and_reports_its_size(self) -> None:
        with pytest.raises(ValueError, match="is 5000 characters"):
            SetupContentValidator.reject_oversized_output_format_spec({"output_format_spec": "x" * 5000})

    def test_names_the_offending_path_when_nested(self) -> None:
        content = {"agent": {"output_format_spec": "x" * _LIMIT}}
        with pytest.raises(ValueError, match=r"'agent\.output_format_spec'"):
            SetupContentValidator.reject_oversized_output_format_spec(content)

    def test_reaches_into_lists(self) -> None:
        content = {"agents": [{"name": "ok"}, {"output_format_spec": "x" * _LIMIT}]}
        with pytest.raises(ValueError, match="output_format_spec"):
            SetupContentValidator.reject_oversized_output_format_spec(content)

    def test_ignores_a_non_string_value(self) -> None:
        """Typing is the schema check's job; this rule only measures strings."""
        content = {"output_format_spec": {"nested": "x" * 5000}}
        assert SetupContentValidator.reject_oversized_output_format_spec(content) is content

    def test_leaves_other_long_fields_alone(self) -> None:
        content = {"prompt": "x" * 100_000}
        assert SetupContentValidator.reject_oversized_output_format_spec(content) is content

    def test_empty_content_is_a_no_op(self) -> None:
        assert SetupContentValidator.reject_oversized_output_format_spec({}) == {}


class TestRejectOversizedDocumentation:
    """``documentation`` must fit the protocol's ``max_len: 300``."""

    def test_accepts_documentation_at_the_cap(self) -> None:
        """The cap is inclusive: 300 characters is what the protocol carries."""
        SetupContentValidator.reject_oversized_documentation("x" * 300)

    def test_rejects_documentation_over_the_cap_and_reports_its_size(self) -> None:
        with pytest.raises(ValueError, match="documentation is 301 characters; the protocol caps it at 300"):
            SetupContentValidator.reject_oversized_documentation("x" * 301)

    def test_empty_documentation_is_a_no_op(self) -> None:
        SetupContentValidator.reject_oversized_documentation("")


class TestRejectEscapedText:
    """A text whose line breaks and accents were written as escape sequences is refused, not stored."""

    def test_refuses_unicode_escapes_written_out(self) -> None:
        with pytest.raises(ValueError, match="escape sequences"):
            SetupContentValidator.reject_escaped_text("Installation physique et c\\u00e2blage")

    def test_refuses_line_breaks_written_out(self) -> None:
        with pytest.raises(ValueError, match="escape sequences"):
            SetupContentValidator.reject_escaped_text("\\n\\nChapter 2: wiring")

    def test_names_the_path_of_a_nested_text(self) -> None:
        with pytest.raises(ValueError, match=r"'a\[0\]\.b'"):
            SetupContentValidator.reject_escaped_text({"a": [{"b": "caf\\u00e9"}]})

    def test_accepts_real_line_breaks_and_accents(self) -> None:
        text = "Première ligne.\nDeuxième ligne : « été »."
        assert SetupContentValidator.reject_escaped_text(text) is text

    def test_accepts_a_single_backslash_n_in_one_ascii_line(self) -> None:
        r"""A Windows path or a short regex holds one ``\\n`` on purpose."""
        assert SetupContentValidator.reject_escaped_text("C:\\new\\folder") == "C:\\new\\folder"

    def test_accepts_written_out_escapes_beside_a_real_line_break(self) -> None:
        r"""Code that prints a newline keeps its ``\\n`` and has real lines too."""
        code = "print('a\\n')\nprint('b\\n')"
        assert SetupContentValidator.reject_escaped_text(code) == code

    def test_ignores_non_text_values(self) -> None:
        content = {"n": 3, "flag": True, "items": [1.5, None]}
        assert SetupContentValidator.reject_escaped_text(content) is content


class _Step(BaseModel):
    name: str
    description: str = ""
    on_error: Literal["fail", "skip", "pause"] = "skip"
    on_reject: Literal["skip", "cancel"] = "skip"


class _NoWorkflow(BaseModel):
    workflow_type: Literal["disabled"] = "disabled"


class _WorkflowSetup(BaseModel):
    workflow_type: Literal["enabled"] = "enabled"
    name: str = "Agent Workflow"
    description: str = ""
    steps: list[_Step] = Field(default_factory=list)


class _Member(BaseModel):
    name: str
    role: str = ""
    temperature: float = Field(default=0.7, ge=0, le=1)


class _NoTeam(BaseModel):
    team_type: Literal["disabled"] = "disabled"


class _TeamSetup(BaseModel):
    team_type: Literal["enabled"] = "enabled"
    mode: Literal["coordinate", "collaborate", "route"] = "coordinate"
    members: list[_Member] = Field(default_factory=list)


class _MainAgent(BaseModel):
    model_name: Literal["claude-sonnet-5", "claude-opus-5"]
    system_prompt: str = ""


class _AgentSetup(BaseModel):
    """An Agno archetype's setup: ``workflow`` and ``team`` are unions tagged by their ``*_type``."""

    main_agent: _MainAgent
    workflow: Annotated[_NoWorkflow | _WorkflowSetup, Field(discriminator="workflow_type")] = Field(
        default_factory=_NoWorkflow
    )
    team: Annotated[_NoTeam | _TeamSetup, Field(discriminator="team_type")] = Field(default_factory=_NoTeam)
    reviewer: Annotated[_NoTeam | _TeamSetup, Field(discriminator="team_type")] | None = None


class TestDiscriminatedUnion:
    """A ``oneOf`` with a ``discriminator`` is validated against the branch its tag names, as the module does."""

    _MAIN: ClassVar[dict[str, Any]] = {"model_name": "claude-sonnet-5", "system_prompt": "probe"}
    _SAVED: ClassVar[dict[str, Any]] = {
        "workflow": {
            "workflow_type": "enabled",
            "name": "Weekly report",
            "description": "Collect, then write",
            "steps": [
                {"name": "collect", "description": "Gather the figures", "on_error": "pause"},
                {"name": "write", "on_error": "fail", "on_reject": "cancel"},
            ],
        },
        "team": {
            "team_type": "enabled",
            "mode": "route",
            "members": [{"name": "analyst", "role": "Reads figures", "temperature": 0.2}, {"name": "writer"}],
        },
    }

    def _validate(self, parts: dict[str, Any]) -> None:
        # The schema arrives as a protobuf Struct, as GetConfigSetupModule sends it.
        schema = json_format.MessageToDict(json_format.ParseDict(_AgentSetup.model_json_schema(), struct_pb2.Struct()))
        SetupContentValidator.validate({"main_agent": self._MAIN, **parts}, schema)

    @pytest.mark.parametrize(
        "parts",
        [
            pytest.param({"workflow": {"workflow_type": "enabled"}}, id="minimal-workflow"),
            pytest.param({"team": {"team_type": "enabled", "members": [{"name": "probe"}]}}, id="minimal-team"),
            pytest.param(_SAVED, id="saved-workflow-and-team"),
            pytest.param({"workflow": {"workflow_type": "disabled"}, "team": {"team_type": "disabled"}}, id="disabled"),
            pytest.param({"reviewer": None}, id="nullable-union-null"),
            pytest.param({"reviewer": {"team_type": "enabled"}}, id="nullable-union-branch"),
        ],
    )
    def test_accepts_the_branch_its_tag_names(self, parts: dict[str, Any]) -> None:
        self._validate(parts)

    @pytest.mark.parametrize(
        ("parts", "error"),
        [
            pytest.param(
                {"workflow": {"workflow_type": "disabled", "steps": []}},
                "workflow.disabled.steps: Extra inputs are not permitted",
                id="workflow-extra-in-disabled",
            ),
            pytest.param(
                {"workflow": {"workflow_type": "enabled", "steps": [{"description": "x"}]}},
                "workflow.enabled.steps.0.name: Field required",
                id="workflow-step-without-name",
            ),
            pytest.param(
                {"workflow": {"workflow_type": "enabled", "steps": [{"name": "a", "on_error": "retry"}]}},
                "workflow.enabled.steps.0.on_error: Input should be 'fail', 'skip' or 'pause'",
                id="workflow-out-of-enum",
            ),
            pytest.param(
                {"workflow": {"workflow_type": "maybe"}},
                "Input tag 'maybe' found using 'workflow_type' does not match any of the expected tags: "
                "'disabled', 'enabled'",
                id="workflow-unknown-tag",
            ),
            pytest.param(
                {"workflow": {"steps": [{"name": "a"}]}},
                "workflow: Unable to extract tag using discriminator 'workflow_type'",
                id="workflow-missing-tag",
            ),
            pytest.param(
                {"workflow": {"workflow_type": "enabled", "bogus": 1}},
                "workflow.enabled.bogus: Extra inputs are not permitted",
                id="workflow-extra-in-enabled",
            ),
            pytest.param(
                {"team": {"team_type": "disabled", "members": []}},
                "team.disabled.members: Extra inputs are not permitted",
                id="team-extra-in-disabled",
            ),
            pytest.param(
                {"team": {"team_type": "enabled", "members": [{"role": "x"}]}},
                "team.enabled.members.0.name: Field required",
                id="team-member-without-name",
            ),
            pytest.param(
                {"team": {"team_type": "enabled", "mode": "solo"}},
                "team.enabled.mode: Input should be 'coordinate', 'collaborate' or 'route'",
                id="team-out-of-enum",
            ),
            pytest.param(
                {"team": {"team_type": "enabled", "members": [{"name": "a", "temperature": 2}]}},
                "team.enabled.members.0.temperature: Input should be less than or equal to 1",
                id="team-out-of-bounds",
            ),
            pytest.param(
                {"team": {"team_type": "maybe"}},
                "does not match any of the expected tags: 'disabled', 'enabled'",
                id="team-unknown-tag",
            ),
            pytest.param(
                {"team": {"members": [{"name": "a"}]}},
                "team: Unable to extract tag using discriminator 'team_type'",
                id="team-missing-tag",
            ),
            pytest.param(
                {"reviewer": {"team_type": "maybe"}},
                "does not match any of the expected tags: 'disabled', 'enabled'",
                id="nullable-union-unknown-tag",
            ),
        ],
    )
    def test_refuses_a_content_its_branch_refuses(self, parts: dict[str, Any], error: str) -> None:
        with pytest.raises(ValueError, match=re.escape(error)):
            self._validate(parts)

    def test_leaves_the_content_as_sent(self) -> None:
        parts = copy.deepcopy(self._SAVED)
        self._validate(parts)
        assert parts == self._SAVED

    def test_a_tag_one_branch_does_not_declare_validates_against_every_branch(self) -> None:
        schema = {
            "type": "object",
            "properties": {
                "x": {
                    "oneOf": [{"$ref": "#/$defs/A"}, {"$ref": "#/$defs/B"}],
                    "discriminator": {"propertyName": "kind"},
                }
            },
            "$defs": {
                "A": {"type": "object", "properties": {"kind": {"const": "a"}, "a": {"type": "integer"}}},
                "B": {"type": "object", "properties": {"b": {"type": "string"}}},
            },
        }
        SetupContentValidator.validate({"x": {"kind": "a", "a": 1}}, schema)
        SetupContentValidator.validate({"x": {"b": "y"}}, schema)
        with pytest.raises(ValueError, match="x"):
            SetupContentValidator.validate({"x": {"b": 1}}, schema)

    def test_an_untagged_union_keeps_every_branch(self) -> None:
        schema = {
            "type": "object",
            "properties": {"x": {"anyOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}]}},
        }
        SetupContentValidator.validate({"x": "a"}, schema)
        SetupContentValidator.validate({"x": ["a"]}, schema)
        with pytest.raises(ValueError, match="x"):
            SetupContentValidator.validate({"x": 3}, schema)


class _Level(enum.IntEnum):
    LOW = 1
    HIGH = 2


class _Leaf(BaseModel):
    a: int = 0


class _Tree(BaseModel):
    name: str
    children: list["_Tree"] = Field(default_factory=list)


class TestModelRoundTrip:
    """Whatever a module's model accepts passes, its schema shipped as a protobuf Struct like GetConfigSetupModule's."""

    @staticmethod
    def wire(value: dict[str, Any]) -> dict[str, Any]:
        """Send a dict through a protobuf Struct and back, as the wire does (every number becomes a float)."""
        return json_format.MessageToDict(json_format.ParseDict(value, struct_pb2.Struct()))

    def _model(self, annotation: Any, **field: Any) -> type[BaseModel]:
        return type("Setup", (BaseModel,), {"__annotations__": {"x": annotation}, "x": Field(None, **field)})

    @pytest.mark.parametrize(
        ("annotation", "value"),
        [
            pytest.param(int, 4096, id="int"),
            pytest.param(int, 4096.0, id="int-as-whole-float"),
            pytest.param(float, 0.73, id="float-multiple-of"),
            pytest.param(str | int, 3, id="str-or-int"),
            pytest.param(int | list[int], [1, 2], id="int-or-list"),
            pytest.param(_Leaf | None, {"a": 1}, id="optional-model"),
            pytest.param(Literal["a", 1], 1, id="literal-mixed"),
            pytest.param(Literal["a", 1.5], 1.5, id="literal-with-a-float"),
            pytest.param(_Level, 2, id="int-enum"),
            pytest.param(_Level, 2.0, id="int-enum-as-whole-float"),
            pytest.param(dt.datetime, "2026-12-11T10:00:00Z", id="datetime"),
            pytest.param(tuple[int, str], [1, "a"], id="tuple"),
            pytest.param(dict[str, _Leaf], {"k": {"a": 1}}, id="mapping-of-models"),
            pytest.param(
                _Tree, {"name": "r", "children": [{"name": "c", "children": [{"name": "g"}]}]}, id="recursive"
            ),
            pytest.param(list[_Leaf | None], [{"a": 1}, None], id="list-of-optional-models"),
        ],
    )
    def test_accepts_what_the_model_accepts(self, annotation: Any, value: Any) -> None:
        model = self._model(annotation, multiple_of=0.01) if annotation is float else self._model(annotation)
        model.model_validate({"x": value})
        SetupContentValidator.validate({"x": value}, self.wire(model.model_json_schema()))

    @pytest.mark.parametrize(
        ("annotation", "field", "value", "error"),
        [
            pytest.param(int, {}, 5.5, "x: Input should be a valid integer", id="int-fraction"),
            pytest.param(str, {"max_length": 5}, "abcdefgh", "at most 5 characters", id="max-length"),
            pytest.param(list[int], {"min_length": 1}, [], "at least 1 item", id="min-items"),
            pytest.param(list[int], {"max_length": 1}, [1, 2], "at most 1 item", id="max-items"),
            pytest.param(dict[str, bool], {"min_length": 1}, {}, "at least 1 item", id="min-properties"),
            pytest.param(_Level, {}, 5, "Input should be 1 or 2", id="int-enum-closed"),
            pytest.param(float, {"multiple_of": 0.01}, 0.735, "multiple of 0.01", id="multiple-of"),
        ],
    )
    def test_refuses_what_the_model_refuses(
        self, annotation: Any, field: dict[str, Any], value: Any, error: str
    ) -> None:
        model = self._model(annotation, **field)
        with pytest.raises(ValidationError):
            model.model_validate({"x": value})
        with pytest.raises(ValueError, match=re.escape(error)):
            SetupContentValidator.validate({"x": value}, self.wire(model.model_json_schema()))


class TestAliasedKeys:
    """A key create_model cannot name is validated under its own name, not refused as undeclared."""

    _SCHEMA: ClassVar[dict[str, Any]] = {
        "type": "object",
        "properties": {
            "name": {"type": "string"},
            "ui-theme": {"type": "string"},
            "_private": {"type": "integer"},
            "model_config": {"type": "boolean"},
        },
    }

    def test_accepts_keys_that_are_not_python_names(self) -> None:
        SetupContentValidator.validate(
            {"name": "a", "ui-theme": "dark", "_private": 1, "model_config": True}, self._SCHEMA
        )

    @pytest.mark.parametrize(
        ("content", "error"),
        [
            pytest.param({"ui-theme": 3}, "ui-theme: Input should be a valid string", id="wrong-type"),
            pytest.param({"_private": "x"}, "_private: Input should be a valid integer", id="underscore-wrong-type"),
            pytest.param({"ui-colour": "red"}, "ui-colour: Extra inputs are not permitted", id="undeclared"),
        ],
    )
    def test_refuses_a_wrong_value_under_its_own_name(self, content: dict[str, Any], error: str) -> None:
        with pytest.raises(ValueError, match=re.escape(error)):
            SetupContentValidator.validate(content, self._SCHEMA)

    def test_an_object_holding_only_such_keys_is_still_validated(self) -> None:
        schema = {"type": "object", "properties": {"ui-theme": {"type": "string"}}}
        with pytest.raises(ValueError, match="ui-theme"):
            SetupContentValidator.validate({"ui-theme": 3}, schema)
