"""Content rules enforced on a setup's ``content`` before it is written.

Two halves. The ``reject_*`` rules need no schema and run on every write. ``validate`` compiles the
module's config-setup JSON schema (which arrives from another process, as pydantic emitted it and a
protobuf Struct carried it) and holds the content to it: it must refuse what the schema refuses and
accept everything the schema accepts.
"""

import logging
import re
from enum import Enum
from typing import Any
from unittest.mock import Mock, call

import copy
import datetime as dt
import enum
import re
from typing import Annotated, Any, ClassVar, Literal

import pytest
from google.protobuf import json_format, struct_pb2
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from digitalkin.utils import setup_content_validator
from digitalkin.utils.setup_content_validator import SetupContentValidator

pytestmark = [pytest.mark.comp_utils]


@pytest.mark.validation
@pytest.mark.edge_case
class TestRejectOversizedOutputFormatSpec:
    """``output_format_spec`` must stay under 4096 characters, wherever it sits in the content."""

    def test_the_last_length_under_the_limit_is_accepted(self) -> None:
        content = {"output_format_spec": "x" * 4095}

        assert SetupContentValidator.reject_oversized_output_format_spec(content) is content

    def test_the_limit_itself_is_refused_with_the_field_and_its_size(self) -> None:
        """The boundary is exclusive: 4096 is already too long."""
        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.reject_oversized_output_format_spec({"output_format_spec": "x" * 4096})

        assert str(refused.value) == (
            "content field 'output_format_spec' is 4096 characters; it must stay under 4096 or the setup breaks"
        )

    def test_the_oversized_spec_is_found_behind_fitting_ones(self) -> None:
        """The offender is neither the first spec nor at the top: lists and objects are both crossed."""
        content = {
            "output_format_spec": "fits",
            "agents": [
                {"name": "first", "output_format_spec": "x" * 4095},
                {"name": "second", "steps": [{"output_format_spec": "y" * 5000}]},
            ],
        }

        with pytest.raises(ValueError, match=re.escape("'agents.steps.output_format_spec' is 5000 characters")):
            SetupContentValidator.reject_oversized_output_format_spec(content)

    @pytest.mark.parametrize(
        "content",
        [
            {"output_format_spec": {"nested": "x" * 5000}},
            {"output_format_spec": ["x" * 5000]},
            {"output_format_spec": None},
            {"prompt": "x" * 100_000, "output_format_specs": "x" * 5000, "Output_Format_Spec": "x" * 5000},
            {},
        ],
        ids=["object", "list", "null", "other-long-fields", "empty"],
    )
    def test_only_a_string_under_that_exact_key_is_measured(self, content: dict[str, Any]) -> None:
        """Typing is the schema check's job, and a longer or differently cased key is another field."""
        assert SetupContentValidator.reject_oversized_output_format_spec(content) is content


@pytest.mark.validation
@pytest.mark.edge_case
class TestRejectOversizedDocumentation:
    """``documentation`` must fit the protocol's ``max_len: 300``."""

    @pytest.mark.parametrize("length", [0, 299, 300])
    def test_documentation_up_to_the_cap_is_accepted(self, length: int) -> None:
        """The cap is inclusive: 300 characters is what the protocol carries."""
        assert SetupContentValidator.reject_oversized_documentation("é" * length) is None

    def test_one_character_over_is_refused_with_its_size_and_the_cap(self) -> None:
        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.reject_oversized_documentation("é" * 301)

        assert str(refused.value) == "documentation is 301 characters; the protocol caps it at 300"


@pytest.mark.validation
@pytest.mark.edge_case
class TestRejectControlChars:
    """C0 control characters are refused in a string, tab, line feed and carriage return aside."""

    @pytest.mark.parametrize("code", [code for code in range(0x20) if code not in {0x09, 0x0A, 0x0D}])
    def test_every_other_c0_character_is_refused_wherever_it_sits(self, code: int) -> None:
        with pytest.raises(ValueError, match="control characters"):
            SetupContentValidator.reject_control_chars(f"clean start {chr(code)} clean end")

    @pytest.mark.parametrize("text", ["", "a\tb\nc\rd", " ", "\x7f", "\x80\x9f", "été", "\U0001f525"])
    def test_whitespace_and_everything_from_space_up_is_returned_unchanged(self, text: str) -> None:
        """The rule is the C0 range only: DEL, C1 and astral characters are not its business."""
        assert SetupContentValidator.reject_control_chars(text) is text


@pytest.mark.validation
@pytest.mark.edge_case
class TestRejectUnsafeKeys:
    """A content key that storage would strip is refused, at any depth, and named."""

    @pytest.mark.parametrize(
        ("content", "named"),
        [
            ({"fire\U0001f525": 1}, "fire\U0001f525"),
            ({"ok": 1, "llm": {"model": "m", "nul\x00": 2}}, "llm.nul\x00"),
            ({"ok": 1, "tools": [{"name": "a"}, {"name": "b", "esc\x1b": True}]}, "tools.esc\x1b"),
            ({"a": [[{"deep": {"first-astral\U00010000": None}}]]}, "a.deep.first-astral\U00010000"),
        ],
        ids=["emoji", "nested-nul", "second-list-item", "first-astral-code-point"],
    )
    def test_the_unsafe_key_is_refused_and_named_by_its_path(self, content: dict[str, Any], named: str) -> None:
        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.reject_unsafe_keys(content)

        assert str(refused.value) == (
            f"content key {named!r} must not contain control or non-BMP characters "
            "(e.g. emoji): they are silently dropped on write"
        )

    def test_safe_keys_and_unsafe_values_are_left_alone(self) -> None:
        """Only keys are judged: the last BMP code point, space, DEL and accents are stored as written."""
        content = {
            "last-bmp\uffff": 1,
            "a key with spaces": 2,
            "clé": {"": 3, "del\x7f": [{"value": "emoji \U0001f525 and \x00 in a value", "text": "a\tb\nc\r"}]},
        }

        assert SetupContentValidator.reject_unsafe_keys(content) is content

    @pytest.mark.parametrize("key", ["tab\tkey", "line\nkey", "return\rkey"])
    def test_a_whitespace_control_character_in_a_key_is_refused_too(self, key: str) -> None:
        """The docstring and the 1.0.2 changelog refuse every C0 control character in a key, with no exemption.

        The tab/LF/CR exemption belongs to ``reject_control_chars``, which judges values: a key is stripped
        of its control characters on write, so it reads back as another key.
        """
        with pytest.raises(ValueError, match=re.escape(f"content key {'nested.' + key!r} must not contain control")):
            SetupContentValidator.reject_unsafe_keys({"ok": 1, "nested": {key: 1}})


@pytest.mark.regression
class TestRejectEscapedText:
    """A text whose line breaks and accents were written as escape sequences is refused, not stored."""

    @pytest.mark.parametrize(
        "text",
        [
            "Installation physique et c\\u00e2blage",
            "upper hex \\u00E9",
            "\\n\\nChapter 2: wiring",
            "one\\ntwo\\nthree",
        ],
    )
    def test_a_text_escaped_twice_is_refused(self, text: str) -> None:
        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.reject_escaped_text(text)

        assert str(refused.value) == (
            "the text holds escape sequences written out as characters (\\n, \\u00e9) instead of real line "
            "breaks and accents: send the text itself, not an escaped copy of it; if the backslashes are meant "
            "(code, a Windows path, a regex), resend with literal_escapes=true"
        )

    @pytest.mark.parametrize(
        "text",
        [
            "Première ligne.\nDeuxième ligne : « été ».",
            "C:\\new\\folder",
            "print('a\\n')\nprint('b\\n')",
            "caf\\u00e9 on one line\nand a real break",
            "déjà écrit\\n\\navec de vrais accents",
            "three hex digits \\u00e only",
            "not hex \\uzzzz",
            "",
        ],
        ids=[
            "real-breaks-and-accents",
            "one-backslash-n",
            "code-with-real-lines",
            "unicode-escape-beside-a-real-break",
            "non-ascii-text",
            "short-unicode-escape",
            "non-hex-unicode-escape",
            "empty",
        ],
    )
    def test_a_text_that_only_looks_like_it_is_returned_unchanged(self, text: str) -> None:
        r"""All three conditions hold or the text passes: all ASCII, no real break, and ``\\uXXXX`` or two ``\\n``."""
        assert SetupContentValidator.reject_escaped_text(text) is text

    def test_the_escaped_text_is_found_behind_clean_ones_and_named_by_its_path(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The offender is the second item of a list under the second key; keys themselves are not judged."""
        recorded = Mock()
        monkeypatch.setattr(setup_content_validator.logger, "warning", recorded)
        escaped = "caf\\u00e9 " + "x" * 300
        content = {"key\\n\\n": "clean", "a": [{"b": "clean"}, {"b": ["clean", escaped]}]}

        with pytest.raises(ValueError, match=re.escape("the text at 'a[1].b[1]' holds escape sequences")):
            SetupContentValidator.reject_escaped_text(content)

        # The log names the path and the length: the text is the user's content and is not logged.
        assert recorded.call_args_list == [
            call("[VALIDATE ESCAPED-TEXT-REFUSED] Escaped text refused at %r (%d chars)", "a[1].b[1]", len(escaped))
        ]

    def test_non_text_values_are_returned_unchanged_and_nothing_is_logged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        recorded = Mock()
        monkeypatch.setattr(setup_content_validator.logger, "warning", recorded)
        content = {"n": 3, "flag": True, "items": [1.5, None, {"deep": [2**53 + 1]}]}

        assert SetupContentValidator.reject_escaped_text(content) is content
        recorded.assert_not_called()


class AgentMode(Enum):
    """A closed choice, emitted as an ``enum`` behind a ``$ref``."""

    FAST = "fast"
    DEEP = "deep"


class AgentTool(BaseModel):
    """A nested object, required in part, reached through ``$ref``."""

    name: str
    retries: int = Field(default=0, ge=0, le=5)


class AgentSetup(BaseModel):
    """A config setup using every construct the validator documents."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=8, pattern="^[a-z]+$")
    temperature: float = Field(default=0.2, ge=0, lt=2)
    mode: AgentMode = AgentMode.FAST
    fallback: AgentTool | None = None
    tools: list[AgentTool] = Field(default_factory=list, max_length=2)
    triggers: dict[str, bool] = Field(default_factory=dict)
    notes: str | None = None
    tags: list[str | None] = Field(default_factory=list)


class Badge(BaseModel):
    """The third model of a chain: reached through two references, holding a third (the enum)."""

    level: AgentMode
    code: int = Field(default=0, ge=0)


class Member(BaseModel):
    """The second model of the chain."""

    badge: Badge
    nick: str | None = None


class Team(BaseModel):
    """A setup whose definitions refer to one another: ``Team`` -> ``Member`` -> ``Badge`` -> ``AgentMode``."""

    lead: Member
    by_name: dict[str, Member] = Field(default_factory=dict)
    reserve: list[Member] = Field(default_factory=list)


class SetupSchemas:
    """Schemas as a module publishes them: emitted by pydantic, carried by a protobuf Struct."""

    @classmethod
    def carried(cls, schema: dict[str, Any]) -> dict[str, Any]:
        """Return ``schema`` after the trip a module's answer makes: Struct, wire bytes, dict.

        Returns:
            The schema as ``GrpcCommunication.get_module_config_schema`` hands it over (every number a float).
        """
        sent = struct_pb2.Struct()
        sent.update(schema)
        received = struct_pb2.Struct()
        received.ParseFromString(sent.SerializeToString())
        return json_format.MessageToDict(received)

    @classmethod
    def agent(cls) -> dict[str, Any]:
        """Return the ``AgentSetup`` schema as it arrives from the module.

        Returns:
            The carried schema.
        """
        return cls.carried(AgentSetup.model_json_schema())

    @classmethod
    def valid(cls) -> dict[str, Any]:
        """Return a content the ``AgentSetup`` schema accepts, every field set.

        Returns:
            The content, built fresh so a test may change it.
        """
        return {
            "name": "scout",
            "temperature": 1,
            "mode": "deep",
            "fallback": {"name": "search"},
            "tools": [{"name": "search", "retries": 5}, {"name": "fetch", "retries": 0}],
            "triggers": {"on_start": True, "on_stop": False},
            "notes": None,
            "tags": ["a", None, "line\nbreak"],
        }

    @classmethod
    def of(cls, **properties: Any) -> dict[str, Any]:
        """Wrap property schemas in an object schema.

        Returns:
            ``{"type": "object", "properties": properties}``.
        """
        return {"type": "object", "properties": properties}


@pytest.mark.wire
@pytest.mark.validation
class TestValidateAgainstAPublishedSchema:
    """``validate`` against a real pydantic schema that crossed a real protobuf Struct."""

    def test_a_content_the_schema_accepts_is_accepted(self) -> None:
        assert SetupContentValidator.validate(SetupSchemas.valid(), SetupSchemas.agent()) is None

    def test_only_the_required_field_is_needed(self) -> None:
        assert SetupContentValidator.validate({"name": "scout"}, SetupSchemas.agent()) is None

    def test_null_is_taken_where_the_schema_says_so_and_only_there(self) -> None:
        """An optional model, an optional string and a list of optional strings take null; the list itself does not."""
        content = {"name": "scout", "fallback": None, "notes": None, "tags": [None, None]}

        assert SetupContentValidator.validate(content, SetupSchemas.agent()) is None
        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.validate({**content, "tags": None, "tools": None}, SetupSchemas.agent())

        prefix, _, detail = str(refused.value).partition(": ")
        assert prefix == "invalid content for this setup's schema"
        assert sorted(detail.split("; ")) == [
            "tags: Input should be a valid list",
            "tools: Input should be a valid list",
        ]

    @pytest.mark.parametrize(
        ("field", "value", "refusal"),
        [
            ("name", None, "name: Input should be a valid string"),
            ("name", 7, "name: Input should be a valid string"),
            ("name", b"scout", "name: Input should be a valid string"),
            ("name", "Scout", "name: String should match pattern '^[a-z]+$'"),
            ("temperature", "1", "temperature: Input should be a valid number"),
            ("temperature", True, "temperature: Input should be a valid number"),
            ("temperature", -0.1, "temperature: Input should be greater than or equal to 0"),
            ("temperature", 2, "temperature: Input should be less than 2"),
            ("temperature", None, "temperature: Input should be a valid number"),
            ("mode", "slow", "mode: Input should be 'fast' or 'deep'"),
            ("mode", None, "mode: Input should be 'fast' or 'deep'"),
            ("fallback", "search", "fallback: Input should be a valid dictionary or instance of SetupContent"),
            ("fallback", {}, "fallback.name: Field required"),
            ("fallback", {"name": "s", "retry": 1}, "fallback.retry: Extra inputs are not permitted"),
            ("tools", {"name": "s"}, "tools: Input should be a valid list"),
            ("tools", [{"name": "a"}, {"name": 3}], "tools.1.name: Input should be a valid string"),
            (
                "tools",
                [{"name": "a"}, {"name": "b", "retries": 6}],
                "tools.1.retries: Input should be less than or equal to 5",
            ),
            (
                "tools",
                [{"name": "a"}, {"name": "b", "retries": "1"}],
                "tools.1.retries: Input should be a valid integer",
            ),
            (
                "tools",
                [{"name": "a"}, {"name": "b", "retries": True}],
                "tools.1.retries: Input should be a valid integer",
            ),
            ("triggers", {"on_start": True, "on_stop": "false"}, "triggers.on_stop: Input should be a valid boolean"),
            ("triggers", {"on_start": True, "on_stop": 0}, "triggers.on_stop: Input should be a valid boolean"),
            ("triggers", {"on_start": True, "on_stop": None}, "triggers.on_stop: Input should be a valid boolean"),
            ("notes", 3, "notes: Input should be a valid string"),
            (
                "notes",
                "bell\x07",
                "notes: Value error, string must not contain control characters (e.g. NUL, ANSI escape)",
            ),
            (
                "tags",
                ["ok", None, "esc\x1b[0m"],
                "tags.2: Value error, string must not contain control characters (e.g. NUL, ANSI escape)",
            ),
            ("tags", ["ok", 3], "tags.1: Input should be a valid string"),
            ("tags", ["ok", bytearray(b"raw")], "tags.1: Input should be a valid string"),
        ],
    )
    def test_one_wrong_field_is_refused_and_named(self, field: str, value: Any, refusal: str) -> None:
        """Every other field stays valid, so the refusal can only come from the one that changed.

        Bytes are refused where a string is declared: the write puts the content in a protobuf Struct,
        which refuses them, so a lax string check would let through content the write then fails on.
        """
        content = {**SetupSchemas.valid(), field: value}

        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.validate(content, SetupSchemas.agent())

        assert str(refused.value) == f"invalid content for this setup's schema: {refusal}"

    def test_every_violation_is_reported_in_one_message(self) -> None:
        """A caller correcting its content needs all of them at once, each under its own path."""
        content = {"temperature": 2.5, "tools": [{"name": "a", "retries": -1}], "unknown": 1}

        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.validate(content, SetupSchemas.agent())

        prefix, _, detail = str(refused.value).partition(": ")
        assert prefix == "invalid content for this setup's schema"
        assert sorted(detail.split("; ")) == [
            "name: Field required",
            "temperature: Input should be less than 2",
            "tools.0.retries: Input should be greater than or equal to 0",
            "unknown: Extra inputs are not permitted",
        ]

    @pytest.mark.parametrize(
        ("field", "value"),
        [("name", "ninechars"), ("tools", [{"name": "a"}, {"name": "b"}, {"name": "c"}])],
        ids=["maxLength", "maxItems"],
    )
    def test_a_length_bound_still_holds_after_the_struct_trip(self, field: str, value: Any) -> None:
        """The same content is refused against the schema as pydantic emitted it (next test)."""
        with pytest.raises(ValueError, match=f"^invalid content for this setup's schema: {field}: "):
            SetupContentValidator.validate({**SetupSchemas.valid(), field: value}, SetupSchemas.agent())

    @pytest.mark.parametrize(
        ("field", "value", "refusal"),
        [
            ("name", "", "name: String should have at least 1 character"),
            ("name", "ninechars", "name: String should have at most 8 characters"),
            (
                "tools",
                [{"name": "a"}, {"name": "b"}, {"name": "c"}],
                "tools: List should have at most 2 items after validation, not 3",
            ),
        ],
        ids=["minLength", "maxLength", "maxItems"],
    )
    def test_a_length_bound_holds_on_the_schema_as_emitted(self, field: str, value: Any, refusal: str) -> None:
        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.validate({**SetupSchemas.valid(), field: value}, AgentSetup.model_json_schema())

        assert str(refused.value) == f"invalid content for this setup's schema: {refusal}"

    @pytest.mark.parametrize(
        ("prop", "value"),
        [
            ({"type": "string", "minLength": 2}, "a"),
            ({"type": "array", "minItems": 1}, []),
            ({"type": "object", "minProperties": 1}, {}),
            ({"type": "object", "maxProperties": 1}, {"a": 1, "b": 2}),
        ],
        ids=["minLength", "minItems", "minProperties", "maxProperties"],
    )
    def test_every_count_bound_still_holds_after_the_struct_trip(self, prop: dict[str, Any], value: Any) -> None:
        """Hand-written, so each keyword is the only thing that can refuse the value (no pattern beside it)."""
        schema = SetupSchemas.carried(SetupSchemas.of(first={"type": "string"}, value=prop))

        with pytest.raises(ValueError, match=r"^invalid content for this setup's schema: value: "):
            SetupContentValidator.validate({"first": "ok", "value": value}, schema)

    @pytest.mark.parametrize(
        ("prop", "member", "outsider"),
        [({"type": "integer", "enum": [1, 2]}, 2, 3), ({"const": 3}, 3, 4), ({"const": 3}, 3, "three")],
        ids=["enum", "const", "const-other-type"],
    )
    def test_a_numeric_choice_stays_closed_after_the_struct_trip(
        self, prop: dict[str, Any], member: Any, outsider: Any
    ) -> None:
        schema = SetupSchemas.carried(SetupSchemas.of(first={"type": "string"}, level=prop))

        assert SetupContentValidator.validate({"level": member}, schema) is None
        with pytest.raises(ValueError, match=r"^invalid content for this setup's schema: level: "):
            SetupContentValidator.validate({"level": outsider}, schema)

    def test_a_chain_of_definitions_is_followed_to_its_end(self) -> None:
        """``Team`` -> ``Member`` -> ``Badge`` -> ``AgentMode``: three references deep, by property, mapping and list."""
        schema = SetupSchemas.carried(Team.model_json_schema())
        content = {
            "lead": {"badge": {"level": "deep", "code": 0}, "nick": None},
            "by_name": {"ada": {"badge": {"level": "fast"}}, "bob": {"badge": {"level": "deep", "code": 7}}},
            "reserve": [{"badge": {"level": "fast"}}, {"badge": {"level": "deep"}, "nick": "z"}],
        }

        assert SetupContentValidator.validate(content, schema) is None

    @pytest.mark.parametrize(
        ("content", "refusal"),
        [
            ({"lead": {"badge": {"level": "slow"}}}, "lead.badge.level: Input should be 'fast' or 'deep'"),
            ({"lead": {"badge": {"level": "fast", "code": "1"}}}, "lead.badge.code: Input should be a valid integer"),
            (
                {"lead": {"badge": {"level": "fast", "code": -1}}},
                "lead.badge.code: Input should be greater than or equal to 0",
            ),
            ({"lead": {"badge": {"level": "fast", "pin": 1}}}, "lead.badge.pin: Extra inputs are not permitted"),
            ({"lead": {"nick": "n"}}, "lead.badge: Field required"),
            (
                {
                    "lead": {"badge": {"level": "fast"}},
                    "by_name": {"ada": {"badge": {"level": "fast"}}, "bob": {"badge": {"level": "slow"}}},
                },
                "by_name.bob.badge.level: Input should be 'fast' or 'deep'",
            ),
            (
                {"lead": {"badge": {"level": "fast"}}, "reserve": [{"badge": {"level": "fast"}}, {"badge": {}}]},
                "reserve.1.badge.level: Field required",
            ),
        ],
        ids=["enum", "type", "bound", "extra-key", "required", "through-a-mapping", "through-a-list"],
    )
    def test_a_violation_at_the_end_of_a_chain_of_definitions_is_refused(
        self, content: dict[str, Any], refusal: str
    ) -> None:
        """Resolving the first reference only would leave ``Badge`` unchecked: each rule here sits behind two or three."""
        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            SetupContentValidator.validate(content, SetupSchemas.carried(Team.model_json_schema()))

        assert str(refused.value) == f"invalid content for this setup's schema: {refusal}"


@pytest.mark.validation
@pytest.mark.edge_case
class TestValidateDecisionPoints:
    """Hand-written schemas for the decisions a pydantic model does not reach."""

    @pytest.mark.parametrize(
        "schema",
        [{}, {"type": "object"}, {"properties": {}}, {"properties": ["name"]}, {"$defs": {"A": {"type": "string"}}}],
        ids=["empty", "no-properties", "empty-properties", "properties-not-an-object", "defs-only"],
    )
    def test_a_schema_declaring_no_property_checks_nothing(self, schema: dict[str, Any]) -> None:
        """No properties means no schema to hold the content to: the module's own check stays the judge."""
        assert SetupContentValidator.validate({"anything": object(), "goes": [None]}, schema) is None

    @pytest.mark.parametrize(
        ("prop", "accepted", "refused"),
        [
            ({"type": "integer", "minimum": 0}, [0, 2**53 + 1], [-1]),
            ({"type": "integer", "maximum": 2**53 + 1}, [2**53 + 1], [2**53 + 2]),
            ({"type": "integer", "exclusiveMinimum": 0}, [1], [0]),
            ({"type": "number", "exclusiveMaximum": 1}, [0.999, 0], [1, 1.0]),
            ({"type": "number"}, [3, 3.5, -0.0], [True, "3", None]),
            ({"type": "integer"}, [3, -3], [True, "3", 3.5]),
            ({"type": "boolean"}, [True, False], [1, 0, "true"]),
            ({"type": "string", "minLength": 2, "maxLength": 3}, ["ab", "abc"], ["a", "abcd"]),
            ({"type": "integer", "minimum": True, "maximum": "5"}, [0, 9], ["0", 0.5]),
            ({"type": "string", "maxLength": False, "minLength": "2"}, ["", "abc"], [3]),
            ({"type": "array", "maxItems": True, "minItems": None}, [[1, 2], []], ["ab"]),
            ({"type": "array", "minItems": 1, "maxItems": 2}, [[1], [1, "b"]], [[], [1, 2, 3]]),
            ({"type": "array", "items": {"type": ["integer", "null"]}}, [[1, None, 2]], [[1, None, "2"]]),
            ({"type": "object", "minProperties": 1}, [{"k": 1}], [{}, []]),
            (
                {"type": "object", "minProperties": 1, "maxProperties": 2},
                [{"k": 1}, {"k": 1, "l": 2}],
                [{}, {"k": 1, "l": 2, "m": 3}],
            ),
            ({"type": "null"}, [None], [0, "", False]),
            (
                {"type": "object", "additionalProperties": {"type": ["boolean", "null"]}},
                [{"a": True, "b": None}],
                [{"a": True, "b": 1}],
            ),
            ({"type": ["string", "null"]}, ["s", None], [3]),
            ({"type": ["null", "string"]}, ["s", None], [3]),
            ({"anyOf": [{"type": "null"}, {"type": "string"}]}, ["s", None], [3]),
            ({"oneOf": [{"type": "null"}, {"type": "string"}]}, ["s", None], [3]),
            ({"oneOf": [{"type": "integer"}]}, [3], ["3", None]),
            ({"anyOf": [{"type": ["string", "null"]}]}, ["s", None], [3]),
            ({"oneOf": [{"enum": ["x", None]}]}, ["x", None], ["y"]),
            ({"anyOf": [{"$ref": "#/$defs/MaybeLevel"}]}, ["low", None], ["mid"]),
            ({"enum": ["x", "y", None]}, ["y", None], ["z", "X"]),
            ({"enum": ["x", 2]}, [2, "x"], ["2", 3]),
            ({"const": False}, [False], [True, None]),
            ({"const": "only"}, ["only"], ["other", None]),
            ({"$ref": "#/$defs/Level"}, ["high"], ["mid", None]),
            ({"anyOf": [{"$ref": "#/$defs/Level"}, {"type": "null"}]}, ["low", None], ["mid"]),
            ({"type": "array", "items": {"$ref": "#/$defs/Level"}}, [["low", "high"], []], [["low", "mid"], [None]]),
            (
                {"type": "object", "additionalProperties": {"$ref": "#/$defs/Level"}},
                [{"a": "low", "b": "high"}, {}],
                [{"a": "low", "b": "mid"}, {"a": "low", "b": None}],
            ),
            ({"$ref": "#/$defs/Alias"}, ["high"], ["mid", None]),
            ({"$ref": "#/$defs/Missing"}, ["anything", 3, None], []),
            ({}, ["anything", 3, None, [1]], []),
        ],
    )
    def test_a_property_accepts_and_refuses_what_its_schema_says(
        self, prop: dict[str, Any], accepted: list[Any], refused: list[Any]
    ) -> None:
        """Boundaries on both sides, with the property declared after another one so it is never the only field.

        A bound that is not a number (a boolean, a string, null) bounds nothing: ``true`` is not a minimum of 1
        nor ``false`` a maximum length of 0.
        """
        schema = {
            **SetupSchemas.of(first={"type": "string"}, value=prop),
            "$defs": {
                "Level": {"enum": ["low", "high"]},
                "MaybeLevel": {"enum": ["low", None]},
                "Alias": {"$ref": "#/$defs/Level"},
            },
        }

        for value in accepted:
            assert SetupContentValidator.validate({"first": "ok", "value": value}, schema) is None
        for value in refused:
            with pytest.raises(ValueError, match=r"^invalid content for this setup's schema: value(\.\w+)?: "):
                SetupContentValidator.validate({"first": "ok", "value": value}, schema)

    def test_an_optional_typed_field_may_be_absent_but_not_null(self) -> None:
        """Absence is tolerated; an explicit null on a field the schema does not make nullable is not."""
        schema = SetupSchemas.of(name={"type": "string"}, size={"type": "integer"})

        assert SetupContentValidator.validate({}, schema) is None
        with pytest.raises(ValueError, match=re.escape("size: Input should be a valid integer")):
            SetupContentValidator.validate({"name": "n", "size": None}, schema)

    def test_a_required_nullable_field_takes_null_but_not_absence(self) -> None:
        schema = {**SetupSchemas.of(name={"type": "string"}, size={"type": ["integer", "null"]}), "required": ["size"]}

        assert SetupContentValidator.validate({"size": None}, schema) is None
        with pytest.raises(ValueError, match=re.escape("schema: size: Field required")):
            SetupContentValidator.validate({"name": "n"}, schema)

    def test_undeclared_keys_are_refused_unless_the_object_opts_in(self) -> None:
        """The opt-in is per object: the root allowing extra keys does not open the nested one."""
        nested = {"type": "object", "properties": {"model": {"type": "string"}}}
        schema = {**SetupSchemas.of(llm=nested), "additionalProperties": True}

        assert SetupContentValidator.validate({"llm": {"model": "m"}, "extra": 1}, schema) is None
        with pytest.raises(ValueError, match=re.escape("schema: llm.extra: Extra inputs are not permitted")):
            SetupContentValidator.validate({"llm": {"model": "m", "extra": 1}, "extra": 1}, schema)
        with pytest.raises(ValueError, match=re.escape("schema: extra: Extra inputs are not permitted")):
            SetupContentValidator.validate({"extra": 1}, {**schema, "additionalProperties": False})
        with pytest.raises(ValueError, match=re.escape("schema: extra: Extra inputs are not permitted")):
            SetupContentValidator.validate({"extra": 1}, SetupSchemas.of(llm=nested))

    @pytest.mark.parametrize("opt_in", [{"type": "boolean"}, "true", 1, False, None])
    def test_an_undeclared_key_the_opt_in_does_not_describe_is_refused(self, opt_in: Any) -> None:
        """A value schema opens the object only to the keys it describes; a truthy string or number opens nothing."""
        nested = {"type": "object", "properties": {"model": {"type": "string"}}, "additionalProperties": opt_in}
        schema = SetupSchemas.of(first={"type": "string"}, llm=nested)

        assert SetupContentValidator.validate({"llm": {"model": "m"}}, schema) is None
        with pytest.raises(ValueError, match=r"^invalid content for this setup's schema: llm\.extra: "):
            SetupContentValidator.validate({"llm": {"model": "m", "extra": "not a boolean"}}, schema)

    def test_a_reference_cycle_ends_and_still_checks_the_first_level(self) -> None:
        """A self-referencing definition must not recurse forever; past the cycle only the container type is held."""
        node = {
            "type": "object",
            "properties": {
                "value": {"type": "integer"},
                "child": {"anyOf": [{"$ref": "#/$defs/Node"}, {"type": "null"}]},
            },
        }
        schema = {**SetupSchemas.of(root={"$ref": "#/$defs/Node"}), "$defs": {"Node": node}}

        assert (
            SetupContentValidator.validate({"root": {"value": 1, "child": {"value": 2, "child": None}}}, schema) is None
        )
        with pytest.raises(ValueError, match=re.escape("schema: root.value: Input should be a valid integer")):
            SetupContentValidator.validate({"root": {"value": "one", "child": None}}, schema)
        with pytest.raises(ValueError, match=re.escape("schema: root.child: Input should be a valid dictionary")):
            SetupContentValidator.validate({"root": {"value": 1, "child": "not an object"}}, schema)

    def test_a_cycle_through_a_list_or_a_mapping_ends_too(self) -> None:
        """``children: list[Node]`` and ``index: dict[str, Node]`` are how a tree is really written."""
        node = {
            "type": "object",
            "properties": {
                "value": {"type": "integer"},
                "children": {"type": "array", "items": {"$ref": "#/$defs/Node"}},
                "index": {"type": "object", "additionalProperties": {"$ref": "#/$defs/Node"}},
            },
        }
        schema = {**SetupSchemas.of(first={"type": "string"}, root={"$ref": "#/$defs/Node"}), "$defs": {"Node": node}}
        tree = {"value": 1, "children": [{"value": 2, "children": []}], "index": {"a": {"value": 3, "index": {}}}}

        assert SetupContentValidator.validate({"root": tree}, schema) is None
        with pytest.raises(ValueError, match=re.escape("schema: root.value: Input should be a valid integer")):
            SetupContentValidator.validate({"root": {**tree, "value": "one"}}, schema)
        with pytest.raises(ValueError, match=re.escape("schema: root.children.1: Input should be a valid dictionary")):
            SetupContentValidator.validate({"root": {**tree, "children": [{"value": 2}, "leaf"]}}, schema)
        with pytest.raises(ValueError, match=re.escape("schema: root.index.b: Input should be a valid dictionary")):
            SetupContentValidator.validate({"root": {**tree, "index": {"a": {}, "b": 4}}}, schema)


@pytest.mark.validation
@pytest.mark.regression
class TestValidateAcceptsWhatTheSchemaAccepts:
    """A content the schema accepts must never be refused: a refusal here blocks a legitimate write."""

    @pytest.mark.parametrize(
        ("prop", "value"),
        [
            ({"anyOf": [{"type": "string"}, {"type": "integer"}]}, 3),
            ({"anyOf": [{"type": "null"}, {"type": "string"}, {"type": "boolean"}]}, True),
            ({"oneOf": [{"type": "array", "items": {"type": "string"}}, {"type": "string"}]}, "single"),
            (
                {
                    "oneOf": [
                        {"type": "object", "properties": {"kind": {"const": "http"}, "url": {"type": "string"}}},
                        {"type": "object", "properties": {"kind": {"const": "file"}, "path": {"type": "string"}}},
                    ]
                },
                {"kind": "file", "path": "/data/x"},
            ),
        ],
        ids=["anyOf-second", "anyOf-third", "oneOf-second-scalar", "oneOf-second-object"],
    )
    def test_a_value_matching_a_later_union_branch_is_accepted(self, prop: dict[str, Any], value: Any) -> None:
        schema = SetupSchemas.of(first={"type": "string"}, value=prop)

        assert SetupContentValidator.validate({"first": "ok", "value": value}, schema) is None

    def test_a_pydantic_union_field_takes_each_of_its_members(self) -> None:
        class Limits(BaseModel):
            budget: int | str = 1

        schema = Limits.model_json_schema()

        assert SetupContentValidator.validate({"budget": 5}, schema) is None
        assert SetupContentValidator.validate({"budget": "unlimited"}, schema) is None

    @pytest.mark.parametrize(
        ("types", "value"),
        [(["string", "integer"], 3), (["null", "string", "number"], 0.5), (["integer", "array"], [1])],
    )
    def test_a_value_of_a_later_listed_type_is_accepted(self, types: list[str], value: Any) -> None:
        schema = SetupSchemas.of(first={"type": "string"}, value={"type": types})

        assert SetupContentValidator.validate({"first": "ok", "value": value}, schema) is None

    @pytest.mark.parametrize(
        "key", ["api-key", "max.tokens", "model_config", "model_dump", "_internal", "2fa", "clé d'accès"]
    )
    def test_a_declared_key_of_any_spelling_is_accepted(self, key: str) -> None:
        schema = SetupSchemas.of(name={"type": "string"}, **{key: {"type": "string"}})

        assert SetupContentValidator.validate({"name": "n", key: "value"}, schema) is None

    def test_a_required_key_of_any_spelling_can_be_given(self) -> None:
        schema = {
            **SetupSchemas.of(name={"type": "string"}, **{"api-key": {"type": "string"}}),
            "required": ["api-key"],
        }

        assert SetupContentValidator.validate({"name": "n", "api-key": "secret"}, schema) is None

    @pytest.mark.parametrize(
        ("prop", "value"),
        [
            pytest.param({"minimum": 0}, "text", id="minimum-beside-a-string"),
            pytest.param({"maxLength": 3}, 12345, id="maxLength-beside-a-number"),
            pytest.param({"enum": ["auto", 2], "minimum": 0}, "auto", id="mixed-enum"),
            pytest.param(
                {"type": "object", "properties": {"x": {"type": "string"}}, "minProperties": 1},
                {"x": "s"},
                id="minProperties",
            ),
            pytest.param({"type": "string", "pattern": "^(?=.*[0-9]).+$"}, "x1", id="lookahead"),
        ],
    )
    def test_a_keyword_that_does_not_apply_to_the_value_refuses_nothing(self, prop: dict[str, Any], value: Any) -> None:
        """JSON Schema: ``minimum`` constrains numbers only, ``maxLength`` strings only; the lookahead pattern matches."""
        schema = SetupSchemas.of(first={"type": "string"}, value=prop)

        assert SetupContentValidator.validate({"first": "ok", "value": value}, schema) is None

    @pytest.mark.parametrize(
        ("pattern", "value", "kept"),
        [
            pytest.param("^(?=.*[0-9]).+$", "no digit", "1 digit", id="lookahead"),
            pytest.param("(?<!x)y$", "xy", "ay", id="lookbehind"),
            pytest.param(r"^(a)\1$", "ab", "aa", id="backreference"),
        ],
    )
    def test_a_pattern_rust_regex_cannot_compile_is_enforced_with_python_re_and_logged_with_its_field(
        self, caplog: pytest.LogCaptureFixture, pattern: str, value: str, kept: str
    ) -> None:
        """Pydantic matches a compiled pattern with Python's re: the field holds the same rule as the module's."""
        schema = SetupSchemas.of(
            name={"type": "string"},
            limits={
                "type": "object",
                "properties": {
                    "codes": {"type": "array", "items": {"type": "string", "pattern": pattern, "maxLength": 8}}
                },
            },
        )

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            assert SetupContentValidator.validate({"name": "n", "limits": {"codes": [kept]}}, schema) is None
            with pytest.raises(ValueError, match=r"limits\.codes\.0: String should match pattern"):
                SetupContentValidator.validate({"name": "n", "limits": {"codes": [value]}}, schema)
            # The pattern's neighbours still hold.
            with pytest.raises(ValueError, match=r"limits\.codes\.0: String should have at most 8 characters"):
                SetupContentValidator.validate({"limits": {"codes": ["123456789"]}}, schema)

        logged = [record.getMessage() for record in caplog.records if "SETUP-SCHEMA-PY-PATTERN" in record.getMessage()]
        assert logged
        assert all(f"pattern {pattern!r} of field limits.codes enforced with Python re" in line for line in logged)

    def test_a_pattern_neither_engine_compiles_is_not_enforced_and_is_logged_with_its_field(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The module's own check stays the reference: the pre-check skips the pattern, never the whole update."""
        schema = SetupSchemas.of(name={"type": "string"}, code={"type": "string", "pattern": r"^\p{L}+(?=x)"})

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            assert SetupContentValidator.validate({"name": "n", "code": "anything"}, schema) is None

        logged = [
            record.getMessage() for record in caplog.records if "SETUP-SCHEMA-RUST-PATTERN" in record.getMessage()
        ]
        assert logged
        assert all("pattern '^\\\\p{L}+(?=x)' of field code not enforced: " in line for line in logged)

    def test_a_pattern_rust_regex_compiles_is_still_enforced(self) -> None:
        schema = SetupSchemas.of(code={"type": "string", "pattern": "^[A-Z]{3}$"})

        assert SetupContentValidator.validate({"code": "ABC"}, schema) is None
        with pytest.raises(ValueError, match=r"code: String should match pattern"):
            SetupContentValidator.validate({"code": "abc"}, schema)

    def test_a_fractional_enum_member_is_accepted(self) -> None:
        schema = SetupSchemas.of(first={"type": "string"}, ratio={"enum": [1, 0.5, 0.25]})

        assert SetupContentValidator.validate({"ratio": 1}, schema) is None
        assert SetupContentValidator.validate({"ratio": 0.5}, schema) is None

    def test_a_schema_whose_every_key_is_exotic_accepts_its_content(self) -> None:
        """No key can be compiled into the model, yet the content the schema describes must still go through."""
        schema = SetupSchemas.of(**{"api-key": {"type": "string"}, "max.tokens": {"type": "integer"}})

        assert SetupContentValidator.validate({"api-key": "k", "max.tokens": 5}, schema) is None

    def test_an_extra_key_a_pydantic_model_allows_is_accepted(self) -> None:
        """``extra="allow"`` with typed extras is emitted as ``additionalProperties: {"type": "boolean"}``."""

        class Flags(BaseModel):
            model_config = ConfigDict(extra="allow")
            __pydantic_extra__: dict[str, bool] = Field(init=False)
            name: str = "n"

        schema = SetupSchemas.carried(Flags.model_json_schema())
        assert schema["additionalProperties"] == {"type": "boolean"}

        assert SetupContentValidator.validate({"name": "n", "beta": True}, schema) is None

    @pytest.mark.parametrize(
        ("additional", "extra"), [({"type": "boolean"}, True), ({}, [1, "two"])], ids=["typed", "empty-schema"]
    )
    def test_an_undeclared_key_its_additional_properties_schema_describes_is_accepted(
        self, additional: dict[str, Any], extra: Any
    ) -> None:
        """JSON Schema: undeclared keys are checked against ``additionalProperties``; ``{}`` takes any value."""
        nested = {"type": "object", "properties": {"model": {"type": "string"}}, "additionalProperties": additional}
        schema = SetupSchemas.of(first={"type": "string"}, llm=nested)

        assert SetupContentValidator.validate({"llm": {"model": "m", "extra": extra}}, schema) is None


@pytest.mark.validation
class TestValidateRefusesWhatTheSchemaRefuses:
    """The strictness the docstring promises, where the constraint is not on the property itself."""

    @pytest.mark.parametrize(
        ("prop", "value"),
        [
            ({"anyOf": [{"type": "integer", "minimum": 0}, {"type": "null"}]}, -1),
            ({"type": "array", "items": {"type": "integer", "minimum": 0}}, [5, -1]),
            ({"type": "array", "items": {"type": "string", "maxLength": 3}}, ["abc", "abcd"]),
            ({"$ref": "#/$defs/Port"}, 70000),
            ({"type": "object", "additionalProperties": {"type": "integer", "minimum": 0}}, {"ok": 0, "bad": -1}),
        ],
        ids=["optional-field-as-pydantic-emits-it", "numeric-items", "string-items", "referenced", "mapping-values"],
    )
    def test_a_constraint_below_the_property_is_enforced(self, prop: dict[str, Any], value: Any) -> None:
        schema = {
            **SetupSchemas.of(first={"type": "string"}, value=prop),
            "$defs": {"Port": {"type": "integer", "minimum": 1, "maximum": 65535}},
        }

        with pytest.raises(ValueError, match="invalid content for this setup's schema: value"):
            SetupContentValidator.validate({"first": "ok", "value": value}, schema)

    def test_a_bound_on_an_optional_pydantic_field_is_enforced(self) -> None:
        class Limits(BaseModel):
            retries: int | None = Field(default=None, ge=0)

        with pytest.raises(ValueError, match="retries"):
            SetupContentValidator.validate({"retries": -5}, Limits.model_json_schema())

    @pytest.mark.parametrize("value", ["mid", 3, None])
    def test_a_reference_wrapped_in_allof_is_checked(self, value: Any) -> None:
        """``allOf: [{"$ref": ...}]`` is how older pydantic releases and hand-written schemas describe a reference."""
        level = {"allOf": [{"$ref": "#/$defs/Level"}], "description": "How urgent"}
        schema = {
            **SetupSchemas.of(first={"type": "string"}, level=level),
            "$defs": {"Level": {"enum": ["low", "high"]}},
        }

        assert SetupContentValidator.validate({"level": "high"}, schema) is None
        with pytest.raises(ValueError, match=r"^invalid content for this setup's schema: level: "):
            SetupContentValidator.validate({"level": value}, schema)

    @pytest.mark.parametrize(("enum", "value"), [([1, 2], True), ([0, 5], False), ([True], 1)])
    def test_a_closed_choice_does_not_coerce_between_boolean_and_number(self, enum: list[Any], value: Any) -> None:
        """The docstring rules out ``true``→number coercion; ``true`` is not a member of ``[1, 2]``."""
        schema = SetupSchemas.of(first={"type": "string"}, value={"enum": enum})

        with pytest.raises(ValueError, match="value"):
            SetupContentValidator.validate({"first": "ok", "value": value}, schema)


@pytest.mark.contract
class TestConditionalFields:
    """A field ``ConditionalSchemaMixin`` moved under ``allOf[].then`` is still part of the setup content."""

    @staticmethod
    def schema() -> dict[str, Any]:
        from typing import Annotated, Literal

        from digitalkin.utils.conditional_schema import Conditional, ConditionalSchemaMixin

        class Gated(ConditionalSchemaMixin):
            model_config = ConfigDict(extra="forbid")
            mode: Literal["basic", "advanced", "expert"] = "basic"
            depth: Annotated[int, Conditional(trigger="mode", show_when="advanced")] = Field(...)
            tier: Annotated[str, Conditional(trigger="mode", show_when=["advanced", "expert"])] = Field(...)
            note: Annotated[str, Conditional(trigger="mode", show_when="basic", required_when_shown=False)] = "n"
            speed: Annotated[int, Conditional(trigger="mode", show_when="expert", required_when_shown=False)] = Field(
                default=1, alias="speedLimit"
            )

        return Gated.model_json_schema()

    def test_a_matching_trigger_accepts_its_field(self) -> None:
        assert SetupContentValidator.validate({"mode": "advanced", "depth": 5, "tier": "a"}, self.schema()) is None

    def test_a_matching_trigger_refuses_a_missing_required_field_by_saying_what_to_add(self) -> None:
        with pytest.raises(ValueError, match=r"'depth' is required when 'mode' is 'advanced'") as refused:
            SetupContentValidator.validate({"mode": "advanced", "tier": "a"}, self.schema())

        assert "remove" not in str(refused.value).lower()

    def test_the_enum_form_requires_the_field_for_each_listed_value(self) -> None:
        schema = self.schema()
        with pytest.raises(ValueError, match=r"'tier' is required when 'mode' is 'expert'"):
            SetupContentValidator.validate({"mode": "expert"}, schema)
        assert SetupContentValidator.validate({"mode": "expert", "tier": "t"}, schema) is None

    def test_a_wrong_type_under_a_matching_trigger_is_refused(self) -> None:
        with pytest.raises(ValueError, match="depth"):
            SetupContentValidator.validate({"mode": "advanced", "depth": "deep", "tier": "a"}, self.schema())

    def test_a_non_matching_trigger_keeps_the_field_as_an_optional_typed_one(self) -> None:
        schema = self.schema()
        assert SetupContentValidator.validate({"mode": "basic", "depth": 5}, schema) is None
        assert SetupContentValidator.validate({"depth": 5}, schema) is None
        assert SetupContentValidator.validate({"mode": "basic"}, schema) is None
        with pytest.raises(ValueError, match="depth"):
            SetupContentValidator.validate({"mode": "basic", "depth": "x"}, schema)

    def test_an_aliased_conditional_field_is_read_under_its_alias(self) -> None:
        schema = self.schema()
        assert SetupContentValidator.validate({"mode": "expert", "tier": "t", "speedLimit": 3}, schema) is None
        with pytest.raises(ValueError, match="speed"):
            SetupContentValidator.validate({"mode": "expert", "tier": "t", "speedLimit": "fast"}, schema)

    def test_a_name_declared_nowhere_is_still_refused(self) -> None:
        with pytest.raises(ValueError, match="bogus"):
            SetupContentValidator.validate({"mode": "basic", "bogus": 1}, self.schema())

    def test_a_hand_written_else_falls_back_to_optional_fields_and_is_logged(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        schema = {
            "type": "object",
            "properties": {"mode": {"type": "string"}},
            "allOf": [
                {
                    "if": {"properties": {"mode": {"const": "a"}}},
                    "then": {"properties": {"x": {"type": "integer"}}, "required": ["x"]},
                    "else": {"properties": {"y": {"type": "string"}}},
                }
            ],
        }

        with caplog.at_level(logging.INFO, logger="digitalkin"):
            assert SetupContentValidator.validate({"mode": "a", "y": "s"}, schema) is None  # x not checked
            assert SetupContentValidator.validate({"mode": "b", "x": 1}, schema) is None
        with pytest.raises(ValueError, match="x"):
            SetupContentValidator.validate({"mode": "a", "x": "no"}, schema)

        assert any(
            "SETUP-SCHEMA-CONDITIONAL-FALLBACK" in r.getMessage() and "else" in r.getMessage() for r in caplog.records
        )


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


@pytest.mark.validation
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
                "workflow: 'workflow_type' must be one of 'disabled', 'enabled'",
                id="workflow-unknown-tag",
            ),
            pytest.param(
                {"workflow": {"steps": [{"name": "a"}]}},
                "workflow: 'workflow_type' must be one of 'disabled', 'enabled'",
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
                "'team_type' must be one of 'disabled', 'enabled'",
                id="team-unknown-tag",
            ),
            pytest.param(
                {"team": {"members": [{"name": "a"}]}},
                "team: 'team_type' must be one of 'disabled', 'enabled'",
                id="team-missing-tag",
            ),
            pytest.param(
                {"reviewer": {"team_type": "maybe"}},
                "'team_type' must be one of 'disabled', 'enabled'",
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


@pytest.mark.validation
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


@pytest.mark.validation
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
