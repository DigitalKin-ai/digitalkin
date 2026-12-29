"""What a debug line shows of a value: enough to understand a run, never a secret, never an exception."""

import json
import logging
from dataclasses import dataclass
from enum import Enum
from typing import Any

import pytest
from google.protobuf import struct_pb2
from pydantic import BaseModel, Field, SecretStr, ValidationError

from digitalkin.debug_value import DebugValue
from digitalkin.logger import logger
from digitalkin.modules.tool_error import ToolError
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_utils, pytest.mark.security]


class Color(Enum):
    """An enum value."""

    RED = "red"


class Provider(BaseModel):
    """A nested part of a setup, with a field its form shows as a password."""

    name: str = "acme"
    door_code: str = Field(default="", json_schema_extra={"ui:widget": "password"})


class Setup(BaseModel):
    """A setup with every way a field can be secret."""

    prompt: str = ""
    api_key: str = ""
    vault: SecretStr = SecretStr("")
    pin: int = Field(default=0, json_schema_extra={"format": "password"})
    provider: Provider = Provider()
    note: str | None = None


class Hostile:
    """A value nobody can print."""

    def __repr__(self) -> str:
        """Fail.

        Raises:
            RuntimeError: Always.
        """
        msg = "no text for SECRET"
        raise RuntimeError(msg)


class UnreadableError(Exception):
    """An exception without a text."""

    def __str__(self) -> str:
        """Fail.

        Raises:
            RuntimeError: Always.
        """
        raise RuntimeError


@dataclass
class Point:
    """A dataclass value."""

    x: int
    access_token: str


class TestShown:
    """The text of an ordinary value."""

    @pytest.mark.parametrize(
        ("value", "shown"),
        [
            ("line 1\nline 2 é", '"line 1\\nline 2 é"'),
            ({"a": 1, "b": [True, None, 1.5]}, '{"a": 1, "b": [true, null, 1.5]}'),
            ({"c": Color.RED}, '{"c": "red"}'),
            (b"\x00" * 12, "<12 bytes>"),
            ({"file": bytearray(3)}, '{"file": <3 bytes>}'),
            ((), "[]"),
            (Point(1, "t0"), '{"x": 1, "access_token": <redacted>}'),
        ],
    )
    def test_value(self, value: Any, shown: str) -> None:
        """Texts are quoted on one line, containers read as JSON, bytes by their size."""
        assert str(DebugValue(value)) == shown

    def test_model_and_struct_read_alike(self) -> None:
        """A model and the Struct of the same content give their fields, without those left at None."""
        struct = struct_pb2.Struct()
        struct.update({"prompt": "Hi", "tags": ["a", 2]})

        assert json.loads(str(DebugValue(struct))) == {"prompt": "Hi", "tags": ["a", 2]}
        assert str(DebugValue(Setup(prompt="Hi"))).startswith('{"prompt": "Hi", ')
        assert "note" not in str(DebugValue(Setup()))

    def test_long_text_is_cut_and_its_size_told(self) -> None:
        """A long text keeps its beginning and says its size."""
        shown = str(DebugValue("x" * 1_000_000))

        assert len(shown) < DebugValue.LIMIT + 100
        assert shown.endswith("… (1000000 characters)")

    def test_a_long_field_does_not_hide_the_next(self) -> None:
        """Each text of a structure is cut on its own."""
        shown = str(DebugValue({"long": "x" * 50_000, "after": "seen"}))

        assert "(50000 characters)" in shown
        assert '"after": "seen"' in shown

    def test_a_long_list_is_cut_and_its_size_told(self) -> None:
        """Items stop once the limit is reached, and the line stays bounded."""
        shown = str(DebugValue(list(range(1_000_000))))

        assert len(shown) < DebugValue.LIMIT + 100
        assert "(1000000 items)" in shown

    @pytest.mark.parametrize("value", [Hostile(), {"a": Hostile()}, [Hostile()], {Hostile(): 1}])
    def test_value_that_cannot_be_printed(self, value: Any) -> None:
        """A repr that raises gives a placeholder, without the text of its error."""
        shown = str(DebugValue(value))

        assert "cannot be shown" in shown
        assert "SECRET" not in shown

    def test_cycle(self) -> None:
        """A value that holds itself is shown, bounded."""
        loop: dict[str, Any] = {"name": "loop"}
        loop["self"] = loop
        shown = str(DebugValue(loop))

        assert '"name": "loop"' in shown
        assert len(shown) < DebugValue.LIMIT + 200

    def test_nothing_read_until_printed(self) -> None:
        """A line below the level never reads its value; a handler that prints the arguments gets the same text."""
        with WrittenLog(logging.INFO) as log:
            logger.debug("value %s", DebugValue(Hostile()))

        assert not log.records
        assert repr(DebugValue("api_key=SECRET")) == str(DebugValue("api_key=SECRET"))


class TestMasked:
    """No secret, whatever the shape it comes in."""

    @pytest.mark.parametrize(
        "value",
        [
            {"api_key": "SECRET"},
            {"providerApiKey": "SECRET"},
            {"x-api-key": "SECRET"},
            {"api_key_2": "SECRET"},
            {"passwords": ["SECRET"]},
            {"credentials": {"user": "SECRET"}},
            {"client_secret_value": "SECRET"},
            {"Set-Cookie": "SECRET"},
            {"accessKeyId": "SECRET"},
            [("authorization", "Bearer SECRET")],
            {"headers": [("x-api-key", b"SECRET")]},
            {"name": "api_key", "value": "SECRET"},
            {"key": "DB_PASSWORD", "value": "SECRET"},
            "call failed for api_key=SECRET",
            '{"token": "SECRET"}',
            json.dumps({"arguments": json.dumps({"token": "SECRET"})}),
            json.dumps(json.dumps(json.dumps({"password": "a SECRET b"}))),
            "https://host/path?sig=SECRET",
            "https://user:SECRET@host/path",
            "Authorization: Bearer SECRET-1234567890",
            "Incorrect API key provided: SECRET-1. Find it in your account",
            "key sk-SECRETabcdef0123456789 refused",
            "token ghp_SECRETabcdefghij0123456789abcdef",
            "id AKIASECRET0123456789",
            "jwt eyJSECRETabcdef.eyJhYmMiOjF9.c2lnbmF0dXJl",
            "x" * 990 + " api_key=" + "SECRET" * 400,
        ],
    )
    def test_shape(self, value: Any) -> None:
        """Keys, pairs, texts, nested JSON, URLs, known token forms, and a secret where the text is cut."""
        shown = str(DebugValue(value))

        assert "SECRET" not in shown
        assert "redacted" in shown

    @pytest.mark.parametrize("before", [900, 985, 1995, 3970, 7990, 8100, 8120, 8127])
    def test_secret_where_the_text_is_cut(self, before: int) -> None:
        """A secret across the cut, or across the end of what is read, leaves no piece of itself."""
        text = "x " * (before // 2) + "api_key=" + "SECRET" * 4000

        assert "SEC" not in str(DebugValue(text))
        assert "SEC" not in str(DebugValue({"text": text}))

    def test_fields_of_a_setup(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A field is masked for its name, its type or the way its form shows it."""
        monkeypatch.setattr(DebugValue, "secret_fields", set())
        setup = Setup(
            prompt="Be kind",
            api_key="SECRET",
            vault=SecretStr("SECRET"),
            pin=424242,
            provider=Provider(door_code="SECRET"),
        )
        shown = str(DebugValue(setup))

        assert "SECRET" not in shown
        assert "424242" not in shown
        assert '"prompt": "Be kind"' in shown
        assert '"name": "acme"' in shown

    def test_marked_field_in_a_raw_content(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Once a model is registered, its marked fields are masked in the content a service answers too."""
        monkeypatch.setattr(DebugValue, "secret_fields", set())
        struct = struct_pb2.Struct()
        struct.update({"provider": {"door_code": "SECRET", "name": "acme"}, "pin": 424242})
        DebugValue.register(Setup)

        shown = str(DebugValue(struct))

        assert "SECRET" not in shown
        assert "424242" not in shown
        assert "acme" in shown

    @pytest.mark.parametrize(
        "value", [{"tokens": 12, "max_tokens": 5}, {"token": None}, {"auth": True}, {"author": "Ann"}]
    )
    def test_not_a_secret(self, value: dict[str, Any]) -> None:
        """A count, a flag or a name that only looks alike stays."""
        assert "redacted" not in str(DebugValue(value))


class TestFailure:
    """The debug line of a failure."""

    @staticmethod
    def _told(error: BaseException, level: int = logging.DEBUG) -> WrittenLog:
        """Log a failure the way every layer does.

        Returns:
            What was written.
        """
        with WrittenLog(level) as log:
            logger.error("It failed", exc_info=ToolError.redact_exception(error))
        return log

    @pytest.mark.parametrize("copy", [ToolError.redact_exception, ToolError.bare_exception])
    def test_whole_text_and_causes(self, copy: Any) -> None:
        """At debug the text of a ToolError and of its cause follow, secrets masked, from the caller's line."""
        error = ToolError("The library is closed on Mondays")
        error.__cause__ = ValueError("api_key=SECRET refused for the heron query")
        with WrittenLog() as log:
            logger.error("It failed", exc_info=copy(error))

        assert "The library is closed on Mondays" in log.debug
        assert "refused for the heron query" in log.debug
        assert "SECRET" not in log.text
        assert "Mondays" not in log.visible
        assert {record.funcName for record in log.records} == {"test_whole_text_and_causes"}

    def test_nothing_more_at_info(self) -> None:
        """At info only the error line is there, without the text."""
        log = self._told(ToolError("The library is closed on Mondays"), logging.INFO)

        assert [record.levelno for record in log.records] == [logging.ERROR]
        assert "Mondays" not in log.text

    def test_refused_values(self) -> None:
        """A validation error gives the values it refused, a secret field aside."""
        DebugValue.register(Setup)
        content = {"prompt": 12345, "api_key": ["SECRET"], "vault": {"a": "SECRET"}}
        with pytest.raises(ValidationError) as raised:
            Setup.model_validate(content)
        log = self._told(raised.value)

        assert "12345" in log.debug
        assert "12345" not in log.visible
        assert "prompt" in log.debug
        assert "SECRET" not in log.text

    def test_group(self) -> None:
        """Every member of a group gives its text."""
        log = self._told(ExceptionGroup("two", [ToolError("first words"), KeyError("second words")]))

        assert "first words" in log.debug
        assert "second words" in log.debug

    def test_error_that_cannot_be_printed(self) -> None:
        """An error whose own text raises is still told, by its type."""
        assert "UnreadableError" in self._told(UnreadableError()).debug

    def test_very_long_text(self) -> None:
        """A failure that quotes a whole page is cut."""
        assert len(self._told(ValueError("x" * 1_000_000)).debug) < DebugValue.LIMIT * 2
