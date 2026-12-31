"""The redaction of the log: which names, marks and texts it masks, what it leaves alone, and that its work is bounded."""

from __future__ import annotations

import json
import logging
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Annotated, Any

import pytest
from pydantic import AliasChoices, AliasPath, BaseModel, Field, Secret, SecretStr, TypeAdapter, ValidationError, create_model, field_validator

from digitalkin.debug_value import DebugValue
from digitalkin.logger import JSONFormatter, TextFormatter, logger
from digitalkin.modules.tool_error import ToolError
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_utils, pytest.mark.security]

FORM = {"ui:widget": "password"}


class Marked(BaseModel):
    """Every way a model marks a secret, under names that say nothing."""

    vaults: list[SecretStr] = []
    door: Secret[str] = Secret("")
    lockers: list[Annotated[str, Field(json_schema_extra=FORM)]] = []
    gates: dict[str, Annotated[str, Field(json_schema_extra=FORM)] | None] = {}
    hatch: SecretStr = Field(default=SecretStr(""), validation_alias="trapdoor")
    fence: SecretStr = Field(default=SecretStr(""), validation_alias=AliasChoices("hedge", AliasPath("garden", "wall")))
    label: str = ""


class Unhashable(BaseModel):
    """Annotations that have no hash."""

    note: Annotated[str, {"a": 1}] | None = None
    hook: Callable[[int], str] | None = None
    door: SecretStr = SecretStr("")


class Vendor(BaseModel):
    """A secret model with ordinary names."""

    url: str = ""
    name: str = ""
    model: str = ""
    text: str = ""
    passe: str = ""


@dataclass(slots=True)
class Slotted:
    """A dataclass without a ``__dict__``."""

    label: str
    api_key: str = field(default="PLAINTEXT")


@pytest.fixture(autouse=True)
def _own_marks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave the marks of the other tests out."""
    monkeypatch.setattr(DebugValue, "secret_fields", set())
    monkeypatch.setattr(DebugValue, "secret_models", set(), raising=False)


class TestNames:
    """What the name of a field says."""

    @pytest.mark.parametrize(
        "name",
        [
            *(
                "api_key_openai",
                "OPENAI_API_KEY_PROD",
                "token_github",
                "password_confirmation",
                "ssh_key",
                "AccountKey",
            ),
            *(
                "passcode",
                "otp",
                "client_secret",
                "sessionToken",
                "set-cookie",
                "proxy-authorization",
                "apikey2",
                "db_pass",
            ),
            *("AWS_ACCESS_KEY_ID", "private_key_pem", "x-goog-api-key", "encryptionKey"),
        ],
    )
    def test_a_credential_word_anywhere(self, name: str) -> None:
        shapes = ({name: "PLAINTEXT"}, json.dumps({name: "PLAINTEXT"}), f"{name}=PLAINTEXT", str({name: "PLAINTEXT"}))
        for shape in shapes:
            assert "PLAINTEXT" not in str(DebugValue(shape)), shape

    @pytest.mark.parametrize(
        "name",
        [
            *(
                "input_tokens",
                "max_tokens",
                "token_count",
                "tokens_per_minute",
                "token_type",
                "token_limit",
                "secret_name",
            ),
            *("author", "authors", "compass", "secretary", "monkey", "primary_key", "keyboard", "tokenizer"),
        ],
    )
    def test_a_count_or_a_description_stays(self, name: str) -> None:
        for shape in ({name: 4213}, json.dumps({name: 4213}), f"{name}=4213"):
            assert "4213" in str(DebugValue(shape)), shape

    def test_the_counts_of_a_usage_and_the_mark_of_a_page_stay(self) -> None:
        said = {"tokens": {"input": 12, "output": 3}, "next_page_token": "abc", "pageToken": "def"}

        assert str(DebugValue(said)) == json.dumps(said)
        assert "PLAINTEXT" not in str(DebugValue({"tokens": {"input": "PLAINTEXT"}, "auth": {}}))

    def test_a_numeric_password(self) -> None:
        assert "424242" not in str(DebugValue({"password": 424242}))
        assert "424242" not in str(DebugValue('{"password": 424242}'))

    @pytest.mark.parametrize("key", ["name", "key"])
    def test_the_name_or_the_key_of_a_pair(self, key: str) -> None:
        other = {"name": "key", "key": "name"}[key]

        assert "PLAINTEXT" not in str(DebugValue({key: "password", other: "Mot de passe", "value": "PLAINTEXT"}))

    def test_a_pair_in_a_list_but_not_a_list_of_names(self) -> None:
        assert "PLAINTEXT" not in str(DebugValue([["authorization", "Basic PLAINTEXT"], ("password", "PLAINTEXT")]))
        assert str(DebugValue({"required": ["password", "email"]})) == '{"required": ["password", "email"]}'

    def test_a_dataclass_with_slots(self) -> None:
        assert str(DebugValue(Slotted("Library"))) == '{"label": "Library", "api_key": <redacted>}'


class TestMarks:
    """What a model marks."""

    RAW = (
        {"vaults": ["PLAINTEXT"], "label": "Library"},
        {"door": "PLAINTEXT", "label": "Library"},
        {"lockers": ["PLAINTEXT"], "label": "Library"},
        {"gates": {"a": "PLAINTEXT"}, "label": "Library"},
        {"trapdoor": "PLAINTEXT", "label": "Library"},
        {"hedge": "PLAINTEXT", "label": "Library"},
        {"garden": {"wall": "PLAINTEXT"}, "label": "Library"},
    )

    @pytest.mark.parametrize("raw", RAW, ids=lambda raw: next(iter(raw)))
    @pytest.mark.parametrize(
        "shape",
        [
            dict,
            json.dumps,
            lambda raw: " \n" + json.dumps(raw),
            lambda raw: json.dumps(raw)[:-1],
            lambda raw: json.dumps({**raw, "more": "x" * 20_000}),
            lambda raw: ValueError(f"bad setup {raw}"),
            lambda raw: json.dumps(json.dumps(raw)) + ",",
        ],
        ids=["dict", "json", "after-a-space", "cut", "long", "quoted-by-an-error", "escaped"],
    )
    def test_a_raw_content(self, raw: dict[str, Any], shape: Callable[[Any], Any]) -> None:
        DebugValue.register(Marked)
        shown = str(DebugValue(shape(raw)))

        assert "PLAINTEXT" not in shown
        assert "Library" in shown

    def test_annotations_without_a_hash(self) -> None:
        with WrittenLog() as log:
            DebugValue.register(Unhashable)

        assert not log.text
        assert "door" in DebugValue.secret_fields
        assert "PLAINTEXT" not in str(DebugValue(Unhashable(door=SecretStr("PLAINTEXT"))))

    def test_marks_that_cannot_be_read_stop_nothing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def broken(_declared: Any) -> Any:
            raise RuntimeError

        monkeypatch.setattr(DebugValue, "_declared", broken)
        with WrittenLog() as log:
            DebugValue.register(create_model("Odd", door=(str, "")))

        assert "could not be read (RuntimeError)" in log.failures

    @pytest.mark.parametrize("model", [None, "Setup", 3, dict])
    def test_what_is_no_model_is_ignored(self, model: Any) -> None:
        DebugValue.register(model, whole=True)

        assert DebugValue.secret_fields == set()

    def test_a_secret_model_does_not_blank_the_inputs(self) -> None:
        """An instance is masked whole; in a raw content only the names that are its own."""
        DebugValue.register(Vendor, whole=True)
        sent = {"text": "Where do herons nest?", "model": "gpt-5", "name": "Ada", "url": "https://x.org"}

        assert str(DebugValue(sent)) == json.dumps(sent)
        assert str(DebugValue({"held": Vendor(url="PLAINTEXT", text="PLAINTEXT")})) == '{"held": <redacted>}'
        assert "PLAINTEXT" not in str(DebugValue({"passe": "PLAINTEXT"}))

    def test_models_built_at_run_time_do_not_grow_the_names_without_end(self) -> None:
        for rank in range(1_100):
            str(DebugValue(create_model("Built", **{f"door{rank}": (SecretStr, SecretStr("x"))})()))

        assert len(DebugValue.secret_fields) == 1_000


class TestTexts:
    """What a text says by itself, on the lines of every level."""

    @pytest.mark.parametrize(
        "text",
        [
            "-----BEGIN " + "RSA PRIVATE KEY-----\nPLAINTEXTab12\n-----END " + "RSA PRIVATE KEY-----",
            "-----BEGIN " + "PRIVATE KEY-----\nPLAINTEXTab12",
            "sent Basic UExBSU5URVhUOnBhc3M=",
            "sent Basic UExBSU5UOmFi",
            "key sk-ant-api03-PLAINTEXT1234 refused",
            "Incorrect API key provided: sk-proj-PLAINTEXT1234. You can find it at",
            "ASIAPLAINTEXT1234567",
            "AccountName=x;AccountKey=PLAINTEXT==",
            "refused {'password': 'PLAINTEXT', 'n': 1}",
            "refused SecretBox(password='PLAINTEXT it\\'s', n=1)",
        ],
    )
    def test_masked_at_every_level(self, text: str) -> None:
        with WrittenLog(logging.INFO) as log:
            logger.error(
                "It failed: %s", DebugValue.visible(text), exc_info=ToolError.redact_exception(ValueError(text))
            )

        assert "PLAINTEXT" not in log.text
        assert "UExBSU5U" not in log.text
        assert log.text.count("<redacted>") >= 2
        assert "PLAINTEXT" not in str(DebugValue(text))

    @pytest.mark.parametrize(
        "text",
        [
            "Basic information about herons",
            "the token expired yesterday, auth: ok",
            "tokens: 12, max_tokens=5",
            "the sk-learn-contrib package",
            "Basic JavaScript course, then Basic PostgreSQL support",
        ],
    )
    def test_ordinary_words_stay(self, text: str) -> None:
        assert DebugValue.visible(text) == text

    def test_what_an_agent_or_a_client_receives_is_not_widened(self) -> None:
        """``ToolError.redact`` shapes answers: only the log masks more."""
        text = "Incorrect key sk-ant-api03-PLAINTEXT1234, AccountKey=PLAINTEXT"

        assert ToolError.redact(text) == text
        assert "PLAINTEXT" not in DebugValue.visible(text)

    def test_an_error_that_cannot_be_read_gives_its_type(self) -> None:
        class SilentError(Exception):
            def __str__(self) -> str:
                raise RuntimeError

        assert DebugValue.visible(SilentError()) == "SilentError"

    @pytest.mark.parametrize(
        "piece",
        [
            "sk-",
            "a.",
            "a-",
            "\\",
            '\\"',
            "http://",
            "eyJa.",
            "token[",
            'token:"',
            "password=",
            "{'a':",
            "Basic ",
            "-----BEGIN ",
        ],
    )
    def test_a_hostile_text_does_not_hold_the_loop(self, piece: str) -> None:
        """The work is bounded by the cut, and close to linear before it: it was up to 660 ms."""
        text = piece * (1_000_000 // len(piece))
        spent = []
        for _ in range(3):
            started = time.perf_counter()
            DebugValue.visible(text)
            spent.append(time.perf_counter() - started)

        assert min(spent) < 0.1
        assert len(DebugValue.visible(text)) < DebugValue.LIMIT + 100


class Credentials(BaseModel):
    """A part of a setup that holds a credential."""

    api_key: str = Field(min_length=4)
    region: str

    @field_validator("api_key")
    @classmethod
    def _known(cls, value: str) -> str:
        """Refuse a key, quoting it.

        Raises:
            ValueError: Always.
        """
        msg = f"unknown key {value}"
        raise ValueError(msg)


class Refused(BaseModel):
    """A setup."""

    credentials: Credentials
    password: str
    label: str = ""


class TestRefusals:
    """What a line says of the fields a validation refused."""

    @staticmethod
    def _said(content: dict[str, Any]) -> str:
        with pytest.raises(ValidationError) as refused:
            Refused.model_validate(content)
        return DebugValue.refusals(refused.value)

    def test_a_field_named_like_a_credential_is_still_named(self) -> None:
        said = self._said({"credentials": {"region": 1}, "label": 2})

        assert said == (
            "credentials.api_key: Field required [missing]; "
            "credentials.region: [string_type]; "
            "password: Field required [missing]; "
            "label: Input should be a valid string [string_type]"
        )

    def test_the_message_of_a_validator_that_quotes_the_credential_is_left_out(self) -> None:
        said = self._said({"credentials": {"api_key": "PLAINTEXT", "region": "eu"}, "password": "x"})

        assert said == "credentials.api_key: [value_error]"

    def test_a_long_list_is_cut_and_counted(self) -> None:
        with pytest.raises(ValidationError) as refused:
            TypeAdapter(list[int]).validate_python(["x"] * 5_000)
        said = DebugValue.refusals(refused.value)

        assert len(said) < DebugValue.LIMIT + 200
        assert said.endswith("… (5000 errors)")


class TestTracebacks:
    """No traceback the SDK prints holds a credential, whoever logged it and however."""

    KEY = "sk-ant-api03-PLAINTEXT1234"

    @staticmethod
    def _printed(error: BaseException) -> list[str]:
        """Print an exception as the console, in both formats, and the log file do.

        Returns:
            Each text.
        """
        record = logging.LogRecord(
            "a.library", logging.ERROR, "x.py", 1, "It failed", (), (type(error), error, error.__traceback__)
        )
        printed = [json.loads(JSONFormatter().format(record))["exception"], TextFormatter().format(record)]
        assert record.exc_text is None
        return printed

    def _raised(self) -> Exception:
        """Raise an exception with a cause, a note and a member, each quoting the key.

        Returns:
            The exception.
        """
        text = f"refused: {self.KEY}"
        try:
            try:
                raise ConnectionError(text)
            except ConnectionError as cause:
                cause.add_note(f"api_key={self.KEY}")
                raise ExceptionGroup(text, [ValueError(text)]) from cause
        except ExceptionGroup as error:
            return error

    def test_a_raw_exception(self) -> None:
        for printed in self._printed(self._raised()):
            assert "PLAINTEXT" not in printed
            assert printed.count("<redacted>") >= 4
            assert "The above exception was the direct cause of the following exception:" in printed
            assert "ValueError: refused: " in printed
            assert printed.count("in _raised") == 2

    def test_a_traceback_without_a_credential_is_unchanged(self) -> None:
        try:
            json.loads("{")
        except ValueError as error:
            wanted = "".join(traceback.format_exception(error)).rstrip("\n")
            assert self._printed(error)[0] == wanted

    def test_the_code_quoted_hides_neither_the_frames_nor_the_error(self) -> None:
        """An opened bracket after a secret name would mask all that follows."""
        frames = """Traceback (most recent call last):
  File "/a.py", line 1, in run
    credentials = {
  File "/b.py", line 2, in call
    password = \'\'\'
    ^^^^^^^^
ValueError: no such region"""

        shown = DebugValue.visible_traceback(frames)

        assert 'File "/b.py", line 2, in call' in shown
        assert shown.endswith("ValueError: no such region")

    def test_a_huge_message_is_cut_not_the_frames_after_it(self) -> None:
        try:
            try:
                raise ValueError("x" * 1_000_000)
            except ValueError as cause:
                msg = "the last one"
                raise RuntimeError(msg) from cause
        except RuntimeError as error:
            printed = self._printed(error)[0]

        assert len(printed) < 2 * DebugValue.LIMIT
        assert "The above exception was the direct cause" in printed
        assert printed.endswith("RuntimeError: the last one")

    def test_the_text_of_a_masked_copy_is_not_masked_again(self, monkeypatch: pytest.MonkeyPatch) -> None:
        copies = [ToolError.redact_exception(self._raised()), ToolError.bare_exception(self._raised())]
        redacted: list[str] = []
        monkeypatch.setattr(DebugValue, "redact", lambda text: redacted.append(text) or text)

        for copy in copies:
            assert "PLAINTEXT" not in copy.args[0]
            assert copy.args[0] in self._printed(copy)[0]
        assert redacted
        assert all(text.lstrip(" |").startswith('File "') for text in redacted)

    @pytest.mark.parametrize("broken", [False, True])
    @pytest.mark.parametrize("copied", [None, ToolError.redact_exception, ToolError.bare_exception])
    def test_a_credential_in_a_line_of_code(
        self, monkeypatch: pytest.MonkeyPatch, copied: Callable[[BaseException], Exception] | None, broken: bool
    ) -> None:
        def fails(_text: str) -> str:
            raise ImportError

        try:
            raise ValueError("refused: sk-ant-api03-PLAINTEXT1234")
        except ValueError as error:
            raised: BaseException = copied(error) if copied else error
        if broken:
            monkeypatch.setattr(DebugValue, "redact", fails)

        for printed in self._printed(raised):
            assert "PLAINTEXT" not in printed
            assert "in test_a_credential_in_a_line_of_code" in printed
            assert "ValueError" in printed

    @pytest.mark.parametrize(
        "head",
        ["", "The above exception was\n" * 10_000, "RemoteTraceback:\nTraceback (most recent call last):\n"], ids=["bare", "separators", "quoted-traceback"]
    )
    def test_a_huge_message_of_frames_is_cut(self, head: str) -> None:
        try:
            raise ValueError(head + '  File "a.py", line 1, in x\n    y()\n' * 25_000)
        except ValueError as error:
            started = time.perf_counter()
            printed = self._printed(error)[0]

        assert len(printed) < 2 * DebugValue.LIMIT
        assert "in test_a_huge_message_of_frames_is_cut" in printed
        assert time.perf_counter() - started < 0.5

    def test_a_deep_traceback_stays_whole(self) -> None:
        """Two functions calling each other, then one calling itself, which Python shortens, in a group."""

        def odd(left: int) -> None:
            even(left - 1)

        def even(left: int) -> None:
            if left > 0:
                odd(left - 1)
            alone(20)

        def alone(left: int) -> None:
            if not left:
                raise ValueError("the end")
            alone(left - 1)

        try:
            even(300)
        except ValueError as error:
            deep = error
        try:
            raise ExceptionGroup("several", [deep, ValueError("other")]) from deep
        except ExceptionGroup as error:
            wanted = "".join(traceback.format_exception(error)).rstrip("\n")
            assert len(wanted) > 10 * DebugValue.LIMIT
            assert "[Previous line repeated " in wanted
            assert self._printed(error)[0] == wanted

    def test_a_line_without_a_traceback_costs_nothing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(DebugValue, "visible_traceback", lambda _text: pytest.fail("nothing to mask"))
        record = logging.LogRecord("a", logging.ERROR, "x.py", 1, "It failed", (), None)

        assert JSONFormatter().format(record)
        assert TextFormatter().format(record)

    def test_a_redaction_that_fails_keeps_the_frames_and_the_type(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def broken(_text: str) -> str:
            raise ImportError

        monkeypatch.setattr(DebugValue, "redact", broken)
        for printed in self._printed(self._raised()):
            assert "PLAINTEXT" not in printed
            assert "in _raised" in printed
            assert printed.endswith("ExceptionGroup")

    def test_no_exception_at_hand(self) -> None:
        """``exc_info=True`` out of an ``except``."""
        record = logging.LogRecord("a", logging.ERROR, "x.py", 1, "It failed", (), (None, None, None))

        assert TextFormatter().format(record).endswith("NoneType: None")
