"""``RunErrorCode``, the closed set of ``RUN_ERROR`` / ``SUBAGENT_ERROR`` codes, and the events that carry it.

Contract: ``models/events/run_error_code.py`` ("UPPER_SNAKE_CASE, at most 63 characters (AIP-193 ``reason``), and
equal to their name. The set is append-only: a value is never renamed or reused"); ``docs/gateway_protocol.md``
"RUN_ERROR codes" (one row per code with its ``retryable`` hint: ``true``, ``false`` or omitted); changelog 1.0.7
("``RunErrorEvent.error_type`` and ``SubagentErrorEvent.code`` are typed ``RunErrorCode`` and default to ``UNKNOWN``
instead of ``None``. A trigger that builds them with a free string fails validation", and the table of the
free-form values that are gone).
"""

from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import Any

import pytest
from google.protobuf import json_format, struct_pb2
from pydantic import ValidationError

from digitalkin.models.events import RunErrorCode, RunErrorEvent, SubagentErrorEvent

pytestmark = [pytest.mark.comp_models, pytest.mark.contract]


class Docs:
    """The documented code table, read from ``docs/gateway_protocol.md``."""

    @staticmethod
    def code_rows() -> list[tuple[str, str]]:
        """``(code, retryable cell)`` of every row of the "RUN_ERROR codes" table, in document order.

        Returns:
            The rows.
        """
        doc = (Path(__file__).resolve().parents[1] / "docs" / "gateway_protocol.md").read_text(encoding="utf-8")
        section = doc.split("## RUN_ERROR codes", 1)[1].split("\n---", 1)[0]
        return re.findall(r"^\| `([A-Z_]+)` \|[^\n]*?\| (`true`|`false`|—) \|[^|\n]*\|$", section, re.MULTILINE)


@pytest.mark.contract
class TestCodeValues:
    """Every value is a stable, AIP-193 shaped string equal to its name; no published value disappears."""

    # The 1.0.7 set: a later release may add codes, never rename or remove one of these.
    PUBLISHED = frozenset({
        "MODEL_CONTENT_FILTERED",
        "MODEL_CONTEXT_LENGTH_EXCEEDED",
        "MODEL_BUDGET_EXCEEDED",
        "MODEL_REQUEST_INVALID",
        "MODEL_AUTHENTICATION_FAILED",
        "MODEL_PERMISSION_DENIED",
        "MODEL_NOT_FOUND",
        "MODEL_RATE_LIMITED",
        "MODEL_OVERLOADED",
        "MODEL_TIMEOUT",
        "MODEL_STREAM_INTERRUPTED",
        "MODEL_UNAVAILABLE",
        "INPUT_INVALID",
        "INPUT_REJECTED",
        "OUTPUT_REJECTED",
        "TOOL_RESULTS_PARTIAL",
        "AUTO_CONTINUE_LIMIT",
        "RUN_CANCELLED",
        "PERMISSION_DENIED",
        "MODULE_FAILED",
        "MODULE_INIT_FAILED",
        "UNKNOWN",
        "RUN_INTERRUPTED",
    })

    def test_every_value_is_its_name_in_upper_snake_case_of_at_most_63_characters(self) -> None:
        malformed = [
            code.name
            for code in RunErrorCode
            if code.value != code.name
            or len(code.value) > 63
            or not re.fullmatch(r"[A-Z][A-Z0-9_]*[A-Z0-9]", code.value)
        ]

        assert malformed == []

    def test_published_codes_are_all_still_there_with_their_value(self) -> None:
        assert {name: RunErrorCode(name).name for name in self.PUBLISHED} == {name: name for name in self.PUBLISHED}
        # Two names sharing a value would make one an alias: the value is "never reused".
        assert len({code.value for code in RunErrorCode}) == len(RunErrorCode.__members__)


@pytest.mark.parity
class TestRetryableHint:
    """``retryable`` is what the document promises for each code, the one table consumers code against."""

    def test_document_lists_every_code_once_with_the_hint_the_sdk_sends(self) -> None:
        rows = Docs.code_rows()
        hint = {True: "`true`", False: "`false`", None: "—"}

        assert [code for code, _ in rows] == list(dict(rows)), "a code is listed twice"
        assert dict(rows) == {code.value: hint[code.retryable] for code in RunErrorCode}

    def test_hint_is_a_bool_or_none_never_a_truthy_stand_in(self) -> None:
        # ``metadata.retryable`` is serialised as is: ``"yes"`` or ``1`` would reach consumers as such.
        assert {type(code.retryable) for code in RunErrorCode} == {bool, type(None)}


@pytest.mark.validation
class TestEventCodeFields:
    """``RunErrorEvent.error_type`` and ``SubagentErrorEvent.code`` accept a code and nothing else."""

    @staticmethod
    def build(event: type, code: Any) -> Any:
        if event is RunErrorEvent:
            return RunErrorEvent(error_type=code)
        return SubagentErrorEvent(message="child failed", code=code)

    @staticmethod
    def code_of(event: RunErrorEvent | SubagentErrorEvent) -> Any:
        return event.error_type if isinstance(event, RunErrorEvent) else event.code

    @pytest.mark.parametrize("event", [RunErrorEvent, SubagentErrorEvent])
    @pytest.mark.parametrize(
        "free_string",
        [
            # The free-form values 1.0.7 removed (changelog "Before" column).
            "module_error",
            "permission_denied",
            "cancelled",
            "partial_tool_results",
            "auto_continue_limit",
            "INPUT_VALIDATION_ERROR",
            "input_check_error",
            "RateLimitError",
            # Near misses of a real code.
            "model_timeout",
            " MODEL_TIMEOUT",
            "RunErrorCode.MODEL_TIMEOUT",
            "",
        ],
    )
    def test_free_string_is_refused(self, event: type, free_string: str) -> None:
        with pytest.raises(ValidationError):
            self.build(event, free_string)

    @pytest.mark.parametrize("event", [RunErrorEvent, SubagentErrorEvent])
    def test_none_is_refused_now_that_the_default_is_unknown(self, event: type) -> None:
        with pytest.raises(ValidationError):
            self.build(event, None)

    @pytest.mark.parametrize("event", [RunErrorEvent, SubagentErrorEvent])
    def test_member_and_its_wire_string_both_give_the_plain_value(self, event: type) -> None:
        built = [self.code_of(self.build(event, value)) for value in (RunErrorCode.MODEL_TIMEOUT, "MODEL_TIMEOUT")]
        default = self.code_of(RunErrorEvent() if event is RunErrorEvent else SubagentErrorEvent(message="x"))

        # A plain ``str``: a member would log as ``RunErrorCode.MODEL_TIMEOUT`` through ``%s``.
        assert [(type(value), value) for value in [*built, default]] == [
            (str, "MODEL_TIMEOUT"),
            (str, "MODEL_TIMEOUT"),
            (str, "UNKNOWN"),
        ]
        record = logging.LogRecord("digitalkin", logging.ERROR, __file__, 0, "%s|%s", (built[0], default), None)
        assert record.getMessage() == "MODEL_TIMEOUT|UNKNOWN"


@pytest.mark.contract
class TestEventRoundTrip:
    """Every code survives the ``Struct`` a frame travels in and validates back to the same code."""

    @pytest.mark.parametrize("code", list(RunErrorCode), ids=lambda code: code.value)
    def test_code_round_trips_through_json_and_struct(self, code: RunErrorCode) -> None:
        events = [
            RunErrorEvent(error_type=code, content="provider said no", subagent_run_id="sub-2"),
            SubagentErrorEvent(message="child failed", code=code, subagent_run_id="sub-2"),
        ]

        read_back = []
        for event in events:
            wire = struct_pb2.Struct()
            wire.update(json.loads(json.dumps(event.model_dump(mode="json"))))
            read_back.append(type(event).model_validate(json_format.MessageToDict(wire)))

        assert read_back == events
        assert [read_back[0].error_type, read_back[1].code] == [code.value, code.value]
        assert RunErrorCode(read_back[0].error_type) is code
