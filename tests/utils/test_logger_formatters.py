"""Tests for the JSON and text log formatters."""

import io
import json
import logging
import re
import sys

import pytest

from digitalkin.logger import ColorJSONFormatter, JSONFormatter, PlainJSONFormatter, TextFormatter

pytestmark = [pytest.mark.comp_utils, pytest.mark.unit]


class TestFormatters:
    """Output of the log formatters."""

    @staticmethod
    def _record(msg: str, *args: object, exc_info: object = None, **extra: object) -> logging.LogRecord:
        record = logging.LogRecord(
            "digitalkin", logging.INFO, "/pkg/gateway_servicer.py", 338, msg, args, exc_info, "accept"
        )
        # 12:04:31.482 UTC
        record.created = 1_766_491_471.482
        record.msecs = 482.0
        record.__dict__.update(extra)
        return record

    @staticmethod
    def _error() -> object:
        try:
            raise ValueError("bad\n\x1b[31mvalue\x1b[0m")
        except ValueError:
            return sys.exc_info()

    @pytest.mark.parametrize(
        ("ids", "expected"),
        [
            ({"job_id": "t1"}, "t1"),
            ({"job_id": "t1", "task_id": "t1"}, "t1"),
            ({"job_id": "j1", "task_id": "t1"}, "t1"),
        ],
    )
    def test_job_id_is_printed_as_task_id(self, ids: dict[str, str], expected: str) -> None:
        record = self._record("Run started", mission_id="m1", **ids)

        extra = json.loads(JSONFormatter().format(record))["extra"]
        text = TextFormatter().format(record)

        assert extra == {"mission_id": "m1", "task_id": expected}
        assert f"task_id={expected}" in text
        assert "job_id" not in text

    @pytest.mark.parametrize(
        "formatter",
        [JSONFormatter(), ColorJSONFormatter(), ColorJSONFormatter(is_production=True), PlainJSONFormatter()],
    )
    def test_json_is_one_line_without_ansi(self, formatter: logging.Formatter) -> None:
        record = self._record(
            "first\nsecond\u2028third \x1b[31mred\x1b[0m",
            exc_info=self._error(),
            source="sdk",
            task_id="\x1b[1mt1\x1b[0m",
            payload={"k\x1b[2m": object()},
        )

        out = formatter.format(record)
        data = json.loads(out)

        assert len(out.splitlines()) == 1
        assert "\x1b" not in out
        assert "\\u001b" not in out
        assert list(data) == [
            "timestamp",
            "level",
            "source",
            "logger",
            "message",
            "module",
            "location",
            "extra",
            "exception",
        ]
        assert data["level"] == "info"
        assert data["source"] == "sdk"
        assert data["logger"] == "digitalkin"
        assert data["message"] == "first\nsecond\u2028third red"
        assert data["module"] == "gateway_servicer"
        assert data["location"] == "/pkg/gateway_servicer.py:338:accept"
        assert data["extra"]["task_id"] == "t1"
        assert data["extra"]["payload"]["k"].startswith("<object object")
        assert data["exception"].endswith("ValueError: bad\nvalue")

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("cut \x1b[", "cut ["),
            ("a \x1b[31", "a [31"),
            ('a \x1b["quoted"', 'a ["quoted"'),
            ("a \x1b[\nnext", "a [\nnext"),
            ("a \x1b[ hello world", "a [ hello world"),
        ],
    )
    def test_json_incomplete_escape_loses_only_the_escape(self, raw: str, expected: str) -> None:
        try:
            raise ValueError(raw)
        except ValueError:
            record = self._record(raw, exc_info=sys.exc_info(), value=raw)

        out = JSONFormatter().format(record)
        data = json.loads(out)

        assert len(out.splitlines()) == 1
        assert data["message"] == expected
        assert data["extra"] == {"value": expected}
        assert data["exception"].endswith(f"ValueError: {expected}")

    @pytest.mark.parametrize("kind", ["circular", "tuple_key", "nan"])
    def test_json_keeps_the_record_when_extra_cannot_be_encoded(self, kind: str) -> None:
        circular: dict[str, object] = {}
        circular["self"] = circular
        value = {"circular": circular, "tuple_key": {(1, 2): 3}, "nan": float("nan")}[kind]

        out = JSONFormatter().format(self._record("kept", value=value, colored="\x1b[31mred\x1b[0m"))
        data = json.loads(out, parse_constant=pytest.fail)

        assert len(out.splitlines()) == 1
        assert "u001b" not in out
        assert "x1b" not in out
        assert data["message"] == "kept"
        assert data["extra"].startswith("{'value': ")
        assert "'colored': 'red'" in data["extra"]

    @pytest.mark.parametrize(
        ("level", "shown"),
        [(logging.DEBUG, "DEBUG"), (logging.WARNING, "WARN "), (logging.ERROR, "ERROR"), (logging.CRITICAL, "CRIT ")],
    )
    def test_text_level_column_stays_aligned(self, level: int, shown: str) -> None:
        record = self._record("Task accepted", source="sdk")
        record.levelno, record.levelname = level, logging.getLevelName(level)

        out = re.sub(r"\x1b\[[0-9;]*m", "", TextFormatter().format(record))

        assert out == f"12:04:31.482 {shown} sdk    gateway_servicer:338  Task accepted"

    def test_json_defaults_to_lib_without_optional_keys(self) -> None:
        data = json.loads(JSONFormatter().format(self._record("100% done", taskName="Task-1")))

        assert data["source"] == "lib"
        assert data["message"] == "100% done"
        assert "extra" not in data
        assert "exception" not in data
        assert "taskName" not in data

    def test_json_keeps_a_literal_escape_sequence(self) -> None:
        data = json.loads(JSONFormatter().format(self._record(r"typed \u001b[31m as text")))

        assert data["message"] == r"typed \u001b[31m as text"

    @pytest.mark.parametrize("formatter", [JSONFormatter(), TextFormatter()])
    def test_bad_argument_count_still_yields_a_line(self, formatter: logging.Formatter) -> None:
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        handler.setFormatter(formatter)
        logger = logging.getLogger("test_logger_formatters")
        logger.propagate = False
        logger.addHandler(handler)
        try:
            logger.warning("%d items", "x")
            logger.warning("%s and %s", "one")
        finally:
            logger.removeHandler(handler)

        lines = stream.getvalue().splitlines()
        assert len(lines) == 2
        assert "%d items ('x',)" in lines[0]
        assert "%s and %s ('one',)" in lines[1]

    def test_text_line(self) -> None:
        record = self._record("Task accepted", source="sdk", task_id="t1", mission_id="m1", taskName="Task-1")

        out = TextFormatter().format(record)

        assert "\x1b[" in out
        assert re.sub(r"\x1b\[[0-9;]*m", "", out) == (
            "12:04:31.482 INFO  sdk    gateway_servicer:338  Task accepted  task_id=t1 mission_id=m1"
        )

    def test_text_puts_the_traceback_on_the_next_lines(self) -> None:
        out = TextFormatter().format(self._record("Failed", exc_info=self._error()))
        first, second = out.splitlines()[:2]

        assert first.endswith("gateway_servicer:338  Failed")
        assert " lib " in first
        assert second == "Traceback (most recent call last):"
