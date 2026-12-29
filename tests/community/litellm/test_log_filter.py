"""What LiteLLM's own loggers print: its lines stay, without the text of an error or the arguments of a tool."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path  # ruff: ignore[typing-only-standard-library-import]
from typing import Any

import litellm
import pytest
from litellm.integrations.custom_logger import CustomLogger
from litellm.litellm_core_utils.prompt_templates import factory, tool_call_json_repair

import digitalkin.community.litellm
from digitalkin.community.litellm.log_filter import LiteLLMQuoteFilter
from digitalkin.logger import SourceFilter

pytestmark = [pytest.mark.comp_community, pytest.mark.security]

SECRET = "ORNITHORYNQUE-47"
ARGUMENTS = f'{{"query": "{SECRET}"'


class Failing(CustomLogger):
    """A module's callback that fails on every call."""

    async def async_log_success_event(self, *_: Any, **__: Any) -> None:
        """Fail.

        Raises:
            ValueError: Always.
        """
        try:
            raise LookupError(SECRET)
        except LookupError as error:
            msg = f"row {SECRET}"
            raise ValueError(msg) from error

    async def async_log_failure_event(self, *_: Any, **__: Any) -> None:
        """Fail.

        Raises:
            ValueError: Always.
        """
        msg = f"row {SECRET}"
        raise ValueError(msg)


class Provider(BaseHTTPRequestHandler):
    """A provider whose answer quotes the user."""

    def do_POST(self) -> None:
        """Answer a completion."""
        self.rfile.read(int(self.headers["Content-Length"]))
        message = {"role": "assistant", "content": SECRET}
        answer = json.dumps({
            "id": "c1",
            "object": "chat.completion",
            "created": 1,
            "model": "gpt-5-mini",
            "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)

    def log_message(self, *_: Any) -> None:
        """Print nothing."""


class Calls:
    """LiteLLM's own failures, played in a fresh interpreter: the log handlers are set up at import."""

    @staticmethod
    async def play() -> None:
        """Print ``=== <case>`` then let LiteLLM write its log."""
        print("=== arguments", flush=True)
        tool_call_json_repair.parse_tool_call_arguments(ARGUMENTS, "lookup", "history")
        tool_call_json_repair.split_concatenated_json_objects(ARGUMENTS)
        factory._parse_tool_call_arguments(f'{{"a": {SECRET}', "lookup", "history")
        print("=== request-debug", flush=True)
        server = HTTPServer(("127.0.0.1", 0), Provider)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        answered = await litellm.acompletion(
            model="openai/gpt-5-mini",
            messages=[{"role": "user", "content": SECRET}],
            api_key="sk-test",
            api_base=f"http://127.0.0.1:{server.server_port}",
            litellm_request_debug=True,
        )
        assert answered.choices[0].message.content == SECRET
        server.shutdown()
        # Its success is logged later, by the callbacks set at that time.
        await asyncio.sleep(1)
        litellm.callbacks = [Failing()]
        for title, answer in (("success", "hi"), ("failure", RuntimeError(SECRET))):
            print(f"=== {title}", flush=True)
            try:
                await litellm.acompletion(
                    model="openai/gpt-5-mini",
                    messages=[{"role": "user", "content": SECRET}],
                    api_key="sk-test",
                    mock_response=answer,
                    num_retries=0,
                )
            except Exception as error:
                print(f"raised {type(error).__name__}", flush=True)
            await asyncio.sleep(1)


class TestCalls:
    """The real handlers' output."""

    @staticmethod
    def _play(cwd: Path, setup: str = "", **variables: str) -> dict[str, list[dict[str, Any]]]:
        """Play the calls after ``setup``, the module's own lines.

        Returns:
            LiteLLM's records above info during each case.
        """
        env = {key: value for key, value in os.environ.items() if not key.startswith(("DIGITALKIN_LOG_", "LITELLM_"))}
        done = subprocess.run(
            [
                sys.executable,
                "-c",
                f"{setup}\nimport asyncio\nfrom tests.community.litellm.test_log_filter import Calls\nasyncio.run(Calls.play())",
            ],
            env=env | {"PYTHONPATH": os.getcwd(), "LITELLM_LOCAL_MODEL_COST_MAP": "True"} | variables,
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=120,
            check=True,
        )
        cases = {}
        for part in done.stdout.split("=== ")[1:]:
            title, *lines = part.splitlines()
            records = [json.loads(line) for line in lines if line.startswith("{")]
            cases[title] = [r for r in records if r["logger"] == "LiteLLM" and r["level"] in {"warning", "error"}]
        return cases

    @pytest.mark.parametrize(
        "setup",
        [
            "",
            "import logging\nfrom digitalkin.logger import setup_logger\n"
            "setup_logger('archetype_x', additional_loggers={'litellm': logging.DEBUG})",
        ],
        ids=["default", "debug-in-code"],
    )
    def test_the_lines_stay_without_the_content(self, setup: str, tmp_path: Path) -> None:
        told = self._play(tmp_path, setup)

        assert SECRET not in json.dumps(told)
        repaired, split, unread = [record["message"] for record in told["arguments"]]
        assert repaired.startswith("Repaired truncated tool call arguments for tool 'lookup' (history). Original (")
        assert repaired.endswith("characters")
        assert "JSONDecodeError" in split
        assert unread.startswith("Failed to parse tool call arguments: ValueError of ")
        for case in ("success", "failure"):
            (record,) = [r for r in told[case] if "LiteLLM.LoggingError" in r["message"]]
            assert "LiteLLM.LoggingError: [Non-Blocking] Exception occurred while" in record["message"]
            assert "ValueError" in record["message"]
            assert "Traceback" in record["exception"]
            assert "async_log_" in record["exception"], "the frames show the callback that failed"
        assert "Exception: LookupError" in told["success"][0]["exception"]
        request, answer = [record["message"] for record in told["request-debug"]]
        assert re.search(r"POST Request Sent from LiteLLM: \d+ characters", request)
        assert re.fullmatch(r"RAW RESPONSE: \d+ characters", answer)

    def test_the_debug_level_of_the_libraries_shows_all(self, tmp_path: Path) -> None:
        told = self._play(tmp_path, DIGITALKIN_LOG_LIBS_LEVEL="DEBUG")

        for case in ("arguments", "success", "failure", "request-debug"):
            assert SECRET in json.dumps(told[case])


class TestFilter:
    """One record at a time."""

    @staticmethod
    def _told(
        msg: object,
        *args: Any,
        error: BaseException | None = None,
        trace: bool = False,
        level: int = logging.WARNING,
        caller: str = "litellm.main",
    ) -> str:
        """Filter a record that ``caller`` logs while ``error`` is handled.

        Returns:
            The formatted record.
        """
        path = str(Path(litellm.__file__).with_name("probe.py"))
        code = "def write(keep, record):\n    fixed = (f'Hook failed: {keep}', 'Hook failed')\n    return keep(record)"
        scope: dict[str, Any] = {"__name__": caller}
        exec(compile(code, path, "exec"), scope)
        keep = LiteLLMQuoteFilter().filter
        try:
            if error is not None:
                raise error
            record = logging.LogRecord("LiteLLM", level, path, 1, msg, args, None)
            assert scope["write"](keep, record)
        except type(error or KeyError()):
            record = logging.LogRecord("LiteLLM", level, path, 1, msg, args, sys.exc_info() if trace else None)
            assert scope["write"](keep, record)
        return logging.Formatter("%(message)s").format(record)

    @pytest.mark.parametrize(
        ("template", "args", "told"),
        [
            ("Partial args: %s", (ARGUMENTS,), f"Partial args: {len(ARGUMENTS)} characters"),
            ("Failed to parse function arguments: %s", (ARGUMENTS,), f"arguments: {len(ARGUMENTS)} characters"),
            ("Fallback failed for model %s: %s", ("gpt-5", ValueError(SECRET)), "for model gpt-5: ValueError"),
            ("API error: status=%s, message=%s", (400, SECRET), f"status=400, message={len(SECRET)} characters"),
            ("search failed for query=%r: %s", (SECRET, "no store"), f"query='{len(SECRET)} characters': no store"),
            ("%d of %d dropped", (3, 7), "3 of 7 dropped"),
            ("Unmapped finish_reason '%s', 5%% of calls", ("eos",), "Unmapped finish_reason 'eos', 5% of calls"),
            ("Error: %s", (SECRET, SECRET), "Error"),
            ("\x1b[92m%s\x1b[0m\n", (f"\n\nHook failed:\n{SECRET}",), "\x1b[92mHook failed: 31 characters\x1b[0m"),
            ("Sent %s", (f"{SECRET}\n{SECRET}",), "Sent 33 characters"),
            ("%s failed: %s", ("hook", "no store"), "hook failed: no store"),
        ],
    )
    def test_what_quotes_is_replaced_and_the_rest_stays(self, template: str, args: tuple[Any, ...], told: str) -> None:
        written = self._told(template, *args)

        assert SECRET not in written
        assert told in written

    def test_the_text_of_the_error_handled_is_replaced_by_its_type(self) -> None:
        error = ValueError(SECRET)
        error.__cause__ = LookupError(f"cause {SECRET}")

        for args in ((f"wrapped {SECRET}",), (error,), (f"cause {SECRET}",), ({"error": SECRET},)):
            written = self._told("Hook of %s failed: %s", "module", *args, error=error, trace=True)

            assert SECRET not in written
            assert written.startswith("Hook of module failed: ")
            assert "Exception: ValueError" in written
            assert "Exception: LookupError" in written

    @pytest.mark.parametrize(
        ("line", "told"),
        [
            ("Hook failed", "Hook failed"),
            (f"Hook failed: {SECRET}", "Hook failed: ValueError"),
            (ValueError(SECRET), "LiteLLM reports a problem in write: ValueError"),
        ],
    )
    def test_a_line_without_arguments_keeps_its_fixed_part(self, line: object, told: str) -> None:
        written = self._told(line, error=ValueError(SECRET))

        assert written.startswith(told)
        assert SECRET not in written

    def test_a_status_is_kept(self) -> None:
        error = litellm.BadRequestError(SECRET, "gpt-5", "p")

        assert "BadRequestError (status 400)" in self._told("Failed: %s", error)

    @pytest.mark.parametrize(
        ("level", "caller"),
        [
            (logging.ERROR, "my_module.callbacks"),
            (logging.ERROR, "litellm_extras.hook"),
            (logging.INFO, "litellm.main"),
            (logging.DEBUG, "litellm.main"),
        ],
    )
    def test_other_lines_are_not_touched(self, level: int, caller: str) -> None:
        written = self._told("Partial args: %s", SECRET, error=ValueError(SECRET), level=level, caller=caller)

        assert written == f"Partial args: {SECRET}"

    def test_a_level_given_in_code_shows_no_content(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setitem(SourceFilter.library_levels, "LiteLLM", logging.DEBUG)
        SourceFilter.origin.cache_clear()
        try:
            written = self._told("Partial args: %s", SECRET)
        finally:
            SourceFilter.origin.cache_clear()

        assert SECRET not in written

    def test_a_record_that_cannot_be_read_neither_raises_nor_leaks(self) -> None:
        class Broken:
            def __str__(self) -> str:
                raise RuntimeError(SECRET)

        written = self._told("Failed: %s", Broken())

        assert written
        assert SECRET not in written

    def test_the_filter_is_first_and_alone_after_a_reload(self) -> None:
        """LiteLLM's own filter formats the record: what a line quotes can be told apart only before it."""
        LiteLLMQuoteFilter.install()

        for name in ("LiteLLM", "LiteLLM Router", "LiteLLM Proxy"):
            filters = [type(each).__name__ for each in logging.getLogger(name).filters]
            assert filters[0] == "LiteLLMQuoteFilter"
            assert filters.count("LiteLLMQuoteFilter") == 1
            assert len(filters) > 1, "LiteLLM's own filter stays"

    def test_agno_is_not_needed(self, tmp_path: Path) -> None:
        code = "import sys, digitalkin.community.litellm\nprint([m for m in sys.modules if m.split('.')[0] == 'agno'])"

        done = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, capture_output=True, text=True, check=True)

        assert digitalkin.community.litellm.__file__
        assert done.stdout.split()[-1] == "[]"
