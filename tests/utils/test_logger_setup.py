"""Tests for the shared logging configuration: source of a record, level by source, handlers."""

from __future__ import annotations

import io
import json
import logging
import os
import subprocess
import sys
import sysconfig
from logging.handlers import RotatingFileHandler
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

import digitalkin
from digitalkin.debug_value import DebugValue
from digitalkin.logger import LoggerFactory, SourceFilter
from digitalkin.mixins import LoggerMixin
from digitalkin.models.settings.log import get_logging_settings

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = [pytest.mark.comp_utils, pytest.mark.unit]


class _Stdout(io.StringIO):
    """Stand-in for ``sys.stdout``, on a terminal or not."""

    def __init__(self, *, tty: bool) -> None:
        super().__init__()
        self.tty = tty

    def isatty(self) -> bool:
        return self.tty


class _Process:
    """Logging as a new process sees it: no handler, no level, no logger built yet."""

    SDK = str(Path(digitalkin.__file__).parent / "core" / "somewhere.py")
    MODULE = "/app/src/archetype_x/triggers.py"
    SITE = str(Path(sysconfig.get_paths()["purelib"]) / "somelib" / "client.py")
    STDLIB = str(Path(sysconfig.get_paths()["stdlib"]) / "asyncio" / "events.py")

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.monkeypatch = monkeypatch
        self.stdout = _Stdout(tty=False)

    def start(self, *, tty: bool = False, **env: str) -> logging.Logger:
        """Set ``DIGITALKIN_LOG_*`` and configure the SDK logger, as importing ``digitalkin.logger`` does.

        Called from the test body: pytest adds its own handlers before each phase.
        """
        for name, value in env.items():
            self.monkeypatch.setenv(f"DIGITALKIN_LOG_{name}", value)
        get_logging_settings.cache_clear()
        self.stdout = _Stdout(tty=tty)
        self.monkeypatch.setattr(sys, "stdout", self.stdout)
        logging.getLogger().handlers = []
        for logger in logging.Logger.manager.loggerDict.values():
            if isinstance(logger, logging.Logger):
                logger.handlers = []
                logger.setLevel(logging.NOTSET)
                logger.propagate = True
        return LoggerFactory.setup_logger("digitalkin")

    @staticmethod
    def log(logger: logging.Logger, level: int, path: str) -> None:
        """Log through ``logger`` from a file at ``path``."""
        exec(compile("logger.log(level, 'hello')", path, "exec"), {"logger": logger, "level": level})

    def lines(self) -> list[dict[str, Any]]:
        """The JSON lines printed so far, without the notice that debug prints content."""
        printed = [json.loads(line) for line in self.stdout.getvalue().splitlines()]
        return [line for line in printed if "not for production" not in line["message"]]

    def notices(self) -> list[dict[str, Any]]:
        """The notices printed so far that debug prints content."""
        printed = [json.loads(line) for line in self.stdout.getvalue().splitlines()]
        return [line for line in printed if "not for production" in line["message"]]

    def threshold(self, logger: logging.Logger, path: str) -> str:
        """Lowest level printed for ``logger`` called from ``path``."""
        self.stdout.seek(0)
        self.stdout.truncate()
        for level in (logging.DEBUG, logging.INFO, logging.WARNING, logging.ERROR, logging.CRITICAL):
            self.log(logger, level, path)
        return self.lines()[0]["level"]


@pytest.fixture
def process(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Process]:
    """A process without logging configuration; every logger is put back afterwards."""
    root = logging.getLogger()
    before = {
        logger: (logger.handlers[:], logger.level, logger.propagate)
        for logger in (root, *logging.Logger.manager.loggerDict.values())
        if isinstance(logger, logging.Logger)
    }
    for name in ("LEVEL", "MODULE_LEVEL", "LIBS_LEVEL", "FORMAT", "FILE_LEVEL", "DIR", "FILE"):
        monkeypatch.delenv(f"DIGITALKIN_LOG_{name}", raising=False)
    monkeypatch.setattr(LoggerFactory, "_console", None)
    monkeypatch.setattr(LoggerFactory, "_files", {})
    monkeypatch.setattr(LoggerFactory, "_warned", set())
    monkeypatch.setattr(SourceFilter, "module_levels", {"digitalkin": None})
    monkeypatch.setattr(SourceFilter, "library_levels", {})
    SourceFilter.origin.cache_clear()

    yield _Process(monkeypatch)

    for handler in LoggerFactory._files.values():
        handler.close()
    for logger in (root, *logging.Logger.manager.loggerDict.values()):
        if isinstance(logger, logging.Logger):
            handlers, level, propagate = before.get(logger, ([], logging.NOTSET, True))
            logger.handlers = handlers
            logger.setLevel(level)
            logger.propagate = propagate
    SourceFilter.origin.cache_clear()
    get_logging_settings.cache_clear()


class TestSource:
    """Where a record comes from."""

    def test_sdk_file(self, process: _Process) -> None:
        sdk = process.start()
        module = LoggerFactory.setup_logger("archetype_x")

        process.log(sdk, logging.INFO, process.SDK)
        process.log(module, logging.INFO, process.SDK)
        process.log(logging.getLogger("digitalkin.community.agno.hitl"), logging.INFO, process.SDK)

        assert [line["source"] for line in process.lines()] == ["sdk"] * 3

    @pytest.mark.parametrize("name", ["digitalkin", "archetype_x", "archetype_x.agents", "archetype_x.agents.planner"])
    @pytest.mark.parametrize("path", [_Process.MODULE, _Process.SITE])
    def test_module_logger(self, process: _Process, name: str, path: str) -> None:
        process.start()
        LoggerFactory.setup_logger("archetype_x")

        process.log(logging.getLogger(name), logging.INFO, path)

        assert [(line["source"], line["logger"]) for line in process.lines()] == [("module", name)]

    @pytest.mark.parametrize("path", [_Process.SITE, _Process.STDLIB])
    def test_library_file(self, process: _Process, path: str) -> None:
        process.start()

        process.log(logging.getLogger("somelib"), logging.WARNING, path)

        assert [line["source"] for line in process.lines()] == ["lib"]

    def test_other_file_and_logger_is_module(self, process: _Process) -> None:
        process.start()

        process.log(logging.getLogger("unknown"), logging.WARNING, process.MODULE)

        assert [line["source"] for line in process.lines()] == ["module"]

    def test_a_similar_name_is_not_a_child(self, process: _Process) -> None:
        process.start()
        LoggerFactory.setup_logger("archetype_x")

        process.log(logging.getLogger("archetype_xy"), logging.WARNING, process.SITE)

        assert [line["source"] for line in process.lines()] == ["lib"]

    def test_a_logger_built_after_its_first_record_changes_source(self, process: _Process) -> None:
        process.start()
        process.log(logging.getLogger("archetype_x"), logging.WARNING, process.SITE)
        LoggerFactory.setup_logger("archetype_x")
        process.log(logging.getLogger("archetype_x"), logging.WARNING, process.SITE)

        assert [line["source"] for line in process.lines()] == ["lib", "module"]


class TestLevel:
    """The level of each source, one case per precedence step."""

    @pytest.mark.parametrize(
        ("env", "expected"), [({}, "info"), ({"LEVEL": "DEBUG"}, "debug"), ({"LEVEL": "error"}, "error")]
    )
    def test_sdk(self, process: _Process, env: dict[str, str], expected: str) -> None:
        sdk = process.start(**env)

        assert process.threshold(sdk, process.SDK) == expected

    @pytest.mark.parametrize(
        ("env", "level", "expected"),
        [
            ({"MODULE_LEVEL": "ERROR", "LEVEL": "DEBUG"}, logging.DEBUG, "error"),
            ({"MODULE_LEVEL": "DEBUG"}, logging.ERROR, "debug"),
            ({"LEVEL": "ERROR"}, logging.DEBUG, "debug"),
            ({"LEVEL": "DEBUG"}, logging.ERROR, "error"),
            ({"LEVEL": "ERROR"}, None, "error"),
            ({"MODULE_LEVEL": "", "LEVEL": "ERROR"}, None, "error"),
            ({}, None, "info"),
        ],
    )
    @pytest.mark.parametrize("name", ["archetype_x", "archetype_x.agents.planner"])
    def test_module(self, process: _Process, env: dict[str, str], level: int | None, expected: str, name: str) -> None:
        process.start(**env)
        LoggerFactory.setup_logger("archetype_x", level=level)

        assert process.threshold(logging.getLogger(name), process.MODULE) == expected

    def test_nearest_built_logger_gives_the_level(self, process: _Process) -> None:
        process.start()
        LoggerFactory.setup_logger("archetype_x", level=logging.DEBUG)
        LoggerFactory.setup_logger("archetype_x.agents", level=logging.ERROR)

        assert process.threshold(logging.getLogger("archetype_x.agents.planner"), process.MODULE) == "error"
        assert process.threshold(logging.getLogger("archetype_x.tools"), process.MODULE) == "debug"

    @pytest.mark.parametrize("level", ["debug", "error"])
    def test_module_file_through_the_sdk_logger(self, process: _Process, level: str) -> None:
        sdk = process.start(MODULE_LEVEL=level)

        assert process.threshold(sdk, process.MODULE) == level
        assert process.lines()[0]["source"] == "module"
        assert process.threshold(sdk, process.SDK) == "info"

    def test_sdk_file_through_a_module_logger(self, process: _Process) -> None:
        process.start()
        module = LoggerFactory.setup_logger("archetype_x", level=logging.ERROR)

        assert process.threshold(module, process.SDK) == "info"

    @pytest.mark.parametrize(
        ("env", "entries", "expected"),
        [
            ({"LIBS_LEVEL": "ERROR"}, {"somelib": logging.DEBUG}, "error"),
            ({"LIBS_LEVEL": "INFO"}, {"somelib": logging.ERROR}, "info"),
            ({"LIBS_LEVEL": "INFO"}, None, "info"),
            ({}, {"somelib": logging.DEBUG}, "debug"),
            ({}, {"other": logging.DEBUG}, "warning"),
            ({"LEVEL": "DEBUG", "MODULE_LEVEL": "DEBUG"}, None, "warning"),
        ],
    )
    @pytest.mark.parametrize("name", ["somelib", "somelib.http.pool"])
    def test_library(
        self, process: _Process, env: dict[str, str], entries: dict[str, int] | None, expected: str, name: str
    ) -> None:
        process.start(**env)
        LoggerFactory.setup_logger("archetype_x", additional_loggers=entries)

        assert process.threshold(logging.getLogger(name), process.SITE) == expected

    def test_library_that_resets_its_own_level(self, process: _Process) -> None:
        process.start()
        library = logging.getLogger("somelib")
        library.setLevel(logging.DEBUG)

        assert process.threshold(library, process.SITE) == "warning"

    @pytest.mark.parametrize(
        ("entry", "names"),
        [("litellm", ["LiteLLM", "LiteLLM Router", "LiteLLM Proxy"]), ("agno", ["agno", "agno-team", "agno-workflow"])],
    )
    def test_entry_of_a_library_with_several_loggers(self, process: _Process, entry: str, names: list[str]) -> None:
        process.start()
        LoggerFactory.setup_logger("archetype_x", additional_loggers={entry: logging.ERROR})

        assert [process.threshold(logging.getLogger(name), process.SITE) for name in names] == ["error"] * 3

    def test_digitalkin_entry_is_ignored(self, process: _Process) -> None:
        sdk = process.start(LEVEL="DEBUG")
        LoggerFactory.setup_logger(
            "archetype_isaac",
            level=logging.DEBUG,
            additional_loggers={"digitalkin": logging.INFO, "digitalkin.community": logging.ERROR},
        )

        assert sdk.level == logging.DEBUG
        assert process.threshold(sdk, process.SDK) == "debug"
        assert process.threshold(logging.getLogger("digitalkin.community.agno"), process.SDK) == "debug"

    def test_call_shaped_like_ada(self, process: _Process) -> None:
        sdk = process.start()
        module = LoggerFactory.setup_logger(
            "archetype_ada",
            level=logging.DEBUG,
            additional_loggers={
                "httpx": logging.WARNING,
                "openai": logging.INFO,
                "digitalkin": logging.DEBUG,
                "agno": logging.DEBUG,
                "litellm": logging.WARNING,
            },
        )

        assert process.threshold(module, process.MODULE) == "debug"
        assert process.threshold(sdk, process.SDK) == "info"
        assert process.threshold(logging.getLogger("openai._base_client"), process.SITE) == "info"
        assert process.threshold(logging.getLogger("agno"), process.SITE) == "debug"
        assert process.threshold(logging.getLogger("LiteLLM"), process.SITE) == "warning"

    @pytest.mark.parametrize(
        ("level", "expected"),
        [("DEBUG", "debug"), ("debug", "debug"), ("Warn", "warning"), (logging.ERROR, "error"), (None, "info")],
    )
    def test_the_level_is_a_name_or_a_number(self, process: _Process, level: int | str | None, expected: str) -> None:
        process.start()
        module = LoggerFactory.setup_logger("archetype_x", level=level)

        assert process.threshold(module, process.MODULE) == expected

    @pytest.mark.parametrize(("level", "expected"), [("INFO", "info"), ("error", "error"), (logging.DEBUG, "debug")])
    def test_the_level_of_a_library_is_a_name_or_a_number(
        self, process: _Process, level: int | str, expected: str
    ) -> None:
        process.start()
        LoggerFactory.setup_logger("archetype_x", additional_loggers={"somelib": level})

        assert process.threshold(logging.getLogger("somelib"), process.SITE) == expected

    @pytest.mark.parametrize("name", ["Verbose", "AUDIT"])
    def test_a_custom_level_is_found_by_the_name_it_was_given(
        self, process: _Process, monkeypatch: pytest.MonkeyPatch, name: str
    ) -> None:
        for table in ("_levelToName", "_nameToLevel"):
            monkeypatch.setattr(logging, table, dict(vars(logging)[table]))
        logging.addLevelName(35, name)
        process.start()

        LoggerFactory.setup_logger("archetype_x", level=name, additional_loggers={"somelib": name})

        assert SourceFilter.module_levels["archetype_x"] == 35
        assert SourceFilter.library_levels["somelib"] == 35

    @pytest.mark.parametrize("arguments", [{"level": "LOUD"}, {"additional_loggers": {"a": "INFO", "somelib": "LOUD"}}])
    def test_an_unknown_level_name_is_refused_before_anything_changes(
        self, process: _Process, arguments: dict[str, Any]
    ) -> None:
        process.start()

        with pytest.raises(ValueError, match="'LOUD'"):
            LoggerFactory.setup_logger("archetype_x", **arguments)

        assert SourceFilter.library_levels == {}
        assert "archetype_x" not in SourceFilter.module_levels

    def test_loggers_are_not_opened_more_than_needed(self, process: _Process) -> None:
        sdk = process.start()
        LoggerFactory.setup_logger("archetype_x", additional_loggers={"somelib": logging.ERROR})

        assert sdk.level == logging.INFO
        assert logging.getLogger().level == logging.WARNING
        assert logging.getLogger("somelib").level == logging.ERROR


class TestHandlers:
    """One console handler, one file handler per path."""

    def test_setup_twice_prints_one_line(self, process: _Process) -> None:
        process.start()
        LoggerFactory.setup_logger("archetype_x")
        module = LoggerFactory.setup_logger("archetype_x")

        process.log(module, logging.INFO, process.MODULE)

        assert len(process.lines()) == 1

    def test_console_is_shared(self, process: _Process) -> None:
        sdk = process.start()
        module = LoggerFactory.setup_logger("archetype_x")

        assert sdk.handlers == module.handlers == logging.getLogger().handlers
        assert len(sdk.handlers) == 1

    def test_root_keeps_its_own_handler_and_level(self, process: _Process) -> None:
        process.start()
        root, own = logging.getLogger(), logging.NullHandler()
        root.handlers = [own]
        root.setLevel(logging.ERROR)

        LoggerFactory.setup_logger("archetype_x")

        assert root.handlers == [own]
        assert root.level == logging.ERROR

    def test_configure_root_false_leaves_the_root_alone(self, process: _Process) -> None:
        process.start()
        root = logging.getLogger()
        root.handlers = []
        root.setLevel(logging.ERROR)

        LoggerFactory.setup_logger("archetype_x", configure_root=False)

        assert root.handlers == []
        assert root.level == logging.ERROR

    def test_one_file_is_shared(self, process: _Process, tmp_path: Path) -> None:
        path = tmp_path / "all.log"
        sdk = process.start(DIR=str(tmp_path), FILE=str(path))
        module = LoggerFactory.setup_logger("archetype_x")
        LoggerFactory.setup_logger("archetype_x")

        process.log(sdk, logging.INFO, process.SDK)
        process.log(module, logging.INFO, process.MODULE)

        files = [[h for h in logger.handlers if isinstance(h, RotatingFileHandler)] for logger in (sdk, module)]
        assert files[0] == files[1]
        assert len(files[0]) == 1
        hellos = [line for line in map(json.loads, path.read_text().splitlines()) if line["message"] == "hello"]
        assert [line["source"] for line in hellos] == ["sdk", "module"]

    def test_one_file_per_logger_by_default(self, process: _Process, tmp_path: Path) -> None:
        process.start(DIR=str(tmp_path))
        LoggerFactory.setup_logger("archetype_x")

        assert sorted(path.name for path in tmp_path.iterdir()) == ["archetype_x.log", "digitalkin.log"]

    def test_file_level_is_independent_of_the_console(self, process: _Process, tmp_path: Path) -> None:
        sdk = process.start(DIR=str(tmp_path), LEVEL="INFO", FILE_LEVEL="DEBUG")
        LoggerFactory.setup_logger("archetype_x", level=logging.ERROR)
        module = LoggerFactory.setup_logger("archetype_x", level=logging.ERROR)

        process.log(sdk, logging.DEBUG, process.SDK)
        process.log(module, logging.DEBUG, process.MODULE)

        assert process.lines() == []
        assert json.loads((tmp_path / "digitalkin.log").read_text().splitlines()[-1])["source"] == "sdk"
        assert json.loads((tmp_path / "archetype_x.log").read_text())["source"] == "module"

    @pytest.mark.parametrize(
        ("env", "sdk_from", "module_from"),
        [
            ({}, "info", "info"),
            ({"LEVEL": "DEBUG"}, "debug", "debug"),
            ({"LEVEL": "ERROR", "MODULE_LEVEL": "DEBUG"}, "error", "debug"),
            ({"MODULE_LEVEL": "ERROR"}, "info", "error"),
            ({"FILE_LEVEL": ""}, "info", "info"),
            ({"FILE_LEVEL": "verbose"}, "info", "info"),
        ],
    )
    def test_without_a_level_the_file_holds_what_the_console_shows(
        self, process: _Process, tmp_path: Path, env: dict[str, str], sdk_from: str, module_from: str
    ) -> None:
        path = tmp_path / "all.log"
        sdk = process.start(DIR=str(tmp_path), FILE=str(path), **env)
        module = LoggerFactory.setup_logger("archetype_x")

        for logger, file, lowest in ((sdk, process.SDK, sdk_from), (module, process.MODULE, module_from)):
            path.write_text("")
            assert process.threshold(logger, file) == lowest
            assert json.loads(path.read_text().splitlines()[0])["level"] == lowest

    @pytest.mark.parametrize("env", [{}, {"FILE_LEVEL": "DEBUG"}])
    def test_console_and_file_at_debug_give_one_notice(
        self, process: _Process, tmp_path: Path, env: dict[str, str]
    ) -> None:
        process.start(DIR=str(tmp_path), LEVEL="DEBUG", **env)
        LoggerFactory.setup_logger("archetype_x")

        assert len(process.notices()) == 1

    @pytest.mark.parametrize(
        ("env", "enabled"),
        [
            ({}, False),
            ({"LEVEL": "DEBUG"}, True),
            ({"MODULE_LEVEL": "DEBUG"}, False),
            ({"FILE_LEVEL": "DEBUG"}, True),
        ],
    )
    def test_debug_values_are_built_only_when_a_handler_prints_them(
        self, process: _Process, tmp_path: Path, env: dict[str, str], enabled: bool
    ) -> None:
        """The level of the modules alone opens the SDK logger, not its lines."""
        process.start(DIR=str(tmp_path), **env)
        logging.getLogger("digitalkin").propagate = False

        assert DebugValue.enabled() is enabled

    def test_file_can_be_quieter_than_the_console(self, process: _Process, tmp_path: Path) -> None:
        sdk = process.start(DIR=str(tmp_path), LEVEL="DEBUG", FILE_LEVEL="ERROR")

        process.log(sdk, logging.DEBUG, process.SDK)

        assert len(process.lines()) == 1
        assert not (tmp_path / "digitalkin.log").read_text()

    def test_adopted_library_prints_one_line(self, process: _Process) -> None:
        process.start()
        library = logging.getLogger("somelib")
        library.addHandler(logging.StreamHandler(process.stdout))
        library.addHandler(logging.StreamHandler(process.stdout))
        library.propagate = False

        LoggerFactory.adopt_library("somelib")
        process.log(library, logging.WARNING, process.SITE)

        assert library.handlers == []
        assert [line["source"] for line in process.lines()] == ["lib"]


class TestFormat:
    """Choice of the console format."""

    @pytest.mark.parametrize(
        ("tty", "env", "is_json"),
        [
            (True, {}, False),
            (False, {}, True),
            (True, {"FORMAT": "json"}, True),
            (False, {"FORMAT": "text"}, False),
        ],
    )
    def test_format(self, process: _Process, tty: bool, env: dict[str, str], is_json: bool) -> None:
        sdk = process.start(tty=tty, **env)

        process.log(sdk, logging.INFO, process.SDK)

        assert process.stdout.getvalue().startswith("{") is is_json

    def test_is_production_forces_json(self, process: _Process) -> None:
        sdk = process.start(tty=True)
        LoggerFactory.setup_logger("archetype_x", is_production=True)
        LoggerFactory.setup_logger("archetype_y")

        process.log(sdk, logging.INFO, process.SDK)

        assert len(process.lines()) == 1


class TestWarnings:
    """Bad values are reported once."""

    @pytest.mark.parametrize("name", ["LEVEL", "MODULE_LEVEL", "LIBS_LEVEL", "FORMAT", "FILE_LEVEL"])
    def test_unknown_value_warns_once(self, process: _Process, tmp_path: Path, name: str) -> None:
        process.start(DIR=str(tmp_path), **{name: "verbose"})
        LoggerFactory.setup_logger("archetype_x", level=logging.DEBUG)
        LoggerFactory.setup_logger("archetype_y", level=logging.ERROR)

        [line] = process.lines()
        assert line["level"] == "warning"
        assert f"DIGITALKIN_LOG_{name}='verbose'" in line["message"]

    def test_unknown_module_and_library_levels_are_as_unset(self, process: _Process) -> None:
        process.start(MODULE_LEVEL="verbose", LIBS_LEVEL="verbose")
        module = LoggerFactory.setup_logger(
            "archetype_x", level=logging.DEBUG, additional_loggers={"somelib": logging.ERROR}
        )

        assert process.threshold(module, process.MODULE) == "debug"
        assert process.threshold(logging.getLogger("somelib"), process.SITE) == "error"

    @pytest.mark.parametrize("level", ["DEBUG", "INFO"])
    def test_the_sdk_at_debug_says_once_that_it_prints_content(self, process: _Process, level: str) -> None:
        process.start(LEVEL=level)
        LoggerFactory.setup_logger("archetype_x")

        assert [(line["level"], line["message"]) for line in process.notices()] == [
            (
                "warning",
                "The SDK log is at DEBUG and prints the content of the runs (messages, prompts, tool calls and "
                "results, setups): not for production",
            )
        ] * (level == "DEBUG")

    @pytest.mark.parametrize("level", ["DEBUG", "INFO"])
    def test_a_log_file_at_debug_says_once_that_it_holds_content(
        self, process: _Process, tmp_path: Path, level: str
    ) -> None:
        process.start(DIR=str(tmp_path), FILE_LEVEL=level)
        LoggerFactory.setup_logger("archetype_x")

        notices = process.notices()
        assert len(notices) == (level == "DEBUG")
        assert all(line["message"].startswith("The log files of DIGITALKIN_LOG_DIR are at DEBUG") for line in notices)

    def test_debug_libraries_warn_once_about_content(self, process: _Process) -> None:
        process.start(LIBS_LEVEL="DEBUG")
        LoggerFactory.setup_logger("archetype_x")

        [line] = process.lines()
        assert line["level"] == "warning"
        assert "DIGITALKIN_LOG_LIBS_LEVEL" in line["message"]
        assert "prompts" in line["message"]


class TestCallers:
    """Callers of the shared logger inside the SDK."""

    @pytest.mark.parametrize("level", ["debug", "info", "warning", "error"])
    def test_logger_mixin_reports_the_caller(self, process: _Process, level: str) -> None:
        process.start(LEVEL="DEBUG")
        context = SimpleNamespace(
            callbacks=SimpleNamespace(logger=LoggerFactory.setup_logger("archetype_x")),
            session=SimpleNamespace(current_ids=lambda: {"task_id": "tasks:1"}),
        )
        method = {
            "debug": LoggerMixin.log_debug,
            "info": LoggerMixin.log_info,
            "warning": LoggerMixin.log_warning,
            "error": LoggerMixin.log_error,
        }[level]

        method(context, "hello %s", "you")
        lineno = sys._getframe().f_lineno - 1

        [line] = process.lines()
        assert line["location"] == f"{__file__}:{lineno}:test_logger_mixin_reports_the_caller"
        assert (line["source"], line["level"], line["message"]) == ("module", level, "hello you")
        assert line["extra"]["task_id"] == "tasks:1"

    def test_sdk_debug_is_printed_after_importing_the_server(self) -> None:
        code = (
            "import digitalkin.grpc_servers.module_servicer\n"
            "import digitalkin.utils.arg_parser, digitalkin.utils.development_mode_action\n"
            "from digitalkin.logger import logger\n"
            f"exec(compile('logger.debug(\"sdk detail\")', {_Process.SDK!r}, 'exec'))\n"
        )
        env = {key: value for key, value in os.environ.items() if not key.startswith("DIGITALKIN_LOG_")}

        result = subprocess.run(
            [sys.executable, "-c", code],
            env={**env, "DIGITALKIN_LOG_LEVEL": "DEBUG"},
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        )

        [line] = [json.loads(line) for line in result.stdout.splitlines() if "sdk detail" in line]
        assert (line["level"], line["source"]) == ("debug", "sdk")
