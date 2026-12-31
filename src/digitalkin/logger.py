"""This module sets up a logger."""

import json
import logging
import os
import re
import sys
import sysconfig
import traceback
from collections.abc import Mapping
from datetime import UTC, datetime
from functools import lru_cache
from logging.handlers import RotatingFileHandler
from types import TracebackType
from typing import Any, ClassVar

from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.models.settings.log import LogFormat, get_logging_settings


class MaskedFormatter(logging.Formatter):
    """Base of the SDK's formatters: the one place where an exception becomes text, without its credentials."""

    def formatException(
        self,
        ei: tuple[type[BaseException], BaseException, TracebackType | None] | tuple[None, None, None],
    ) -> str:
        """Format a traceback, whoever logged it, with the credentials of its texts masked.

        Args:
            ei: The ``exc_info`` of the record.

        Returns:
            The traceback. In a copy already masked (``ToolError.redact_exception``), only the lines of code are read.
        """
        text = super().formatException(ei)
        kind, error, frames = ei
        if kind is None or error is None:
            return text
        masked = "masked_for_log" in error.__dict__
        try:
            # Not at the top: debug_value imports this module.
            from digitalkin.debug_value import DebugValue

            return DebugValue.visible_traceback(text, code_only=masked)
        except Exception:
            # Raised while the SDK is being imported: where it failed and on what, without the text nor the code.
            places = [
                f'  File "{frame.f_code.co_filename}", line {line}, in {frame.f_code.co_name}\n'
                for frame, line in traceback.walk_tb(frames)
            ]
            return "".join([*places, str(error) if masked else kind.__name__])


class JSONFormatter(MaskedFormatter):
    """One-line JSON formatter without ANSI codes."""

    STANDARD_ATTRS: ClassVar[frozenset[str]] = frozenset({
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        # Set by LiteLLM's redaction filter on every record of its loggers.
        "litellm_redacted",
        "message",
        "module",
        "msecs",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "source",
        "stack_info",
        "taskName",
        "thread",
        "threadName",
    })

    @staticmethod
    def message_of(record: logging.LogRecord) -> str:
        """Build the message of a record, even when its arguments do not match.

        Args:
            record: The log record.

        Returns:
            The formatted message, or the raw message followed by its arguments.
        """
        try:
            return record.getMessage()
        except Exception:
            return f"{record.msg} {record.args!r}"

    @staticmethod
    def extras_of(record: logging.LogRecord) -> dict[str, Any]:
        """Collect the attributes added to a record by the caller or a filter.

        ``job_id``, the name ``Session.current_ids()`` gives the task, comes out as ``task_id``; an explicit
        ``task_id`` wins.

        Args:
            record: The log record.

        Returns:
            The non-standard attributes of the record.
        """
        extras = {key: value for key, value in record.__dict__.items() if key not in JSONFormatter.STANDARD_ATTRS}
        if "job_id" in extras:
            extras.setdefault("task_id", extras.pop("job_id"))
        return extras

    def format(self, record: logging.LogRecord) -> str:
        """Format the log record as one line of JSON.

        Args:
            record: The log record to format.

        Returns:
            The JSON line.
        """
        log_obj: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname.lower(),
            "source": record.__dict__.get("source", "lib"),
            "logger": record.name,
            "message": self.message_of(record),
            "module": record.module,
            "location": f"{record.pathname}:{record.lineno}:{record.funcName}",
        }
        if extras := self.extras_of(record):
            log_obj["extra"] = extras
        if record.exc_info:
            log_obj["exception"] = self.formatException(record.exc_info)

        try:
            line = json.dumps(log_obj, default=str, allow_nan=False, separators=(",", ":"))
        except Exception:
            # An extra that JSON cannot hold (cycle, tuple key, NaN) must not cost the record.
            log_obj["extra"] = re.sub(r"(?<!\\)((?:\\\\)*)\\x1b(?:\[[0-?]*[A-Za-z@~])?", r"\1", repr(log_obj["extra"]))
            line = json.dumps(log_obj, default=str, separators=(",", ":"))

        # Removes escaped ESC characters and complete CSI sequences; the pattern cannot consume a quote or a
        # backslash, and a literal "\u001b" text is kept.
        return re.sub(r"(?<!\\)((?:\\\\)*)\\u001b(?:\[[0-?]*[A-Za-z@~])?", r"\1", line)


class ColorJSONFormatter(JSONFormatter):
    """Same output as ``JSONFormatter``, kept for existing imports."""

    def __init__(self, *, is_production: bool = False) -> None:
        """Initialize the formatter.

        Args:
            is_production: Accepted for existing callers; the output does not depend on it.
        """
        self.is_production = is_production
        super().__init__()


class PlainJSONFormatter(JSONFormatter):
    """Same output as ``JSONFormatter``, kept for existing imports."""


class TextFormatter(MaskedFormatter):
    """Readable one-line format for terminals, with the level in colour."""

    COLORS: ClassVar[dict[int, str]] = {
        logging.DEBUG: "\x1b[38;20m",
        logging.INFO: "\x1b[32;20m",
        logging.WARNING: "\x1b[33;20m",
        logging.ERROR: "\x1b[31;20m",
        logging.CRITICAL: "\x1b[31;1m",
    }

    def format(self, record: logging.LogRecord) -> str:
        """Format the log record as text, with any traceback on the following lines.

        Args:
            record: The log record to format.

        Returns:
            The formatted text.
        """
        level = record.levelname.replace("WARNING", "WARN").replace("CRITICAL", "CRIT")
        line = (
            f"{datetime.fromtimestamp(record.created, tz=UTC):%H:%M:%S}.{int(record.msecs):03d} "
            f"{self.COLORS.get(record.levelno, '')}{level:<5}\x1b[0m "
            f"{record.__dict__.get('source', 'lib'):<6} {record.module}:{record.lineno}  "
            f"{JSONFormatter.message_of(record)}"
        )
        if extras := JSONFormatter.extras_of(record):
            line += "  " + " ".join(f"{key}={value}" for key, value in extras.items())
        if record.exc_info:
            line += "\n" + self.formatException(record.exc_info)
        return line


class RequestIdLogFilter(logging.Filter):
    """Inject ambient request IDs (task/setup/mission) onto every log record."""

    def filter(self, record: logging.LogRecord) -> bool:  # ruff: ignore[no-self-use]
        """Add ambient IDs to the record if present.

        Uses ``setdefault`` so an explicit ``extra=`` at the call site wins.

        Args:
            record: The log record to enrich.

        Returns:
            True — never drops records.
        """
        for key, value in RequestContext.current().items():
            record.__dict__.setdefault(key, value)
        return True


class SourceFilter(logging.Filter):
    """Tag each record with its source (``sdk``, ``module`` or ``lib``) and apply the level of that source."""

    module_levels: ClassVar[dict[str, int | None]] = {"digitalkin": None}
    """Loggers built by ``setup_logger``, with the level given there."""

    library_levels: ClassVar[dict[str, int]] = {}
    """Library loggers named in ``additional_loggers``, with their level."""

    def __init__(self, file_level: int | None = None) -> None:
        """Resolve the levels set by the environment.

        Args:
            file_level: Level that replaces those of the SDK and of the modules; None keeps the console's.
        """
        super().__init__()
        settings = get_logging_settings()
        self.sdk_level = settings.resolve_level("level", settings.level, logging.INFO)
        self.module_level = settings.resolve_level("module_level", settings.module_level, None)
        self.libs_level = settings.resolve_level("libs_level", settings.libs_level, None)
        if file_level is not None:
            self.sdk_level = self.module_level = file_level

    @staticmethod
    @lru_cache(maxsize=4096)
    def origin(name: str, pathname: str) -> tuple[str, int | None]:
        """Find the source of a record; ``setup_logger`` clears the cache.

        Args:
            name: Logger name.
            pathname: File of the calling code.

        Returns:
            The source, and the level given in code for the logger or its nearest configured ancestor.
        """
        if pathname.startswith(os.path.dirname(__file__) + os.sep):
            return "sdk", None
        ancestry = [name, *(name[:i] for i in range(len(name) - 1, 0, -1) if name[i] == ".")]
        for ancestor in ancestry:
            if ancestor in SourceFilter.module_levels:
                return "module", SourceFilter.module_levels[ancestor]
        paths = sysconfig.get_paths()
        if pathname.startswith(tuple(paths[key] + os.sep for key in ("stdlib", "purelib", "platlib"))):
            levels = SourceFilter.library_levels
            return "lib", next((levels[ancestor] for ancestor in ancestry if ancestor in levels), None)
        return "module", None

    def filter(self, record: logging.LogRecord) -> bool:
        """Set ``record.source`` and compare the record with the level of that source.

        Args:
            record: The log record.

        Returns:
            False when the record is below the level of its source.
        """
        source, code_level = self.origin(record.name, record.pathname)
        record.source = source
        if source == "sdk":
            return record.levelno >= self.sdk_level
        env_level, default = (
            (self.module_level, self.sdk_level) if source == "module" else (self.libs_level, logging.WARNING)
        )
        if env_level is not None:
            return record.levelno >= env_level
        return record.levelno >= (default if code_level is None else code_level)


class LoggerFactory:
    """Build loggers that share one console handler and one file handler per path."""

    _console: ClassVar[logging.Handler | None] = None
    _files: ClassVar[dict[str, RotatingFileHandler]] = {}
    _warned: ClassVar[set[str]] = set()

    @staticmethod
    def add_file_handler(logger: logging.Logger) -> None:
        """Add a rotating file handler to a logger if ``DIGITALKIN_LOG_DIR`` is set.

        Only creates log files when the environment variable is explicitly set
        and points to an existing directory. Loggers writing to the same path share
        one :class:`RotatingFileHandler` (10 MB, 5 backups), always in JSON. The file
        holds what the console shows, or the level of ``DIGITALKIN_LOG_FILE_LEVEL``: the logger
        level is then lowered to it if needed.

        Args:
            logger: The logger to attach the file handler to.
        """
        settings = get_logging_settings()
        if not settings.dir or not os.path.isdir(settings.dir):
            return
        file_level = settings.resolve_level("file_level", settings.file_level, None)
        if file_level is not None:
            logger.setLevel(min(logger.level, file_level))
        if any(isinstance(h, RotatingFileHandler) for h in logger.handlers):
            # Low: idempotent — repeated setup_logger() calls must not stack handlers.
            return

        path = os.path.abspath(settings.file or os.path.join(settings.dir, f"{logger.name}.log"))
        handler = LoggerFactory._files.get(path)
        if handler is None:
            handler = RotatingFileHandler(path, maxBytes=10 * 1024 * 1024, backupCount=5)
            handler.setFormatter(JSONFormatter())
            handler.addFilter(SourceFilter(file_level))
            handler.addFilter(RequestIdLogFilter())
            LoggerFactory._files[path] = handler
        logger.addHandler(handler)

    @staticmethod
    def adopt_library(name: str) -> None:
        """Send the records of a library that installs its own handlers to the shared handler.

        Args:
            name: Name of the library logger.
        """
        library = logging.getLogger(name)
        for handler in library.handlers[:]:
            library.removeHandler(handler)
        library.propagate = True

    @staticmethod
    def _warn_once(levels: SourceFilter) -> None:
        """Log each problem of the logging variables, and that debug prints content, once per process.

        Args:
            levels: Levels of the console.
        """
        problems = get_logging_settings().problems
        content = "the content of the runs (messages, prompts, tool calls and results, setups): not for production"
        if levels.sdk_level <= logging.DEBUG:
            problems.append(f"The SDK log is at DEBUG and prints {content}")
        elif any(
            each.sdk_level <= logging.DEBUG
            for handler in LoggerFactory._files.values()
            for each in handler.filters
            if isinstance(each, SourceFilter)
        ):
            problems.append(
                f"The log files of DIGITALKIN_LOG_DIR are at DEBUG and hold {content}. "
                "DIGITALKIN_LOG_FILE_LEVEL=INFO leaves it out"
            )
        if levels.libs_level is not None and levels.libs_level <= logging.DEBUG:
            problems.append("DIGITALKIN_LOG_LIBS_LEVEL=DEBUG can print full requests, prompts included: local use only")
        for problem in problems:
            if problem not in LoggerFactory._warned:
                LoggerFactory._warned.add(problem)
                logging.getLogger("digitalkin").warning("%s", problem)
        problems.clear()

    @staticmethod
    def _number(level: int | str) -> int:
        """Turn a level given in code into its number.

        Args:
            level: Level number, or name: as it was registered, or a name in capitals written in any case.

        Returns:
            The number.

        Raises:
            ValueError: When no level has this name.
        """
        if isinstance(level, int):
            return level
        names = logging.getLevelNamesMapping()
        number = names.get(level, names.get(level.upper()))
        if number is None:
            msg = f"Unknown log level: '{level}'"
            raise ValueError(msg)
        return number

    @staticmethod
    def setup_logger(
        name: str,
        level: int | str | None = None,
        additional_loggers: Mapping[str, int | str] | None = None,
        *,
        is_production: bool | None = None,
        configure_root: bool = True,
    ) -> logging.Logger:
        """Set up a logger on the shared handlers.

        The level of a record follows its source, see :class:`SourceFilter`; the ``DIGITALKIN_LOG_*`` variables win
        over the levels given here. Loggers are only opened wide enough to let those records in.

        Args:
            name: Name of the logger to create
            level: Level of the module records of this logger and its children, as a number or a name in any case
                (default: the SDK level)
            additional_loggers: Levels of library loggers by name, given the same way; ``litellm`` and ``agno`` cover
                all the loggers of these libraries, ``digitalkin`` is ignored. For installed libraries only: a module's
                own loggers follow ``DIGITALKIN_LOG_MODULE_LEVEL``
            is_production: True forces the JSON format; otherwise ``DIGITALKIN_LOG_FORMAT`` decides
            configure_root: Whether to give the root logger the shared handler when it has none (default: True)

        Returns:
            logging.Logger: Configured logger instance

        Raises:
            ValueError: When a level name is unknown; nothing is set up then.
        """
        code_level = None if level is None else LoggerFactory._number(level)
        library_levels = {entry: LoggerFactory._number(each) for entry, each in (additional_loggers or {}).items()}
        settings = get_logging_settings()
        levels = SourceFilter()
        console = LoggerFactory._console
        if console is None:
            console = logging.StreamHandler(sys.stdout)
            log_format = settings.resolve_format()
            is_text = log_format is LogFormat.TEXT or (log_format is LogFormat.AUTO and sys.stdout.isatty())
            console.setFormatter(TextFormatter() if is_text else JSONFormatter())
            console.addFilter(levels)
            console.addFilter(RequestIdLogFilter())
            LoggerFactory._console = console
        if is_production:
            console.setFormatter(JSONFormatter())

        if configure_root:
            root = logging.getLogger()
            if not root.handlers:
                root.addHandler(console)
            if console in root.handlers:
                root.setLevel(logging.WARNING if levels.libs_level is None else levels.libs_level)

        families = {
            "agno": ("agno", "agno-team", "agno-workflow"),
            "litellm": ("litellm", "LiteLLM", "LiteLLM Router", "LiteLLM Proxy"),
        }
        for entry, entry_level in library_levels.items():
            if entry.partition(".")[0] == "digitalkin":
                continue
            for library in families.get(entry, (entry,)):
                SourceFilter.library_levels[library] = entry_level
                logging.getLogger(library).setLevel(entry_level if levels.libs_level is None else levels.libs_level)

        SourceFilter.module_levels[name] = code_level
        SourceFilter.origin.cache_clear()

        logger = logging.getLogger(name)
        module_level = levels.sdk_level if code_level is None else code_level
        logger.setLevel(min(levels.sdk_level, module_level if levels.module_level is None else levels.module_level))
        if not logger.handlers:
            logger.addHandler(console)
            logger.propagate = False

        LoggerFactory.add_file_handler(logger)

        LoggerFactory._warn_once(levels)

        return logger


logger = LoggerFactory.setup_logger("digitalkin")

# Backwards-compatible re-exports for modules that import these directly. Aliases to the
# staticmethods, identical behaviour.
setup_logger = LoggerFactory.setup_logger
add_file_handler = LoggerFactory.add_file_handler
