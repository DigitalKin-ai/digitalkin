"""Common part of the filters that keep the conversation out of what a library's own loggers print."""

import inspect
import logging
import sys
from abc import ABC, abstractmethod
from http import HTTPStatus
from types import CodeType, FrameType
from typing import ClassVar

from typing_extensions import override

from digitalkin.logger import SourceFilter
from digitalkin.models.events import RunErrorCode


class LibraryQuoteFilter(logging.Filter, ABC):
    """Rewrite the warnings and errors a library writes with a text that can quote the conversation.

    Attributes:
        PACKAGE: The library's top package.
        LOGGERS: Its loggers; a logger's filter does not see the records of its children.
        RELAYS: Modules of the library that log for their callers.
    """

    PACKAGE: ClassVar[str]
    LOGGERS: ClassVar[tuple[str, ...]]
    RELAYS: ClassVar[frozenset[str]] = frozenset()

    def __init__(self) -> None:
        """Read the levels set by the environment."""
        super().__init__()
        self._levels = SourceFilter()

    @classmethod
    def install(cls) -> None:
        """Put one filter on each logger of the library, in place of the one of an earlier import.

        It goes first: a filter of the library may format the record, which then no longer tells what it quotes.
        """
        installed = cls()
        for name in cls.LOGGERS:
            library = logging.getLogger(name)
            # By name: a reload makes another class.
            library.filters[:] = [
                installed,
                *(each for each in library.filters if type(each).__name__ != cls.__name__),
            ]

    @staticmethod
    def _handled(record: logging.LogRecord) -> BaseException | None:
        """Find the error a record is about.

        Args:
            record: The record.

        Returns:
            The error logged with the record, else the one being handled.
        """
        return record.exc_info[1] if record.exc_info else sys.exc_info()[1]

    @staticmethod
    def _name(error: BaseException) -> str:
        """Name an error for the log, without its text.

        Args:
            error: The error handled by the library.

        Returns:
            The type, with the SDK's code or the HTTP status when it carries one.
        """
        name = type(error).__name__
        bare = name
        if isinstance(error, BaseExceptionGroup):
            bare = f"{name} ({', '.join(type(member).__name__ for member in error.exceptions)})"
        code, status = vars(error).get("code"), vars(error).get("status_code")
        if isinstance(code, RunErrorCode):
            return f"{bare} {code.value}"
        # Statuses nobody answered: litellm's and agno's own defaults.
        if (
            not isinstance(status, int)
            or name in {"APIConnectionError", "MidStreamFallbackError", "Timeout"}
            or (name == "ModelProviderError" and status == HTTPStatus.BAD_GATEWAY)
        ):
            return bare
        return f"{bare} (status {int(status)})"

    @staticmethod
    def _fixed(record: logging.LogRecord, code: CodeType) -> str:
        """Find the start of a line that quotes nothing.

        The fixed part of an f-string is a constant of the function that writes it: no variable can be in it.

        Args:
            record: The record.
            code: The function of the library that wrote it.

        Returns:
            The longest constant the line starts with, up to its first argument; the logger and the function when the
            line starts with a value.
        """
        text = str(record.msg)
        starts = (each for each in code.co_consts if isinstance(each, str) and text.startswith(each))
        fixed = max(starts, key=len, default="")
        if record.args:
            fixed = fixed.partition("%")[0]
        return fixed.rstrip(" :='\"([#") or f"{record.name} reports a problem in {code.co_name}"

    @abstractmethod
    def _rewrite(self, record: logging.LogRecord, frame: FrameType) -> bool:
        """Leave the quoted text out of a record.

        Args:
            record: The record.
            frame: The call of the library's function that wrote it.

        Returns:
            False when the failure is told elsewhere.
        """

    @override
    def filter(self, record: logging.LogRecord) -> bool:
        """Leave out of a warning or an error of the library what can quote the conversation.

        The record is changed in place, for every handler. A record that does not come from the library's code, or any
        record when ``DIGITALKIN_LOG_LIBS_LEVEL`` is ``DEBUG``, is left as it is. A level written in a module's code
        (``additional_loggers``) does not count: only who runs the process can ask for the content.

        Args:
            record: A record of one of the library's loggers.

        Returns:
            False for the report of a failure told elsewhere.
        """
        libs_level = self._levels.libs_level
        if record.levelno < logging.WARNING or (libs_level is not None and libs_level <= logging.DEBUG):
            return True
        try:
            frame = inspect.currentframe()
            while frame is not None and (
                (module := frame.f_globals.get("__name__")) in {__name__, "logging"} or module in self.RELAYS
            ):
                frame = frame.f_back
            if frame is None or not f"{frame.f_globals.get('__name__')}.".startswith(f"{self.PACKAGE}."):
                return True
            return self._rewrite(record, frame)
        except Exception:
            record.msg, record.args = f"{self.PACKAGE} reports a problem that cannot be read", None
            record.exc_info = record.exc_text = None
            return True
