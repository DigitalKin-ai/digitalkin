"""The SDK log as it is written, split between what a production run shows and what debug adds."""

import logging
from types import TracebackType
from typing import Self

from digitalkin.debug_value import DebugValue


class WrittenLog(logging.Handler):
    """Every record of the SDK logger, formatted at once with its traceback."""

    def __init__(self, level: int = logging.DEBUG) -> None:
        """Open the capture.

        Args:
            level: Level given to the SDK logger, as ``DIGITALKIN_LOG_LEVEL`` would.
        """
        super().__init__(level=level)
        self.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        self.records: list[logging.LogRecord] = []
        self.lines: list[tuple[int, str]] = []
        self._sdk = logging.getLogger("digitalkin")
        self._before = self._sdk.level

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the record and its text."""
        record.exc_text = None
        self.records.append(record)
        self.lines.append((record.levelno, self.format(record)))
        # The text is cached on the record: another handler may format tracebacks its own way.
        record.exc_text = None

    def __enter__(self) -> Self:
        """Start the capture.

        Returns:
            The capture.
        """
        self._before = self._sdk.level
        self._sdk.addHandler(self)
        self._sdk.setLevel(self.level)
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Stop the capture and give the logger its level back."""
        self._sdk.removeHandler(self)
        self._sdk.setLevel(self._before)

    @staticmethod
    def hides_content(record: logging.LogRecord) -> bool:
        """Filter of a test about the rest of the log: drop the debug lines that show content on purpose.

        Content may only be shown at debug, through ``DebugValue``: the lines kept must hold none.

        Args:
            record: The record written.

        Returns:
            False for a line to drop.
        """
        args = record.args if isinstance(record.args, tuple) else ()
        shows = record.msg == "Failure in full, with its causes" or any(isinstance(arg, DebugValue) for arg in args)
        return record.levelno > logging.DEBUG or not shows

    @property
    def visible(self) -> str:
        """What is written at the default level: info and above."""
        return "\n".join(text for level, text in self.lines if level >= logging.INFO)

    @property
    def failures(self) -> str:
        """The warnings and errors."""
        return "\n".join(text for level, text in self.lines if level >= logging.WARNING)

    @property
    def debug(self) -> str:
        """What only debug writes."""
        return "\n".join(text for level, text in self.lines if level < logging.INFO)

    @property
    def text(self) -> str:
        """Everything."""
        return "\n".join(text for _, text in self.lines)
