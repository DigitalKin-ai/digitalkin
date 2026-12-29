"""What a task sends to its client, for the debug log."""

import re
from itertools import pairwise
from typing import Any

from pydantic import BaseModel

from digitalkin.debug_value import DebugValue
from digitalkin.logger import logger


class OutputTrace:
    """Tell at debug each output of a task, without a line per piece of a stream.

    The pieces of an AG-UI text, reasoning or tool call are assembled and told with the event that ends it. In a row of
    outputs of the same kind (a module that streams its own protocol), the first is told at once and the next ones
    together, their text assembled, when another kind comes, the stream ends or 100 wait. Built only when debug is on.
    """

    __slots__ = ("_extra", "_kind", "_pieces", "_row")

    def __init__(self, extra: dict[str, str]) -> None:
        """Start a trace.

        Args:
            extra: Ids of the task, put on each line.
        """
        self._extra = extra
        self._kind: tuple[Any, Any] | None = None
        self._row: list[Any] = []
        self._pieces: dict[str, list[str]] = {}

    def add(self, seq: int, output: BaseModel, data: dict[str, Any]) -> None:
        """Tell one output, or keep it for the line that ends its row.

        Args:
            seq: Its seq in the stream.
            output: The output.
            data: The same output, dumped.
        """
        root = data.get("root")
        root = root if isinstance(root, dict) else data
        event = root.get("event")
        event = event if isinstance(event, dict) else {}
        # An AG-UI event is dumped under its camelCase names.
        part = str(event.get("messageId") or event.get("toolCallId") or "")
        if part and isinstance(event.get("delta"), str):
            self._pieces.setdefault(part, []).append(event["delta"])
            return
        kind = (root.get("protocol"), event.get("type"))
        if kind == self._kind and part not in self._pieces:
            self._row.append(output.__dict__.get("root", output))
            if len(self._row) >= 100:  # ruff: ignore[magic-value-comparison]
                self._tell_row()
            return
        self._tell_row()
        self._kind = kind
        shown = output.__dict__.get("root", output)
        if part in self._pieces:
            logger.debug(
                "Output %d sent to the client: %s, which ends %s",
                seq,
                DebugValue(shown),
                DebugValue("".join(self._pieces.pop(part))),
                extra=self._extra,
            )
        else:
            logger.debug("Output %d sent to the client: %s", seq, DebugValue(shown), extra=self._extra)

    def _tell_row(self) -> None:
        """Tell the outputs kept since the first of their kind."""
        if self._row:
            row, self._row = self._row, []
            logger.debug(
                "Then %d more of the same kind, assembled: %s",
                len(row),
                DebugValue(lambda: self._assembled(row)),
                extra=self._extra,
            )

    @staticmethod
    def _assembled(row: list[Any]) -> Any:
        """Join the outputs of a row, so that the text a module streams piece by piece reads whole.

        Args:
            row: The outputs.

        Returns:
            The last output, each text that changes along the row joined, one it no longer holds included. The last one
            alone stands for a text that repeats what precedes it (a module that sends its whole text again each time),
            a date, an id or a state.
        """
        fields = [output.__dict__ if isinstance(output, BaseModel) else output for output in row]
        if not all(isinstance(held, dict) for held in fields):
            return row[-1]
        joined: dict[str, str] = {}
        for name in dict.fromkeys(name for held in fields for name in held):
            if re.search(r"(?:^|_)(?:at|id|date|time|timestamp|protocol|status|state|type|kind|role|name)$", name):
                continue
            texts = [text for held in fields if isinstance(text := held.get(name), str) and text]
            if texts:
                whole = all(after.startswith(before) for before, after in pairwise(texts))
                joined[name] = texts[-1] if whole else "".join(texts)
        return row[-1].model_copy(update=joined) if isinstance(row[-1], BaseModel) else {**row[-1], **joined}

    def close(self) -> None:
        """Tell what is left at the end of the stream, a text cut before its end included."""
        self._tell_row()
        for part, pieces in self._pieces.items():
            logger.debug(
                "Sent to the client in %s, never ended: %s", part, DebugValue("".join(pieces)), extra=self._extra
            )
        self._pieces.clear()
