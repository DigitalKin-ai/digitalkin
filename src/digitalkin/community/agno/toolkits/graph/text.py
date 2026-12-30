"""Input hardening and output clipping of the graph toolkit."""

from __future__ import annotations

import unicodedata
from enum import StrEnum
from typing import Any

from pydantic import BaseModel

from digitalkin.community.agno.toolkits.graph.models import ProblemOut
from digitalkin.exceptions import DigitalKinError
from digitalkin.logger import logger


class InvalidReason(StrEnum):
    """Why an input is refused before any call."""

    CHANGE_MALFORMED = "CHANGE_MALFORMED"
    CONSTRAINT_INCOMPLETE = "CONSTRAINT_INCOMPLETE"
    EMPTY_TERM = "EMPTY_TERM"
    GRAPH_ID_INVALID = "GRAPH_ID_INVALID"
    GRAPHS_REQUIRED = "GRAPHS_REQUIRED"
    INVALID_IRI = "INVALID_IRI"
    IRI_CONVENTION = "IRI_CONVENTION"
    LITERAL_FORMAT = "LITERAL_FORMAT"
    LONE_SURROGATE = "LONE_SURROGATE"
    NO_CHANGE = "NO_CHANGE"
    NO_TYPED_ENTITY = "NO_TYPED_ENTITY"
    OUT_OF_RANGE = "OUT_OF_RANGE"
    QUERY_AMBIGUOUS = "QUERY_AMBIGUOUS"
    RULES_INVALID = "RULES_INVALID"
    SETUP_SCOPE_UNAVAILABLE = "SETUP_SCOPE_UNAVAILABLE"
    SOURCE_REQUIRED = "SOURCE_REQUIRED"
    UNKNOWN_PREFIX = "UNKNOWN_PREFIX"


class InvalidInputError(DigitalKinError, ValueError):
    """An input string cannot be written to the graph (lone surrogate, bad value).

    Attributes:
        reason: Why the input is refused.
        field: Name of the argument at fault.
        hints: Corrective suggestions.
        value: The text at fault, when one is.
        problems: Every refused operation of the call, when they were collected.
    """

    def __init__(
        self,
        reason: InvalidReason,
        field: str,
        message: str,
        hints: list[str] | None = None,
        *,
        value: str | None = None,
    ) -> None:
        """Build the error.

        Args:
            reason: Short machine-readable cause (``LONE_SURROGATE``, ``UNKNOWN_PREFIX``...).
            field: Name of the argument at fault.
            message: Static explanation (never a graph value).
            hints: Corrective suggestions.
            value: The text at fault (shown clipped in ``problems``, never in the message).
        """
        super().__init__(message)
        self.reason = reason
        self.field = field
        self.hints = hints or []
        self.value = value
        self.problems: list[ProblemOut] = []


class Problems:
    """The refused operations of one call, reported together instead of stopping at the first."""

    def __init__(self) -> None:
        """Start with none."""
        self.first: InvalidInputError | None = None
        self.items: list[ProblemOut] = []

    def add(self, error: InvalidInputError, operation: int | None, field: str, predicate: str | None = None) -> None:
        """Record one refused operation.

        Args:
            error: The refusal.
            operation: Index of the operation in the patch, when it has one.
            field: Path of the input at fault, e.g. ``add_triples[2].object``.
            predicate: The predicate the agent wrote, when the operation has one.
        """
        self.first = self.first or error
        self.items.append(
            ProblemOut(
                operation=operation,
                field=field,
                predicate=Clip.text(predicate) if predicate else None,
                value=Clip.text(error.value) if error.value is not None else None,
                reason=error.reason,
                detail=Clip.text(str(error)),
                hints=[Clip.text(h) for h in error.hints],
            )
        )

    def raise_any(self) -> None:
        """Raise the first refusal, carrying every problem, when there is one.

        Raises:
            InvalidInputError: The first refusal, its ``problems`` listing every refused operation.
        """
        if self.first is None:
            return
        # TODO(validate): GRAPH-TOOLKIT-ALL-PROBLEMS every refused operation of a call is listed in problems
        logger.info(
            "[VALIDATE GRAPH-TOOLKIT-ALL-PROBLEMS] %d operation(s) refused: %s",
            len(self.items),
            [p.field for p in self.items],
        )
        self.first.problems = self.items
        raise self.first


class InputGuard:
    """Refuses lone surrogates and NFC-normalizes every string the agent sends."""

    @classmethod
    def clean(cls, value: Any, field: str = "input") -> Any:
        """Return ``value`` with every string NFC-normalized, recursing through lists, dicts and models.

        Args:
            value: A tool argument.
            field: Name of the argument, for the error.

        Returns:
            The same structure with normalized strings.

        Raises:
            InvalidInputError: ``LONE_SURROGATE`` when a string cannot be encoded as UTF-8.
        """
        if isinstance(value, str):
            try:
                value.encode("utf-8")
            except UnicodeEncodeError as error:
                msg = (
                    f"'{field}' holds a lone surrogate (U+{ord(value[error.start]):04X} at index {error.start}) "
                    "that UTF-8 cannot encode; nothing was written"
                )
                raise InvalidInputError(
                    InvalidReason.LONE_SURROGATE,
                    field,
                    msg,
                    ["resend the text without the unpaired surrogate character"],
                ) from error
            return unicodedata.normalize("NFC", value)
        if isinstance(value, list):
            return [cls.clean(v, field) for v in value]
        if isinstance(value, dict):
            return {cls.clean(k, field): cls.clean(v, field) for k, v in value.items()}
        if isinstance(value, BaseModel):
            return type(value).model_validate(cls.clean(value.model_dump(), field))
        return value


class Clip:
    """Cuts graph values before the agent sees them (untrusted, possibly huge)."""

    LIMIT = 500

    @classmethod
    def text(cls, value: str, limit: int | None = None) -> str:
        """Cut a string, ending it with ``…(+n)`` where ``n`` characters were dropped.

        Args:
            value: The graph text.
            limit: Maximum characters kept (default 500).

        Returns:
            The text, unchanged when short enough.
        """
        size = limit or cls.LIMIT
        return value if len(value) <= size else f"{value[:size]}…(+{len(value) - size})"

    @classmethod
    def data(cls, value: Any) -> Any:
        """Cut every string of a nested JSON-like structure.

        Args:
            value: Dicts, lists and scalars.

        Returns:
            The same structure with clipped strings.
        """
        if isinstance(value, str):
            return cls.text(value)
        if isinstance(value, list):
            return [cls.data(v) for v in value]
        if isinstance(value, dict):
            return {k: cls.data(v) for k, v in value.items()}
        return value
