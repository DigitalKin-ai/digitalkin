"""Input hardening and output clipping of the graph toolkit."""

from __future__ import annotations

import unicodedata
from enum import StrEnum
from typing import Any

from pydantic import BaseModel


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
    QUERY_AMBIGUOUS = "QUERY_AMBIGUOUS"
    RULES_INVALID = "RULES_INVALID"
    SETUP_SCOPE_UNAVAILABLE = "SETUP_SCOPE_UNAVAILABLE"
    SOURCE_REQUIRED = "SOURCE_REQUIRED"
    UNKNOWN_PREFIX = "UNKNOWN_PREFIX"


class InvalidInputError(ValueError):
    """An input string cannot be written to the graph (lone surrogate, bad value).

    Attributes:
        reason: Why the input is refused.
        field: Name of the argument at fault.
        hints: Corrective suggestions.
    """

    def __init__(self, reason: InvalidReason, field: str, message: str, hints: list[str] | None = None) -> None:
        """Build the error.

        Args:
            reason: Short machine-readable cause (``LONE_SURROGATE``, ``UNKNOWN_PREFIX``...).
            field: Name of the argument at fault.
            message: Static explanation (never a graph value).
            hints: Corrective suggestions.
        """
        super().__init__(message)
        self.reason = reason
        self.field = field
        self.hints = hints or []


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
