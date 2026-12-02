"""Stable codes for in-band ``stream.error`` sentinels.

Consumers can switch on the code without parsing the free-form ``message``
field; bench/observability tools aggregate by code. ``NOT_FOUND`` covers both an
unknown setup and an unknown task.
"""

from __future__ import annotations

from enum import Enum, StrEnum


class StreamErrorCode(StrEnum):
    """Codes carried in ``stream.error.code``; a value is never renamed or given another meaning."""

    DIAL_BACK_UNREACHABLE = "DIAL_BACK_UNREACHABLE"
    DIAL_BACK_RPC_ERROR = "DIAL_BACK_RPC_ERROR"
    DIAL_BACK_INTERNAL = "DIAL_BACK_INTERNAL"
    DIAL_BACK_NO_QUERY = "DIAL_BACK_NO_QUERY"
    DIAL_BACK_IDLE_TIMEOUT = "DIAL_BACK_IDLE_TIMEOUT"
    STREAM_IDLE_TIMEOUT = "STREAM_IDLE_TIMEOUT"
    REDIS_UNAVAILABLE = "REDIS_UNAVAILABLE"
    MODULE_RUNTIME_ERROR = "MODULE_RUNTIME_ERROR"
    INPUT_VALIDATION_ERROR = "INPUT_VALIDATION_ERROR"
    SETUP_VALIDATION_ERROR = "SETUP_VALIDATION_ERROR"
    SETUP_ACCESS_DENIED = "SETUP_ACCESS_DENIED"
    INVALID_ARGUMENT = "INVALID_ARGUMENT"
    NOT_FOUND = "NOT_FOUND"
    SETUP_ACCESS_CHECK_FAILED = "SETUP_ACCESS_CHECK_FAILED"
