"""Fixtures of the mixins slice: a recorded wire, a real context, and a clean run registry."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pytest

from digitalkin.logger import logger as sdk_logger
from digitalkin.mixins.agui_mixin import AgUiRunState
from tests.mixins.agui_harness import Contexts, Wire

if TYPE_CHECKING:
    from collections.abc import Iterator

    from digitalkin.models.module.module_context import ModuleContext


@pytest.fixture(autouse=True)
def _clean_run_registry() -> Iterator[None]:
    """``AgUiRunState`` keeps open and closed runs on the class: no test inherits another's.

    Yields:
        Nothing; the registry is emptied before and after the test.
    """
    AgUiRunState._open.clear()
    AgUiRunState._closed_at.clear()
    yield
    AgUiRunState._open.clear()
    AgUiRunState._closed_at.clear()


@pytest.fixture
def wire() -> Wire:
    """What the stream consumer receives."""
    return Wire()


@pytest.fixture
def ctx(wire: Wire) -> ModuleContext:
    """A real ``ModuleContext`` (task ``task-1``, mission ``missions:m1``) writing to ``wire``."""
    return Contexts.build(wire)


class _Records(logging.Handler):
    """Keeps every record the SDK logger emits, whatever its propagation settings."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)

    def messages(self, level: int = logging.DEBUG) -> list[str]:
        """Formatted messages at or above ``level``, in order."""
        return [record.getMessage() for record in self.records if record.levelno >= level]


@pytest.fixture
def sdk_log() -> Iterator[_Records]:
    """Records of the SDK logger (``digitalkin.logger.logger``) during the test.

    Yields:
        The handler holding the records.
    """
    handler = _Records()
    previous = sdk_logger.level
    sdk_logger.addHandler(handler)
    sdk_logger.setLevel(logging.DEBUG)
    yield handler
    sdk_logger.removeHandler(handler)
    sdk_logger.setLevel(previous)
