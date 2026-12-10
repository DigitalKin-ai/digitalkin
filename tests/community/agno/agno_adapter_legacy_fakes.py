"""Retired fake-agno helpers, kept only for ``tests/performances/test_agui_hot_path.py``.

The adapter tests no longer use them: they drive ``AgnoStreamAdapter`` with agno's own event
dataclasses (``tests/community/agno/agno_adapter_events.py``). These fakes differ from agno in ways
that hid defects: ``event`` is an enum member (agno sends the enum *value*, a plain ``str``), every
event carries a ``timestamp`` attribute agno never sets, and a tool error keeps its text in
``content`` (agno uses ``error``). ``tests/community/agno/test_agno_adapter.py`` serves these names
through a module ``__getattr__`` so the performance tests keep importing them from there.
"""

from __future__ import annotations

import sys
import types
from enum import Enum
from typing import Any

import pytest


class _FakeRunEvent(str, Enum):
    """Mirror of ``agno.run.agent.RunEvent`` for tests."""

    run_started = "RunStarted"
    run_content = "RunContent"
    run_completed = "RunCompleted"
    run_error = "RunError"
    run_paused = "RunPaused"
    run_continued = "RunContinued"
    reasoning_started = "ReasoningStarted"
    reasoning_content_delta = "ReasoningContentDelta"
    reasoning_step = "ReasoningStep"
    reasoning_completed = "ReasoningCompleted"
    tool_call_started = "ToolCallStarted"
    tool_call_completed = "ToolCallCompleted"
    tool_call_error = "ToolCallError"
    custom_event = "CustomEvent"
    compaction_started = "CompactionStarted"
    compaction_completed = "CompactionCompleted"


class _FakeTeamRunEvent(str, Enum):
    """Mirror of ``agno.run.team.TeamRunEvent`` for tests."""

    run_started = "TeamRunStarted"
    run_content = "TeamRunContent"
    run_completed = "TeamRunCompleted"
    run_error = "TeamRunError"
    run_paused = "TeamRunPaused"
    run_continued = "TeamRunContinued"
    reasoning_started = "TeamReasoningStarted"
    reasoning_content_delta = "TeamReasoningContentDelta"
    reasoning_step = "TeamReasoningStep"
    reasoning_completed = "TeamReasoningCompleted"
    tool_call_started = "TeamToolCallStarted"
    tool_call_completed = "TeamToolCallCompleted"
    tool_call_error = "TeamToolCallError"
    custom_event = "TeamCustomEvent"


@pytest.fixture(autouse=True)
def fake_agno_modules() -> Any:
    """Install fake ``agno.run.agent`` and ``agno.run.team`` modules.

    Yields:
        Tuple ``(_FakeRunEvent, _FakeTeamRunEvent)`` for convenience.
    """
    saved = {k: sys.modules.get(k) for k in ("agno", "agno.run", "agno.run.agent", "agno.run.team")}

    agno_pkg = types.ModuleType("agno")
    agno_run_pkg = types.ModuleType("agno.run")
    agno_run_agent = types.ModuleType("agno.run.agent")
    agno_run_agent.RunEvent = _FakeRunEvent  # type: ignore[attr-defined]
    agno_run_team = types.ModuleType("agno.run.team")
    agno_run_team.TeamRunEvent = _FakeTeamRunEvent  # type: ignore[attr-defined]

    sys.modules["agno"] = agno_pkg
    sys.modules["agno.run"] = agno_run_pkg
    sys.modules["agno.run.agent"] = agno_run_agent
    sys.modules["agno.run.team"] = agno_run_team

    try:
        yield _FakeRunEvent, _FakeTeamRunEvent
    finally:
        for key, mod in saved.items():
            if mod is None:
                sys.modules.pop(key, None)
            else:
                sys.modules[key] = mod


_EVENT_DEFAULTS: dict[str, Any] = {
    "timestamp": 1234.5,
    "run_id": None,
    "session_id": None,
    "parent_run_id": None,
    "content": None,
    "reasoning_content": None,
    "citations": None,
    "tool": None,
    "tools": None,
    "requirements": None,
    "error_type": None,
    "team_name": None,
    "team_id": None,
    "agent_name": None,
    "agent_id": None,
}

_TOOL_DEFAULTS: dict[str, Any] = {
    "tool_call_id": None,
    "tool_name": None,
    "tool_args": None,
    "result": None,
    "tool_call_error": None,
}

_TOOL_EXEC_DEFAULTS: dict[str, Any] = {
    "tool_call_id": None,
    "tool_name": None,
    "tool_args": None,
    "external_execution_required": False,
    "result": None,
}


def _make_event(event: Any, **attrs: Any) -> types.SimpleNamespace:
    """Build a namespace mimicking an Agno event object with Pydantic-like defaults."""
    data = {**_EVENT_DEFAULTS, **attrs}
    return types.SimpleNamespace(event=event, **data)


def _make_tool(**attrs: Any) -> types.SimpleNamespace:
    """Build a namespace mimicking an Agno ``ToolExecution`` (for tool_call_* events)."""
    data = {**_TOOL_DEFAULTS, **attrs}
    return types.SimpleNamespace(**data)


def _make_tool_execution(**attrs: Any) -> types.SimpleNamespace:
    """Build a namespace mimicking an Agno ``ToolExecution`` attached to ``RunPausedEvent``."""
    data = {**_TOOL_EXEC_DEFAULTS, **attrs}
    return types.SimpleNamespace(**data)
