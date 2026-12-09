"""A user message sent with the frontend tool results reaches the model after them (DEV-1113).

The user answers in the chat instead of the widget: the front sends the widget's (cancelled) tool result,
then the message. Runs a real agno ``Agent`` through :class:`AgnoHitlRunner`, reusing the litellm stand-in of
``test_hitl_kept_request``.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from ag_ui.core.types import ToolMessage, UserMessage

from tests.community.agno.test_hitl_kept_request import _ASK_FORM, _Client, _runner, _runs, _send, _Storage

pytestmark = pytest.mark.unit


async def _resume(*messages: Any, message: str | None = None) -> tuple[_Client, _Storage]:
    storage, client = _Storage(), _Client("tool_calls", "stop")
    runner = _runner(client, storage)
    assert await runner.run("Remplis le formulaire", send=_send, thread_id="t1", agui_tools=_ASK_FORM) is not None

    answer = SimpleNamespace(thread_id="t1", run_id="r2", messages=list(messages), tools=_ASK_FORM)
    assert await runner.handle_agui_input(answer, send=_send, message=message) is None  # type: ignore[arg-type]
    return client, storage


_CANCELLED = ToolMessage(id="tm1", tool_call_id="call-ask", content='{"cancelled": true}')


async def test_the_model_reads_the_user_message_after_the_tool_result() -> None:
    client, _ = await _resume(_CANCELLED, UserMessage(id="u1", content="ORNITHORYNQUE-47"))

    resumed = client.requests[1]
    assert [m["role"] for m in resumed[-3:]] == ["assistant", "tool", "user"]
    assert resumed[-2]["tool_call_id"] == "call-ask"
    assert "ORNITHORYNQUE-47" in str(resumed[-1]["content"])
    assert sum(m["role"] == "tool" for m in resumed) == 1, "Agno does not answer the call a second time"


async def test_the_user_message_enters_the_history() -> None:
    _, storage = await _resume(_CANCELLED, UserMessage(id="u1", content="ORNITHORYNQUE-47"))

    users = [m["content"] for run in _runs(storage) for m in run.get("messages") or [] if m["role"] == "user"]
    assert "ORNITHORYNQUE-47" in users
    assert ("paused_runs", "t1") not in storage.records


async def test_the_archetype_prompt_is_what_the_model_reads() -> None:
    client, _ = await _resume(
        _CANCELLED, UserMessage(id="u1", content="résume-le"), message="résume-le\n[file: ORNITHORYNQUE-47.pdf]"
    )

    assert "ORNITHORYNQUE-47.pdf" in str(client.requests[1][-1]["content"])


async def test_a_resume_with_tool_results_only_adds_no_user_message() -> None:
    client, _ = await _resume(ToolMessage(id="tm1", tool_call_id="call-ask", content="42"))

    assert [m["role"] for m in client.requests[1][-2:]] == ["assistant", "tool"]
