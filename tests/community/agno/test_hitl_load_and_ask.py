"""One paused turn holding a ``load_manager`` call and a frontend tool call, through a real agno run.

The runner resolves the load itself while the other call waits on the front. The front must see the load
answered, and the resumed run must read the user's message and the connections of its own turn.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from ag_ui.core import Context as AgUiContext
from ag_ui.core import RunAgentInput, ToolMessage, UserMessage
from ag_ui.core import Tool as AgUiTool
from agno.agent import Agent
from agno.media import Image
from agno.models.message import Message as AgnoMessage
from agno.models.response import ModelResponse
from agno.team import Team
from agno.tools.function import ToolResult

from digitalkin.community.agno import AguiTools
from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG, AgnoHitlRunner
from digitalkin.mixins.agui_mixin import AgUiMixin
from tests.community.agno.agno_adapter_events import ScriptedModel, Wire, WireStorage
from tests.community.agno.test_agui_stream_invariants import StreamValidator
from tests.community.agno.test_connection_catalog import restoring_loader, toolset
from tests.community.agno.toolkits.toolkit_world import LoadRig

pytestmark = [pytest.mark.comp_community, pytest.mark.regression]

LOAD = {
    "id": "call-load",
    "type": "function",
    "function": {
        "name": "load_manager",
        "arguments": json.dumps({"action": {"action": "tool", "setup_id": "setups:rag"}}),
    },
}
ASK = {"id": "call-ask", "type": "function", "function": {"name": "ask_form", "arguments": "{}"}}


@pytest.fixture(autouse=True)
def _scratch_cwd(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` writes beside the working directory: keep it out of the repo."""
    monkeypatch.chdir(tmp_path)


class Host(AgUiMixin):
    """The mixin, hosted as a module hosts it."""


class Chat:
    """A conversation whose model plays ``turns`` of tool calls, then answers in text."""

    def __init__(self, loader: Any, turns: list[list[dict[str, Any]]], *, team: bool = False) -> None:
        """Build the agent or team around ``loader``, bound to the live tools list."""
        self.turns = list(turns)
        self.seen: list[list[tuple[str, str]]] = []
        self.wire = Wire(WireStorage(dict(HITL_STORAGE_CONFIG)))
        self.host = Host()
        self.base: list[Any] = [loader]
        loader.bind_tools(self.base)
        tools = AguiTools.make_tools_factory(self.base)
        model = ScriptedModel(self._reply)
        agent: Agent | Team = (
            Team(id="lead", members=[], model=model, tools=tools, cache_callables=False, telemetry=False)
            if team
            else Agent(id="ada", model=model, tools=tools, cache_callables=False, telemetry=False)
        )
        self.runner = AgnoHitlRunner(agent=agent, storage=self.wire.storage, tool_loader=loader)

    def _reply(self, messages: list[AgnoMessage], _tools: list[str]) -> ModelResponse:
        self.seen.append([(message.role, str(message.content)) for message in messages])
        if self.turns:
            return ModelResponse(role="assistant", tool_calls=self.turns.pop(0))
        return ModelResponse(role="assistant", content="ok")

    @staticmethod
    def draw() -> ToolResult:
        """Draw an image.

        Returns:
            The image, which agno hands to the model in a user message of its own.
        """
        return ToolResult(content="drawn", images=[Image(content=b"\x89PNG", mime_type="image/png")])

    async def say(self, *messages: Any, connections: tuple[str, ...] = (), title: str = "") -> list[dict[str, Any]]:
        """Send one front input; ``title`` is added to the title of every connection.

        Returns:
            The AG-UI events it produced.
        """
        before = len(self.wire.events)
        lines = [
            {"connection_id": cid, "provider": "linear_mcp", "title": cid.upper() + title, "tools": ["a"], "tool_count": 1}
            for cid in connections
        ]

        async def send(event: Any) -> None:
            await self.host.send_message(self.wire.context, event)

        await self.runner.handle_agui_input(
            RunAgentInput(
                thread_id="t1",
                run_id="r1",
                state={},
                messages=list(messages),
                tools=[AgUiTool(name="ask_form", description="Ask", parameters={"type": "object", "properties": {}})],
                context=[AgUiContext(description="connection_tools", value=json.dumps(lines))],
                forwarded_props={},
            ),
            send=send,
            context=self.wire.context,
        )
        return self.wire.events[before:]


@pytest.mark.parametrize("team", [False, True], ids=["agent", "team"])
@pytest.mark.parametrize("turns", [[[LOAD, ASK]], [[LOAD], [ASK]]], ids=["same-turn", "one-after-the-other"])
class TestLoadThenAsk:
    async def test_the_front_sees_the_load_answered_and_only_the_question_pending(
        self, turns: list[list[dict[str, Any]]], team: bool
    ) -> None:
        chat = Chat((await LoadRig().populate()).loader, turns, team=team)

        events = await chat.say(UserMessage(id="u1", content="go"))

        assert StreamValidator.violations(events) == []
        results = [event for event in events if event["type"] == "TOOL_CALL_RESULT"]
        assert [event["toolCallId"] for event in results] == ["call-load"]
        assert json.loads(results[0]["content"])["output"]["status"] == "loaded"
        assert events[-1]["outcome"] == {"type": "success", "pendingToolCallIds": ["call-ask"]}

    async def test_a_user_who_answers_in_the_chat_is_read(self, turns: list[list[dict[str, Any]]], team: bool) -> None:
        chat = Chat((await LoadRig().populate()).loader, turns, team=team)
        await chat.say(UserMessage(id="u1", content="go"))

        await chat.say(
            ToolMessage(id="t1", tool_call_id="call-ask", content="cancelled"),
            UserMessage(id="u2", content="TOURNESOL-82"),
        )

        assert chat.seen[-1][-2:] == [("tool", "cancelled"), ("user", "TOURNESOL-82")]
        loads = [content for role, content in chat.seen[-1] if role == "tool" and "loaded" in content]
        assert len(loads) == 1, "the load's result reaches the model once"


@pytest.mark.parametrize("team", [False, True], ids=["agent", "team"])
@pytest.mark.parametrize("image_first", [True, False])
async def test_a_user_message_is_read_after_an_image_drawn_in_the_paused_turn(image_first: bool, team: bool) -> None:
    """Agno puts the image in a user message after the tool results: they stay together, the user's comes last."""
    draw = {"id": "call-draw", "type": "function", "function": {"name": "draw", "arguments": "{}"}}
    chat = Chat((await LoadRig().populate()).loader, [[draw, ASK] if image_first else [ASK, draw]], team=team)
    chat.base.append(Chat.draw)
    await chat.say(UserMessage(id="u1", content="go"))

    await chat.say(
        ToolMessage(id="t1", tool_call_id="call-ask", content="cancelled"),
        UserMessage(id="u2", content="TOURNESOL-82"),
    )

    assert chat.seen[-1][-4:] == [
        ("tool", "drawn"),
        ("tool", "cancelled"),
        ("user", "The tool call above generated the attached media."),
        ("user", "TOURNESOL-82"),
    ]


@pytest.mark.parametrize("team", [False, True], ids=["agent", "team"])
class TestConnectionsOfAResumedRun:
    """The paused run's stored system message names the connections of the turn that paused."""

    @staticmethod
    async def resumed(
        before: tuple[str, ...], after: tuple[str, ...], *, team: bool, title: str = ""
    ) -> tuple[str, str]:
        """Pause with ``before`` offered, answer with ``after`` offered.

        Returns:
            The system messages of the paused and of the resumed model call.
        """
        chat = Chat(restoring_loader(["c1"], toolset("c1", ["a"]))[0], [[ASK]], team=team)
        await chat.say(UserMessage(id="u1", content="go"), connections=before, title=title)
        chat.base[1:] = []  # a new message is a new module instance
        await chat.say(ToolMessage(id="t1", tool_call_id="call-ask", content="yes"), connections=after, title=title)
        paused, answered = ([text for role, text in call if role == "system"] for call in chat.seen)
        assert len(paused) == len(answered) == 1
        return paused[0], answered[0]

    async def test_a_connection_switched_off_meanwhile_is_named_as_gone(self, team: bool) -> None:
        paused, answered = await self.resumed(("c1", "c2"), ("c2",), team=team)

        assert "connection_id c1)" in paused
        assert "connection_id c1)" not in answered
        assert "connection_id c2)" in answered
        assert "their functions are gone: connection_id c1." in answered

    @pytest.mark.parametrize("title", [" Budget $$", " {agui_tools}", " ${agui_tools}"])
    async def test_a_title_agno_would_rewrite_does_not_keep_the_old_list(self, team: bool, title: str) -> None:
        """Agno substitutes ``$`` and ``{name}`` in the prompt: the saved list must still be found in it."""
        paused, answered = await self.resumed(("c1", "c2"), ("c2",), team=team, title=title)

        assert "connection_id c1)" in paused
        assert "connection_id c1)" not in answered
        assert answered.count("connection_id c2)") == 1

    async def test_a_connection_switched_on_meanwhile_is_listed(self, team: bool) -> None:
        _, answered = await self.resumed(("c1",), ("c1", "c2"), team=team)

        assert answered.count("connection_id c1)") == 1
        assert "connection_id c2)" in answered

    async def test_the_same_connections_leave_the_prompt_as_it_was(self, team: bool) -> None:
        """The prompt cache holds on the system message: it must not move for nothing."""
        paused, answered = await self.resumed(("c1",), ("c1",), team=team)

        assert answered == paused
