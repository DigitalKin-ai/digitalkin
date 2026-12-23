"""AgnoHitlRunner with an agno ``Team`` host: leader pauses, member loads, and what the leader reads back.

Every team, leader and member here is agno's own; only the LLM replies are scripted
(:class:`ScriptedModel`). A member's ``load_manager`` call runs a real :class:`LoadManager` against a
mission registry (``LoadRig``) whose remote tool module answers in protobuf. A paused run is kept in a
:class:`WireStorage`, so a resume reads back what crossed the ``Struct`` round trip.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any

import pytest
from ag_ui.core import RunAgentInput, ToolMessage, UserMessage
from ag_ui.core.types import Tool as AgUiTool
from agno.agent import Agent
from agno.db.in_memory import InMemoryDb
from agno.models.message import Message
from agno.models.response import ModelResponse, ToolExecution
from agno.run.agent import RunCompletedEvent as AgentRunCompleted
from agno.run.requirement import RunRequirement
from agno.run.team import RunCompletedEvent as TeamRunCompleted
from agno.run.team import TeamRunOutput
from agno.team import Team
from agno.tools import tool

from digitalkin.community.agno import AgnoHitlRunner, AguiTools
from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG
from digitalkin.community.agno.module_toolkit import ModuleToolkit
from digitalkin.community.agno.toolkits import LoadManager
from digitalkin.models.events import RunErrorCode
from tests.community.agno.agno_adapter_events import ScriptedModel, Trace, WireStorage
from tests.community.agno.toolkits.toolkit_world import LoadRig

if TYPE_CHECKING:
    from collections.abc import Callable

    from agno.run import RunContext

    from digitalkin.models.events import BaseAgentRunEvent

pytestmark = [pytest.mark.comp_community]


@pytest.fixture(autouse=True)
def _scratch_cwd(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` (behind ``LoadRig``) writes beside the working directory: keep it out of the repo."""
    monkeypatch.chdir(tmp_path)


class Crew:
    """A real team whose analyst member loads a tool through its own loader, and its runner."""

    DELEGATE = "delegate_task_to_member"
    SEARCH = "document_search__search_documents"

    @staticmethod
    def call(*calls: tuple[str, dict[str, Any], str]) -> ModelResponse:
        """A model reply asking for tool calls, in order.

        Returns:
            The reply.
        """
        return ModelResponse(
            role="assistant",
            tool_calls=[
                {"id": call_id, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}
                for name, arguments, call_id in calls
            ],
        )

    @staticmethod
    def answered(messages: list[Message], tool_name: str) -> list[Any]:
        """The results the model was given for one tool, in order.

        Returns:
            Their contents.
        """
        return [message.content for message in messages if message.role == "tool" and message.tool_name == tool_name]

    @staticmethod
    def analyst(setups: tuple[str, ...]) -> Callable[[list[Message], list[str]], ModelResponse]:
        """The analyst's model: load each setup in turn, search once the tool is offered, report the hits.

        Returns:
            The script.
        """

        def script(messages: list[Message], tools: list[str]) -> ModelResponse:
            loads = Crew.answered(messages, "load_manager")
            if len(loads) < len(setups):
                action = {"action": {"action": "tool", "setup_id": setups[len(loads)]}}
                return Crew.call(("load_manager", action, f"call-load-{len(loads)}"))
            found = Crew.answered(messages, Crew.SEARCH)
            if not found:
                if Crew.SEARCH not in tools:
                    return ModelResponse(role="assistant", content="the tool never came")
                return Crew.call((Crew.SEARCH, {"query": "pricing"}, "call-search"))
            return ModelResponse(
                role="assistant", content="found " + ", ".join(json.loads(found[0])["output"]["root"]["hits"])
            )

        return script

    @staticmethod
    def ask_user() -> Any:
        """A frontend tool of the leader: agno pauses the run on it.

        Returns:
            The agno tool.
        """

        def ask_user(question: str) -> str:
            """Ask the user, in the front.

            Args:
                question: What to ask.

            Returns:
                The user's answer.
            """
            return question

        return tool(external_execution=True)(ask_user)

    def __init__(
        self,
        leader: Callable[[list[Message], list[str]], ModelResponse],
        rig: LoadRig,
        *,
        setups: tuple[str, ...] = ("setups:rag",),
        writer: bool = False,
    ) -> None:
        """Build the team: the analyst (its loader bound to its own tool list), and a writer when asked.

        Args:
            leader: The leader's script; it is recorded before each reply.
            rig: The mission the analyst's loader loads from.
            setups: What the analyst loads, in order.
            writer: Add a member that answers ``written`` first, and delegate to all members.
        """
        self.readings: list[list[Message]] = []
        self.analyst = Agent(
            name="analyst", id="analyst", model=ScriptedModel(Crew.analyst(setups)), tools=[rig.loader], telemetry=False
        )
        rig.loader.bind_to(self.analyst)
        members: list[Agent | Team] = [self.analyst]
        if writer:
            members.insert(
                0,
                Agent(
                    name="writer",
                    id="writer",
                    model=ScriptedModel(lambda _messages, _tools: ModelResponse(role="assistant", content="written")),
                    telemetry=False,
                ),
            )

        def recording(messages: list[Message], tools: list[str]) -> ModelResponse:
            self.readings.append(list(messages))
            return leader(messages, tools)

        self.team = Team(
            name="Crew",
            id="crew",
            model=ScriptedModel(recording),
            members=members,
            tools=[Crew.ask_user()],
            delegate_to_all_members=writer,
            db=InMemoryDb(),
            telemetry=False,
        )
        self.storage = WireStorage(dict(HITL_STORAGE_CONFIG))
        self.runner = AgnoHitlRunner(agent=self.team, storage=self.storage)
        self.trace = Trace(anonymous=True)

    async def turn(self, data: RunAgentInput | None = None) -> tuple[Any, list[tuple[Any, ...]]]:
        """Run ``go`` (or resume with ``data``) and render what the front was sent.

        Returns:
            The runner's answer and the event rows, tool timings blanked.
        """
        events: list[BaseAgentRunEvent] = []

        async def send(event: BaseAgentRunEvent) -> None:  # ruff: ignore[unused-async] - the runner awaits it
            events.append(event)

        if data is None:
            result = await self.runner.run("go", send=send, thread_id="thread-1")
        else:
            result = await self.runner.try_resume(data, send=send)
        return result, Crew.render(self.trace, events)

    @staticmethod
    def render(trace: Trace, events: list[Any]) -> list[tuple[Any, ...]]:
        """Rows of the events, tool timings blanked.

        Returns:
            One row per event.
        """
        return [
            tuple(
                re.sub(r" completed in \S+s\. $", " completed", cell) if isinstance(cell, str) else cell for cell in row
            )
            for row in trace.rows(events)
        ]

    @staticmethod
    def answer(call_id: str, content: str) -> RunAgentInput:
        """The front's reply to a pending frontend tool call.

        Returns:
            The run input.
        """
        return RunAgentInput(
            thread_id="thread-1",
            run_id="run-2-agui",
            state={},
            messages=[UserMessage(id="u1", content="go"), ToolMessage(id="m1", tool_call_id=call_id, content=content)],
            tools=[],
            context=[],
            forwarded_props={},
        )

    def delegated(self, tool_name: str = DELEGATE) -> list[Any]:
        """What the leader's last model call read as delegation results.

        Returns:
            The results, in order.
        """
        return Crew.answered(self.readings[-1], tool_name)


@pytest.mark.lifecycle
class TestLeaderPause:
    """A leader paused on a frontend tool round-trips through storage and resumes with every tool it had."""

    @staticmethod
    def _team() -> tuple[Team, Any, list[list[str]], list[str]]:
        lookups: list[str] = []
        offered: list[list[str]] = []

        def lookup(key: str) -> str:
            """Look a key up.

            Args:
                key: The key.

            Returns:
                Its value.
            """
            lookups.append(key)
            return f"value of {key}"

        def leader(messages: list[Message], tools: list[str]) -> ModelResponse:
            offered.append(tools)
            if not Crew.answered(messages, "ask_form"):
                return Crew.call(("ask_form", {"q": "which?"}, "call-ask"))
            if not Crew.answered(messages, "lookup"):
                return Crew.call(("lookup", {"key": Crew.answered(messages, "ask_form")[0]}, "call-lookup"))
            return ModelResponse(role="assistant", content="done: " + Crew.answered(messages, "lookup")[0])

        factory = AguiTools.make_tools_factory([tool(lookup)])
        member = Agent(name="analyst", id="analyst", model=ScriptedModel(lambda *_: ModelResponse()), telemetry=False)
        team = Team(
            name="Crew",
            id="crew",
            model=ScriptedModel(leader),
            members=[member],
            tools=factory,
            cache_callables=False,
            db=InMemoryDb(),
            telemetry=False,
        )
        return team, factory, offered, lookups

    @staticmethod
    def _form(name: str) -> list[AgUiTool]:
        return [AgUiTool(name=name, description="Ask the user", parameters={"type": "object", "properties": {}})]

    async def test_the_continued_leader_is_offered_its_own_and_the_fronts_tools(self) -> None:
        """A continued team offers no tools of its own: agno's ``Team.acontinue_run`` never resolves a factory."""
        team, factory, offered, lookups = self._team()
        storage = WireStorage(dict(HITL_STORAGE_CONFIG))
        runner = AgnoHitlRunner(agent=team, storage=storage)
        events: list[Any] = []

        async def send(event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits it
            events.append(event)

        pause = await runner.run("go", send=send, thread_id="thread-1", agui_tools=self._form("ask_form"))

        assert pause is not None
        assert pause.pending_tool_call_ids == ["call-ask"]
        stored = storage.stored("paused_runs", "thread-1")
        assert (stored.run_id, stored.pending_tool_call_ids) == (pause.run_id, ["call-ask"])

        events.clear()
        data = RunAgentInput(
            thread_id="thread-1",
            run_id="run-2-agui",
            state={},
            messages=[ToolMessage(id="m1", tool_call_id="call-ask", content="blue")],
            tools=self._form("ask_form"),
            context=[],
            forwarded_props={},
        )
        assert await runner.try_resume(data, send=send) == (True, None)

        assert offered == [["ask_form", "delegate_task_to_member", "lookup"]] * 3
        assert lookups == ["blue"]
        assert Crew.render(Trace(anonymous=True), events) == [
            ("run_started", "run-1", "thread-1"),
            ("tool_start", "call-lookup", None),
            ("tool_end", "call-lookup", "lookup(key=blue) completed", None),
            ("text_start", "M1", None, None),
            ("text", "M1", "done: value of blue", None),
            ("text_end", "M1", None),
            ("run_completed", "run-2", "done: value of blue"),
        ]
        assert storage.stored("paused_runs", "thread-1") is None
        assert team.tools is factory

    async def test_the_next_turn_is_offered_that_turns_frontend_tools_not_the_resumed_ones(self) -> None:
        """The resolved list is swapped back for the factory: a frozen list would keep ``ask_form``."""
        team, _, offered, _ = self._team()
        runner = AgnoHitlRunner(agent=team, storage=WireStorage(dict(HITL_STORAGE_CONFIG)))

        async def send(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits it
            return None

        await runner.run("go", send=send, thread_id="thread-1", agui_tools=self._form("ask_form"))
        await runner.continue_paused_run("thread-1", {"call-ask": "blue"}, send=send, agui_tools=self._form("ask_form"))
        offered.clear()

        await runner.run("again", send=send, thread_id="thread-1", agui_tools=self._form("pick_date"))

        assert offered[0] == ["delegate_task_to_member", "lookup", "pick_date"]


@pytest.mark.lifecycle
class TestMemberLoad:
    """A member's ``load_manager`` pause is resolved in process: on the wire it is one uninterrupted delegation."""

    @staticmethod
    def _leader(messages: list[Message], _tools: list[str]) -> ModelResponse:
        if not Crew.answered(messages, Crew.DELEGATE):
            return Crew.call((Crew.DELEGATE, {"member_id": "analyst", "task": "pricing?"}, "call-delegate"))
        return ModelResponse(role="assistant", content="leader done")

    async def test_the_member_loads_searches_and_answers_inside_one_delegation(self) -> None:
        rig = await LoadRig().populate()
        crew = Crew(self._leader, rig)

        result, rows = await crew.turn()

        assert result is None
        assert rows == [
            ("run_started", "run-1", "thread-1"),
            ("tool_start", "call-delegate", None),
            ("subagent_start", "run-2", "analyst", None),
            ("tool_start", "call-load-0", "run-2"),
            ("tool_end", "call-load-0", None, "run-2"),
            ("tool_end", "call-load-0", None, "run-2"),
            ("tool_start", "call-search", "run-2"),
            ("tool_end", "call-search", "document_search__search_documents(query=pricing) completed", "run-2"),
            ("text_start", "M1", "analyst", "run-2"),
            ("text", "M1", "found doc-7", "run-2"),
            ("text_end", "M1", "run-2"),
            ("subagent_end", "run-2", "found doc-7", None),
            ("tool_end", "call-delegate", "found doc-7", None),
            ("text_start", "M2", None, None),
            ("text", "M2", "leader done", None),
            ("text_end", "M2", None),
            ("run_completed", "run-1", "leader done"),
        ]
        assert crew.delegated() == ["found doc-7"]
        assert [type(item) for item in crew.analyst.tools or []] == [LoadManager, ModuleToolkit]
        assert [type(item).__name__ for item in crew.team.tools or []] == ["Function"]
        assert [(call["setup_id"], call["input"]["root"]["query"]) for call in rig.remote.calls] == [
            ("setups:rag", "pricing")
        ]
        assert crew.storage.stored("paused_runs", "thread-1") is None

    async def test_two_loads_in_a_row_stay_one_delegation(self) -> None:
        rig = await LoadRig().populate()
        crew = Crew(self._leader, rig, setups=("setups:crm", "setups:rag"))

        result, rows = await crew.turn()

        assert result is None
        assert [row for row in rows if row[0] in {"subagent_start", "subagent_end", "tool_start", "tool_end"}] == [
            ("tool_start", "call-delegate", None),
            ("subagent_start", "run-2", "analyst", None),
            ("tool_start", "call-load-0", "run-2"),
            ("tool_end", "call-load-0", None, "run-2"),
            ("tool_end", "call-load-0", None, "run-2"),
            ("tool_start", "call-load-1", "run-2"),
            ("tool_end", "call-load-1", None, "run-2"),
            ("tool_end", "call-load-1", None, "run-2"),
            ("tool_start", "call-search", "run-2"),
            ("tool_end", "call-search", "document_search__search_documents(query=pricing) completed", "run-2"),
            ("subagent_end", "run-2", "found doc-7", None),
            ("tool_end", "call-delegate", "found doc-7", None),
        ]
        assert crew.delegated() == ["found doc-7"]
        assert [item.name for item in crew.analyst.tools or [] if isinstance(item, ModuleToolkit)] == [
            "CRM_toolkit",
            "Document search_toolkit",
        ]


@pytest.mark.lifecycle
class TestLeaderLoad:
    """The leader's own ``load_manager`` pauses, resolved in process one after the other: one turn, one answer."""

    async def test_two_loads_in_a_row_each_read_once_then_the_loaded_tool_answers(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The second pause still lists the first, answered call: it is neither run again nor asked of the front."""
        rig = await LoadRig().populate()
        ran: list[str] = []
        run_paused = rig.loader.run_paused

        async def recording(tool_args: dict[str, Any]) -> str:
            ran.append(tool_args["action"]["setup_id"])
            return await run_paused(tool_args)

        monkeypatch.setattr(rig.loader, "run_paused", recording)
        readings: list[list[Message]] = []
        script = Crew.analyst(("setups:crm", "setups:rag"))

        def leader(messages: list[Message], tools: list[str]) -> ModelResponse:
            readings.append(list(messages))
            return script(messages, tools)

        team = Team(
            name="Crew",
            id="crew",
            model=ScriptedModel(leader),
            members=[Agent(name="analyst", id="analyst", model=ScriptedModel(lambda *_: ModelResponse()))],
            tools=[rig.loader],
            db=InMemoryDb(),
            telemetry=False,
        )
        rig.loader.bind_to(team)
        storage = WireStorage(dict(HITL_STORAGE_CONFIG))
        events: list[Any] = []

        async def send(event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits it
            events.append(event)

        assert await AgnoHitlRunner(agent=team, storage=storage).run("go", send=send, thread_id="thread-1") is None

        assert Crew.render(Trace(anonymous=True), events) == [
            ("run_started", "run-1", "thread-1"),
            ("tool_start", "call-load-0", None),
            ("tool_end", "call-load-0", None, None),
            ("tool_end", "call-load-0", None, None),
            ("tool_start", "call-load-1", None),
            ("tool_end", "call-load-1", None, None),
            ("tool_end", "call-load-1", None, None),
            ("tool_start", "call-search", None),
            ("tool_end", "call-search", "document_search__search_documents(query=pricing) completed", None),
            ("text_start", "M1", None, None),
            ("text", "M1", "found doc-7", None),
            ("text_end", "M1", None),
            ("run_completed", "run-1", "found doc-7"),
        ]
        loads = [json.loads(result) for result in Crew.answered(readings[-1], "load_manager")]
        assert [(load["output"]["status"], load["output"]["tool_name"]) for load in loads] == [
            ("loaded", "CRM"),
            ("loaded", "Document search"),
        ]
        assert [(call["setup_id"], call["input"]["root"]["query"]) for call in rig.remote.calls] == [
            ("setups:rag", "pricing")
        ]
        assert storage.stored("paused_runs", "thread-1") is None
        assert ran == ["setups:crm", "setups:rag"], "an answered load is never run again"

    async def test_after_a_load_a_members_answer_naming_human_input_closes_its_delegation_at_once(self) -> None:
        """The load's pause is over once resolved: an answer that merely reads like a member pause is not held."""
        rig = await LoadRig().populate()
        answer = "The refund requires human input before continuing: a manager signs it."

        def leader(messages: list[Message], _tools: list[str]) -> ModelResponse:
            if not Crew.answered(messages, "load_manager"):
                return Crew.call((
                    "load_manager",
                    {"action": {"action": "tool", "setup_id": "setups:crm"}},
                    "call-load",
                ))
            if not Crew.answered(messages, Crew.DELEGATE):
                return Crew.call((Crew.DELEGATE, {"member_id": "clerk", "task": "refund?"}, "call-delegate"))
            return ModelResponse(role="assistant", content="escalated")

        clerk = Agent(
            name="clerk",
            id="clerk",
            model=ScriptedModel(lambda *_: ModelResponse(role="assistant", content=answer)),
            telemetry=False,
        )
        team = Team(
            name="Crew",
            id="crew",
            model=ScriptedModel(leader),
            members=[clerk],
            tools=[rig.loader],
            db=InMemoryDb(),
            telemetry=False,
        )
        rig.loader.bind_to(team)
        events: list[Any] = []

        async def send(event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits it
            events.append(event)

        runner = AgnoHitlRunner(agent=team, storage=WireStorage(dict(HITL_STORAGE_CONFIG)))
        assert await runner.run("go", send=send, thread_id="thread-1") is None

        rows = Crew.render(Trace(anonymous=True), events)
        assert [row[:2] for row in rows] == [
            ("run_started", "run-1"),
            ("tool_start", "call-load"),
            ("tool_end", "call-load"),
            ("tool_end", "call-load"),
            ("tool_start", "call-delegate"),
            ("subagent_start", "run-2"),
            ("text_start", "M1"),
            ("text", "M1"),
            ("text_end", "M1"),
            ("subagent_end", "run-2"),
            ("tool_end", "call-delegate"),
            ("text_start", "M2"),
            ("text", "M2"),
            ("text_end", "M2"),
            ("run_completed", "run-1"),
        ]


@pytest.mark.edge_case
class TestLoadLoopBounds:
    """A run that keeps loading is cut after ``MAX_AUTO_CONTINUES`` continues; labels never fail a run."""

    async def test_a_model_loading_forever_is_continued_exactly_the_limit_then_ends_on_one_error(self) -> None:
        """Every continue runs one more load: the limit counts continues, not runs, and stops there."""

        class Tight(AgnoHitlRunner):
            MAX_AUTO_CONTINUES = 3

        rig = await LoadRig().populate()
        calls: list[str] = []

        def reload(_messages: list[Message], _tools: list[str]) -> ModelResponse:
            calls.append(f"call-load-{len(calls)}")
            return Crew.call(("load_manager", {"action": {"action": "tool", "setup_id": "setups:rag"}}, calls[-1]))

        agent = Agent(id="ada", model=ScriptedModel(reload), tools=[rig.loader], db=InMemoryDb(), telemetry=False)
        rig.loader.bind_to(agent)
        storage = WireStorage(dict(HITL_STORAGE_CONFIG))
        events: list[Any] = []

        async def send(event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits it
            events.append(event)

        assert await Tight(agent=agent, storage=storage).run("go", send=send, thread_id="thread-1") is None

        assert calls == ["call-load-0", "call-load-1", "call-load-2"]
        assert [
            (type(event).__name__, event.error_type) for event in events if type(event).__name__ == "RunErrorEvent"
        ] == [("RunErrorEvent", RunErrorCode.AUTO_CONTINUE_LIMIT)]
        assert [tool.tool_module_info.setup_id for tool in agent.tools if isinstance(tool, ModuleToolkit)] == [
            "setups:rag"
        ], "a repeated load never duplicates the toolkit"
        assert storage.stored("paused_runs", "thread-1") is None

    @pytest.mark.parametrize("cache_callables", [False, True], ids=["recipe", "agno-default-cache"])
    async def test_a_tool_loaded_through_a_tools_factory_is_offered_on_the_continue(
        self, cache_callables: bool
    ) -> None:
        """The factory is read again after the load, even when agno caches it: the pre-load list never comes back."""
        rig = await LoadRig().populate()
        rig.base_tools.append(rig.loader)
        offered: list[list[str]] = []
        script = Crew.analyst(("setups:rag",))

        def analyst(messages: list[Message], tools: list[str]) -> ModelResponse:
            offered.append(sorted(tools))
            return script(messages, tools)

        agent = Agent(
            id="ada",
            model=ScriptedModel(analyst),
            tools=AguiTools.make_tools_factory(rig.base_tools),
            cache_callables=cache_callables,
            db=InMemoryDb(),
            telemetry=False,
        )
        events: list[Any] = []

        async def send(event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits it
            events.append(event)

        assert (
            await AgnoHitlRunner(agent=agent, storage=WireStorage(dict(HITL_STORAGE_CONFIG))).run(
                "go", send=send, thread_id="thread-1"
            )
            is None
        )

        assert [Crew.SEARCH in tools for tools in offered] == [False, True, True]
        assert [row[2] for row in Crew.render(Trace(anonymous=True), events) if row[0] == "run_completed"] == [
            "found doc-7"
        ]

    async def test_a_restored_load_that_already_has_its_answer_is_not_run_again(self) -> None:
        """After a storage round trip the tool keeps its flag while its answer is written: only the open call runs."""
        rig = await LoadRig().populate()
        answered = json.dumps({"output": {"status": "loaded", "tool_name": "CRM"}})
        calls = [
            ToolExecution(
                tool_call_id="call-load-0",
                tool_name="load_manager",
                tool_args={"action": {"action": "tool", "setup_id": "setups:crm"}},
                result=answered,
                external_execution_required=True,
            ),
            ToolExecution(
                tool_call_id="call-load-1",
                tool_name="load_manager",
                tool_args={"action": {"action": "tool", "setup_id": "setups:rag"}},
                external_execution_required=True,
            ),
        ]
        paused = TeamRunOutput(
            run_id="team-run",
            team_id="crew",
            tools=calls,
            requirements=[RunRequirement(tool_execution=call) for call in calls],
        )
        restored = TeamRunOutput.from_dict(paused.to_dict())
        team = Team(
            name="Crew", id="crew", model=ScriptedModel(lambda *_: ModelResponse()), members=[], telemetry=False
        )
        runner = AgnoHitlRunner(agent=team, storage=WireStorage(dict(HITL_STORAGE_CONFIG)), tool_loader=rig.loader)

        assert await runner._load_paused_tools(restored) == [restored.tools[1]]

        assert [tool.result == answered for tool in restored.tools or []] == [True, False]
        assert rig.loaded_setups() == ["setups:rag"]

    async def test_a_tools_factory_needing_a_run_context_still_runs_with_humanized_labels(self) -> None:
        """Labels are read without a run context: a factory that needs one falls back, the run goes on."""
        rig = await LoadRig().populate()
        await rig.load("setups:rag")

        def tools(run_context: RunContext) -> list[Any]:
            return [*rig.base_tools, *run_context.dependencies["extra"]]

        def search_then_answer(messages: list[Message], _tools: list[str]) -> ModelResponse:
            if any(message.role == "tool" for message in messages):
                return ModelResponse(role="assistant", content="found doc-7")
            return Crew.call((Crew.SEARCH, {"query": "pricing"}, "call-search"))

        agent = Agent(
            id="ada",
            model=ScriptedModel(search_then_answer),
            tools=tools,
            cache_callables=False,
            dependencies={"extra": []},
            db=InMemoryDb(),
            telemetry=False,
        )
        events: list[Any] = []

        async def send(event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits it
            events.append(event)

        # The loader is named: it cannot be found in a factory that needs a run context.
        runner = AgnoHitlRunner(agent=agent, storage=WireStorage(dict(HITL_STORAGE_CONFIG)), tool_loader=rig.loader)
        assert await runner.run("go", send=send, thread_id="thread-1") is None

        assert [
            (event.tool.tool_name, event.tool.tool_display_name, event.tool.function_display_name)
            for event in events
            if type(event).__name__ == "ToolCallStartedEvent" and event.tool is not None
        ] == [(Crew.SEARCH, "Search documents", None)]
        assert [type(event).__name__ for event in events][-1] == "RunCompletedEvent"


@pytest.mark.lifecycle
class TestMemberAcrossAHumanPause:
    """The leader waits on the user while its member is mid-load: the member resumes on the next turn."""

    @staticmethod
    def _leader(messages: list[Message], _tools: list[str]) -> ModelResponse:
        if Crew.answered(messages, "ask_user"):
            return ModelResponse(role="assistant", content="leader done")
        return Crew.call(
            (Crew.DELEGATE, {"member_id": "analyst", "task": "pricing?"}, "call-delegate"),
            ("ask_user", {"question": "short?"}, "call-ask"),
        )

    async def test_the_member_is_suspended_then_reopened_under_the_same_id_and_finishes(self) -> None:
        rig = await LoadRig().populate()
        crew = Crew(self._leader, rig, setups=("setups:crm", "setups:rag"))

        pause, first = await crew.turn()

        assert pause is not None
        assert pause.pending_tool_call_ids == ["call-ask"]
        assert first == [
            ("run_started", "run-1", "thread-1"),
            ("tool_start", "call-delegate", None),
            ("subagent_start", "run-2", "analyst", None),
            ("tool_start", "call-load-0", "run-2"),
            ("tool_end", "call-load-0", None, "run-2"),
            ("tool_start", "call-ask", None),
            ("tool_end", "call-ask", None, None),
            ("tool_end", "call-load-0", None, "run-2"),
            ("tool_end", "call-delegate", "delegate_task_to_member(member_id=analyst, task=pricing?) completed", None),
            ("subagent_end", "run-2", None, "suspended"),
        ]
        assert crew.storage.stored("paused_runs", "thread-1").pending_tool_call_ids == ["call-ask"]

        resumed, second = await crew.turn(Crew.answer("call-ask", "yes"))

        assert resumed == (True, None)
        assert second == [
            ("run_started", "run-3", "thread-2"),
            ("subagent_start", "run-2", "analyst", None),
            ("tool_start", "call-load-1", "run-2"),
            ("tool_end", "call-load-1", None, "run-2"),
            ("tool_end", "call-load-1", None, "run-2"),
            ("tool_start", "call-search", "run-2"),
            ("tool_end", "call-search", "document_search__search_documents(query=pricing) completed", "run-2"),
            ("text_start", "M1", "analyst", "run-2"),
            ("text", "M1", "found doc-7", "run-2"),
            ("text_end", "M1", "run-2"),
            ("subagent_end", "run-2", "found doc-7", None),
            ("text_start", "M2", None, None),
            ("text", "M2", "leader done", None),
            ("text_end", "M2", None),
            ("run_completed", "run-1", "leader done"),
        ]
        assert crew.storage.stored("paused_runs", "thread-1") is None


@pytest.mark.contract
class TestLeaderReadsTheMembersAnswer:
    """What the leader's model reads once its member is done, on every path back to it.

    agno swaps its pause marker for the member's answer only when the pause holds member requirements
    alone. With a frontend tool in the same pause it lets the leader read the marker, and the leader
    reports a member stuck on a human that never was: the runner settles it.
    """

    @staticmethod
    def _alone(messages: list[Message], _tools: list[str]) -> ModelResponse:
        if not Crew.answered(messages, Crew.DELEGATE):
            return Crew.call((Crew.DELEGATE, {"member_id": "analyst", "task": "w"}, "call-delegate"))
        return ModelResponse(role="assistant", content="leader done")

    @staticmethod
    def _after_the_user(messages: list[Message], _tools: list[str]) -> ModelResponse:
        if not Crew.answered(messages, "ask_user"):
            return Crew.call(("ask_user", {"question": "go?"}, "call-ask"))
        if not Crew.answered(messages, Crew.DELEGATE):
            return Crew.call((Crew.DELEGATE, {"member_id": "analyst", "task": "w"}, "call-delegate"))
        return ModelResponse(role="assistant", content="leader done")

    @pytest.mark.parametrize(
        ("path", "pauses"),
        [("alone", False), ("after_the_user", True), ("with_a_question", True)],
        ids=["delegating-alone", "delegating-after-the-user-answered", "delegating-beside-a-question"],
    )
    async def test_the_leader_reads_the_answer_never_the_pause_marker(self, path: str, pauses: bool) -> None:
        leaders = {
            "alone": self._alone,
            "after_the_user": self._after_the_user,
            "with_a_question": TestMemberAcrossAHumanPause._leader,
        }
        crew = Crew(leaders[path], await LoadRig().populate(), setups=("setups:crm", "setups:rag"))

        pause, _ = await crew.turn()
        assert (pause is not None) is pauses
        if pause is not None:
            assert (await crew.turn(Crew.answer("call-ask", "yes")))[0] == (True, None)

        assert crew.delegated() == ["found doc-7"]

    async def test_a_user_message_sent_with_the_answer_follows_every_result_of_the_paused_turn(self) -> None:
        """DEV-1113: the user answers in the chat while the member is mid-load."""
        crew = Crew(
            TestMemberAcrossAHumanPause._leader, await LoadRig().populate(), setups=("setups:crm", "setups:rag")
        )
        assert (await crew.turn())[0] is not None
        answer = Crew.answer("call-ask", '{"cancelled": true}')
        answer.messages.append(UserMessage(id="u2", content="ORNITHORYNQUE-47"))

        assert (await crew.turn(answer))[0] == (True, None)

        final = crew.readings[-1]
        turn = max(i for i, message in enumerate(final) if message.role == "assistant" and message.tool_calls)
        assert [(message.role, message.tool_call_id, message.content) for message in final[turn + 1 :]] == [
            ("tool", "call-delegate", "found doc-7"),
            ("tool", "call-ask", '{"cancelled": true}'),
            ("user", None, "ORNITHORYNQUE-47"),
        ]

    @pytest.mark.parametrize("ask", [False, True], ids=["load-only", "beside-a-question"])
    async def test_a_fan_out_keeps_every_members_answer(self, ask: bool) -> None:
        """``delegate_task_to_members``: the writer answers at once, the analyst pauses on its load."""

        def leader(messages: list[Message], _tools: list[str]) -> ModelResponse:
            if Crew.answered(messages, "ask_user") or (not ask and Crew.answered(messages, "delegate_task_to_members")):
                return ModelResponse(role="assistant", content="leader done")
            calls = [("delegate_task_to_members", {"task": "go"}, "call-all")]
            if ask:
                calls.append(("ask_user", {"question": "short?"}, "call-ask"))
            return Crew.call(*calls)

        crew = Crew(leader, await LoadRig().populate(), setups=("setups:crm", "setups:rag"), writer=True)

        pause, first = await crew.turn()
        rows = first
        if ask:
            assert pause is not None
            result, second = await crew.turn(Crew.answer("call-ask", "yes"))
            assert result == (True, None)
            rows = first + second
        else:
            assert pause is None

        # agno joins the members' streamed answers as they come, and names a member it resumed.
        assert crew.delegated("delegate_task_to_members") == ["writtenAgent analyst: found doc-7"]
        finished = [(row[1], row[3]) for row in rows if row[0] == "subagent_end"]
        assert finished == (
            [("run-2", None), ("run-3", "suspended"), ("run-3", None)] if ask else [("run-2", None), ("run-3", None)]
        )
        assert [row for row in rows if row[0] == "tool_error"] == []


@pytest.mark.unit
class TestSettleDelegation:
    """``_settle_delegation``: only the member that finished, in the run being continued, replaces its marker."""

    @staticmethod
    def _run() -> TeamRunOutput:
        markers = (
            "Member 'analyst' requires human input before continuing.",
            "Member 'writer' requires human input before continuing.",
            "Agent analyst: Requires human input before continuing.",
        )
        return TeamRunOutput(
            run_id="team-run",
            team_id="crew",
            messages=[
                Message(role="user", content=markers[0]),
                Message(role="tool", tool_call_id="c-writer", content=markers[1]),
                Message(role="tool", tool_call_id="c-analyst", content=markers[0]),
                Message(role="tool", tool_call_id="c-all", content=f"{markers[1]}\n{markers[2]}"),
                Message(role="tool", tool_call_id="c-list", content=[{"type": "text", "text": markers[0]}]),
            ],
            tools=[
                ToolExecution(tool_call_id="c-writer", tool_name="delegate_task_to_member", result=markers[1]),
                ToolExecution(tool_call_id="c-analyst", tool_name="delegate_task_to_member", result=markers[0]),
                ToolExecution(tool_call_id="c-all", tool_name="delegate_task_to_members", result=markers[2]),
            ],
        )

    @staticmethod
    def _texts(run: TeamRunOutput) -> tuple[list[Any], list[Any]]:
        return [message.content for message in run.messages or []], [item.result for item in run.tools or []]

    def test_the_finished_members_markers_take_its_answer_in_both_forms(self) -> None:
        run = self._run()

        AgnoHitlRunner._settle_delegation(
            run, AgentRunCompleted(agent_name="analyst", parent_run_id="team-run", content="found doc-7")
        )

        assert self._texts(run) == (
            [
                "Member 'analyst' requires human input before continuing.",
                "Member 'writer' requires human input before continuing.",
                "found doc-7",
                "Member 'writer' requires human input before continuing.\nAgent analyst: found doc-7",
                [{"type": "text", "text": "Member 'analyst' requires human input before continuing."}],
            ],
            [
                "Member 'writer' requires human input before continuing.",
                "found doc-7",
                "Agent analyst: found doc-7",
            ],
        )

    def test_a_nested_team_is_named_by_its_team_name(self) -> None:
        run = TeamRunOutput(
            run_id="team-run",
            messages=[
                Message(
                    role="tool", tool_call_id="c1", content="Member 'Research' requires human input before continuing."
                )
            ],
        )

        AgnoHitlRunner._settle_delegation(
            run, TeamRunCompleted(team_name="Research", parent_run_id="team-run", content="3 papers")
        )

        assert [message.content for message in run.messages or []] == ["3 papers"]

    @pytest.mark.parametrize(
        "event",
        [
            AgentRunCompleted(agent_name="analyst", parent_run_id="other-run", content="found doc-7"),
            AgentRunCompleted(agent_name="analyst", parent_run_id=None, content="found doc-7"),
            AgentRunCompleted(agent_name="analyst", parent_run_id="team-run", content=""),
            AgentRunCompleted(agent_name="analyst", parent_run_id="team-run", content=None),
            TeamRunCompleted(team_name="analyst", parent_run_id="other-run", content="found doc-7"),
        ],
        ids=["another-runs-member", "a-top-level-run", "empty-answer", "no-answer", "another-runs-team"],
    )
    def test_an_answer_that_is_not_this_runs_member_changes_nothing(self, event: Any) -> None:
        run, untouched = self._run(), self._texts(self._run())

        AgnoHitlRunner._settle_delegation(run, event)

        assert self._texts(run) == untouched


@pytest.mark.edge_case
class TestPendingExternal:
    """After the loads, the pause still needs the front when a host frontend tool or a member requirement is open."""

    @staticmethod
    def _requirement(call_id: str, member: str | None, *, resolved: bool) -> RunRequirement:
        requirement = RunRequirement(
            tool_execution=ToolExecution(tool_call_id=call_id, tool_name="ask", external_execution_required=True)
        )
        requirement.member_agent_id = member
        if resolved:
            requirement.set_external_execution_result("done")
        return requirement

    @pytest.mark.parametrize(
        ("tools", "requirements", "pending"),
        [
            ([("h1", "done"), ("h2", None)], [], True),
            ([("h1", "done")], [("m1", "analyst", True), ("m2", "writer", False)], True),
            ([("h1", "done")], [("m1", "analyst", True), ("m2", "writer", True)], False),
            ([("h1", "done")], [("h0", None, False)], False),
            ([], [], False),
        ],
        ids=[
            "a-host-frontend-tool-left",
            "the-second-member-requirement-open",
            "every-member-requirement-resolved",
            "a-host-requirement-is-judged-by-its-tool",
            "nothing-at-all",
        ],
    )
    def test_table(
        self,
        tools: list[tuple[str, str | None]],
        requirements: list[tuple[str, str | None, bool]],
        pending: bool,
    ) -> None:
        run = TeamRunOutput(
            run_id="team-run",
            tools=[
                ToolExecution(tool_call_id=call_id, tool_name="ask", external_execution_required=True, result=result)
                for call_id, result in tools
            ],
            requirements=[
                self._requirement(call_id, member, resolved=resolved) for call_id, member, resolved in requirements
            ],
        )

        assert AgnoHitlRunner._pending_external(run) is pending
